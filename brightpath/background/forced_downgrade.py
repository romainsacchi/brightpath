"""Apply explicit forced ecoinvent downgrades without weakening normal migrations."""

import json
from collections import Counter
from dataclasses import dataclass, replace
from math import isfinite
from uuid import UUID

from brightpath.background.catalogs import BiosphereIdentity, CatalogIntegrityError, CatalogNotFoundError
from brightpath.background.downgrade_candidates import (
    DowngradeCandidate,
    DowngradeCandidates,
    previous_ecoinvent_release,
)
from brightpath.background.patches import compatibility_resource, exact_ecoinvent_resources
from brightpath.background.validation import _biosphere_identity, _technosphere_identity, validate_migration_step_links
from brightpath.core.biosphere_carry import SOURCE_BIOSPHERE, carried_biosphere_link
from brightpath.core.context import BiosphereProfile
from brightpath.core.reports import Change, Issue, Loss, Severity, StageKind, StageReport
from brightpath.exceptions import MigrationUnavailableError
from brightpath.migrations.engine import resolve_migration_route
from brightpath.migrations.resources import load_biosphere_resources, load_technosphere_resources
from brightpath.migrations.scaling import scale_exchange
from brightpath.units import normalize_unit

STAGE = StageKind.BACKGROUND_MIGRATION
KINDS = {"technosphere": "technosphere", "substitution": "technosphere", "biosphere": "biosphere"}


def _identity(exchange, axis):
    key = _technosphere_identity(exchange) if axis == "technosphere" else _biosphere_identity(exchange)
    return (*key[:-1], normalize_unit(key[-1]))


def _read_catalog(provider, axis, profile):
    catalog = getattr(provider, f"load_{axis}")(profile)
    if catalog.profile != profile:
        raise CatalogIntegrityError(f"Provider returned {catalog.profile.label()} for {profile.label()}.")
    return catalog


def _reviewed_supplier_proxies(source, target):
    if source.system_model != "cutoff" or target.system_model != "cutoff":
        return {}
    return {
        _identity(rule["source"], "technosphere"): rule
        for rule in compatibility_resource()["reverse_proxies"]
        if (source.version, target.version) == (rule["source_version"], rule["target_version"])
    }


def _correspondence_maps(source, target, axis, *, adjacent_only=False):
    resources = (
        load_technosphere_resources(source.system_model) if axis == "technosphere" else load_biosphere_resources()
    )
    if adjacent_only:
        model = source.system_model if axis == "technosphere" else None
        if previous_ecoinvent_release(source.version, model) != target.version:
            return ()
        resources = exact_ecoinvent_resources(resources)
        pair = (source.version, target.version)
        route = (
            [(pair[0], pair[1], "forward")]
            if pair in resources
            else [(pair[0], pair[1], "backward")] if pair[::-1] in resources else []
        )
    else:
        origin, destination = (
            source.resolve_migration_series().migration_series,
            target.resolve_migration_series().migration_series,
        )
        try:
            route = resolve_migration_route(origin, destination, resources)
        except MigrationUnavailableError:
            return ()
    maps = []
    for current, next_version, direction in route:
        pair = (current, next_version) if direction == "forward" else (next_version, current)
        resource = resources[pair]
        if direction == "forward" and resource.get("require_exact_links"):
            reviewed = {_identity(r["source"], axis): _identity(r["target"], axis) for r in resource["replace"]}
            maps.append((reviewed, "reviewed_correspondence"))
        elif direction == "backward" and axis == "technosphere" and resource.get("reverse_policy") != "explicit_only":
            maps.append((_inferred_supplier_map(resource), "unique_inferred_supplier"))
    if axis == "technosphere" and previous_ecoinvent_release(source.version, source.system_model) == target.version:
        proxies = _reviewed_supplier_proxies(source, target)
        if proxies:
            maps.append(
                ({key: _identity(rule["target"], axis) for key, rule in proxies.items()}, "reviewed_lossy_proxy")
            )
    return tuple(maps)


def _inferred_supplier_map(resource):
    """Invert only unscaled one-to-one supplier rules with an unchanged product, region and unit."""
    axis = "technosphere"
    targets = Counter(_identity(r["target"], axis) for r in resource["replace"])
    targets.update(_identity(target, axis) for r in resource["disaggregate"] for target in r["targets"])
    sources = Counter(_identity(r["source"], axis) for r in [*resource["replace"], *resource["disaggregate"]])
    reverse = {}

    def role(name):
        return next(
            (role for role in ("market group", "market", "treatment") if name.startswith(f"{role} ")), "activity"
        )

    for rule in resource["replace"]:
        old, new = (_identity(rule[side], axis) for side in ("source", "target"))
        if (
            set(rule) != {"source", "target"}
            or sources[old] != 1
            or targets[new] != 1
            or old[1:] != new[1:]
            or role(old[0]) != role(new[0])
        ):
            continue
        if old[0].partition(", import from ")[2] != new[0].partition(", import from ")[2]:
            continue
        reverse[new] = old
    return reverse


def _choose(index, old, axis, correspondences, source_reference):
    candidate = old
    basis = "reviewed_correspondence"
    for replacements, method in correspondences:
        next_candidate = replacements.get(candidate, candidate)
        if next_candidate != candidate:
            basis = method
        candidate = next_candidate
    catalog = getattr(index, axis)
    if old in catalog.identities:
        return DowngradeCandidate(old, "exact_identity")
    if candidate != old and candidate in catalog.identities:
        return DowngradeCandidate(candidate, basis)
    if axis == "technosphere":
        return index.supplier(old, source_reference=source_reference)
    return index.flow(old, source_uuid=source_reference)


def _update_link(exchange, axis, identity, catalog):
    prior = _identity(exchange, axis)
    ecospold2 = exchange.get("ecospold2")
    if isinstance(ecospold2, dict):
        if prior[-1] != identity[-1]:
            ecospold2.pop("unit_id", None)
        if axis == "biosphere" and prior[1] != identity[1]:
            ecospold2.pop("subcompartment_id", None)
    if axis == "technosphere":
        name, product, location, unit = identity
        exchange.update(name=name, product=product, location=location, unit=unit)
        exchange["reference product"] = product
        identifiers = catalog.references.get(identity, (None, None))
        for field, identifier in zip(("activity", "flow"), identifiers, strict=True):
            if field in exchange and identifier is not None:
                exchange[field] = identifier
            else:
                exchange.pop(field, None)
    else:
        name, categories, unit = identity
        exchange.update(name=name, categories=categories, unit=unit)
        exchange.pop(SOURCE_BIOSPHERE, None)
        identifier = catalog.references.get(identity)
        if identifier is not None:
            exchange["uuid"] = identifier
            if "flow" in exchange:
                exchange["flow"] = identifier
        else:
            exchange.pop("uuid", None)
            exchange.pop("flow", None)
    # Even exact shared identities can have a different link in the older database.
    exchange.pop("input", None)
    exchange.pop("database", None)


def _verified_carried_flow(exchange, identity, provider, references_by_profile):
    existing = carried_biosphere_link(exchange)
    if existing is None:
        return None
    profile, database, flow_id = existing
    if profile not in references_by_profile:
        try:
            references_by_profile[profile] = _read_catalog(provider, "biosphere", profile).references
        except (CatalogIntegrityError, CatalogNotFoundError):
            references_by_profile[profile] = {}
    if references_by_profile[profile].get(identity) == flow_id:
        return profile.version, database
    return None


@dataclass(frozen=True, slots=True)
class _BiosphereProof:
    identity: BiosphereIdentity
    profile: BiosphereProfile
    database: str
    reference: str


def _source_flow_proof(identity, profile, references, database):
    if database is None or (reference := references.get(identity)) is None:
        return None
    # Exact catalogs already validate UUIDs. Do not use unverified input keys.
    return _BiosphereProof(identity, profile, database, reference)


def _retain_source_flow(exchange, proof):
    name, categories, unit = proof.identity
    reference = str(UUID(proof.reference))
    exchange.update(
        name=name,
        categories=categories,
        unit=unit,
        database=proof.database,
        input=(proof.database, reference),
        uuid=reference,
    )
    exchange[SOURCE_BIOSPHERE] = f"ecoinvent:{proof.profile.version}"
    if "flow" in exchange:
        exchange["flow"] = reference
    return {"database": proof.database, "uuid": reference, "source_version": proof.profile.version}


def apply_forced_downgrade(
    data,
    source,
    target,
    provider,
    foreground_targets=(),
    *,
    policy,
    retained_biosphere_profile=None,
    biosphere_proofs=None,
):
    """Account for each changed external link and validate every retained target."""
    changed = [axis for axis in ("technosphere", "biosphere") if getattr(source, axis) != getattr(target, axis)]
    hop = {axis: {"source": getattr(source, axis).version, "target": getattr(target, axis).version} for axis in changed}
    catalogs, issues, changes, losses = {}, [], [], []
    for axis in changed:
        profile = getattr(target, axis)
        try:
            catalogs[axis] = _read_catalog(provider, axis, profile)
        except (CatalogNotFoundError, CatalogIntegrityError) as error:
            issues.append(
                Issue(Severity.ERROR, "migration.forced_target_catalog_unavailable", str(error), STAGE, path=axis)
            )
    overrides = {}
    if bundle := policy.overrides_for_downgrade_step(source, target):
        for rule in bundle.replacements:
            catalog = catalogs.get(rule.axis)
            if catalog is not None and rule.target not in catalog.identities:
                issues.append(
                    Issue(
                        Severity.ERROR,
                        "migration.downgrade_override_target_not_found",
                        "The reviewed replacement is absent from the exact target catalog.",
                        STAGE,
                        path=rule.axis,
                        details={"source": rule.source, "target": rule.target},
                    )
                )
            overrides[rule.axis, rule.source] = rule
    if issues:
        return StageReport(STAGE, label="forced ecoinvent downgrade", issues=tuple(issues), metrics={"step": hop})
    index = DowngradeCandidates(**catalogs)
    maps = {
        axis: _correspondence_maps(getattr(source, axis), getattr(target, axis), axis, adjacent_only=True)
        for axis in changed
    }
    source_references = {}
    for axis in changed:
        try:
            source_references[axis] = _read_catalog(provider, axis, getattr(source, axis)).references
        except (CatalogNotFoundError, CatalogIntegrityError):
            issues.append(
                Issue(
                    Severity.WARNING,
                    f"migration.forced_source_{axis}_unavailable",
                    f"No exact source {axis} catalog was available. Unverified input UUIDs were not used.",
                    STAGE,
                )
            )
            source_references[axis] = {}
    scoped_biosphere = dict(policy.retain_source_biosphere_at).get(source.biosphere.version)
    carry_database = scoped_biosphere or policy.retain_source_biosphere_in
    retained_biosphere_profile = (
        source.biosphere if scoped_biosphere else retained_biosphere_profile or source.biosphere
    )
    carry_references = source_references.get("biosphere", {})
    if "biosphere" in changed and carry_database and retained_biosphere_profile != source.biosphere:
        try:
            initial = _read_catalog(provider, "biosphere", retained_biosphere_profile).references
            carry_references = {
                identity: ref for identity, ref in carry_references.items() if initial.get(identity) == ref
            }
        except (CatalogNotFoundError, CatalogIntegrityError):
            carry_references = {}
    # Only live exchange objects are indexed. Nothing is written to the inventory
    # unless an already verified database key must actually be retained.
    next_proofs = {} if biosphere_proofs is not None and "biosphere" in changed else None
    carried_by_source = Counter()
    carried_catalogs = {source.biosphere: source_references.get("biosphere", {})}
    foreground = {_identity(dataset, "technosphere") for dataset in data}
    foreground.update((*key[:-1], normalize_unit(key[-1])) for key in foreground_targets)
    stats = {axis: Counter(examined=0, mapped=0, omitted=0) for axis in changed}
    retained_external = [{"exchanges": []} for _ in data]
    for di, dataset in enumerate(data):
        if "exchanges" not in dataset:
            continue
        retained = []
        for ei, exchange in enumerate(dataset["exchanges"]):
            axis = KINDS.get(exchange.get("type"))
            if axis not in catalogs:
                retained.append(exchange)
                continue
            old = _identity(exchange, axis)
            if axis == "technosphere" and old in foreground:
                retained.append(exchange)
                continue
            path = f"datasets[{di}].exchanges[{ei}]"
            stats[axis]["examined"] += 1
            override = overrides.get((axis, old))
            direct_proof = previous_proof = None
            if axis == "biosphere":
                direct_proof = _source_flow_proof(old, retained_biosphere_profile, carry_references, carry_database)
                if biosphere_proofs is not None:
                    previous = biosphere_proofs.get(id(exchange))
                    current_reference = source_references[axis].get(old)
                    if previous and previous.identity == old and current_reference in (None, previous.reference):
                        previous_proof = previous
            # An explicitly retained flow stays bound to its source database.
            # It is not eligible for a later release's fallback candidate.
            if axis == "biosphere" and SOURCE_BIOSPHERE in exchange:
                if binding := _verified_carried_flow(exchange, old, provider, carried_catalogs):
                    carried_by_source[binding] += 1
                    stats[axis]["carried_source"] += 1
                    retained.append(exchange)
                    continue
                issues.append(
                    Issue(
                        Severity.ERROR,
                        "migration.forced_invalid_carried_source",
                        "Cannot verify the existing source biosphere binding.",
                        STAGE,
                        path,
                    )
                )
                continue
            if override is not None:
                factor = override.amount_factor or 1.0
                try:
                    if factor != 1.0:
                        if not isfinite(float(exchange["amount"]) * factor):
                            raise ValueError("The scaled exchange amount is not a finite number.")
                        scale_exchange(exchange, factor)
                except (KeyError, TypeError, ValueError, OverflowError) as error:
                    stats[axis]["invalid_override"] += 1
                    issues.append(
                        Issue(Severity.ERROR, "migration.downgrade_override_invalid_amount", str(error), STAGE, path)
                    )
                    continue
                if axis == "biosphere" and old[0] != override.target[0]:
                    for field in ("CAS number", "chemical formula"):
                        exchange.pop(field, None)
                choice = DowngradeCandidate(override.target, "reviewed_override")
            else:
                choice = _choose(index, old, axis, maps[axis], source_references[axis].get(old))
            proof = direct_proof or previous_proof
            if choice is None:
                if proof is not None:
                    kept = _retain_source_flow(exchange, proof)
                    if direct_proof is None:
                        kept["retention_basis"] = "last_verified_adjacent_identity"
                        kept["last_native_version"] = source.biosphere.version
                        stats[axis]["carried_last_verified_identity"] += 1
                    carried_by_source[(kept["source_version"], kept["database"])] += 1
                    stats[axis]["carried_source"] += 1
                    retained.append(exchange)
                    changes.append(
                        Change(
                            "migration.forced_source_biosphere_retained",
                            "Kept a verified source elementary flow as a separate Brightway database link.",
                            STAGE,
                            path,
                            before=old,
                            after=old,
                            details=kept,
                        )
                    )
                    continue
                stats[axis]["omitted"] += 1
                losses.append(
                    Loss(
                        "migration.forced_unmatched_omission",
                        "No defensible target was found. The exchange was omitted, not mapped.",
                        STAGE,
                        path,
                        recoverable=True,
                        details={
                            "axis": axis,
                            "source_exchange": json.loads(json.dumps(exchange, default=str), parse_constant=str),
                        },
                    )
                )
                continue
            stats[axis]["mapped"] += 1
            stats[axis][choice.basis] += 1
            if (
                axis == "biosphere"
                and next_proofs is not None
                and proof is not None
                and choice.basis == "exact_identity"
            ):
                if catalogs[axis].references.get(old) in (None, proof.reference):
                    next_proofs[id(exchange)] = proof
            _update_link(exchange, axis, choice.identity, catalogs[axis])
            retained.append(exchange)
            retained_external[di]["exchanges"].append(exchange)
            if override is not None:
                losses.append(
                    Loss(
                        "migration.forced_reviewed_override",
                        "Applied a caller-reviewed replacement. Impacts may differ.",
                        STAGE,
                        path,
                        recoverable=True,
                        details={
                            "axis": axis,
                            "source": old,
                            "target": choice.identity,
                            "rationale": override.rationale,
                            "amount_factor": factor,
                        },
                    )
                )
            elif choice.basis == "documented_gas_unit_label":
                changes.append(
                    Change(
                        "migration.forced_documented_gas_unit_label",
                        "Restored the older gas volume label without scaling, as documented in ecoinvent 3.9 Table 4.",
                        STAGE,
                        path,
                        before=old,
                        after=choice.identity,
                    )
                )
            elif choice.basis == "reviewed_correspondence":
                changes.append(
                    Change(
                        "migration.forced_reviewed_correspondence",
                        "Applied a packaged reviewed downgrade correspondence.",
                        STAGE,
                        path,
                        before=old,
                        after=choice.identity,
                    )
                )
            elif choice.basis == "reviewed_lossy_proxy":
                rule = _reviewed_supplier_proxies(source.technosphere, target.technosphere)[old]
                losses.append(
                    Loss(
                        "migration.reverse_proxy",
                        rule["rationale"],
                        STAGE,
                        path,
                        recoverable=True,
                        details={"source": old, "target": choice.identity, "evidence": rule["evidence"]},
                    )
                )
            elif choice.basis != "exact_identity":
                losses.append(
                    Loss(
                        "migration.forced_link_approximation",
                        "An explicit forced fallback was used. Impacts may differ.",
                        STAGE,
                        path,
                        recoverable=True,
                        details={"axis": axis, "basis": choice.basis, "source": old, "target": choice.identity},
                    )
                )
        dataset["exchanges"] = retained
    if next_proofs is not None:
        biosphere_proofs.clear()
        biosphere_proofs.update(next_proofs)
    for axis in changed:
        issues.extend(
            replace(issue, stage=STAGE)
            for issue in validate_migration_step_links(retained_external, getattr(target, axis), provider)
        )
        if stats[axis]["omitted"]:
            issues.append(
                Issue(
                    Severity.ERROR if policy.require_complete_downgrade else Severity.WARNING,
                    "migration.forced_unmatched_omissions",
                    (
                        f"{stats[axis]['omitted']} {axis} exchange(s) would be omitted. Conversion was not committed."
                        if policy.require_complete_downgrade
                        else f"{stats[axis]['omitted']} {axis} exchange(s) were omitted and listed in the loss report."
                    ),
                    STAGE,
                    path=axis,
                )
            )
    if "biosphere" in stats and stats["biosphere"]["carried_source"]:
        databases = {database for _, database in carried_by_source}
        issues.append(
            Issue(
                Severity.WARNING,
                "migration.forced_source_biosphere_dependency",
                "Carried source flows are not mapped to the target catalog. The named Brightway databases and suitable "
                "LCIA factors must be provided separately.",
                STAGE,
                details={
                    **({"database": next(iter(databases))} if len(databases) == 1 else {}),
                    "exchanges": stats["biosphere"]["carried_source"],
                    "dependencies": [
                        {"version": version, "database": database, "exchanges": count}
                        for (version, database), count in sorted(carried_by_source.items())
                    ],
                },
            )
        )
    return StageReport(
        STAGE,
        label="forced ecoinvent downgrade",
        issues=tuple(issues),
        changes=tuple(changes),
        losses=tuple(losses),
        metrics={"step": hop, "coverage": stats},
    )
