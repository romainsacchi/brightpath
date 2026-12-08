"""Apply explicit forced ecoinvent downgrades without weakening normal migrations."""

import json
from collections import Counter
from dataclasses import replace

from brightpath.background.catalogs import CatalogIntegrityError, CatalogNotFoundError
from brightpath.background.downgrade_candidates import DowngradeCandidate, DowngradeCandidates
from brightpath.background.validation import _biosphere_identity, _technosphere_identity, validate_migration_step_links
from brightpath.core.reports import Change, Issue, Loss, Severity, StageKind, StageReport
from brightpath.exceptions import MigrationUnavailableError
from brightpath.migrations.engine import resolve_migration_route
from brightpath.migrations.resources import load_biosphere_resources, load_technosphere_resources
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


def _correspondence_maps(source, target, axis):
    origin, destination = (
        source.resolve_migration_series().migration_series,
        target.resolve_migration_series().migration_series,
    )
    resources = (
        load_technosphere_resources(source.system_model) if axis == "technosphere" else load_biosphere_resources()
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
        elif direction == "backward" and axis == "technosphere":
            maps.append((_inferred_supplier_map(resource), "unique_inferred_supplier"))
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
        if next_candidate != candidate and method == "unique_inferred_supplier":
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
    if axis == "technosphere":
        name, product, location, unit = identity
        exchange.update(name=name, product=product, location=location, unit=unit)
        exchange["reference product"] = product
    else:
        name, categories, unit = identity
        exchange.update(name=name, categories=categories, unit=unit)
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


def apply_forced_downgrade(data, source, target, provider, foreground_targets=()):
    """Account for each changed external link and validate every retained target."""
    changed = [axis for axis in ("technosphere", "biosphere") if getattr(source, axis) != getattr(target, axis)]
    catalogs, issues, changes, losses = {}, [], [], []
    for axis in changed:
        profile = getattr(target, axis)
        try:
            catalogs[axis] = _read_catalog(provider, axis, profile)
        except (CatalogNotFoundError, CatalogIntegrityError) as error:
            issues.append(
                Issue(Severity.ERROR, "migration.forced_target_catalog_unavailable", str(error), STAGE, path=axis)
            )
    if issues:
        return StageReport(STAGE, label="forced ecoinvent downgrade", issues=tuple(issues))
    index = DowngradeCandidates(**catalogs)
    maps = {axis: _correspondence_maps(getattr(source, axis), getattr(target, axis), axis) for axis in changed}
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
            choice = _choose(index, old, axis, maps[axis], source_references[axis].get(old))
            stats[axis]["examined"] += 1
            if choice is None:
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
            stats[axis][choice.basis] += 1
            _update_link(exchange, axis, choice.identity, catalogs[axis])
            retained.append(exchange)
            retained_external[di]["exchanges"].append(exchange)
            if choice.basis == "reviewed_correspondence":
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
    for axis in changed:
        issues.extend(
            replace(issue, stage=STAGE)
            for issue in validate_migration_step_links(retained_external, getattr(target, axis), provider)
        )
        if stats[axis]["omitted"]:
            issues.append(
                Issue(
                    Severity.WARNING,
                    "migration.forced_unmatched_omissions",
                    f"{stats[axis]['omitted']} {axis} exchange(s) were omitted and listed in the loss report.",
                    STAGE,
                    path=axis,
                )
            )
        stats[axis]["mapped"] = stats[axis]["examined"] - stats[axis]["omitted"]
    return StageReport(
        STAGE,
        label="forced ecoinvent downgrade",
        issues=tuple(issues),
        changes=tuple(changes),
        losses=tuple(losses),
        metrics={"coverage": stats},
    )
