"""Reconcile the exact 3.12 catalog with the UVEK 2025 review and verify local witnesses."""

from __future__ import annotations

import argparse
import hashlib
import json
import pickle
import sqlite3
from collections import Counter, defaultdict
from contextlib import ExitStack, closing
from functools import cache
from math import isclose, isfinite
from pathlib import Path

from brightpath import DATA_DIR
from brightpath.background.catalogs import PackageCatalogProvider
from brightpath.background.migration import UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
from brightpath.background.uvek_quality import (
    OUTSIDE_FOREGROUND_SCOPE,
    REVIEW_FILE,
    _identity,
    _valid_mass_basis,
    load_uvek_quality_review,
    native_alternative_factor,
    reviewed_candidates,
    reviewed_native_alternatives,
    reviewed_recipe_alternatives,
    supplier_review,
)
from brightpath.migrations.engine import _canonical_unit
from brightpath.migrations.resources import load_uvek_technosphere_resource
from brightpath.units import normalize_unit
from scripts.audit_clic_uvek_2025 import reviewed_helper_provenance, unreviewed_recipe_roots


def inventory_witness(connection, database, identity):
    """Return a digest and reference-coordinate checks without exporting inventory contents."""
    name, product, location, unit = identity
    entries = connection.execute(
        "SELECT code, data FROM activitydataset WHERE database=? AND name=? AND product=? AND location=?",
        (database, name, product, location),
    )
    matches = [(code, blob) for code, blob in entries if normalize_unit(pickle.loads(blob).get("unit")) == unit]
    if len(matches) != 1:
        raise ValueError(f"Expected one inventory for {identity!r} in {database}, found {len(matches)}.")
    return _inventory_witness(connection, database, *matches[0])


def _inventory_witness(connection, database, code, metadata):
    blobs = [
        blob
        for (blob,) in connection.execute(
            "SELECT data FROM exchangedataset WHERE output_database=? AND output_code=?", (database, code)
        )
    ]
    counts = Counter()
    production = []
    for blob in blobs:
        record = pickle.loads(blob)
        counts[record["type"]] += 1
        if record["type"] == "production":
            production.append([float(record["amount"]), tuple(record["input"]) == tuple(record["output"])])
    return {
        "inventory_sha256": hashlib.sha256(b"".join(sorted(blobs))).hexdigest(),
        "metadata_sha256": hashlib.sha256(metadata).hexdigest(),
        "exchange_counts": dict(counts),
        "reference_outputs": sorted(production),
    }


def candidate_kind(candidates):
    """Classify a crosswalk candidate without assuming that it was quality-approved."""
    if len(candidates) != 1:
        return "unresolved"
    operation, rule = candidates[0]
    if rule.get("reference_flow_sign_review", {}).get("status") == "unresolved":
        return "unresolved"
    if operation == "delete":
        return "omission"
    if operation == "disaggregate":
        return "disaggregation"
    return "helper" if "recipe_ref" in rule["target"] else "direct"


def _valid_net_energy_basis(basis):
    return (
        isinstance(basis, dict)
        and basis.keys() == {"source_mj_per_cubic_meter", "target_mj_per_cubic_meter"}
        and all(type(value) in (int, float) and isfinite(value) and value > 0 for value in basis.values())
    )


def _approval_cases(approval, source, *, include_aliases=False):
    """Reconstruct each signed purchase, including separately recorded uses of the same supplier."""
    by_code = {code: group for group in approval.get("reviewed_purchases", ()) for code in group["codes"]}
    aliases = defaultdict(list)
    if include_aliases:
        for code, original in approval.get("runtime_foreground_codes", {}).items():
            aliases[original].append(code)
    for owner in approval["foregrounds"]:
        foreground = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
        foreground["code"] = owner["code"]
        group = by_code.get(owner["code"], {})
        matches = group.get("exchanges", ())
        if "exchange_match" in approval:
            matches = [approval["exchange_match"]]
        if not matches:
            yield foreground, None
            for code in aliases[owner["code"]]:
                yield {**foreground, "code": code}, None
            continue
        demands = [
            {**source, "type": "technosphere", **{k: v for k, v in match.items() if k != "source_split"}}
            for match in matches
        ]
        if approval.get("recorded_waste_demand"):
            for demand in demands:
                demand["categories"] = "Waste to treatment"
        companions = [
            {key: value for key, value in row.items() if key not in ("credit_rule_id", "source_split")}
            for row in approval.get("required_inputs", ())
        ]
        production = group.get("production_amount", approval.get("production_amount"))
        if "paired_input" in group:
            companions.append(dict(group["paired_input"]))
        for leg in group.get("separate_freight", ()):
            fields = dict(zip(("name", "reference product", "location", "unit"), leg["identity"], strict=True))
            companions.append({**fields, "type": "technosphere", "amount": leg["amount"]})
        if production is not None:
            output = {**foreground, "type": "production", "amount": production}
            if "published_product" in group:
                output["reference product"] = group["published_product"]
            if "published_loc" in group:
                output.update({"loc": group["published_loc"], "uncertainty type": 1})
            companions.append(output)
        foreground["exchanges"] = [*demands, *companions]
        for exchange in demands:
            yield foreground, exchange
            for code in aliases[owner["code"]]:
                yield {**foreground, "code": code}, exchange


def audit_quality(baseline_crosswalk=None):
    """Record every exact source identity and compare against a crosswalk before quality gating."""
    provider = PackageCatalogProvider()
    catalog = provider.load_technosphere(UVEK_IMPORT_SOURCE).identities
    target_catalog = provider.load_technosphere(UVEK_IMPORT_TARGET).identities
    resource = load_uvek_technosphere_resource()
    review = load_uvek_quality_review()
    decisions = review["decisions"]
    index = reviewed_candidates(resource, UVEK_IMPORT_SOURCE)
    baseline_index = index
    baseline_sha256 = None
    if baseline_crosswalk is not None:
        raw = baseline_crosswalk.read_bytes()
        baseline = json.loads(raw)
        source_profile = {
            "family": UVEK_IMPORT_SOURCE.family,
            "version": UVEK_IMPORT_SOURCE.version,
            "system_model": UVEK_IMPORT_SOURCE.system_model,
        }
        if (
            baseline.get("axis") != "technosphere"
            or baseline.get("target_profile") != resource["target_profile"]
            or source_profile not in baseline.get("source_profiles", ())
        ):
            raise ValueError("The baseline must cover the exact ecoinvent 3.12 cut-off to UVEK 2025 route.")
        baseline_index = reviewed_candidates(baseline, UVEK_IMPORT_SOURCE)
        baseline_sha256 = hashlib.sha256(raw).hexdigest()

    @cache
    def recipe_suppliers(recipe_id):
        suppliers = set()
        for exchange in resource["recipes"][recipe_id]["inputs"]:
            if "recipe" in exchange:
                suppliers.update(recipe_suppliers(exchange["recipe"]))
            elif exchange["type"] == "technosphere":
                suppliers.add(_identity(exchange))
        return suppliers

    @cache
    def reviewed_recipes():
        provenance = reviewed_helper_provenance(resource)
        unreviewed = unreviewed_recipe_roots(resource, provenance)
        return {recipe_id for recipe_id, origin in provenance.items() if origin == "uvek_or_public"} - unreviewed

    records = []
    unresolved_counts = Counter({"no_candidate": 0, "multiple_candidates": 0, "reference_flow_unresolved": 0})
    for identity in sorted(catalog):
        candidates = index.get(identity, ())
        disposition, rule_id, reason = supplier_review(
            resource, candidates, decisions, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
        )
        if disposition == "unresolved":
            if not candidates:
                unresolved_counts["no_candidate"] += 1
            elif len(candidates) > 1:
                unresolved_counts["multiple_candidates"] += 1
            else:
                unresolved_counts["reference_flow_unresolved"] += 1
        scoped = disposition == OUTSIDE_FOREGROUND_SCOPE
        before = candidate_kind(baseline_index.get(identity, ()))
        candidate = candidate_kind(candidates)
        target = None
        if len(candidates) == 1:
            operation, rule = candidates[0]
            target = rule.get("target")
            scoped_sign = disposition == "unresolved" and decisions.get(rule_id, {}).get("alternatives_only")
            if (disposition == "keep" or scoped or scoped_sign) and operation == "replace":
                decision = decisions[rule_id]
                source_amount = _reference_amount(decision["witnesses"]["source"], rule_id)
                for owner in decision.get("excluded_foregrounds", ()):
                    foreground = dict(
                        zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True)
                    )
                    foreground["code"] = owner["code"]
                    result, _, _ = supplier_review(
                        resource, candidates, decisions, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET, foreground=foreground
                    )
                    if result != OUTSIDE_FOREGROUND_SCOPE:
                        raise ValueError(f"Rule {rule_id} accepted an excluded foreground.")
                witnessed = {
                    tuple(witness["identity"])
                    for witness in decision.get("dependency_witnesses", ())
                    if witness["role"] == "target"
                }
                # An alternatives-only decision never executes the stored base candidate.
                # Its scoped alternatives still require their own reference and dependency evidence.
                if not decision.get("alternatives_only"):
                    if "recipe_ref" in target:
                        recipe_id = target["recipe_ref"]
                        target_unit = _canonical_unit(resource["recipes"][recipe_id]["unit"])
                        target_amount = 1.0
                        if missing := recipe_suppliers(recipe_id) - witnessed:
                            raise ValueError(
                                f"Helper rule {rule_id} lacks target inventory evidence for {sorted(missing)}."
                            )
                    else:
                        target_unit = _identity(target)[3]
                        target_amount = _reference_amount(decision["witnesses"]["target"], rule_id)
                    expected_factor = source_amount / target_amount
                    if "mass_basis" in decision:
                        basis = decision["mass_basis"]
                        if (
                            "recipe_ref" in target
                            or identity[3] != "kilogram"
                            or target_unit != "kilogram"
                            or not _valid_mass_basis(basis)
                        ):
                            raise ValueError(f"Invalid mass-basis evidence for {rule_id}.")
                        expected_factor *= basis["source_mass_fraction"] / basis["target_mass_fraction"]
                    if "net_energy_basis" in decision:
                        basis = decision["net_energy_basis"]
                        if (
                            "recipe_ref" in target
                            or "mass_basis" in decision
                            or identity[3] != "cubic meter"
                            or target_unit != "cubic meter"
                            or not _valid_net_energy_basis(basis)
                        ):
                            raise ValueError(f"Invalid net-energy basis evidence for {rule_id}.")
                        expected_factor *= basis["source_mj_per_cubic_meter"] / basis["target_mj_per_cubic_meter"]
                    factor = rule.get("conversion_factor", 1.0)
                    if factor * expected_factor <= 0 or (
                        identity[3] == target_unit and not isclose(factor, expected_factor, rel_tol=1e-12)
                    ):
                        raise ValueError(f"The conversion factor for {rule_id} disagrees with its reference flows.")
                for alternative in reviewed_native_alternatives(decision):
                    target_witness = alternative["target_witness"]
                    if (
                        native_alternative_factor(
                            alternative, rule, source_amount, dependencies=decision.get("dependency_witnesses", ())
                        )
                        is None
                        or _reference_amount(target_witness, rule_id) != 1
                        or tuple(target_witness["identity"]) not in target_catalog
                    ):
                        raise ValueError(f"The native alternative for {rule_id} lacks matching reference evidence.")
                checks = list(reviewed_native_alternatives(decision))
                if "foregrounds" in decision:
                    checks.append(decision)
                for alternative in (*checks, *reviewed_recipe_alternatives(decision)):
                    for foreground, exchange in _approval_cases(alternative, rule["source"], include_aliases=True):
                        outcome, _, why = supplier_review(
                            resource,
                            candidates,
                            decisions,
                            UVEK_IMPORT_SOURCE,
                            UVEK_IMPORT_TARGET,
                            foreground=foreground,
                            exchange=exchange,
                        )
                        if outcome != "keep" or why != alternative["reason"]:
                            kind = "recipe" if "recipe_id" in alternative else "native"
                            raise ValueError(f"The {kind} alternative for {rule_id} has stale approval evidence.")
                    if "recipe_id" not in alternative:
                        continue
                    recipe_id = alternative["recipe_id"]
                    suppliers = recipe_suppliers(recipe_id)
                    if unknown := suppliers - target_catalog:
                        raise ValueError(
                            f"Recipe alternative for {rule_id} uses unknown UVEK suppliers {sorted(unknown)}."
                        )
                    # Independently reviewed recipes can use exact catalog
                    # links without a local inventory fingerprint for each input.
                    if (missing := suppliers - witnessed) and recipe_id not in reviewed_recipes():
                        raise ValueError(f"Recipe alternative for {rule_id} lacks evidence for {sorted(missing)}.")
        after = "scoped" if scoped else candidate if disposition in ("keep", "omit") else disposition
        foregrounds = decisions[rule_id].get("foregrounds") if scoped else None
        records.append(
            {
                "source": identity,
                "candidate": target,
                "rule_id": rule_id,
                "before": before,
                "current_candidate_type": candidate,
                "after": after,
                "confidence": decisions[rule_id].get("confidence") if scoped or disposition == "keep" else None,
                "reason": decisions[rule_id]["reason"] if scoped else reason,
                "family": decisions.get(rule_id, {}).get("family"),
                **({"foregrounds": foregrounds} if foregrounds else {}),
                **{
                    key: decisions[rule_id][key]
                    for key in (
                        "native_alternative",
                        "recipe_alternative",
                        "supplier_evidence",
                        "excluded_foregrounds",
                        "preserve_base_for_other_foregrounds",
                        "alternatives_only",
                        "reviewed_purchases",
                        "foreground_quantity_basis",
                        "mass_basis",
                        "net_energy_basis",
                    )
                    if key in decisions.get(rule_id, {})
                },
            }
        )
    recorded = {row["rule_id"] for row in records}
    if decisions.keys() - recorded:
        raise ValueError("The UVEK supplier review contains decisions outside the exact source catalog.")
    pending = [row for row in records if row["after"] == "pending"]
    pending_with_evidence = sum(row["rule_id"] in decisions for row in pending)
    return {
        "source_catalog_identities": len(catalog),
        "crosswalk_sha256": hashlib.sha256(Path(resource["_path"]).read_bytes()).hexdigest(),
        "baseline_crosswalk_sha256": baseline_sha256,
        "review_sha256": hashlib.sha256((DATA_DIR / "migrations" / "uvek" / REVIEW_FILE).read_bytes()).hexdigest(),
        "before": dict(Counter(row["before"] for row in records)),
        "after": dict(Counter(row["after"] for row in records)),
        "pending_by_candidate_type": dict(Counter(row["current_candidate_type"] for row in pending)),
        "unresolved_by_candidate_status": dict(unresolved_counts),
        "pending_by_review_status": {
            "reviewed_with_open_question": pending_with_evidence,
            "awaiting_review": len(pending) - pending_with_evidence,
        },
        "retained_by_confidence": dict(
            Counter(decisions[row["rule_id"]]["confidence"] for row in records if row["after"] in ("direct", "helper"))
        ),
        "scoped_by_confidence": dict(
            Counter(decisions[row["rule_id"]]["confidence"] for row in records if row["after"] == "scoped")
        ),
        "alternatives_by_confidence": {
            kind: dict(Counter(approval["confidence"] for d in decisions.values() for approval in alternatives(d)))
            for kind, alternatives in (
                ("native", reviewed_native_alternatives),
                ("recipe", reviewed_recipe_alternatives),
            )
        },
        "records": records,
    }


def _reference_amount(witness, rule_id):
    outputs = witness["reference_outputs"]
    if len(outputs) != 1 or not outputs[0][1] or not outputs[0][0]:
        raise ValueError(f"Expected one nonzero self reference flow in the evidence for {rule_id}.")
    return outputs[0][0]


def _collect_witnesses(review):
    expected = defaultdict(dict)
    fields = {"inventory_sha256", "metadata_sha256", "exchange_counts", "reference_outputs"}
    checked = 0
    for rule_id, decision in review["decisions"].items():
        primary = list(decision["witnesses"].items())
        primary.extend(("target", entry["target_witness"]) for entry in reviewed_native_alternatives(decision))
        dependencies = [
            (witness["role"], {key: value for key, value in witness.items() if key != "role"})
            for witness in decision.get("dependency_witnesses", ())
        ]
        for role, evidence in primary + dependencies:
            identity = tuple(evidence["identity"])
            witness = {key: value for key, value in evidence.items() if key != "identity"}
            if witness.keys() != fields:
                raise ValueError(f"Invalid {role} inventory evidence fields for {rule_id}.")
            previous, other_rule_id = expected[role].setdefault(identity, (witness, rule_id))
            if previous != witness:
                raise ValueError(f"Inconsistent {role} inventory evidence for {rule_id} and {other_rule_id}.")
            checked += 1
    return expected, checked


def verify_witnesses(review, brightway_root):
    """Check recorded evidence against the named local Brightway databases in read-only mode."""
    expected, checked = _collect_witnesses(review)
    with ExitStack() as stack:
        connections = {}
        for role, reference in review["inventory_sources"].items():
            database = brightway_root / reference["project_directory"] / "lci" / "databases.db"
            connection = stack.enter_context(closing(sqlite3.connect(database.as_uri() + "?mode=ro", uri=True)))
            connection.execute("PRAGMA query_only=ON")
            connections[role] = connection, reference["database"]
        for role, required in expected.items():
            connection, database = connections[role]
            coordinates = {identity[:3] for identity in required}
            matches = defaultdict(list)
            activities = connection.execute(
                "SELECT name, product, location, code, data FROM activitydataset WHERE database=?", (database,)
            )
            for name, product, location, code, metadata in activities:
                coordinate = name, product, location
                if coordinate in coordinates:
                    identity = (*coordinate, normalize_unit(pickle.loads(metadata).get("unit")))
                    if identity in required:
                        matches[identity].append((code, metadata))
            for identity, (witness, rule_id) in required.items():
                entries = matches[identity]
                if len(entries) != 1:
                    raise ValueError(f"Expected one {role} inventory for {rule_id}, found {len(entries)}.")
                if _inventory_witness(connection, database, *entries[0]) != witness:
                    raise ValueError(f"Local {role} inventory evidence changed for {rule_id}.")
    return checked


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline-crosswalk", type=Path, help="Compare with a historical pre-review crosswalk.")
    parser.add_argument("--output", type=Path, help="Write the per-identity audit to JSON.")
    parser.add_argument("--brightway-root", type=Path, help="Verify recorded inventories in this Brightway data root.")
    args = parser.parse_args()
    audit = audit_quality(args.baseline_crosswalk)
    print(json.dumps({key: value for key, value in audit.items() if key != "records"}, indent=2, sort_keys=True))
    if args.brightway_root:
        checked = verify_witnesses(load_uvek_quality_review(), args.brightway_root.resolve())
        print(f"Verified {checked} local inventory witnesses.")
    if args.output:
        args.output.write_text(json.dumps(audit, indent=2, sort_keys=True) + "\n")


if __name__ == "__main__":
    main()
