"""Replay the approved whole-utility proxies with exact source-profile boundaries."""

import hashlib
import json
from collections import Counter
from copy import deepcopy
from pathlib import Path

from brightpath.migrations.schema import intern_review

if __package__:
    from scripts.review_uvek_312_profiles import apply_312_direct_review, compile_312_direct_rule
    from scripts.review_uvek_market_compositions import composition_decision, validate_composition_bindings
    from scripts.review_uvek_venting import compiled_venting_rule
else:
    from review_uvek_312_profiles import apply_312_direct_review, compile_312_direct_rule
    from review_uvek_market_compositions import composition_decision, validate_composition_bindings
    from review_uvek_venting import compiled_venting_rule

ROOT = Path(__file__).resolve().parents[1]
REVIEW_PATH = "brightpath/data/export/uvek_pilot_nitrate_water_review.json"
REVIEW_SHA256 = "a9db19e74455732385fcddaceae44a514807126ad5cf549e95253242fd5c8e8b"
COUNTRY_WATER_312 = {"bp-b1c848d10c671d4e": "BR", "bp-7d638cba68e295b2": "IN"}
COUNTRY_WATER_EVIDENCE = [
    "Exact read-only Brightway inventories for ecoinvent 3.12 cut-off and UVEK 2025",
    "https://support.ecoinvent.org/water-supply (tap water production and distribution boundaries)",
    "https://iea-pvps.org/wp-content/uploads/2020/01/Water_Footprint_of_European_Rooftop_Photovoltaic_Electricity"
    "_based_in_Re-giornalised_Life_Cycle_Inventories_by_Task_12.pdf#page=31 "
    "(section A.2 and Table A.1, regionalized tap water at the user)",
]


def apply_country_tap_water_312_review(resource):
    """Replay the medium-confidence country approvals after the historical pilot."""
    apply_312_direct_review(resource, COUNTRY_WATER_312, COUNTRY_WATER_EVIDENCE)


def apply_pilot_nitrate_water_review(resource, root=ROOT):
    """Apply only the explicitly approved complete utility substitutions."""
    raw = (root / REVIEW_PATH).read_bytes()
    if hashlib.sha256(raw).hexdigest() != REVIEW_SHA256:
        raise ValueError("Pilot water utility evidence changed; repeat its scientific review.")
    review = json.loads(raw)
    for row in review["authorization_evidence"]:
        if hashlib.sha256((root / "brightpath/data" / row["path"]).read_bytes()).hexdigest() != row["sha256"]:
            raise ValueError("Pilot water utility authority changed; repeat its scientific review.")
    validate_composition_bindings(
        resource,
        approval={"rules": review["records"], "recipe_dependencies": review["recipe_dependencies"]},
        label="Pilot water utility",
    )
    for key, recipe in review["auxiliary_recipes"].items():
        if key in resource["recipes"] and resource["recipes"][key] != recipe:
            raise ValueError("Pilot water utility source helper changed; repeat its review.")
    pending = []
    for row in review["records"]:
        rule = next((r for r in resource["replace"] if r["id"] == row["rule_id"]), None)
        decision = composition_decision(
            row["previous_rule"],
            [(p["label"], p["source_sign"]) for p in row["profiles"]],
            [(p["label"], p["inventory_sha256"]) for p in row["profiles"]],
            row["previous_rule_sha256"],
            row["previous_review"],
            approval_row=row,
            rationale=row["limitations"],
            review_path=REVIEW_PATH,
            namespace="pilot-nitrate-water",
            mapping_method="reviewed_pilot_nitrate_water",
        )
        compiled = compiled_venting_rule(decision)
        if "preserved_profile" in row:
            # Keep the existing default Swiss supplier and authoring method.
            # Only 3.9 receives the new RER helper; 3.12 retains its prior target.
            compiled = deepcopy(row["previous_rule"])
            compiled["review_ref"] = intern_review({}, decision["recipe_review"])
            compiled["reference_flow_sign_review"] = deepcopy(decision["review"])
            compiled["reference_flow_sign_review"]["profiles"].append(deepcopy(row["preserved_profile"]))

        if "preserved_profile" in row:
            # Keep the existing default Swiss supplier and authoring method.
            # Only 3.9 receives the new RER helper; 3.12 retains its prior target.
            compiled = deepcopy(row["previous_rule"])
            compiled["review_ref"] = intern_review({}, decision["recipe_review"])
            compiled["reference_flow_sign_review"] = deepcopy(decision["review"])
            compiled["reference_flow_sign_review"]["profiles"].append(deepcopy(row["preserved_profile"]))

        if rule not in (row["previous_rule"], compiled):
            if row["rule_id"] not in COUNTRY_WATER_312 or rule != compile_312_direct_rule(
                resource, compiled, COUNTRY_WATER_EVIDENCE
            ):
                raise ValueError(f"Pilot water utility parent {row['rule_id']} changed; repeat its review.")
            compiled = deepcopy(rule)
        for key, recipe in decision["recipes"].items():
            if key in resource["recipes"] and resource["recipes"][key] != recipe:
                raise ValueError("Pilot water utility composed helper changed; repeat its review.")
        pending.append((rule, compiled, decision))
    resource["recipes"].update(deepcopy(review["auxiliary_recipes"]))
    for rule, compiled, decision in pending:
        rule.clear()
        rule.update(compiled)
        resource["recipes"].update(deepcopy(decision["recipes"]))
        intern_review(resource, decision["recipe_review"])
    resource["coverage"]["mapping_methods"] = dict(
        sorted(Counter(r["mapping_method"] for r in resource["replace"]).items())
    )
    resource["coverage"]["mean_confidence"] = round(
        sum(r["confidence"] for r in resource["replace"]) / len(resource["replace"]), 6
    )
    dispositions = Counter(
        "recipe" if "recipe_ref" in r["target"] else r.get("classification", "unclassified")
        for r in resource["replace"]
    )
    dispositions["omitted"] = len(resource["delete"])
    if resource["coverage"].get("unresolved_identities"):
        dispositions["unresolved"] = resource["coverage"]["unresolved_identities"]
    resource["coverage"]["dispositions"] = dict(dispositions)
