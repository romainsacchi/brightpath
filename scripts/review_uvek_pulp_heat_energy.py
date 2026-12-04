"""Replay exact exact3.9pulp heat energy supplies."""

import hashlib
import json
from collections import Counter
from copy import deepcopy
from pathlib import Path

from brightpath.migrations.schema import intern_review

if __package__:
    from scripts.review_uvek_312_profiles import apply_312_direct_review, compile_312_direct_rule
    from scripts.review_uvek_ferrosilicon_gas import COUNTRY_GAS_312, compile_country_gas_312_rule
else:
    from review_uvek_312_profiles import apply_312_direct_review, compile_312_direct_rule
    from review_uvek_ferrosilicon_gas import COUNTRY_GAS_312, compile_country_gas_312_rule

ROOT = Path(__file__).resolve().parents[1]
REVIEW_PATH = "brightpath/data/export/uvek_pulp_heat_energy_review.json"
REVIEW_SHA256 = "065cccb9f42aa08586f915b9ebfbfbbba4b06e10c795de3a846690a449955e1e"
HIGH_VOLTAGE_312 = {"bp-5d81d9c06acf9a3c", "bp-44c7195a29158540"}
HIGH_VOLTAGE_EVIDENCE = [
    "Exact read-only Brightway inventories for ecoinvent 3.12 cut-off and UVEK 2025",
    "https://www.bafu.admin.ch/dam/de/sd-web/sk1lTsVsPFP8/report_update_lci_electricity_mixes.pdf "
    "(UVEK electricity generation and supply mixes)",
]


def apply_high_voltage_312_review(resource):
    """Replay the reviewed Australian and North American grid supplies."""
    apply_312_direct_review(resource, HIGH_VOLTAGE_312, HIGH_VOLTAGE_EVIDENCE)


def apply_pulp_heat_energy_review(resource, root=ROOT):
    """Validate all frozen parents and reviews before mutating any rule."""
    raw = (root / REVIEW_PATH).read_bytes()
    if hashlib.sha256(raw).hexdigest() != REVIEW_SHA256:
        raise ValueError("Pulp heat energy evidence changed; repeat review.")
    review = json.loads(raw)
    if len(review["records"]) != 51:
        raise ValueError("Pulp heat energy scope changed.")
    pending = []
    staged = {"reviews": deepcopy(resource.get("reviews", {}))}
    for row in review["records"]:
        parent = next(r for r in resource["replace"] if r["id"] == row["rule_id"])
        compiled = row["compiled_rule"]
        if parent not in (row["original_rule"], compiled):
            if row["rule_id"] in HIGH_VOLTAGE_312:
                compiled = compile_312_direct_rule(resource, compiled, HIGH_VOLTAGE_EVIDENCE)
            elif row["rule_id"] in COUNTRY_GAS_312:
                compiled = compile_country_gas_312_rule(resource, compiled)
            if parent != compiled:
                raise ValueError("Pulp heat energy parent changed; repeat review.")
        pending.append((parent, compiled))
    for key, expected in review["recipe_dependencies"].items():
        if resource.get("recipes", {}).get(key) != expected:
            raise ValueError("Residue dependency changed; repeat review.")
    for key, expected in review["recipes"].items():
        if key in resource.get("recipes", {}) and resource["recipes"][key] != expected:
            raise ValueError("Residue recipe changed; repeat review.")
    for card in review["reviews"]:
        intern_review(staged, card)
    if any(rule.get("review_ref") and rule["review_ref"] not in staged["reviews"] for _, rule in pending):
        raise ValueError("Pulp heat energy review reference missing.")
    resource.setdefault("recipes", {}).update(deepcopy(review["recipes"]))
    resource["reviews"] = staged["reviews"]
    for parent, compiled in pending:
        parent.clear()
        parent.update(deepcopy(compiled))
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
    dispositions["omitted"] = sum(r.get("approved_omission", False) for r in resource["delete"])
    if resource["coverage"].get("unresolved_identities"):
        dispositions["unresolved"] = resource["coverage"]["unresolved_identities"]
    resource["coverage"]["dispositions"] = dict(dispositions)
