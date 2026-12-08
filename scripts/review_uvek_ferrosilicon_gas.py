"""Replay exact inspected delivered low-pressure gas proxies."""

import hashlib
import json
from collections import Counter
from copy import deepcopy
from pathlib import Path

from brightpath.migrations.schema import intern_review

if __package__:
    from scripts.review_uvek_312_profiles import apply_312_direct_review, compile_312_direct_rule
else:
    from review_uvek_312_profiles import apply_312_direct_review, compile_312_direct_rule

ROOT = Path(__file__).resolve().parents[1]
REVIEW_PATH = "brightpath/data/export/uvek_ferrosilicon_gas_review.json"
REVIEW_SHA256 = "f2918c3bd4da3ab9a6011103f9da081464e6a63affe897853399d5c8b5482f7c"

COUNTRY_GAS_312 = {
    "bp-04ddcdd25ff854d6",
    "bp-11ef3fad06f7bde0",
    "bp-1248701ad1f2f6d1",
    "bp-1a00345f7022dec7",
    "bp-24abf52da8e881d2",
    "bp-2ac6af629b3f8339",
    "bp-2e7bdc0598307a42",
    "bp-331faf225e3f29c8",
    "bp-357e0fb21516c7dd",
    "bp-4215db0bcb3a8d32",
    "bp-50177d788f6227e9",
    "bp-52beda005fa4c06a",
    "bp-571686d88e3eeedb",
    "bp-587245b0c0ce743d",
    "bp-71cc566904b1b342",
    "bp-793ec401d048b592",
    "bp-7ea71c282ec7ddb2",
    "bp-8392832991a8bc43",
    "bp-83cdd455fcf026b6",
    "bp-cdefe5242c7c0ca6",
    "bp-d47d41f001be78fb",
    "bp-dc1c67b4284cf022",
    "bp-e280cf6fd7ed9124",
    "bp-e33fb26e8652f60d",
    "bp-f2ef0ea026208f2e",
    "bp-f6e0a3f70b122bc1",
    "bp-fc9d8ebe89ee9198",
    "bp-fcc8499d54091163",
}
COUNTRY_GAS_EVIDENCE = [
    "Exact read-only Brightway inventories for ecoinvent 3.12 cut-off and UVEK 2025, including the source reference net heating value",
    "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Fundamentals/"
    "dataqualityguideline_ecoinvent_3_20130506.pdf#page=73 (natural gas reference volume convention)",
    "https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf "
    "(sections 5.4 and 6.4, high- and low-pressure delivery)",
]
GAS_ENERGY_BASIS = {"conversion_factor": 36, "units": ("cubic meter", "megajoule")}


def compile_country_gas_312_rule(resource, rule):
    """Build a country and pressure-specific approval on its recorded energy basis."""
    return compile_312_direct_rule(resource, rule, COUNTRY_GAS_EVIDENCE, **GAS_ENERGY_BASIS)


def apply_country_gas_312_review(resource):
    """Replay the verified ecoinvent 3.12 delivered-gas approvals."""
    apply_312_direct_review(resource, COUNTRY_GAS_312, COUNTRY_GAS_EVIDENCE, **GAS_ENERGY_BASIS)


def apply_ferrosilicon_gas_review(resource, root=ROOT):
    """Validate all frozen parents and reviews before mutating any rule."""
    raw = (root / REVIEW_PATH).read_bytes()
    if hashlib.sha256(raw).hexdigest() != REVIEW_SHA256:
        raise ValueError("Delivered-gas supply evidence changed; repeat review.")
    review = json.loads(raw)
    if len(review["records"]) != 13:
        raise ValueError("Delivered-gas supply scope changed.")
    pending = []
    staged = {"reviews": deepcopy(resource.get("reviews", {}))}
    for row in review["records"]:
        parent = next(r for r in resource["replace"] if r["id"] == row["rule_id"])
        compiled = row["compiled_rule"]
        if parent not in (row["original_rule"], compiled):
            if row["rule_id"] not in COUNTRY_GAS_312 or parent != compile_country_gas_312_rule(resource, compiled):
                raise ValueError("Delivered-gas supply parent changed; repeat review.")
            compiled = deepcopy(parent)
        pending.append((parent, compiled))
    for card in review["reviews"]:
        intern_review(staged, card)
    if any(rule["review_ref"] not in staged["reviews"] for _, rule in pending):
        raise ValueError("Delivered-gas supply review reference missing.")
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
