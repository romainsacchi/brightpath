"""Replay the exact source-3.9 European primary-metal and tanker-barge delivery review."""

import hashlib
import json
from collections import Counter
from copy import deepcopy
from pathlib import Path

from brightpath import TechnosphereProfile
from brightpath.background.rule_approvals import compatibility_rule_fingerprint
from brightpath.migrations.schema import intern_review

if __package__:
    from scripts.archive_uvek_unreferenced_reviews import mean_forward_confidence
else:
    from archive_uvek_unreferenced_reviews import mean_forward_confidence

ROOT = Path(__file__).resolve().parents[1]
REVIEW_PATH = "brightpath/data/export/uvek_aluminium_europe_delivery_39_review.json"
REVIEW_SHA256 = "9af239c0804ccd2cc0ef5fddd6a366c8ba019bdb38368b4b50718ca77c678a81"


def apply_aluminium_europe_delivery_39_review(resource, root=ROOT):
    """Validate all frozen parents and reviews before mutating any rule."""
    raw = (root / REVIEW_PATH).read_bytes()
    if hashlib.sha256(raw).hexdigest() != REVIEW_SHA256:
        raise ValueError("European-aluminium-delivery evidence changed; repeat review.")
    review = json.loads(raw)
    if len(review["records"]) != 2:
        raise ValueError("European-aluminium-delivery scope changed.")
    pending = []
    staged = {"reviews": deepcopy(resource.get("reviews", {}))}
    for row in review["records"]:
        parent = next(r for r in resource["replace"] if r["id"] == row["rule_id"])
        if parent not in (row["original_rule"], row["compiled_rule"]):
            raise ValueError("European-aluminium-delivery parent changed; repeat review.")
        pending.append((parent, row["compiled_rule"]))
    source = TechnosphereProfile(**review["source_profile"])
    target = TechnosphereProfile(**resource["target_profile"])
    for dependency in review["source_rule_dependency_scopes"]:
        rule = next(r for r in resource["replace"] if r["id"] == dependency["rule_id"])
        if compatibility_rule_fingerprint(resource, "replace", rule, source, target) != dependency["fingerprint"]:
            raise ValueError("European-aluminium-delivery source dependency changed; repeat review.")
    for key, expected in review["recipe_dependencies"].items():
        if resource.get("recipes", {}).get(key) != expected:
            raise ValueError("European-aluminium-delivery dependency changed; repeat review.")
    for key, expected in review["recipes"].items():
        if key in resource.get("recipes", {}) and resource["recipes"][key] != expected:
            raise ValueError("European-aluminium-delivery recipe changed; repeat review.")
    for card in review["reviews"]:
        intern_review(staged, card)
    if any(rule.get("review_ref") and rule["review_ref"] not in staged["reviews"] for _, rule in pending):
        raise ValueError("European-aluminium-delivery review reference missing.")
    resource.setdefault("recipes", {}).update(deepcopy(review["recipes"]))
    resource["reviews"] = staged["reviews"]
    for parent, compiled in pending:
        parent.clear()
        parent.update(deepcopy(compiled))
    resource["coverage"]["mapping_methods"] = dict(
        sorted(Counter(r["mapping_method"] for r in resource["replace"]).items())
    )
    resource["coverage"]["mean_confidence"] = mean_forward_confidence(resource["replace"])
    dispositions = Counter(
        "recipe" if "recipe_ref" in r["target"] else r.get("classification", "unclassified")
        for r in resource["replace"]
    )
    dispositions["omitted"] = sum(r.get("approved_omission", False) for r in resource["delete"])
    if resource["coverage"].get("unresolved_identities"):
        dispositions["unresolved"] = resource["coverage"]["unresolved_identities"]
    resource["coverage"]["dispositions"] = dict(dispositions)
