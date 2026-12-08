"""Replay seven exact 3.9 cut-off native-material and delivery reviews."""

import hashlib
import json
from collections import Counter
from copy import deepcopy
from pathlib import Path

from brightpath.migrations.schema import intern_review

ROOT = Path(__file__).resolve().parents[1]
REVIEW_PATH = "brightpath/data/export/uvek_battery_native_materials_39_review.json"
REVIEW_SHA256 = "30c69b49ee3e1978818b684ba23c178cf91a4ae742156baf95383b0a646ef583"


def apply_battery_native_materials_39_review(resource, root=ROOT):
    """Validate all frozen parents and reviews before mutating any rule."""
    raw = (root / REVIEW_PATH).read_bytes()
    if hashlib.sha256(raw).hexdigest() != REVIEW_SHA256:
        raise ValueError("Battery-material evidence changed; repeat review.")
    review = json.loads(raw)
    if len(review["records"]) != 7:
        raise ValueError("Battery-material scope changed.")
    pending = []
    staged = {"reviews": deepcopy(resource.get("reviews", {}))}
    for row in review["records"]:
        parent = next(r for r in resource["replace"] if r["id"] == row["rule_id"])
        compiled = row["compiled_rule"]
        if parent == row["original_rule"]:
            pending.append((parent, compiled))
        else:
            frozen_sign_review = compiled.get("reference_flow_sign_review", {})
            current_sign_review = parent.get("reference_flow_sign_review", {})
            frozen_profiles = [entry["source_profile"] for entry in frozen_sign_review.get("profiles", ())]
            compared = parent
            if frozen_profiles and "profiles" in current_sign_review:
                profiles = [
                    entry for entry in current_sign_review["profiles"] if entry["source_profile"] in frozen_profiles
                ]
                compared = {**parent, "reference_flow_sign_review": {**current_sign_review, "profiles": profiles}}
            if compared != compiled:
                raise ValueError("Battery-material parent changed; repeat review.")
            pending.append((parent, deepcopy(parent)))
    for key, expected in review["recipe_dependencies"].items():
        if resource.get("recipes", {}).get(key) != expected:
            raise ValueError("Battery-material dependency changed; repeat review.")
    for key, expected in review["recipes"].items():
        if key in resource.get("recipes", {}) and resource["recipes"][key] != expected:
            raise ValueError("Battery-material recipe changed; repeat review.")
    for card in review["reviews"]:
        intern_review(staged, card)
    if any(rule.get("review_ref") and rule["review_ref"] not in staged["reviews"] for _, rule in pending):
        raise ValueError("Battery-material review reference missing.")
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
