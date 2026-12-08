"""Historical authoring evidence for tests; never used as an executable route."""

import gzip
import json
from copy import deepcopy
from functools import lru_cache
from importlib import import_module
from pathlib import Path
from unittest.mock import patch

import pytest

from scripts.generate_uvek_migration_resources import _build_historical_review_resources


@lru_cache(maxsize=1)
def _historical_forward():
    root = Path(__file__).resolve().parents[1]
    resource, _ = _build_historical_review_resources(
        root / "brightpath/data/export/reference_catalogs",
        root / "brightpath/data/export/ecoinvent_to_uvek_mapping.csv",
        root / "brightpath/data/export/uvek_conversion_factors.yaml",
    )
    return resource


def historical_forward_resource():
    """Return independent archived-review inputs without restoring runtime support."""
    return deepcopy(_historical_forward())


@lru_cache(maxsize=1)
def _authoring_base():
    from scripts.scope_uvek_system_models import cutoff_uvek_resource

    catalogs = Path(__file__).resolve().parents[1] / "brightpath/data/export/reference_catalogs"
    return cutoff_uvek_resource(_historical_forward(), catalogs)


def _historical_cutoff_resource():
    return deepcopy(_authoring_base())


@lru_cache(maxsize=1)
def reference_sign_review_resource():
    """Return the cut-off release of the original reference-sign reviews."""
    from brightpath.migrations.schema import normalize_migration_resource

    return normalize_migration_resource(_historical_cutoff_resource())


@lru_cache(maxsize=1)
def pre_clic_review_resource():
    """Compile the historical pilot reviews before CLIC-specific decisions supersede them."""
    from brightpath.migrations.schema import normalize_migration_resource
    from scripts import (
        review_clic_supplier_endpoints,
        review_uvek_deferred_titanium,
        review_uvek_fuels_312_dependencies,
    )
    from scripts.generate_uvek_migration_resources import apply_pilot_reviews

    # This replay always reaches the titanium stage. Apply its existing
    # missing-evidence skip before repeating any earlier authoring stages.
    if not (review_uvek_deferred_titanium.ROOT / review_uvek_deferred_titanium.PRIVATE_EVIDENCE_PATH).is_file():
        pytest.skip("Historical titanium replay requires the private evidence file.")

    resource = _historical_cutoff_resource()
    with (
        patch.object(review_uvek_fuels_312_dependencies, "apply_clic_tap_water_review"),
        patch.object(review_clic_supplier_endpoints, "apply_clic_supplier_endpoints"),
    ):
        apply_pilot_reviews(resource)
    return normalize_migration_resource(resource)


@lru_cache(maxsize=3)
def _compiled_authoring_stage(module_name, function_name, before=False):
    """Capture a real generator stage before later decisions alter its rules."""
    from scripts.generate_uvek_migration_resources import apply_pilot_reviews

    module = import_module(f"scripts.{module_name}")
    original = getattr(module, function_name)

    class StageCaptured(Exception):
        pass

    resource = deepcopy(_authoring_base())

    def capture(resource, *args, **kwargs):
        # CLIC reviews also apply subsets from earlier authoring stages.
        if function_name == "apply_clic_supplier_endpoints" and (args or kwargs):
            return original(resource, *args, **kwargs)
        if not before:
            original(resource, *args, **kwargs)
        raise StageCaptured

    setattr(module, function_name, capture)
    try:
        apply_pilot_reviews(resource)
    except StageCaptured:
        return resource
    finally:
        setattr(module, function_name, original)
    raise AssertionError(f"The normal generator did not reach {module_name}.{function_name}.")


def compiled_authoring_stage_resource(module_name, function_name, *, before=False):
    """Return independent compiled stage data for historical replay/drift tests."""
    return deepcopy(_compiled_authoring_stage(module_name, function_name, before))


@lru_cache(maxsize=1)
def _archived_stage_deltas():
    path = Path(__file__).parent / "fixtures/uvek_archived_stage_deltas.json.gz"
    with gzip.open(path, "rt", encoding="utf-8") as stream:
        return json.load(stream)


def archived_stage_resource(stage):
    """Restore a manual review snapshot using only its differences from the archive."""
    from brightpath.migrations.resources import load_uvek_technosphere_history

    resource = deepcopy(load_uvek_technosphere_history())
    delta = _archived_stage_deltas()[stage]
    replacements = delta["replace"]
    resource["replace"] = [
        deepcopy(replacements[rule["id"]]) if rule["id"] in replacements else rule for rule in resource["replace"]
    ]
    resource["recipes"].update(deepcopy(delta["recipes"]))
    resource["reviews"].update(deepcopy(delta["reviews"]))
    return resource


def recorded_authoring_resource(review, *, rule_ids=None):
    """Replay portable rules and recipes from a manually recorded authoring stage."""
    from brightpath.migrations.resources import load_uvek_technosphere_history
    from brightpath.migrations.schema import intern_review

    resource = deepcopy(load_uvek_technosphere_history())
    if rule_ids is None:
        rule_ids = {row["rule_id"] for row in review["records"]}
    replacements = {row["rule_id"]: row["compiled_rule"] for row in review["records"] if row["rule_id"] in rule_ids}
    assert replacements.keys() == rule_ids
    for item in review["reviews"]:
        intern_review(resource, item)
    missing_reviews = {rule["review_ref"] for rule in replacements.values() if "review_ref" in rule}
    missing_reviews -= resource["reviews"].keys()
    if missing_reviews:
        # The recycling ledger preserves one inherited tin-plated-sheet review
        # that was superseded in the final historical package.
        predecessor = _compiled_authoring_stage("review_uvek_pilot_nitrate_goods", "apply_pilot_nitrate_goods_review")
        resource["reviews"].update({key: deepcopy(predecessor["reviews"][key]) for key in missing_reviews})
    resource["replace"] = [
        deepcopy(replacements[rule["id"]]) if rule["id"] in replacements else rule for rule in resource["replace"]
    ]
    resource["recipes"].update(deepcopy(review["recipes"]))
    return resource


@lru_cache(maxsize=2)
def steel_39_reconstruction_sources(kind=None):
    """Identify the suppliers superseded by the exact 3.9 reconstruction."""
    review = Path(__file__).resolve().parents[1] / "brightpath/data/export/uvek_steel_39_remaining_residue_review.json"
    records = json.loads(review.read_text(encoding="utf-8"))["records"]
    fields = ("name", "reference product", "location", "unit")
    return frozenset(
        tuple(row["original_rule"]["source"][field] for field in fields)
        for row in records
        if kind is None or row["kind"] == kind
    )


@lru_cache(maxsize=1)
def _hazardous_paint_authoring_stage():
    """Capture the real generator stage instead of guessing later predecessors."""
    from scripts import review_uvek_pilot_hazardous_paint as stage
    from scripts.generate_uvek_migration_resources import build_resources

    class StageCaptured(Exception):
        pass

    captured = {}

    def capture(resource):
        captured["resource"] = deepcopy(resource)
        raise StageCaptured

    root = Path(__file__).resolve().parents[1]
    original = stage.apply_pilot_hazardous_paint_review
    try:
        stage.apply_pilot_hazardous_paint_review = capture
        try:
            build_resources(
                root / "brightpath/data/export/reference_catalogs",
                root / "brightpath/data/export/ecoinvent_to_uvek_mapping.csv",
                root / "brightpath/data/export/uvek_conversion_factors.yaml",
            )
        except StageCaptured:
            pass
    finally:
        stage.apply_pilot_hazardous_paint_review = original
    if not captured:
        raise AssertionError("The normal generator did not reach the hazardous-paint authoring stage.")
    original(captured["resource"])
    return captured["resource"]


def hazardous_paint_authoring_stage_resource():
    """Return the actually compiled historical stage for replay/drift tests."""
    return deepcopy(_hazardous_paint_authoring_stage())


def before_train_three_markets_312_review(
    resource, review_path="export/uvek_hydrogen_train_three_markets_312_review.json"
):
    """Restore frozen predecessors only for earlier authoring-stage tests."""
    import json

    from brightpath import DATA_DIR

    review = json.loads((DATA_DIR / review_path).read_text())
    pending = []
    for row in review["records"]:
        parent = next(r for r in resource["replace"] if r["id"] == row["rule_id"])
        if parent not in (row["original_rule"], row["compiled_rule"]):
            raise ValueError("Later train-market parent changed; repeat review.")
        pending.append((parent, row["original_rule"]))
    for key, expected in review["recipes"].items():
        if key in resource.get("recipes", {}) and resource["recipes"][key] != expected:
            raise ValueError("Later train-market recipe changed; repeat review.")
    for parent, original in pending:
        parent.clear()
        parent.update(deepcopy(original))
    resource["reviews"].update(deepcopy(review["retired_reviews"]))
    referenced = {
        entry["review_ref"]
        for op in ("replace", "disaggregate", "delete")
        for rule in resource.get(op, ())
        for entry in [rule, *rule.get("reference_flow_sign_review", {}).get("profiles", ())]
        if "review_ref" in entry
    }
    for row in review["records"]:
        key = row["compiled_rule"]["review_ref"]
        if key not in referenced:
            resource["reviews"].pop(key, None)
    for key in review["recipes"]:
        resource.get("recipes", {}).pop(key, None)
    return resource


def before_plastic_processing_39_review(resource):
    """Restore frozen parents for testing the earlier 3.12 authoring stage."""
    import json

    from brightpath import DATA_DIR

    review = json.loads((DATA_DIR / "export/uvek_plastic_processing_39_review.json").read_text())
    for row in review["records"]:
        parent = next(r for r in resource["replace"] if r["id"] == row["rule_id"])
        if parent not in (row["original_rule"], row["compiled_rule"]):
            raise ValueError("Plastic-processing parent changed; repeat review.")
        parent.clear()
        parent.update(deepcopy(row["original_rule"]))
    return resource


def reviewed_fuels_312_record(rule_id, version):
    """Return a later exact-profile review without broadening older test scopes."""
    import json

    from brightpath import DATA_DIR

    review = json.loads((DATA_DIR / "export/uvek_fuels_312_dependencies_review.json").read_text())
    return next((r for r in review["records"] if r["rule_id"] == rule_id), None) if version == "3.12" else None


def before_mining_38_material_profiles(resource):
    """Restore the exact pre-extension parents for historical authoring tests."""
    import json

    from brightpath import DATA_DIR, TechnosphereProfile
    from brightpath.background.reference_signs import select_profile_sign_rules

    review = json.loads((DATA_DIR / "export/uvek_mining_38_material_suppliers_review.json").read_text())
    indexed = {rule["id"]: rule for rule in resource["replace"]}
    for row in review["records"]:
        previous = row["original_rule"]
        profiles = previous.get("reference_flow_sign_review", {}).get("profiles", [])
        if not profiles:
            continue
        actual = indexed[row["rule_id"]]
        assert actual in (previous, row["compiled_rule"])
        for entry in profiles:
            profile = TechnosphereProfile(**entry["source_profile"])
            assert select_profile_sign_rules({"replace": [actual]}, profile) == select_profile_sign_rules(
                {"replace": [previous]}, profile
            )
        actual.clear()
        actual.update(deepcopy(previous))
    return resource


def before_nylon6_39_review(resource):
    """Restore only the frozen nylon parent for earlier authoring replay tests."""
    import json

    from brightpath import DATA_DIR

    review = json.loads((DATA_DIR / "export/uvek_nylon6_39_review.json").read_text())
    row = review["records"][0]
    parent = next(r for r in resource["replace"] if r["id"] == row["rule_id"])
    assert parent in (row["original_rule"], row["compiled_rule"])
    parent.clear()
    parent.update(deepcopy(row["original_rule"]))
    return resource


def before_converter_steel_39_review(resource):
    """Restore the exact old converter parent/card for historical authoring tests."""
    import json

    from brightpath import DATA_DIR

    review = json.loads((DATA_DIR / "export/uvek_converter_steel_39_review.json").read_text())
    row = review["records"][0]
    parent = next(r for r in resource["replace"] if r["id"] == row["rule_id"])
    assert parent in (row["original_rule"], row["compiled_rule"])
    new_ref = row["compiled_rule"]["review_ref"]
    assert resource["reviews"][new_ref] == review["reviews"][0]
    assert not any(r.get("review_ref") == new_ref and r["id"] != row["rule_id"] for r in resource["replace"])
    resource["reviews"].pop(new_ref)
    for ref, expected in review["retired_review_cards"].items():
        assert ref not in resource["reviews"] or resource["reviews"][ref] == expected
        resource["reviews"][ref] = deepcopy(expected)
    parent.clear()
    parent.update(deepcopy(row["original_rule"]))
    return resource


def before_pet_market_39_review(resource):
    """Restore the exact old PET-market parent/card for historical authoring tests."""
    import json

    from brightpath import DATA_DIR

    review = json.loads((DATA_DIR / "export/uvek_pet_market_39_review.json").read_text())
    row = review["records"][0]
    parent = next(r for r in resource["replace"] if r["id"] == row["rule_id"])
    assert parent in (row["original_rule"], row["compiled_rule"])
    new_ref = row["compiled_rule"]["review_ref"]
    assert resource["reviews"][new_ref] == review["reviews"][0]
    assert not any(r.get("review_ref") == new_ref and r["id"] != row["rule_id"] for r in resource["replace"])
    resource["reviews"].pop(new_ref)
    for ref, expected in review["retired_review_cards"].items():
        assert ref not in resource["reviews"] or resource["reviews"][ref] == expected
        resource["reviews"][ref] = deepcopy(expected)
    parent.clear()
    parent.update(deepcopy(row["original_rule"]))
    return resource


def before_polymer_carton_39_review(resource):
    """Restore frozen inputs for older authoring tests, never runtime routes."""
    import json

    from brightpath import DATA_DIR

    review = json.loads((DATA_DIR / "export/uvek_polymer_carton_39_review.json").read_text())
    for row in review["records"]:
        parent = next(r for r in resource["replace"] if r["id"] == row["rule_id"])
        if parent not in (row["original_rule"], row["compiled_rule"]):
            raise ValueError("Polymer-carton parent changed; repeat review.")
        parent.clear()
        parent.update(deepcopy(row["original_rule"]))
    resource["reviews"].update(deepcopy(review["previous_shared_reviews"]))
    return resource


@lru_cache(maxsize=1)
def _uncontrolled_market_authoring_stage():
    """Capture the original generator stage, before later transport reviews."""
    from scripts import review_uvek_pilot_uncontrolled_markets as stage
    from scripts.generate_uvek_migration_resources import build_resources

    class StageCaptured(Exception):
        pass

    captured = {}

    def capture(resource):
        captured["resource"] = deepcopy(resource)
        raise StageCaptured

    root = Path(__file__).resolve().parents[1]
    original = stage.apply_pilot_uncontrolled_market_review
    try:
        stage.apply_pilot_uncontrolled_market_review = capture
        try:
            build_resources(
                root / "brightpath/data/export/reference_catalogs",
                root / "brightpath/data/export/ecoinvent_to_uvek_mapping.csv",
                root / "brightpath/data/export/uvek_conversion_factors.yaml",
            )
        except StageCaptured:
            pass
    finally:
        stage.apply_pilot_uncontrolled_market_review = original
    if not captured:
        raise AssertionError("The normal generator did not reach the uncontrolled-market authoring stage.")
    original(captured["resource"])
    return captured["resource"]


def uncontrolled_market_authoring_stage_resource():
    """Return independently compiled historical inputs for replay/drift tests."""
    return deepcopy(_uncontrolled_market_authoring_stage())
