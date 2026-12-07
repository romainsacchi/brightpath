"""Archiving retired cards cannot change executable rules or active reviews."""

import json
from copy import deepcopy

import pytest

from brightpath import DATA_DIR
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts.archive_uvek_unreferenced_reviews import (
    archive_unreferenced_recipes,
    archive_unreferenced_reviews,
    refresh_forward_coverage,
)

ARCHIVED = json.loads((DATA_DIR / "export/uvek_archived_unreferenced_reviews.json").read_text())["reviews"]


def test_refresh_coverage_counts_reviewed_rules_without_scoring_them():
    resource = {
        "replace": [
            {"target": {}, "mapping_method": "heuristic_similarity", "confidence": 0.55},
            {"target": {"recipe_ref": "reviewed"}, "mapping_method": "reviewed_clic_supplier"},
        ],
        "coverage": {"source_identities": 2, "omitted_identities": 0},
    }
    refresh_forward_coverage(resource)
    assert resource["coverage"]["mapped_identities"] == 2
    assert resource["coverage"]["mean_confidence"] == 0.55


@pytest.mark.parametrize("drift", [None, "changed", "referenced", "new_orphan"])
def test_archiving_is_atomic_and_preserves_all_executable_values(drift):
    resource = deepcopy(load_uvek_technosphere_resource())
    resource["reviews"].update(deepcopy(ARCHIVED))
    first = next(iter(ARCHIVED))
    if drift == "changed":
        resource["reviews"][first]["rationale"] += " changed"
    elif drift == "referenced":
        resource["replace"][0]["review_ref"] = first
    elif drift == "new_orphan":
        resource["reviews"]["unknown-orphan"] = deepcopy(ARCHIVED[first])
    before = deepcopy(resource)
    if drift:
        with pytest.raises(ValueError):
            archive_unreferenced_reviews(resource)
        assert resource == before
    else:
        archive_unreferenced_reviews(resource)
        assert resource == {**before, "reviews": {k: v for k, v in before["reviews"].items() if k not in ARCHIVED}}
        again = deepcopy(resource)
        archive_unreferenced_reviews(resource)
        assert resource == again


def test_historical_stage_keeps_a_card_that_is_still_referenced():
    first = next(iter(ARCHIVED))
    resource = {"replace": [{"review_ref": first}], "reviews": deepcopy(ARCHIVED)}
    archive_unreferenced_reviews(resource, retain_referenced=True)
    assert resource["reviews"] == {first: ARCHIVED[first]}
    resource["replace"].clear()
    archive_unreferenced_reviews(resource)
    assert resource["reviews"] == {}


@pytest.mark.parametrize("reference", [None, "profile", "dependency", "quality", "changed"])
def test_recipe_archival_checks_profile_dependencies_and_quality_alternatives(reference):
    archive = json.loads((DATA_DIR / "export/uvek_archived_unreferenced_recipes.json").read_text())["recipes"]
    recipe_id, recipe = next(iter(archive.items()))
    resource = {"replace": [], "recipes": {recipe_id: recipe}}
    decisions = {}
    if reference == "profile":
        resource["replace"].append(
            {"target": {}, "reference_flow_sign_review": {"profiles": [{"target": {"recipe_ref": recipe_id}}]}}
        )
    elif reference == "dependency":
        resource["recipes"]["active"] = {"inputs": [{"recipe": recipe_id}]}
    elif reference == "quality":
        decisions["rule"] = {"recipe_alternative": {"recipe_id": recipe_id}}
    elif reference == "changed":
        resource["recipes"][recipe_id] = {**recipe, "rationale": "Updated recipe"}
    if reference:
        before = deepcopy(resource)
        archive_unreferenced_recipes(resource, decisions)
        assert resource == before
    else:
        archive_unreferenced_recipes(resource, decisions)
        assert resource["recipes"] == {}
