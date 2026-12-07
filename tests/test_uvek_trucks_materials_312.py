"""Required material markets keep bases, complete production and delivery."""

import hashlib
import json
from copy import deepcopy

import pytest
from test_uvek_reference_signs import consumer, contexts

from brightpath import DATA_DIR, BrightwayInventory, TechnosphereProfile
from brightpath.background.reference_signs import select_profile_sign_rules
from brightpath.background.rule_approvals import compatibility_rule_fingerprint
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.exceptions import MigrationError
from brightpath.migrations.resources import load_uvek_technosphere_resource

REVIEW = json.loads((DATA_DIR / "export/uvek_trucks_materials_312_review.json").read_text())
ROWS = REVIEW["records"] + REVIEW["additional_approvals"]
PRIOR = [(op, scope) for op in REVIEW["preserved_prior_approval_operations"] for scope in op["scopes"]]
FIELDS = ("name", "reference product", "location", "unit")


def policy(approved=True):
    resource = load_uvek_technosphere_resource()
    rules = {r["id"]: r for r in resource["replace"]}
    scopes = tuple(
        compatibility_rule_fingerprint(
            resource,
            "replace",
            rules[row["rule_id"]],
            TechnosphereProfile(**REVIEW["source_profile"]),
            TechnosphereProfile(**REVIEW["target_profile"]),
        )
        for row in ROWS
    )
    return MigrationPolicy(
        approved_compatibility_rules=scopes if approved else (), on_information_loss=PolicyAction.WARN
    )


@pytest.mark.parametrize("amount", [-2.5, 2.5])
@pytest.mark.parametrize("uncertainty", [2, 3])
@pytest.mark.parametrize("release", ["2025", "2026"])
def test_signed_material_demands_keep_units_statistics_and_delivery(amount, uncertainty, release):
    data = consumer(ROWS[0]["source"], amount, uncertainty)
    data[0]["exchanges"].extend(consumer(r["source"], amount, uncertainty)[0]["exchanges"][1] for r in ROWS[1:])
    original = deepcopy(data)
    result = BrightwayInventory.from_data(data, context=contexts("ecoinvent", "3.12")).migrate_background(
        contexts("uvek", release).background, policy=policy()
    )
    assert data == original
    helpers = {a["brightpath_conversion"]["recipe_id"]: a for a in result.data[1:]}
    assert helpers.keys() == {row["target"]["recipe_ref"] for row in ROWS if "recipe_ref" in row["target"]}
    for edge, old, row in zip(result.data[0]["exchanges"][1:], original[0]["exchanges"][1:], ROWS, strict=True):
        for key in ("amount", "loc", "scale", "formula", "negative", "minimum", "maximum", "uncertainty type"):
            if key in old:
                assert edge[key] == old[key]
        target = row["target"]
        if "recipe_ref" in target:
            recipe = target["recipe_ref"]
            target = helpers[recipe]
            expected = REVIEW["recipes"][recipe]["inputs"]
            if recipe == "trucks-312-delivered-138223cb80deb0c1":
                # The later review consolidates the polycarbonate market.
                # The original review kept the three suppliers and delivery legs.
                original_recipe = load_uvek_technosphere_resource()["recipes"][recipe]
                raw = json.dumps(original_recipe, sort_keys=True).encode()
                assert (
                    hashlib.sha256(raw).hexdigest()
                    == "bf0ade375912963fd1a140f8aed798ea9c76d07f27a7e42c74d3264b9e97f175"
                )
                expected = original_recipe["inputs"]
            assert len(target["exchanges"]) == len(expected) + 1
            if "source_component_checksums" in row:
                assert len(row["source_component_checksums"]) == len(expected)
            for actual, raw in zip(target["exchanges"][1:], expected, strict=True):
                assert all(actual[k] == value for k, value in raw.items())
            assert not target["brightpath_conversion"].get("source_input_omissions")
        assert all(edge[k] == target[k] for k in FIELDS)
        assert edge["unit"] == row["source"]["unit"]
        if "recipe_ref" in row["target"]:
            supplies = [e for e in target["exchanges"][1:] if e["unit"] == "kilogram"]
            assert sum(e["amount"] for e in supplies) == pytest.approx(1)
            assert not target["brightpath_conversion"].get("zero_burden")
            if "flexible foam" in row["source"]["name"]:
                assert [e["amount"] for e in supplies] == [0.4, 0.2, 0.4]
                assert all(e["name"] == "Polyurethane, flexible foam, at plant" for e in supplies)
            if "pig iron" in row["source"]["name"]:
                assert len(supplies) == 4
            if "fluorspar" in row["source"]["name"]:
                assert len(supplies) == 2
            if "transistor" in row["source"]["name"]:
                assert len(supplies) == 1 and supplies[0]["amount"] == 1


@pytest.mark.parametrize("operation,scope", PRIOR, ids=[f"{o['rule_id']}-{s['source']['version']}" for o, s in PRIOR])
def test_older_physical_correspondences_and_borrowed_recipes_remain_unchanged(operation, scope):
    resource = load_uvek_technosphere_resource()
    row = next((r for r in REVIEW["records"] if r["rule_id"] == operation["rule_id"]), None)
    if row:
        profile = TechnosphereProfile(**scope["source"])
        actual = next(r for r in select_profile_sign_rules(resource, profile)["replace"] if r["id"] == row["rule_id"])
        original = select_profile_sign_rules({**resource, "replace": [row["original_rule"]]}, profile)["replace"][0]
        assert all(
            actual.get(k) == original.get(k)
            for k in ("source", "target", "mapping_method", "classification", "confidence")
        )
        assert actual.get("conversion_factor", 1) == original.get("conversion_factor", 1)
    for recipe, digest in REVIEW["recipe_dependency_sha256"].items():
        value = json.dumps(resource["recipes"][recipe], sort_keys=True, separators=(",", ":"), ensure_ascii=False)
        assert hashlib.sha256(value.encode()).hexdigest() == digest


@pytest.mark.parametrize("version,model", [("3.12.1", "cutoff"), ("3.12", "consequential")])
def test_the_new_scope_does_not_admit_other_versions_or_system_models(version, model):
    with pytest.raises(MigrationError):
        BrightwayInventory.from_data(
            consumer(ROWS[0]["source"], 1), context=contexts("ecoinvent", version, model)
        ).migrate_background(contexts("uvek", "2026").background, policy=policy())


def test_without_the_exact_permission_the_material_conversion_still_refuses():
    with pytest.raises(MigrationError):
        BrightwayInventory.from_data(
            consumer(ROWS[0]["source"], 1), context=contexts("ecoinvent", "3.12")
        ).migrate_background(contexts("uvek", "2026").background, policy=policy(False))
