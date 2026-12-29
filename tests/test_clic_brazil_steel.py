"""Check the material balances and the narrow scope of the PR1 supplier scenarios."""

from copy import deepcopy
from dataclasses import replace

import pytest

from brightpath import BackgroundContext, BiosphereProfile, FormatProfile, InventoryContext, TechnosphereProfile
from brightpath.background import PackageCatalogProvider, execute_background_migration, uvek_quality
from brightpath.background.migration import UVEK_IMPORT_TARGET
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.migrations.resources import load_uvek_technosphere_resource
from brightpath.models import InventoryDocument
from scripts.review_clic_brazil_steel import MANGANESE, ORE, SLAG, alloy_balance, reviewed_brazil_steel_recipes
from scripts.review_clic_supplier_endpoints import apply_clic_supplier_endpoints, reviewed_clic_endpoints

_ORDERS = {
    MANGANESE: ("bp-9cd16b2738739a5e", 0.0146510216),
    ORE: ("bp-3f030a58f9249064", 3.51080208e-6),
    SLAG: ("bp-0e3c0fc62c6c49be", -0.871),
}
_ORIGINAL = "rawclic-reviewed-0252"
_PUBLISHED = "clic-73356017615d45a59bc0be371d7312d4"


def test_brazil_steel_supplies_match_the_generator_and_preserve_the_other_approvals():
    resource = load_uvek_technosphere_resource()
    recipes = dict(reviewed_brazil_steel_recipes())
    assert set(recipes) == set(_ORDERS)
    for k, item in recipes.items():
        assert item == resource["recipes"][k]
        assert item["unit"] == "kilogram" and all(x["amount"] > 0 for x in item["inputs"])
    rules = {x["id"]: x for x in resource["replace"]}
    ore_id = _ORDERS[ORE][0]
    (profile,) = rules[ore_id]["reference_flow_sign_review"]["profiles"]
    assert profile["source_profile"] == {"family": "ecoinvent", "version": "3.12", "system_model": "cutoff"}
    assert profile["target"] == {"recipe_ref": ORE}
    assert profile["conversion_factor"] == 1
    assert rules[ore_id]["target"]["name"] == "Uranium natural, at mine"
    assert rules[_ORDERS[MANGANESE][0]]["target"]["name"] == "Manganese, at regional storage"
    assert rules[_ORDERS[SLAG][0]]["conversion_factor"] == -1
    copy = deepcopy(resource)
    apply_clic_supplier_endpoints(copy, {ore_id: reviewed_clic_endpoints()[ore_id]})
    assert copy == resource


def test_brazil_manganese_uses_contained_metal_and_internal_rich_slag_once():
    balance = alloy_balance()
    femn, simn = 4.1 / 5.995, 4.5 / 5.995
    assert balance["alloys"] == pytest.approx(femn + simn)
    assert balance["internal_rich_slag"] == pytest.approx(femn * 0.47)
    assert (3.5 * 0.74 + 0.6 * 0.8 + 4.5 * 0.65) / (3.5 + 0.6 + 4.5) * balance["alloys"] == pytest.approx(1)
    assert balance["high_grade"] * 0.4776 + balance["low_grade"] * 0.3843 > 1
    assert balance["power"] == pytest.approx(2.4 * femn + 3.8 * simn)
    recipe = dict(reviewed_brazil_steel_recipes())[MANGANESE]
    inputs = {t.get("name", t.get("recipe")): t["amount"] for t in recipe["inputs"]}
    assert len(inputs) == len(recipe["inputs"])
    assert inputs["Manganese concentrate, at beneficiation"] == pytest.approx(2.09 * femn + 1.664 * simn)
    assert inputs["Hard coal coke, at plant"] == pytest.approx(28.6 * (0.52 * femn + 0.43 * simn))
    assert inputs["Petroleum coke, at refinery"] == pytest.approx(0.10 * simn)
    assert inputs["Carbon dioxide, fossil"] == pytest.approx(1.27 * femn + 1.49 * simn)
    assert inputs["clic-bell-bay-silicomanganese-slag-stockpiling"] == pytest.approx(1.049 * simn)
    assert inputs["Water"] * 1000 == pytest.approx(inputs["Tap water, water balance according to MoeK 2013, at user"])
    assert sum(v for n, v in inputs.items() if n.startswith("Particulate Matter")) == pytest.approx(
        82 / 419500 * (femn + simn)
    )
    assert "Manganese, at regional storage" not in inputs
    assert not any("rich slag" in k for k in inputs)


def test_brazil_steel_keeps_ore_delivery_and_the_full_slag_receipt_separate():
    recipes = dict(reviewed_brazil_steel_recipes())
    ore, *freight = recipes[ORE]["inputs"]
    assert ore["name"] == "Uranium natural, at mine" and ore["amount"] == 1 and ore["unit"] == "kilogram"
    assert [t["amount"] for t in freight] == [0.13, 0.24, 0.27]
    assert all(t["unit"] == "ton kilometer" for t in freight)
    recovery, lorry, handling, land = recipes[SLAG]["inputs"]
    assert recovery["recipe"] == "steel-312-recovery-handoff-f30d412c1215c5b3"
    assert recovery["amount"] == 0.44
    assert lorry["amount"] == 0.44 * 0.1
    assert handling["amount"] == pytest.approx(0.56 * 0.19 * 35.8 / 1000)
    assert land["amount"] == pytest.approx(0.56 * 0.5 / (2 * 1650))
    assert land["categories"] == ["natural resource", "land"]


@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_brazil_steel_needs_exact_paired_inputs_for_all_three_services(version):
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    context = InventoryContext(
        FormatProfile("brightway_excel"),
        BackgroundContext(TechnosphereProfile("ecoinvent", version, "cutoff"), BiosphereProfile("ecoinvent", "3.10")),
    )
    target = BackgroundContext(UVEK_IMPORT_TARGET, BiosphereProfile("ecoinvent", "3.10"))
    provider = PackageCatalogProvider()
    policy = replace(MigrationPolicy.strict(), on_heuristic_mapping=PolicyAction.WARN)
    scopes = {}
    for key, (rid, dose) in _ORDERS.items():
        d = decisions[rid]
        assert d["confidence"] == "medium"
        assert d.get("alternatives_only", False) == (key != MANGANESE)
        (item,) = [x for x in uvek_quality.reviewed_recipe_alternatives(d) if x["recipe_id"] == key]
        scopes[key] = item
        assert item["exchange_match"] == {"amount": dose, "comment": None}
        assert item["runtime_foreground_codes"] == {_PUBLISHED: _ORIGINAL}
        assert len(item["required_inputs"]) == 13
    (owner,) = scopes[ORE]["foregrounds"]
    assert owner["code"] == _ORIGINAL
    assert all(v["foregrounds"] == [owner] for v in scopes.values())
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    production = {**identity, "amount": 1, "type": "production"}
    rows = deepcopy(scopes[ORE]["required_inputs"])
    (uranium,) = [x for x in scopes[MANGANESE]["required_inputs"] if x["name"] == "market for uranium ore, as U"]
    rows.insert(9, deepcopy(uranium))
    assert [r["amount"] for r in rows] == pytest.approx(
        [
            0.0190055048,
            0.174,
            0.000190055048,
            0.171,
            0.0146510216,
            0.0059874144,
            0.00064410064,
            0.190055048,
            0.0014061352,
            3.51080208e-6,
            -0.871,
            -9.6615096e-6,
            3.55,
            0.677,
        ]
    )
    positions = {MANGANESE: 4, ORE: 9, SLAG: 10}
    for key, index in positions.items():
        assert [x for i, x in enumerate(rows) if i != index] == scopes[key]["required_inputs"]

    def convert(code, inputs):
        data = [{**identity, "code": code, "exchanges": [production, *inputs]}]
        doc = InventoryDocument(data=deepcopy(data), context=context)
        result = execute_background_migration(doc, target, provider, policy)
        assert doc.data == data
        if not result.succeeded:
            assert result.value is doc and not result.report.changes
        return result

    for code in (_ORIGINAL, _PUBLISHED):
        result = convert(code, rows)
        assert result.succeeded, result.report.to_json()[:2400]
        parent, *helpers = result.value.data
        by_key = {h["brightpath_conversion"]["recipe_id"]: h for h in helpers}
        assert len(helpers) == len(by_key)
        warning = "25 m³ of evaporation per kWh where the hydropower study gives 25 kg"
        assert warning in by_key[MANGANESE]["comment"]
        assert warning in parent["exchanges"][1 + positions[MANGANESE]]["comment"]
        assert len(parent["exchanges"]) == len(rows) + 1
        for key, index in positions.items():
            output = parent["exchanges"][1 + index]
            assert output["input"][1] == by_key[key]["code"]
            assert output["amount"] == abs(_ORDERS[key][1])
            assert output["unit"] == "kilogram"
        assert [t["amount"] for t in parent["exchanges"][-2:]] == [3.55, 0.677]
        assert convert(code, rows).value.data == result.value.data

    for k, i in positions.items():
        for changed in ([rows[i]], [*rows, rows[i]], rows[:i] + rows[i + 1 :]):
            assert not convert(_PUBLISHED, changed).succeeded
        for update in ({"comment": "revised foreground"}, {"amount": rows[i]["amount"] / 2}):
            updated = deepcopy(rows)
            updated[i].update(update)
            failed = convert(_ORIGINAL, updated)
            assert not failed.succeeded
            assert any(
                issue.details.get("rule_id") == _ORDERS[k][0]
                and issue.details.get("disposition") == "outside_foreground_scope"
                for issue in failed.report.issues
            )
    assert not convert(_ORIGINAL, rows[:-1]).succeeded
    assert not convert("another-steelworks", rows).succeeded
