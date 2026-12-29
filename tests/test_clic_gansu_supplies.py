"""Check the Gansu count and length independently of unrelated chemical and insulation inputs."""

from copy import deepcopy
from dataclasses import replace

import pytest

from brightpath import BackgroundContext, BiosphereProfile, FormatProfile, InventoryContext, TechnosphereProfile
from brightpath.background import PackageCatalogProvider, execute_background_migration, uvek_quality
from brightpath.background.migration import UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.migrations.resources import load_uvek_technosphere_resource
from brightpath.models import InventoryDocument
from scripts.review_clic_gansu_supplies import ITEM, LINE, reviewed_gansu_supply_recipes
from scripts.review_clic_supplier_endpoints import reviewed_clic_helper_recipes

_CHEMICAL, _TUBE = ["bp-1d21220403ae07ee", "bp-4b1f3597c3df412d"]
_ROUTES = [
    ("rawclic-reviewed-0397", "clic-6552d3ca2e71484eb32f6ba40fa67bb0", 2.289510764236239),
    ("rawclic-reviewed-0398", "clic-991238aee608402aacbbf38bd8146ef5", 1.745521332342781),
]


def test_gansu_mining_pair_recombines_the_declared_manufacturing_totals():
    recipes = dict(reviewed_gansu_supply_recipes())
    assert recipes.keys() == {ITEM, LINE}
    generated = dict(reviewed_clic_helper_recipes())
    packaged = load_uvek_technosphere_resource()["recipes"]
    for k in recipes:
        assert recipes[k] == packaged[k] == generated[k]
        assert recipes[k]["location"] == "SE"
        assert all(e["amount"] > 0 for e in recipes[k]["inputs"])
        assert "distribution to the mine" in recipes[k]["rationale"]
    fixed, variable = [recipes[k]["inputs"] for k in (ITEM, LINE)]
    assert fixed[0]["name"] == variable[0]["name"] == "Electricity, low voltage, at grid"
    assert fixed[0]["location"] == variable[0]["location"] == "SE"
    assert fixed[0]["amount"] + 8.2 * variable[0]["amount"] == pytest.approx(0.450)
    assert variable[0]["amount"] * (0.067 - 0.020) == pytest.approx(0.0231 - 0.0228)
    assert fixed[3]["amount"] * 0.386 == pytest.approx(0.002)
    assert fixed[1]["amount"] + fixed[2]["amount"] + 8.2 * variable[1]["amount"] == pytest.approx(0.054)
    for entries in (fixed, variable):
        load = sum(item["amount"] for item in entries if item["unit"] == "kilogram")
        assert [item["amount"] / load for item in entries if item["unit"] == "ton kilometer"] == pytest.approx(
            [0.130, 0.240, 0.270]
        )


def _approval(rule_id, key, code):
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["confidence"] == "medium"
    (entry,) = [
        e
        for e in uvek_quality.reviewed_recipe_alternatives(decision)
        if e["recipe_id"] == key and e["foregrounds"][0]["code"] == code
    ]
    return decision, entry


def _reviewed_inputs(route):
    code, pub, multiplier = route
    chemical, item = _approval(_CHEMICAL, ITEM, code)
    _, line = _approval(_TUBE, LINE, code)
    assert item["foregrounds"] == line["foregrounds"]
    assert item["runtime_foreground_codes"] == line["runtime_foreground_codes"] == {pub: code}
    assert item["reported_supply"] == {"unit": "unit", "amount": pytest.approx(0.05797 * multiplier)}
    assert line["reported_supply"] == {"unit": "meter", "amount": pytest.approx(0.09558 * multiplier)}
    first = {
        **dict(
            zip(
                ("name", "reference product", "location", "unit"),
                chemical["witnesses"]["source"]["identity"],
                strict=True,
            )
        ),
        "type": "technosphere",
        **item["exchange_match"],
    }
    bulk, second, steel, refining = item["required_inputs"]
    assert line["required_inputs"] == [bulk, first, steel, refining]
    assert first["name"] == refining["name"] == "market for chemical, inorganic"
    assert first["amount"] == pytest.approx(5.797e-5 * multiplier)
    assert second["amount"] == pytest.approx(4.779e-6 * multiplier)
    return item["foregrounds"][0], [bulk, first, second, steel, refining]


def _migrate(version, code, owner, inputs, *, output=1, policy=None):
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    data = [{**identity, "code": code, "exchanges": [{**identity, "amount": output, "type": "production"}, *inputs]}]
    bio = BiosphereProfile("ecoinvent", "3.10")
    background = BackgroundContext(TechnosphereProfile("ecoinvent", version, "cutoff"), bio)
    doc = InventoryDocument(data=deepcopy(data), context=InventoryContext(FormatProfile("brightway_excel"), background))
    target = BackgroundContext(UVEK_IMPORT_TARGET, bio)
    provider = PackageCatalogProvider()
    policy = policy or replace(MigrationPolicy.strict(), on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, target, provider, policy)
    assert doc.data == data
    if not result.succeeded:
        assert result.value is doc and not result.report.changes
    else:
        repeated = execute_background_migration(result.value, target, provider, policy)
        assert repeated.succeeded and repeated.value.data == result.value.data
    return result


@pytest.mark.parametrize("route", _ROUTES)
@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_gansu_purchases_keep_the_two_basis_changes_separate_from_refining(version, route):
    owner, inputs = _reviewed_inputs(route)
    for code in route[:2]:
        result = _migrate(version, code, owner, inputs)
        assert result.succeeded, result.report.to_json()
        parent, *helpers = result.value.data
        by_key = {ds["brightpath_conversion"]["recipe_id"]: ds for ds in helpers}
        assert len(by_key) == len(helpers) and {ITEM, LINE} <= by_key.keys()
        mapped = parent["exchanges"]
        for pos, key, amount, unit in [(2, ITEM, 0.05797, "unit"), (3, LINE, 0.09558, "meter")]:
            assert mapped[pos]["amount"] == pytest.approx(amount * route[2])
            assert mapped[pos]["unit"] == by_key[key]["unit"] == unit
            assert mapped[pos]["input"][1] == by_key[key]["code"]
            assert inputs[pos - 1]["comment"] in mapped[pos]["comment"]
            assert "Bai et al. Table S1" in mapped[pos]["comment"]
        assert mapped[1]["amount"] == inputs[0]["amount"]
        assert mapped[5]["name"] == "Chemicals inorganic, at plant" and mapped[5]["amount"] == inputs[4]["amount"]
        changes = {
            e.details["recipe_id"]: e
            for e in result.report.changes
            if e.code == "migration.foreground_recipe" and e.details.get("recipe_id") in {ITEM, LINE}
        }
        for pos, key in ((2, ITEM), (3, LINE)):
            assert changes[key].details["corrected_amount"] == mapped[pos]["amount"]
            assert "factor" not in changes[key].details


def test_gansu_inputs_require_exact_comments_companions_and_units():
    route = _ROUTES[0]
    owner, rows = _reviewed_inputs(route)
    variants = [rows[:idx] + rows[idx + 1 :] for idx in range(len(rows))]
    variants.extend([*rows, row] for row in rows)
    for i, update in (
        (1, {"amount": -rows[1]["amount"]}),
        (2, {"amount": 5.797e-5}),
        (2, {"comment": "insulation for a pipe"}),
        (1, {"formula": "another quantity"}),
        (2, {"uncertainty type": 2, "scale": 0.03}),
        (4, {"amount": 1}),
    ):
        modified = deepcopy(rows)
        modified[i].update(update)
        variants.append(modified)
    for i, exchanges in enumerate(variants):
        assert not _migrate("3.12", route[i % 2], owner, exchanges, policy=MigrationPolicy.permissive()).succeeded
    assert not _migrate("3.10", route[1], owner, rows, output=2).succeeded
    assert not _migrate("3.12", "outside-example", owner, rows).succeeded


@pytest.mark.parametrize("rule_id,key", [(_CHEMICAL, ITEM), (_TUBE, LINE)])
def test_gansu_approval_binds_reported_basis_and_requires_a_positive_source(rule_id, key):
    resource = load_uvek_technosphere_resource()
    decision, entry = _approval(rule_id, key, _ROUTES[0][0])
    identity = tuple(decision["witnesses"]["source"]["identity"])
    ((operation, rule),) = uvek_quality.reviewed_candidates(resource, UVEK_IMPORT_SOURCE, identities=[identity])[
        identity
    ]

    def checked(item, review=decision):
        return uvek_quality._check_recipe_alternative(
            resource, operation, rule, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET, review, item
        )

    assert checked(entry)
    if rule_id == _CHEMICAL:
        assert "foregrounds" not in decision
        assert not checked(entry, {**decision, "preserve_base_for_other_foregrounds": False})
        assert not checked(entry, {**decision, "supplier_evidence": []})
    for supply in (
        {"amount": -1, "unit": "unit"},
        {"amount": True, "unit": "meter"},
        {"amount": 1, "unit": "kilogram"},
        {"amount": 1, "unit": []},
        None,
    ):
        invalid = {**entry, "reported_supply": supply}
        assert not uvek_quality._valid_recipe_alternative_entry(invalid)
        assert not checked(invalid)
    for update in ({"amount": 1}, {"unit": "meter" if key == ITEM else "unit"}):
        assert not checked({**entry, "reported_supply": {**entry["reported_supply"], **update}})
    assert not checked({**entry, "required_inputs": []})
    assert not checked({**entry, "runtime_foreground_codes": {}})
    assert not checked({**entry, "exchange_match": {**entry["exchange_match"], "amount": -1}})
    changed = deepcopy(decision)
    changed["witnesses"]["source"]["reference_outputs"] = [[-1, True]]
    assert not checked(entry, changed)
