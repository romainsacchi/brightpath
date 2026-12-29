"""Test the signed stockpiling service without inferring actual recovery of silver paste."""

from copy import deepcopy
from dataclasses import replace

import pytest

from brightpath import BackgroundContext, BiosphereProfile, FormatProfile, InventoryContext, TechnosphereProfile
from brightpath.background import PackageCatalogProvider, execute_background_migration, uvek_quality
from brightpath.background.migration import UVEK_IMPORT_TARGET
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.migrations.resources import load_uvek_technosphere_resource
from brightpath.models import InventoryDocument
from scripts.review_clic_anode_storage import SERVICE, SLIME, STORAGE, TANK, reviewed_stockpiling_recipe
from scripts.review_clic_supplier_endpoints import apply_clic_supplier_endpoints, reviewed_clic_endpoints

_ORIGINAL = "9bf81eddc40aa84768af419b1dece320"
_PUBLISHED = "clic-8939a893c13a4974b5bec56c5ff4eda7"
_AMOUNT = -5.7279827870239765e-06


def test_stockpiling_uses_capacity_and_primary_material_on_separate_bases():
    resource = load_uvek_technosphere_resource()
    recipe = reviewed_stockpiling_recipe()
    assert resource["recipes"][STORAGE] == recipe
    assert (recipe["unit"], recipe["location"]) == ("kilogram", "GLO")
    tank, slime = recipe["inputs"]
    assert (tank["name"], tank["unit"], tank["location"]) == (TANK, "unit", "CH")
    assert (slime["name"], slime["unit"], slime["location"]) == (SLIME, "kilogram", "GLO")
    assert tank["amount"] * 16_000 * 50 * 295 == pytest.approx(0.210)
    assert slime["amount"] * 83_400 == pytest.approx(2_045)
    rule = next(r for r in resource["replace"] if r["id"] == SERVICE)
    assert rule["target"]["name"] == SLIME
    (profile,) = rule["reference_flow_sign_review"]["profiles"]
    assert profile["source_profile"] == {"family": "ecoinvent", "version": "3.12", "system_model": "cutoff"}
    assert profile["conversion_factor"] == 1 and profile["target"] == {"recipe_ref": STORAGE}
    copy = deepcopy(resource)
    apply_clic_supplier_endpoints(copy, {SERVICE: reviewed_clic_endpoints()[SERVICE]})
    assert copy == resource


def _purchases(version):
    decision = uvek_quality.load_uvek_quality_review()["decisions"][SERVICE]
    assert decision["confidence"] == "medium" and decision["alternatives_only"]
    (scope,) = uvek_quality.reviewed_recipe_alternatives(decision)
    assert scope["runtime_foreground_codes"] == {_PUBLISHED: _ORIGINAL}
    assert scope["recipe_id"] == STORAGE and scope["exchange_match"] == {"amount": _AMOUNT, "comment": None}
    (owner,) = scope["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    purchase = {
        **dict(zip(fields, decision["witnesses"]["source"]["identity"], strict=True)),
        **scope["exchange_match"],
        "type": "technosphere",
    }
    inputs = deepcopy(scope["required_inputs"])
    assert len(inputs) == 16
    assert {e["location"] for e in inputs[-2:]} == {"RoW", "Europe without Switzerland"}
    assert all(e["name"] == "market for waste aluminium" and e["amount"] < 0 for e in inputs[-2:])
    for row in inputs[-2:]:
        assert row.pop("source_split")["amount"] == -3.9857213559708595e-05
    if version == "3.10":
        # Before the 3.12 hub the two aluminium waste markets are still a single purchase.
        for index, product in (
            (0, "chemical, organic"),
            (6, "transport, freight train"),
            (7, "transport, freight, inland waterways, barge"),
        ):
            prefix = "market group for " if index == 6 else "market for "
            inputs[index].update({"name": prefix + product, "reference product": product})
        inputs[8]["reference product"] = "transport, freight, lorry, unspecified"
        inputs[-2:] = [{**inputs[-1], "location": "RoW", "amount": -3.9857213559708595e-05}]
    return identity, [*inputs, purchase]


@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_stockpiling_keeps_the_signed_service_only_in_the_reviewed_contact_step(version):
    identity, inputs = _purchases(version)
    source = BackgroundContext(
        TechnosphereProfile("ecoinvent", version, "cutoff"), BiosphereProfile("ecoinvent", "3.10")
    )
    target = BackgroundContext(UVEK_IMPORT_TARGET, source.biosphere)
    context = InventoryContext(FormatProfile("brightway_excel"), source)
    provider = PackageCatalogProvider()
    policy = replace(MigrationPolicy.strict(), on_heuristic_mapping=PolicyAction.WARN)

    def migrate(code, rows):
        data = [{**identity, "code": code, "exchanges": [{**identity, "type": "production", "amount": 1}, *rows]}]
        doc = InventoryDocument(data=deepcopy(data), context=context)
        result = execute_background_migration(doc, target, provider, policy)
        assert doc.data == data
        if not result.succeeded:
            assert result.value is doc and not result.report.changes
        return result

    for code in (_ORIGINAL, _PUBLISHED):
        run = migrate(code, inputs)
        assert run.succeeded, run.report.to_json()[:1700]
        cell, *helpers = run.value.data
        (storage,) = [h for h in helpers if h["brightpath_conversion"]["recipe_id"] == STORAGE]
        (signed,) = [e for e in cell["exchanges"] if e["name"] == storage["name"]]
        assert signed["input"][1] == storage["code"]
        assert signed["amount"] == _AMOUNT and signed["unit"] == "kilogram"
        assert "negative B10 entry" in signed["comment"] and "negative B10 entry" in storage["comment"]
        assert [e["name"] for e in storage["exchanges"] if e["type"] == "technosphere"] == [TANK, SLIME]
        assert migrate(code, inputs).value.data == run.value.data

        written = [{**row, "amount": float(format(row["amount"], ".16g"))} for row in inputs]
        through_excel = migrate(code, written)
        assert through_excel.succeeded
        (booked,) = [e for e in through_excel.value.data[0]["exchanges"] if e["name"] == storage["name"]]
        assert booked["amount"] == written[-1]["amount"]
        assert "negative B10 entry" in booked["comment"]

    assert not migrate("unrelated", inputs).succeeded
    for changed in (
        [*inputs[:-1], {**inputs[-1], "amount": -_AMOUNT}],
        [*inputs[:-1], {**inputs[-1], "amount": 2 * _AMOUNT}],
        inputs[1:],
        [inputs[0], *inputs[2:]],
        inputs[:-2] + inputs[-1:],
        [*inputs[:-2], {**inputs[-2], "amount": inputs[-2]["amount"] * 1.000000000001}, inputs[-1]],
        [*inputs, inputs[-1]],
    ):
        assert not migrate(_ORIGINAL, changed).succeeded
