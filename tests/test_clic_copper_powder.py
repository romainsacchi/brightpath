"""Verify the public copper powder balance and the six positive smelter purchases."""

import json
from copy import deepcopy
from dataclasses import replace

import pytest

from brightpath import BackgroundContext, BiosphereProfile, FormatProfile, InventoryContext, TechnosphereProfile
from brightpath.background import PackageCatalogProvider, execute_background_migration
from brightpath.background.clic_preparation import CLIC_FOREGROUND_REVIEWS
from brightpath.background.migration import UVEK_IMPORT_TARGET
from brightpath.background.uvek_quality import load_uvek_quality_review, reviewed_recipe_alternatives
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.migrations.resources import load_uvek_technosphere_resource
from brightpath.models import InventoryDocument
from scripts.review_clic_copper_powder import COPPER_POWDER, reviewed_copper_powder

BUYERS = {
    4505: (6706, 0.0006932181911665129),
    4632: (6833, 0.0002079765886877985),
    4923: (7124, 0.002710392332746242),
    4944: (7145, 0.06777291661490817),
    4959: (7160, 0.001955757800816448),
    5032: (7233, 0.0002677520759067847),
}
RULE = "bp-1dcdeeb013b32a77"
FIELDS = ("name", "reference product", "location", "unit")


def test_copper_powder_replaces_metal_loss_and_evaporation_once():
    recipe = load_uvek_technosphere_resource()["recipes"][COPPER_POWDER]
    assert recipe == reviewed_copper_powder()
    assert (recipe["location"], recipe["unit"]) == ("GB", "kilogram")
    supplies = {e["name"]: e["amount"] for e in recipe["inputs"] if e["type"] == "technosphere"}
    releases = [e for e in recipe["inputs"] if e["type"] == "biosphere"]
    assert (len(supplies), len(releases), len(recipe["inputs"])) == (7, 4, 11)
    dust = {e["categories"][1]: e["amount"] for e in releases if e["name"] == "Copper ion"}
    assert dust == pytest.approx(
        {"non-urban air or from high stacks": 134 / 3_500_000, "urban air close to ground": 294 / 8_000_000}
    )
    copper = 1 + sum(dust.values())
    assert supplies["Copper, secondary, at refinery"] == pytest.approx(0.95 * copper)
    assert supplies["Copper, primary, at refinery"] == pytest.approx(0.05 * copper)
    assert supplies["Electricity, medium voltage, at grid"] == pytest.approx(0.36 * copper + 217 / 2520 + 0.0432)
    water = 0.72 + 1 / 24
    assert supplies["Tap water, water balance according to MoeK 2013, at user"] == pytest.approx(water)
    (evaporation,) = [e for e in releases if e["name"] == "Water"]
    assert evaporation["unit"] == "cubic meter"
    assert evaporation["amount"] * 1000 == pytest.approx(water)
    assert supplies["Heat, natural gas, at industrial furnace 1MW"] == pytest.approx(5 * 0.95 / 24)
    charcoal = supplies["Charcoal, at plant"]
    assert charcoal == pytest.approx(copper * 0.01)
    assert supplies["Disposal, wood ash mixture, pure, 0% water, to sanitary landfill"] == pytest.approx(
        charcoal * 0.03
    )
    (biogenic,) = [e for e in releases if e["name"] == "Carbon dioxide, non-fossil"]
    assert biogenic["amount"] * 12.011 / 44.01 == pytest.approx(charcoal * 0.75)


@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_ronnskar_purchases_use_one_powder_helper_only_at_the_six_reviewed_doses(version):
    notes = json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes())["reviewed_supplier_intent_notes"]
    (note,) = [
        row
        for row in notes
        if row["archived_identity"] == ["chemical production, inorganic", "chemical, inorganic", "GLO", "kilogram"]
        and {link["consumer_id"] for link in row["links"]} == set(BUYERS)
    ]
    decision = load_uvek_quality_review()["decisions"][RULE]
    assert decision["confidence"] == "medium"
    assert "foregrounds" not in decision and decision["preserve_base_for_other_foregrounds"]
    assert decision["witnesses"]["target"]["identity"][0] == "Chemicals inorganic, at plant"
    alternatives = [scope for scope in reviewed_recipe_alternatives(decision) if scope["recipe_id"] == COPPER_POWDER]
    assert len(alternatives) == len(note["links"]) == len(BUYERS)
    purchase = dict(zip(FIELDS, note["archived_identity"], strict=True))
    datasets = []
    for link in note["links"]:
        publication, amount = BUYERS[link["consumer_id"]]
        assert (link["consumer_publication"], link["exchange_index"], link["archived_amount"]) == (
            publication,
            27,
            amount,
        )
        assert link["archived_comment"] is None
        owner = link["runtime_owner"]
        (alias,) = link["runtime_code_aliases"]
        (scope,) = [s for s in alternatives if s["foregrounds"][0]["code"] == owner["code"]]
        assert scope["confidence"] == "medium"
        assert len(scope["foregrounds"]) == 1
        assert scope["runtime_foreground_codes"] == {alias: owner["code"]}
        assert scope["exchange_match"] == {"amount": amount, "comment": None}
        identity = dict(zip(FIELDS, owner["identity"], strict=True))
        datasets.append(
            {
                **identity,
                "code": owner["code"] if version == "3.10" else alias,
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {**purchase, "type": "technosphere", "amount": amount},
                ],
            }
        )
    biosphere = BiosphereProfile("ecoinvent", "3.10")
    source = BackgroundContext(TechnosphereProfile("ecoinvent", version, "cutoff"), biosphere)
    target = BackgroundContext(UVEK_IMPORT_TARGET, biosphere)
    original = deepcopy(datasets)
    doc = InventoryDocument(data=datasets, context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = replace(MigrationPolicy.strict(), on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, target, provider, policy)
    assert result.succeeded, result.report.to_json()
    *buyers, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == COPPER_POWDER
    for before, after in zip(original, buyers, strict=True):
        production, demand = after["exchanges"]
        assert production["amount"] == 1
        assert demand["input"][1] == helper["code"]
        assert demand["amount"] == before["exchanges"][1]["amount"]
    assert doc.data == original
    assert execute_background_migration(result.value, target, provider, policy).value.data == result.value.data

    ordinary = deepcopy(original[0])
    ordinary["code"] = "ordinary-buyer"
    ordinary["name"] = ordinary["exchanges"][0]["name"] = "Ordinary chemical buyer"
    generic = execute_background_migration(doc.replace(data=[ordinary]), target, provider, policy)
    assert generic.succeeded, generic.report.to_json()
    (consumer,) = generic.value.data
    assert consumer["exchanges"][1]["name"] == "Chemicals inorganic, at plant"
    assert consumer["exchanges"][1]["amount"] == ordinary["exchanges"][1]["amount"]

    # Another buyer's dose and an exact duplicate must both block the entire import.
    for changes in (
        {"code": "unreviewed-owner"},
        {"comment": "A different use"},
        {"amount": original[1]["exchanges"][1]["amount"]},
        {"amount": -original[0]["exchanges"][1]["amount"]},
        None,
    ):
        altered = deepcopy(original)
        exchanges = altered[0]["exchanges"]
        if changes and "code" in changes:
            altered[0].update(changes)
        elif changes:
            exchanges[1].update(changes)
        else:
            exchanges.append(exchanges[1].copy())
        wrong = doc.replace(data=altered)
        failed = execute_background_migration(wrong, target, provider, MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is wrong and not failed.report.changes
        assert any(issue.details.get("rule_id") == RULE for issue in failed.report.issues)
    assert doc.data == original
