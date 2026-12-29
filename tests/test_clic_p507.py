"""Check mass balance and exchange-level limits of the public P507 supply."""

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
from scripts.audit_clic_uvek_2025 import reviewed_helper_provenance, unreviewed_recipe_roots
from scripts.review_clic_p507 import ALCOHOL, EXTRACTANT, reviewed_p507_recipes

CASES = {
    4781: (6982, 6, 0.002, "bp-7ef361e0dafa8736"),
    4452: (6653, 11, 0.001732022222222222, "bp-1d21220403ae07ee"),
    4447: (6648, 28, 0.0012, "bp-1d21220403ae07ee"),
}
FIELDS = ("name", "reference product", "location", "unit")


def test_p507_packaged_models_reproduce_public_balances_and_preserve_provenance():
    resource = load_uvek_technosphere_resource()
    models = reviewed_p507_recipes()
    assert {key: resource["recipes"][key] for key in models} == models
    assert set(models) == {EXTRACTANT, ALCOHOL}
    approved = reviewed_helper_provenance(resource)
    assert all(approved[key] == "uvek_or_public" for key in models)
    damaged = deepcopy(models[ALCOHOL])
    damaged["inputs"][0]["amount"] *= 2
    altered = {**resource, "recipes": {**resource["recipes"], ALCOHOL: damaged}}
    assert set(models) <= unreviewed_recipe_roots(altered, reviewed_helper_provenance(altered))

    precursor, *remaining = models[EXTRACTANT]["inputs"]
    assert precursor == {"recipe": ALCOHOL, "amount": 0.94711}
    reagents = {item["name"]: item["amount"] for item in remaining if item["type"] == "technosphere"}
    assert reagents["Phosphorous chloride, at plant"] == pytest.approx(4959.6 / 10000)
    # UVEK counts active kilograms, even though it names the solution concentration.
    caustic = "Sodium hydroxide, 50% in H2O, membrane cell, at plant"
    assert reagents[caustic] == pytest.approx(0.6889 * 0.48)
    assert reagents["Electricity, medium voltage, at grid"] == pytest.approx(0.99342)
    assert reagents["Heat, hard coal, at cogen, allocation exergy"] == pytest.approx(12.3915)
    # Only condensate leaves the shared water loop for further treatment.
    treated = reagents["Treatment, sewage, to wastewater treatment, class 1"]
    assert treated * 1000 == pytest.approx((507.34 - 25.37 - 416.19) * 260.91 / 507.34 * 330 / 10000)
    assert not any(word in name.lower() for name in reagents for word in ("kerosene", "acid", "salt"))
    alcohol = {e["name"]: e["amount"] for e in models[ALCOHOL]["inputs"]}
    assert alcohol[caustic] * 10000 == pytest.approx(8.8, abs=0.005)
    assert alcohol["Propylene, at plant"] == pytest.approx(1.181 * 0.594)
    assert not any(name.startswith(("Hydrogen,", "Oxygen,", "Carbon monoxide,")) for name in alcohol)
    # Converted coal carbon and propylene carbon leave in alcohol or CO2, with no storage credit.
    carbon_in = alcohol["Hard coal supply mix"] * 0.661 * 0.98 + alcohol["Propylene, at plant"] * 36.033 / 42.081
    carbon_out = 8 * 12.011 / 130.231 + alcohol["Carbon dioxide, fossil"] * 12.011 / 44.01
    assert carbon_in == pytest.approx(carbon_out)


@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_three_p507_purchases_share_one_supply_and_reject_other_uses(version):
    proof = json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes())
    decisions = load_uvek_quality_review()["decisions"]
    datasets = []
    for record, (publication, index, amount, key) in CASES.items():
        ((note, link),) = [
            (note, link)
            for note in proof["reviewed_supplier_intent_notes"]
            for link in note["links"]
            if link["consumer_id"] == record and link["exchange_index"] == index
        ]
        assert link["consumer_publication"] == publication
        assert link.get("archived_amount", note.get("archived_amount")) == amount
        owner = link["runtime_owner"]
        (alias,) = link["runtime_code_aliases"]
        decision = decisions[key]
        assert decision["confidence"] == "medium"
        if key == "bp-1d21220403ae07ee":
            assert "foregrounds" not in decision and decision["preserve_base_for_other_foregrounds"]
            assert decision["witnesses"]["target"]["identity"][0] == "Chemicals inorganic, at plant"
        else:
            assert {owner["code"], alias}.isdisjoint(fg["code"] for fg in decision["foregrounds"])
        (scope,) = [
            entry
            for entry in reviewed_recipe_alternatives(decision)
            if entry["recipe_id"] == EXTRACTANT and entry["foregrounds"][0]["code"] == owner["code"]
        ]
        assert scope["runtime_foreground_codes"] == {alias: owner["code"]}
        assert scope["confidence"] == "medium"
        assert scope["exchange_match"] == {"amount": amount, "comment": link["archived_comment"]}
        identity = dict(zip(FIELDS, owner["identity"], strict=True))
        purchase = dict(zip(FIELDS, note["archived_identity"], strict=True))
        datasets.append(
            {
                **identity,
                "code": owner["code"] if version == "3.10" else alias,
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {**purchase, "type": "technosphere", **scope["exchange_match"]},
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
    assert len(result.value.data) == 5
    helpers = {d["brightpath_conversion"]["recipe_id"]: d for d in result.value.data[3:]}
    assert set(helpers) == {EXTRACTANT, ALCOHOL}
    extractant = helpers[EXTRACTANT]
    (precursor,) = [
        link
        for link in extractant["exchanges"]
        if link["type"] == "technosphere" and all(link[field] == helpers[ALCOHOL][field] for field in FIELDS)
    ]
    assert precursor["amount"] == 0.94711
    for before, after in zip(original, result.value.data[:3], strict=True):
        demand = after["exchanges"][1]
        assert demand["input"][1] == extractant["code"]
        assert demand["amount"] == before["exchanges"][1]["amount"]
        assert before["exchanges"][1]["comment"] in demand["comment"]
    assert doc.data == original
    assert execute_background_migration(result.value, target, provider, policy).value.data == result.value.data

    for i, (_, _, _, rule_id) in enumerate(CASES.values()):
        for changes in (
            {"code": "unreviewed-owner"},
            {"comment": "Other reagent"},
            {"amount": 0.0006},
            {"amount": -original[i]["exchanges"][1]["amount"]},
            None,
        ):
            altered = deepcopy(original)
            exchanges = altered[i]["exchanges"]
            if changes and "code" in changes:
                altered[i].update(changes)
            elif changes:
                exchanges[1].update(changes)
            else:
                exchanges.append(exchanges[1].copy())
            wrong = doc.replace(data=altered)
            failed = execute_background_migration(wrong, target, provider, MigrationPolicy.permissive())
            assert not failed.succeeded and failed.value is wrong and not failed.report.changes
            assert any(issue.details.get("rule_id") == rule_id for issue in failed.report.issues)
    assert doc.data == original
