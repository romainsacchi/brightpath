"""Validate the exact SHIFT6m commercial acrolein purchase and its material balance."""

import json
from copy import deepcopy

import pytest

from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_acrolein import ACROLEIN, RULE, reviewed_acrolein, reviewed_quinoline_acrolein

OWNER = "3c15bd6d1d9955ffab04c149ea47a46b"
ALIAS = "clic-7cb100c714ec419392048adcd2c0edfa"
AMOUNT = 0.5862


def test_delivered_acrolein_has_only_public_or_native_precursors_and_valid_flows():
    resource = audit.load_uvek_technosphere_resource()
    recipe = resource["recipes"][ACROLEIN]
    assert recipe == reviewed_acrolein() == reviewed_quinoline_acrolein()["recipe"]
    provenance = audit.reviewed_helper_provenance(resource)
    assert provenance[ACROLEIN] == "uvek_or_public"
    assert ACROLEIN not in audit.unreviewed_recipe_roots(resource, provenance)
    provider = audit.PackageCatalogProvider()
    supplies = provider.load_technosphere(audit.UVEK_IMPORT_TARGET).identities
    biosphere = provider.load_biosphere(audit.OUTPUT_BIOSPHERE).identities
    for entry in recipe["inputs"]:
        assert entry["amount"] > 0
        if "recipe" in entry:
            assert provenance[entry["recipe"]] == "uvek_or_public"
        elif entry["type"] == "technosphere":
            assert audit._identity(entry) in supplies
        else:
            assert (entry["name"], tuple(entry["categories"]), entry["unit"]) in biosphere
    assert "CC BY 4.0" in recipe["rationale"]
    assert any("147b2e556f090af3690f60ad8bde6ba5cdd536af" in source for source in recipe["evidence"])


def test_recovered_heat_support_fuel_and_controlled_releases_are_counted_once():
    inputs = reviewed_acrolein()["inputs"]
    per_hour = 7500.01
    flows = {(e["name"], tuple(e.get("categories", []))): e["amount"] * per_hour for e in inputs if "name" in e}
    assert len(flows) == len(inputs) - 2
    # 8,000 operating hours a year, 25 years, scaled to the 50 kt/year reference.
    assert flows["Chemical plant, organics", ()] * 8000 * 25 == pytest.approx((60_000.08 / 50_000) ** 0.6)
    assert flows["Propylene, at plant", ()] == pytest.approx(6376.66 + 0.3735 * 11.25)
    assert flows["Natural gas, high pressure, at consumer", ()] == pytest.approx(403.82 * 50)
    assert flows["Steam, for chemical processes, at plant", ()] == pytest.approx(
        3193.62 + 1070.3 * 3.6 / 2.75 + 2.55 * 11.25
    )
    stack = ("air", "non-urban air or from high stacks")
    ground = ("air", "urban air close to ground")
    displaced_vapour = 274 * 101325 / 760 * (per_hour / 840) * 0.056064 / (8.31446 * 298.15)
    assert flows["Carbon dioxide, fossil", stack] == pytest.approx(
        3939.495761 + displaced_vapour * 0.999 * 3 * 44.0095 / 56.064
    )
    assert flows["Acrolein", stack] / per_hour == pytest.approx(13.9286e-6, rel=1e-5)
    assert flows["Acrolein", ground] == pytest.approx(0.09708802429 * 305.4 / 656.3)
    assert flows["Acrolein", ("water",)] == pytest.approx(1889.52 * 0.000010292 * 0.20)
    assert flows["Acetic acid", ("water",)] == pytest.approx(1889.52 * 0.001641949 * 0.01)
    assert flows["COD, Chemical Oxygen Demand", ("water", "surface water")] == pytest.approx(
        1889.52 * 0.001407395 * 0.01 * 96 / 72.063
    )
    tower_water = flows["Tap water, water balance according to MoeK 2013, at user", ()]
    tower_evaporation = flows["Water", ("air",)] * 1000 - 5514.415318
    tower_purge = flows["Water", ("water",)] * 1000 - 1889.52 * 0.996940363
    assert tower_water == pytest.approx(tower_evaporation + tower_purge, abs=0.02)
    assert flows["Treatment, sewage, unpolluted, to wastewater treatment, class 3", ()] == pytest.approx(
        (1889.52 + tower_purge) / 1000
    )


@pytest.mark.parametrize("code", (OWNER, ALIAS))
def test_acrolein_only_migrates_the_recorded_shift6m_demand(code):
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((note, link),) = [
        (note, link)
        for note in proof["reviewed_supplier_intent_notes"]
        for link in note["links"]
        if link["consumer_id"] == 4055 and link["exchange_index"] == 5
    ]
    assert link["consumer_publication"] == 6256
    assert note["archived_amount"] == AMOUNT
    assert link["runtime_code_aliases"] == [ALIAS]
    assert link["runtime_owner"]["code"] == OWNER
    assert note["archived_identity"] == ["market for acrolein", "acrolein", "GLO", "kilogram"]
    decision = audit.load_uvek_quality_review()["decisions"][RULE]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    (scope,) = audit.reviewed_recipe_alternatives(decision)
    assert scope["foregrounds"] == [{"code": OWNER, "identity": link["runtime_owner"]["identity"]}]
    assert scope["runtime_foreground_codes"] == {ALIAS: OWNER}
    assert scope["exchange_match"] == {"amount": AMOUNT, "comment": link["archived_comment"]}
    assert scope["recipe_id"] == ACROLEIN
    assert scope["reason"] == note["basis"] == reviewed_quinoline_acrolein()["reason"]
    owner = dict(zip(audit.FIELDS, link["runtime_owner"]["identity"], strict=True))
    reagent = dict(zip(audit.FIELDS, note["archived_identity"], strict=True))
    data = [
        {
            **owner,
            "code": code,
            "exchanges": [
                {**owner, "type": "production", "amount": 0.8},
                {**reagent, "type": "technosphere", "database": link["archived_database"], **scope["exchange_match"]},
            ],
        }
    ]
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    doc = audit.document(data, source)
    original = deepcopy(data)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    parent, *helpers = result.value.data
    assert parent["exchanges"][0]["amount"] == 0.8
    by_id = {row["brightpath_conversion"]["recipe_id"]: row for row in helpers}
    assert set(by_id) == {
        ACROLEIN,
        "clic-reformer-technical-molybdenum-oxide",
        "clic-dry-magnetite-for-ammonia-catalysts",
    }
    purchase = parent["exchanges"][1]
    assert purchase["input"][1] == by_id[ACROLEIN]["code"] and purchase["amount"] == AMOUNT
    assert purchase["comment"].startswith(link["archived_comment"])
    assert data == original == doc.data
    repeat = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
    assert repeat.succeeded and repeat.value.data == result.value.data
    for change in ({"code": "other"}, {"amount": -AMOUNT}, {"amount": 0.586}, {"comment": None}, None):
        data = deepcopy(original)
        if change is None:
            data[0]["exchanges"].append(data[0]["exchanges"][1].copy())
        elif "code" in change:
            data[0].update(change)
        else:
            data[0]["exchanges"][1].update(change)
        other = doc.replace(data=data)
        before = deepcopy(other.data)
        failed = audit.execute_background_migration(other, audit.TARGET, provider, audit.MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is other and not failed.report.changes
        assert any(i.details.get("rule_id") == RULE for i in failed.report.issues)
        assert other.data == before
