"""Constrain the R-132b residue treatment to the exact sodium-ion batch."""

from copy import deepcopy
import json

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_r132b import (
    BATCH_VOLUME,
    R132B_WASTE,
    RULE,
    residue_loads,
    reviewed_r132b_waste,
    treatment_inputs,
)


def test_r132b_balances_the_acid_and_organic_loads_once():
    helper = load_uvek_technosphere_resource()["recipes"][R132B_WASTE]
    assert helper == reviewed_r132b_waste()
    loads = residue_loads()
    assert sum(loads.values()) == pytest.approx(1.302)
    assert loads["hydrogen_fluoride"] == pytest.approx(0.44153, abs=1e-5)
    assert loads["hydrogen_chloride"] == pytest.approx(0.586315, abs=1e-5)
    tce = loads["trichloroethylene"]
    assert tce == pytest.approx(0.057155, abs=1e-5)
    for moisture in (0.46, 0.50, 0.65):
        inputs = treatment_inputs(cake_water=moisture)
        by_name = {e["name"]: e["amount"] * BATCH_VOLUME for e in inputs}
        assert all(q > 0 for q in by_name.values())
        assert "Treatment, sewage, to wastewater treatment, class 3" not in by_name
        assert by_name["Process-specific burdens, hazardous waste incineration plant"] == pytest.approx(tce)
        assert by_name["Natural gas, burned in industrial furnace 1MW"] + 0.2 * tce == pytest.approx(
            11_181 * 48 * tce / 78_270
        )
        assert by_name["Trichloroethylene"] + by_name["Carbon dioxide, fossil"] * 131.38 / 88.018 == pytest.approx(tce)
        lime = by_name["Lime, hydrated, loose, at plant"] / 74.092
        soda = by_name["Sodium hydroxide, 50% in H2O, membrane cell, at plant"] / 39.997
        fluoride = loads["hydrogen_fluoride"] / 20.006
        chlorine = (loads["hydrogen_chloride"] - by_name["Hydrochloric acid"]) / 36.458
        chlorine += 3 * (tce - by_name["Trichloroethylene"]) / 131.38
        assert 2 * lime + soda == pytest.approx(fluoride + chlorine)
        solids = by_name["Disposal, hazardous waste, 0% water, to underground deposit"]
        assert solids == pytest.approx(78.074 * fluoride / 2 + (chlorine - soda) * 110.978 / 2 + soda * 58.44)
        water = sum(e["amount"] * BATCH_VOLUME * 1000 for e in inputs if e["name"] == "Water")
        fresh = by_name["Water, deionised, water balance according to MoeK 2013, at plant"]
        assert water == pytest.approx(
            loads["water"]
            + fresh
            + soda * 39.997
            + (fluoride + chlorine - (tce - by_name["Trichloroethylene"]) / 131.38) * 18.015
        )
    for k in ("acid_fraction", "organic_fraction", "acid_strength", "cake_water"):
        with pytest.raises(ValueError):
            treatment_inputs(**{k: 0})


def test_r132b_no_fallback_to_sewage_for_another_batch():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        r
        for r in proof["reviewed_supplier_intent_notes"]
        if any((i["consumer_id"], i["exchange_index"]) == (1330, 4) for i in r["links"])
    ]
    (link,) = review["links"]
    d = load_uvek_quality_review()["decisions"][RULE]
    alt = d["recipe_alternative"]
    assert d["confidence"] == "medium" and alt["recipe_id"] == R132B_WASTE
    assert alt["reason"] == review["basis"] == reviewed_r132b_waste()["rationale"]
    owner = link["runtime_owner"]
    assert all(fg["code"] != owner["code"] for fg in d["foregrounds"])
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    raw = dict(zip(audit.FIELDS, review["archived_identity"], strict=True))
    assert link["archived_amount"] == -BATCH_VOLUME
    demand = {**raw, "type": "technosphere", "amount": -BATCH_VOLUME}
    assert [e["amount"] for e in alt["required_inputs"]] == [1.1, 2.2, 7.6, 0.22]
    data = {
        **identity,
        "exchanges": [{**identity, "type": "production", "amount": 2.2}, demand, *alt["required_inputs"]],
    }
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.9", "cutoff"), audit.OUTPUT_BIOSPHERE)
    for code in (owner["code"], *link["runtime_code_aliases"]):
        expected = {**data, "code": code}
        doc = audit.document([deepcopy(expected)], source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        assert doc.data == [expected]
        parent, *helpers = result.value.data
        (treatment,) = [x for x in helpers if x["brightpath_conversion"]["recipe_id"] == R132B_WASTE]
        assert parent["exchanges"][0]["amount"] == 2.2
        assert parent["exchanges"][1]["input"][1] == treatment["code"]
        assert parent["exchanges"][1]["amount"] == BATCH_VOLUME
        assert (
            audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY).value.data
            == result.value.data
        )
        for j in range(1, 6):
            other = deepcopy(expected)
            other["exchanges"][j]["amount"] *= 2
            other_doc = audit.document([other], source)
            refused = audit.execute_background_migration(
                other_doc, audit.TARGET, provider, MigrationPolicy.permissive()
            )
            assert not refused.succeeded and refused.value is other_doc and not refused.report.changes
            assert any(x.details.get("rule_id") == RULE for x in refused.report.issues)
