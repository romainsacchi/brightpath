"""Keep aircraft ionomer feed separate from the PTFE refrigerant loss."""

import json
from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_tfe import TFE, reviewed_tfe_monomer


def test_tfe_integrates_the_precursor_once_and_stops_before_polymerisation():
    resource = load_uvek_technosphere_resource()
    recipe = resource["recipes"][TFE]
    assert recipe == reviewed_tfe_monomer()
    provenance = audit.reviewed_helper_provenance(resource)
    assert provenance[TFE] == "uvek_or_public"
    assert TFE not in audit.unreviewed_recipe_roots(resource, provenance)
    inputs = recipe["inputs"]
    assert all(row["amount"] > 0 for row in inputs)
    supplies = {x["name"]: x["amount"] for x in inputs if x["type"] == "technosphere"}
    flows = {(x["name"], x["categories"][0]): x["amount"] for x in inputs if x["type"] == "biosphere"}
    assert len(supplies) + len(flows) == len(inputs)
    assert "Chlorodifluoromethane, at plant" not in supplies
    assert "Tetrafluoroethylene, at plant" not in supplies
    assert ("1,1,1,2-Tetrafluoroethane", "air") not in flows
    feed = supplies["Trichloromethane, at plant"] / 1.6
    assert feed == pytest.approx(1.78)
    assert supplies["Hydrogen fluoride, at plant"] == pytest.approx(0.55 * feed)
    assert flows["Trifluoromethane", "air"] == pytest.approx(0.0019 * feed)
    assert flows["Chlorodifluoromethane", "air"] == pytest.approx(0.0025 * feed)
    assert flows["Nitrogen", "air"] == supplies["Nitrogen, liquid, at plant"]
    output = 25_000_000 / feed
    assert (flows["Difluoromethane", "air"] + flows["Pentafluoroethane", "air"]) * output == pytest.approx(700)
    assert flows["Chloride", "water"] * output == pytest.approx(597694)
    assert flows["Water, river", "natural resource"] + 139249 / output == pytest.approx(
        flows["Water", "air"] + flows["Water", "water"]
    )
    assert 3 < supplies["Electricity, medium voltage, at grid"] < 3.5
    assert 8 < supplies["Natural gas, burned in industrial furnace 1MWth"] < 9
    assert "PFC-318" in recipe["rationale"]


@pytest.mark.parametrize("consumer", [4283, 4301])
def test_tfe_requires_the_exact_aircraft_purchase_and_paired_air_release(consumer):
    rule = "bp-18d0fd79bfe6791b"
    decision = load_uvek_quality_review()["decisions"][rule]
    assert decision["confidence"] == "medium" and decision["foregrounds"]
    reviews = json.loads(audit.FOREGROUND_RENAMES.read_bytes())["background_supplier_corrections"]
    (review,) = [
        row
        for row in reviews
        if any(link["consumer_id"] == consumer and link["exchange_index"] == 49 for link in row["links"])
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    purchase = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "database": link["archived_database"],
        "amount": review["archived_amount"],
        "comment": link["archived_comment"],
    }
    production = {**identity, "type": "production", "amount": 1}
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    (monomer, amount), (gas, emitted) = link["supplier_split"]
    for code in [owner["code"], *link["runtime_code_aliases"]]:
        data = {**identity, "code": code, "exchanges": [production, purchase]}
        doc = audit.document([deepcopy(data)], source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        assert doc.data == [data]
        converted, helper = result.value.data
        assert helper["brightpath_conversion"]["recipe_id"] == TFE
        _, feed, loss = converted["exchanges"]
        assert feed["input"][1] == helper["code"] and feed["amount"] == amount
        assert loss["name"] == gas[0] and loss["amount"] == emitted and tuple(loss["categories"]) == ("air",)
        assert (
            audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY).value.data
            == result.value.data
        )

    corrected = {**purchase, **dict(zip(audit.FIELDS, monomer, strict=True)), "amount": amount}
    air = {"name": gas[0], "categories": tuple(gas[1]), "unit": gas[2], "type": "biosphere", "amount": emitted}
    for code, rows in [
        (owner["code"], [corrected]),
        (owner["code"], [corrected, {**air, "amount": 2 * emitted}]),
        (owner["code"], [corrected, air, air]),
        (owner["code"], [{**corrected, "amount": 2 * amount}, air]),
        (owner["code"], [{**corrected, "comment": "different use"}, air]),
        (owner["code"], [corrected, corrected, air]),
        ("unreviewed", [corrected, air]),
    ]:
        doc = audit.document([{**identity, "code": code, "exchanges": [production, *rows]}], source)
        blocked = audit.execute_background_migration(doc, audit.TARGET, provider, MigrationPolicy.permissive())
        assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
        assert any(issue.details.get("rule_id") == rule for issue in blocked.report.issues)
