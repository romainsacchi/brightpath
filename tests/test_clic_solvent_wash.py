"""Keep each spent solvent treatment specific to the reviewed mass balance."""

import json
from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_solvent_wash import (
    QAPS_SOLVENT,
    RAM_WASH,
    RULE,
    reviewed_qaps_solvent,
    reviewed_ram_wash,
    wash_inputs,
)


def test_ram_wash_balance_keeps_the_existing_allocation_and_air_releases():
    helper = load_uvek_technosphere_resource()["recipes"][RAM_WASH]
    assert helper == reviewed_ram_wash()
    volume = 0.00021134427
    rows = {e["name"]: e["amount"] * volume for e in helper["inputs"]}
    acetone = (78.4 - 1.57) * 0.769 / 1000
    water = (200 - 2) * 0.769 / 1000
    assert rows["Process-specific burdens, hazardous waste incineration plant"] == pytest.approx(acetone + water)
    assert rows["Hazardous waste incineration plant"] * 20e6 * 40 == pytest.approx(acetone + water)
    oxidised = (acetone - rows["Acetone"]) / 58.08
    assert rows["Carbon monoxide, fossil"] / 28.01 + rows["Carbon dioxide, fossil"] / 44.009 == pytest.approx(
        3 * oxidised
    )
    assert rows["Water"] * 1000 == pytest.approx(water + 3 * oxidised * 18.015)
    assert rows["Carbon dioxide, fossil"] == pytest.approx(0.13429, abs=1e-5)
    oil = "Light fuel oil, burned in boiler 100kW, non-modulating"
    assert rows[oil] == pytest.approx((10 - 6.214) * (acetone + water), abs=2e-5)
    assert oil not in {e["name"] for e in wash_inputs(energy_basis=0)}


def test_ram_wash_requires_both_discharges_and_the_published_balance():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        row
        for row in proof["reviewed_supplier_intent_notes"]
        if any((entry["consumer_id"], entry["exchange_index"]) == (4009, 24) for entry in row["links"])
    ]
    (link,) = review["links"]
    decision = load_uvek_quality_review()["decisions"][RULE]
    (wash,) = [item for item in decision["recipe_alternative"] if item["recipe_id"] == RAM_WASH]
    assert decision["confidence"] == "medium"
    assert wash["reason"] == review["basis"] == reviewed_ram_wash()["rationale"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    raw = dict(zip(audit.FIELDS, review["archived_identity"], strict=True))
    discharge = {**raw, "type": "technosphere", **wash["exchange_match"]}
    assert discharge["amount"] == review["archived_amount"] == -0.00021134427
    purchase, solvent, chiller, vapour, emitted, other = wash["required_inputs"]
    assert purchase["amount"] - vapour["amount"] * 1000 == pytest.approx(0.152262)
    assert solvent["amount"] - emitted["amount"] == pytest.approx(0.05908227)
    assert other["amount"] == pytest.approx(0.23e-6 * 0.769)
    rows = [chiller, discharge, purchase, solvent, vapour, emitted, other]
    production = {**identity, "type": "production", "amount": 0.01}
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)

    def document(items):
        return audit.document([{**identity, "code": code, "exchanges": [production, *items]}], source)

    for code in (owner["code"], *link["runtime_code_aliases"]):
        doc = document(deepcopy(rows))
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        assert doc.data == document(rows).data
        parent, *helpers = result.value.data
        destinations = {d["code"]: d["brightpath_conversion"]["recipe_id"] for d in helpers}
        cool, wash_row = parent["exchanges"][1:3]
        assert destinations[cool["input"][1]] == "clic-municipal-wastewater-treatment-class-4-plant-gate"
        assert destinations[wash_row["input"][1]] == RAM_WASH
        assert (cool["amount"], wash_row["amount"]) == (0.0000210706, 0.00021134427)
        assert [r["amount"] for r in parent["exchanges"][-3:]] == [r["amount"] for r in rows[-3:]]
        assert (
            audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY).value.data
            == result.value.data
        )

    variants = [rows[1:], [*rows, discharge], [*rows, vapour], [*rows, {**other, "amount": 0.01}]]
    for i, row in enumerate(rows):
        revised = rows.copy()
        revised[i] = {**row, "amount": row["amount"] * 2}
        variants.append(revised)
    for change in ({"comment": "different wash"}, {"formula": "x"}, {"scale": 1}):
        variants.append([chiller, {**discharge, **change}, *rows[2:]])
    for items in variants:
        doc = document(items)
        failed = audit.execute_background_migration(doc, audit.TARGET, provider, MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is doc and not failed.report.changes
        assert any(issue.details.get("rule_id") == RULE for issue in failed.report.issues)


def test_qaps_spent_solvent_balances_carbon_and_nitrogen_without_repeating_plant_emissions():
    helper = load_uvek_technosphere_resource()["recipes"][QAPS_SOLVENT]
    assert helper == reviewed_qaps_solvent()
    rows = {e["name"]: e["amount"] * 0.0082 for e in helper["inputs"]}
    mass = rows["Process-specific burdens, hazardous waste incineration plant"]
    assert mass == pytest.approx(8.2329)
    assert rows["Hazardous waste incineration plant"] * 20e6 * 40 == pytest.approx(mass)
    ammonia = rows["Ammonia, liquid, at regional storehouse"] + 0.000369 * mass
    assert ammonia == pytest.approx(0.0034 * mass)
    nox = rows["Nitrogen oxides"] + 0.000181 * mass
    assert nox == pytest.approx(96.72e-6 * 103.319, rel=1e-5)
    destroyed = (mass - rows["N,N-Dimethylformamide"]) / 73.094
    assert rows["Carbon dioxide, fossil"] / 44.009 + rows["Carbon monoxide, fossil"] / 28.01 == pytest.approx(
        3 * destroyed
    )
    nitrogen = rows["Nitrogen"] / 14.007 + nox / 46.005 + 2 * rows["Dinitrogen monoxide"] / 44.013
    reacted = (ammonia - 1e-5 * mass) / 17.031
    assert nitrogen == pytest.approx(destroyed + reacted)
    assert rows["Water"] * 1000 / 18.015 == pytest.approx(3.5 * destroyed + 1.5 * reacted)


def test_qaps_solvent_requires_the_chloride_film_purchases_and_both_air_releases():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        row
        for row in proof["reviewed_supplier_intent_notes"]
        if any((link["consumer_id"], link["exchange_index"]) == (1374, 9) for link in row["links"])
    ]
    (link,) = review["links"]
    decision = load_uvek_quality_review()["decisions"][RULE]
    (scope,) = [item for item in decision["recipe_alternative"] if item["recipe_id"] == QAPS_SOLVENT]
    assert decision["confidence"] == "medium"
    assert review["basis"] == scope["reason"] == reviewed_qaps_solvent()["rationale"]
    (owner,) = scope["foregrounds"]
    assert link["runtime_owner"] == {**owner, "source_version": "3.9"}
    assert scope["exchange_match"] == {"amount": -0.0082, "comment": None}
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    raw = dict(zip(audit.FIELDS, review["archived_identity"], strict=True))
    discharge = {**raw, "type": "technosphere", **scope["exchange_match"]}
    polymer, solvent, ethanol, amine, vapour, excess, electricity = scope["required_inputs"]
    assert polymer["amount"] + amine["amount"] - excess["amount"] == pytest.approx(1)
    assert solvent["amount"] == 8.2329 and electricity["amount"] == 3
    assert ethanol["amount"] == vapour["amount"] == 1.5904
    rows = [
        vapour,
        excess,
        {**identity, "type": "production", "amount": 1},
        polymer,
        solvent,
        ethanol,
        amine,
        electricity,
        discharge,
    ]
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    foreground = {audit._identity(polymer)}

    def convert(code, items):
        ds = {**identity, "code": code, "exchanges": deepcopy(items)}
        doc = audit.document([ds], source)
        result = audit.execute_background_migration(
            doc, audit.TARGET, provider, MigrationPolicy.permissive(), foreground
        )
        assert doc.data[0]["exchanges"] == items
        return doc, result

    for code in (owner["code"], *link["runtime_code_aliases"]):
        _, result = convert(code, rows)
        assert result.succeeded, result.report.to_json()
        parent, *helpers = result.value.data
        (treatment,) = [h for h in helpers if h["brightpath_conversion"]["recipe_id"] == QAPS_SOLVENT]
        demand = parent["exchanges"][-1]
        assert demand["amount"] == 0.0082 and demand["input"][1] == treatment["code"]
        assert [x["amount"] for x in parent["exchanges"] if x["type"] == "biosphere"] == [1.5904, 0.3534]

    for marker in [*scope["required_inputs"], discharge]:
        for items in ([{**r, "amount": r["amount"] * 2} if r is marker else r for r in rows], [*rows, marker]):
            doc, result = convert(owner["code"], items)
            assert not result.succeeded and result.value is doc and not result.report.changes
            assert any(issue.details.get("rule_id") == RULE for issue in result.report.issues)
