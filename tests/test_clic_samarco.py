"""Check the identity, quantity and scope of the Germano reagent purchases."""

import json
from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_samarco import COLLECTORS, RULE, reviewed_collectors


def test_samarco_ether_amine_concentrate_and_losses_balance():
    recipe = load_uvek_technosphere_resource()["recipes"][COLLECTORS]
    assert recipe == reviewed_collectors()["recipe"]
    assert all(row["amount"] > 0 and "recipe" not in row for row in recipe["inputs"])
    mass = {row["name"]: row["amount"] for row in recipe["inputs"] if row["unit"] == "kilogram"}
    # Check one kg of concentrate against the two commercial specifications.
    mono = 29.71 / 120.71
    di = 91 / 120.71
    acetate = 0.3 * 60.052 / 0.98
    first = mono / (215.376 + acetate)
    second = di / (300.532 + 2 * acetate)
    assert 56106 * first / mono >= 220
    assert 56106 * 2 * second / di >= 300
    acid = mass["Acetic acid, 98% in H2O, at plant"] / 0.98
    assert acid == pytest.approx((first + 2 * second) * acetate)
    waste = mass["Process-specific burdens, hazardous waste incineration plant"]
    alcohol = mass["Fatty alcohol, petrochemical, at plant"]
    acrylonitrile = mass["Acrylonitrile from Sohio process, at plant"] - mass["Acrylonitrile"]
    hydrogen = mass["Hydrogen production, steam methane reforming of natural gas, 25 bar"]
    assert acid + alcohol + acrylonitrile + hydrogen - waste == pytest.approx(1)
    # Count carbon in the additional alcohol chains and in all discarded nitrile.
    c10 = first / (0.9 * 0.85)
    c12 = second / (0.9 * 0.85 * 0.87 * 0.83)
    assert alcohol == pytest.approx(158.28 * c10 + 186.34 * c12)
    carbon = 10 * c10 + 12 * c12 + 3 * acrylonitrile / 53.064
    assert carbon == pytest.approx(13 * first + 18 * second + mass["Carbon dioxide, fossil"] / 44.0095)
    assert mass["Chloride"] / 35.453 == pytest.approx(mass["Potassium I"] / 39.098 + mass["Sodium I"] / 22.990)
    drum = mass["Steel sheet, uncoated, recycling share 2000 (37% Rec.)"]
    sea = next(x for x in recipe["inputs"] if x["name"] == "Transport, transoceanic container ship")
    assert sea["amount"] == pytest.approx((1 + drum) * 9.342)


def test_samarco_ether_amine_approval_requires_both_distinct_workbook_rows():
    decision = load_uvek_quality_review()["decisions"][RULE]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    scope = decision["recipe_alternative"]
    assert scope["recipe_id"] == COLLECTORS
    (owner,) = scope["foregrounds"]
    powder, liquid = scope["required_inputs"]
    assert powder["name"] == liquid["name"]
    assert "row 19." in powder["comment"] and "row 20." in liquid["comment"]
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((note, link),) = [
        (note, link)
        for note in proof["reviewed_supplier_intent_notes"]
        for link in note["links"]
        if (link["consumer_id"], link["consumer_publication"], link["exchange_index"]) == (4575, 6776, 8)
    ]
    assert note["basis"] == scope["reason"] == reviewed_collectors()["recipe"]["rationale"]
    assert note["archived_amount"] == 0.000121
    assert note["archived_identity"][0] == "market for amine oxides"
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    product = {**identity, "type": "production", "amount": 1}
    collector = dict(zip(audit.FIELDS, note["archived_identity"], strict=True), type="technosphere", amount=0.000121)
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def document(rows, code=owner["code"]):
        return audit.document([{**identity, "code": code, "exchanges": [product, *rows]}], source)

    rows = [collector, powder, liquid]
    for code in [owner["code"], *link["runtime_code_aliases"]]:
        original = document(deepcopy(rows), code)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, [(i.code, i.message) for i in result.report.issues if i.severity.value == "error"]
        assert original.data == document(rows, code).data
        parent, *helpers = result.value.data
        codes = {d["code"]: d["brightpath_conversion"]["recipe_id"] for d in helpers}
        assert {codes[e["input"][1]]: e["amount"] for e in parent["exchanges"][1:]} == {
            COLLECTORS: 0.000121,
            "clic-samarco-dry-flocculant-blend": 3.13e-5,
            "clic-samarco-liquid-coagulant": 1.67e-6,
        }
        again = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
        assert again.succeeded and again.value.data == result.value.data
    for other in (
        document(rows, "unrelated"),
        document([collector]),
        document([collector, powder]),
        document([collector, liquid]),
        document([*rows, collector]),
        document([*rows, powder]),
        document([collector, powder, {**liquid, "comment": powder["comment"]}]),
        document([{**collector, "amount": -0.000121}, powder, liquid]),
        document([{**collector, "amount": 0.00012071}, powder, liquid]),
        document([{**collector, "comment": "surfactant"}, powder, liquid]),
    ):
        failed = audit.execute_background_migration(other, audit.TARGET, provider, MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is other and not failed.report.changes
        assert any(issue.details.get("rule_id") == RULE for issue in failed.report.issues)


def test_samarco_dry_meals_keep_the_crop_split_and_use_internal_gas_once():
    recipes = load_uvek_technosphere_resource()["recipes"]
    inputs = recipes["clic-samarco-flotation-meals"]["inputs"]
    supplies = {row["name"]: row["amount"] for row in inputs if row["type"] == "technosphere"}
    maize = 763 / (763 + 404)
    cassava = 1 - maize
    grain = supplies["Grain maize IP, at farm"]
    assert grain * 0.97 * 0.86 == pytest.approx(0.855 * maize)
    assert supplies["Electricity, medium voltage, at grid"] == pytest.approx(0.0475 * grain + 0.0567 * cassava)
    assert supplies["Tap water, water balance according to MoeK 2013, at user"] == pytest.approx(9.3 * cassava)
    assert all("biogas" not in name.lower() and "starch" not in name.lower() for name in supplies)
    methane = 3.19 * 78.4 / 10 / 1000 * 0.599 * 0.717
    wood = supplies["Heat, hardwood chips from forest, at furnace 1000kW"]
    assert wood / cassava + methane * 50 * 0.85 == pytest.approx(0.8821 * 3.2)
    flows = {row["name"]: row["amount"] for row in inputs if row["type"] == "biosphere"}
    assert flows["Occupation, annual crop, non-irrigated"] == pytest.approx(1.35 * cassava)
    assert flows["Methane, non-fossil"] == pytest.approx(cassava * methane * (0.05 / 0.95 + 50e-6))
    for name in ("Diuron", "Glyphosate", "2,4-D"):
        assert flows[name] == pytest.approx(supplies[name + ", at regional storehouse"])


@pytest.mark.parametrize(
    "rule_id,position,key,dose",
    [
        ("bp-1d21220403ae07ee", 9, "clic-samarco-antiscalant", 6.84e-6),
        ("bp-a3e5858392a79708", 12, "clic-samarco-flotation-meals", 0.00117),
    ],
)
def test_samarco_supplies_only_the_two_identified_purchases(rule_id, position, key, dose):
    decision = load_uvek_quality_review()["decisions"][rule_id]
    (approval,) = [r for r in audit.reviewed_recipe_alternatives(decision) if r["recipe_id"] == key]
    (owner,) = approval["foregrounds"]
    assert decision["confidence"] == approval["confidence"] == "medium"
    if key == "clic-samarco-antiscalant":
        assert "foregrounds" not in decision and decision["preserve_base_for_other_foregrounds"]
    else:
        assert owner not in decision["foregrounds"]
    (code,) = approval["runtime_foreground_codes"]
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((note, link),) = [
        (note, link)
        for note in proof["reviewed_supplier_intent_notes"]
        for link in note["links"]
        if (link["consumer_id"], link["consumer_publication"], link["exchange_index"]) == (4575, 6776, position)
    ]
    assert note["basis"] == approval["reason"] == load_uvek_technosphere_resource()["recipes"][key]["rationale"]
    assert link["runtime_code_aliases"] == [code] and note["archived_amount"] == dose
    row = dict(
        zip(audit.FIELDS, note["archived_identity"], strict=True),
        type="technosphere",
        amount=dose,
        comment=link["archived_comment"],
    )
    powder, liquid = approval["required_inputs"]
    # The archive uses the pre-3.12 organic chemical name. Let both companion rows migrate normally.
    old = {"name": "market for chemical, organic", "reference product": "chemical, organic"}
    powder, liquid = {**powder, **old}, {**liquid, **old}
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    product = {**identity, "type": "production", "amount": 1}
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def document(rows, buyer=owner["code"]):
        return audit.document([{**identity, "code": buyer, "exchanges": [product, *rows]}], source)

    for buyer in (owner["code"], code):
        original = document([row, powder, liquid], buyer)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, [
            (i.code, i.message, i.details) for i in result.report.issues if i.severity.value == "error"
        ]
        converted, *helpers = result.value.data
        (supply,) = [d for d in helpers if d["brightpath_conversion"]["recipe_id"] == key]
        (exchange,) = [e for e in converted["exchanges"] if e.get("input", [None, None])[1] == supply["code"]]
        assert exchange["amount"] == dose
    for doc in (
        document([row, powder, liquid], "other"),
        document([row, powder]),
        document([row, powder, powder, liquid]),
        document([row, row, powder, liquid]),
        document([{**row, "comment": "other use"}, powder, liquid]),
        document([{**row, "amount": dose * 2}, powder, liquid]),
        document([{**row, "amount": -dose}, powder, liquid]),
    ):
        failed = audit.execute_background_migration(doc, audit.TARGET, provider, MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is doc and not failed.report.changes
        assert any(i.details.get("rule_id") == rule_id for i in failed.report.issues)
