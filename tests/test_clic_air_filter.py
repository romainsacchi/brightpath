"""The filter purchase and the retained vapours have different end-of-life boundaries."""

import json
from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_air_filter import (
    CAPTURE,
    FILTER,
    POOL,
    RECOVERED,
    RULE,
    VIRGIN,
    WATER,
    reviewed_air_filter_recipes,
    reviewed_pooled_carbon_recipes,
)


def test_pooled_granular_carbon_preserves_dry_yield_and_delivers_one_charge():
    recipes = load_uvek_technosphere_resource()["recipes"]
    assert {key: recipes[key] for key in (POOL, RECOVERED)} == dict(reviewed_pooled_carbon_recipes())
    blend = {e.get("recipe") or e["name"]: e["amount"] for e in recipes[POOL]["inputs"]}
    assert len(blend) == 4 and blend[VIRGIN] + blend[RECOVERED] == pytest.approx(1)
    assert blend[VIRGIN] * 180 == pytest.approx(58.5)
    assert blend[RECOVERED] * 180 == pytest.approx(121.5)
    assert blend["Transport, transoceanic container ship"] == pytest.approx(0.325 * 11_999 * 1.852 / 1000)
    (road,) = [v for k, v in blend.items() if "lorry" in k]
    assert road == pytest.approx((58.5 * 1902 + (135 + 121.5) * 1555) / 180_000)

    # Undo the normalization per recovered kg to check one dry kg entering the kiln.
    inputs = {e["name"]: 0.9 * e["amount"] for e in recipes[RECOVERED]["inputs"]}
    gas = inputs["Natural gas, high pressure, at consumer"]
    assert gas == pytest.approx(10.5)
    assert inputs["Electricity, medium voltage, at grid"] == pytest.approx(0.03)
    assert inputs["Steam, for chemical processes, at plant"] == pytest.approx(0.6)
    oxidised = (inputs["Carbon dioxide, fossil"] - gas * 0.0561) / 44.009 + inputs["Carbon monoxide, fossil"] / 28.01
    assert 0.9 + oxidised * 12.011 + inputs["Particulate Matter, < 2.5 um"] + 0.0015 == pytest.approx(1)
    assert not any("coal" in name.lower() or "activated carbon" in name.lower() for name in inputs)


@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_indian_steel_only_buys_the_recorded_blend_alongside_the_anode(version):
    rid = "bp-dd3e07b2dd28af80"
    decision = load_uvek_quality_review()["decisions"][rid]
    (scope,) = [a for a in decision["recipe_alternative"] if a["recipe_id"] == POOL]
    (anode,) = scope["required_inputs"]
    (owner,) = scope["foregrounds"]
    (alias,) = scope["runtime_foreground_codes"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    supplier = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    carbon = {**supplier, "type": "technosphere", **scope["exchange_match"]}
    assert carbon["amount"] == 0.0874 and anode["amount"] == 0.00179
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", version, "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def convert(code, rows, policy):
        data = [{**identity, "code": code, "exchanges": [production, *rows]}]
        doc = audit.document(deepcopy(data), source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, policy)
        assert doc.data == data
        if not result.succeeded:
            assert result.value is doc and not result.report.changes
        return result

    for code in (owner["code"], alias):
        result = convert(code, [anode, carbon], audit.POLICY)
        assert result.succeeded, result.report.to_json()
        parent, *helpers = result.value.data
        by_id = {d["brightpath_conversion"]["recipe_id"]: d for d in helpers}
        assert {VIRGIN, RECOVERED, POOL} <= by_id.keys() and FILTER not in by_id
        assert parent["exchanges"][1]["amount"] == anode["amount"]
        demand = parent["exchanges"][2]
        assert demand["input"][1] == by_id[POOL]["code"] and demand["amount"] == carbon["amount"]
        replay = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
        assert replay.succeeded and replay.value.data == result.value.data
        for rows in [
            [carbon],
            [anode, anode, carbon],
            [anode, carbon, carbon],
            [{**anode, "amount": 1}, carbon],
            [anode, {**carbon, "amount": 0.0000874}],
            [anode, {**carbon, "amount": -0.0874}],
            [anode, {**carbon, "comment": "unreviewed"}],
            [anode, {**carbon, "formula": "x"}],
        ]:
            rejected = convert(code, rows, MigrationPolicy.permissive())
            assert not rejected.succeeded and any(i.details.get("rule_id") == rid for i in rejected.report.issues)
    assert not convert("another plant", [anode, carbon], MigrationPolicy.permissive()).succeeded


def test_air_filter_carbon_and_nitrogen_balances():
    recipes = load_uvek_technosphere_resource()["recipes"]
    assert {key: recipes[key] for key in (FILTER, CAPTURE)} == dict(reviewed_air_filter_recipes())
    medium = {e["name"]: e["amount"] for e in recipes[FILTER]["inputs"]}
    gas = medium["Natural gas, high pressure, at consumer"]
    assert gas == pytest.approx(36 * 1_128_103 / 11_528_520)
    emitted = (medium["Carbon dioxide, fossil"] - gas * 0.0561) / 44.009 + medium["Carbon monoxide, fossil"] / 28.01
    assert emitted * 12.011 == pytest.approx(0.03)
    assert medium["Nitrogen oxides"] == pytest.approx(5.028 / 10697.56)
    assert medium["Process-specific burdens, sanitary landfill"] == pytest.approx(229.86 / 32504)
    assert not any("activated carbon" in name for name in medium)
    water, *releases = recipes[CAPTURE]["inputs"]
    assert water == {"recipe": WATER, "amount": 61 / 87}
    assert all(e["type"] == "biosphere" for e in releases)
    stack = {e["name"]: e["amount"] for e in releases}
    nitrogen = stack["Nitrogen oxides"] / 46.0055 + stack["Nitrogen"] / 14.007
    assert water["amount"] + nitrogen * 17.031 == pytest.approx(1)
    assert stack["Water"] * 1000 == pytest.approx(nitrogen * 1.5 * 18.015)
    assert stack["Nitrogen oxides"] * 8.6 == pytest.approx(3.68, abs=0.01)


@pytest.mark.parametrize(
    "number,position,key,amount,output",
    [(3997, 6, FILTER, 54.398, 1), (4010, 21, CAPTURE, 8.6e-6, 0.00595)],
)
def test_air_filter_needs_the_exact_equipment_or_captured_mass(number, position, key, amount, output):
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        row
        for row in proof["reviewed_supplier_intent_notes"]
        if any((entry["consumer_id"], entry["exchange_index"]) == (number, position) for entry in row["links"])
    ]
    (link,) = review["links"]
    decision = load_uvek_quality_review()["decisions"][RULE]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    (scope,) = [item for item in decision["recipe_alternative"] if item["recipe_id"] == key]
    assert scope["reason"] == review["basis"] == dict(reviewed_air_filter_recipes())[key]["rationale"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": output}
    raw = dict(zip(audit.FIELDS, review["archived_identity"], strict=True))
    exchange = {**raw, "type": "technosphere", **scope["exchange_match"]}
    assert review["archived_amount"] == exchange["amount"] == amount
    rows = [exchange, *scope["required_inputs"]]
    targets = set()
    if key == CAPTURE:
        _, _, equipment, water, ammonia = rows
        targets.add(audit._identity(equipment))
        assert equipment["amount"] == 0.0024
        assert water["amount"] * 1000 / ammonia["amount"] == pytest.approx(61 / 26)
    else:
        assert rows[1]["amount"] == amount
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)

    def document(items):
        return audit.document([{**identity, "code": code, "exchanges": [production, *items]}], source)

    for code in (owner["code"], *link["runtime_code_aliases"]):
        doc = document(deepcopy(rows))
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY, targets)
        assert result.succeeded, result.report.to_json()
        assert doc.data == document(rows).data
        parent, *helpers = result.value.data
        names = {d["brightpath_conversion"]["recipe_id"]: d["code"] for d in helpers}
        assert parent["exchanges"][1]["input"][1] == names[key]
        assert parent["exchanges"][1]["amount"] == amount
        assert (CAPTURE if key == FILTER else FILTER) not in names
        if key == CAPTURE:
            assert WATER in names
            assert [e["amount"] for e in parent["exchanges"][-3:]] == [0.0024, 6.100000000000001e-11, 2.6e-8]
        repeated = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY, targets)
        assert repeated.succeeded and repeated.value.data == result.value.data

    variants = [[*rows, exchange], [*rows, rows[-1]], rows[:-1]]
    for i, row in enumerate(rows):
        changed = rows.copy()
        changed[i] = {**row, "amount": row["amount"] * 2}
        variants.append(changed)
    for change in ({"comment": "different load"}, {"formula": "x"}, {"amount": -amount}):
        variants.append([{**exchange, **change}, *rows[1:]])
    for items in variants:
        doc = document(items)
        failed = audit.execute_background_migration(doc, audit.TARGET, provider, MigrationPolicy.permissive(), targets)
        assert not failed.succeeded and failed.value is doc and not failed.report.changes
        assert any(issue.details.get("rule_id") == RULE for issue in failed.report.issues)
