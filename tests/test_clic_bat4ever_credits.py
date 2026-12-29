"""Preserve only the two signed market substitutions recorded in BAT4EVER route A."""

import json
from copy import deepcopy

import pytest

from brightpath.background import uvek_quality as quality
from brightpath.core.policies import MigrationPolicy
from brightpath.exceptions import MigrationError
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_supplier_endpoints import apply_clic_supplier_endpoints, reviewed_clic_endpoints

SALT = "bp-46185417341f0cf5"
ACID = "bp-6f58476b963abe8c"
DELIVERED = "clic-delivered-european-hydrochloric-acid"


def _pair():
    decisions = quality.load_uvek_quality_review()["decisions"]
    return deepcopy({key: decisions[key] for key in (SALT, ACID)})


def _approval(decision):
    (review,) = [
        entry
        for entry in (*quality.reviewed_native_alternatives(decision), *quality.reviewed_recipe_alternatives(decision))
        if quality._paired_credit(entry)
    ]
    return review


def _route_a():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    pair = _pair()
    approval = _approval(pair[SALT])
    (owner,) = approval["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    companions = deepcopy(approval["required_inputs"])
    acid = companions[2]
    assert acid.pop("credit_rule_id") == ACID
    salt = {
        **dict(zip(audit.FIELDS, pair[SALT]["witnesses"]["source"]["identity"], strict=True)),
        **approval["exchange_match"],
        "type": "technosphere",
    }
    rows = [{**identity, "type": "production", "amount": 1}, *companions[:2], salt, *companions[2:]]
    (nitrogen,) = [
        rec
        for rec in proof["foreground_quantity_corrections"]
        if any((l["consumer_id"], l["exchange_index"]) == (3828, 7) for l in rec["links"])
    ]
    assert rows[7]["amount"] == nitrogen["corrected_amount"]
    rows[7]["amount"] = nitrogen["archived_amount"]
    for row in rows[1:9]:
        row["database"] = "ecoinvent-3.12-cutoff"
    return {**identity, "code": owner["code"], "exchanges": rows}


def _convert(activity):
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    original = audit.document([deepcopy(activity)], context)
    untouched = deepcopy(original.data)
    result = audit.execute_background_migration(
        original, audit.TARGET, audit.PackageCatalogProvider(), MigrationPolicy.permissive()
    )
    assert original.data == untouched
    if not result.succeeded:
        assert result.value is original and not result.report.changes
    return result


def test_paired_credits_require_reciprocal_reviews_and_positive_source_products():
    pair = _pair()
    quality._check_credit_pairs(pair)
    for rule_id, peer in ((SALT, ACID), (ACID, SALT)):
        approval = _approval(pair[rule_id])
        assert pair[rule_id]["confidence"] == "medium" and len(approval["required_inputs"]) == 9
        credit = quality._paired_credit(approval)
        assert credit["credit_rule_id"] == peer and credit["amount"] < 0
        source = {**pair[peer]["witnesses"]["source"], "role": "source"}
        assert source in pair[rule_id]["dependency_witnesses"]
        assert quality._valid_required_inputs([credit], [source])
        for bad in ([], [{**source, "reference_outputs": [[-1, True]]}], [{**source, "role": "target"}]):
            assert not quality._valid_required_inputs([credit], bad)
        assert not quality._valid_required_inputs(
            [{k: v for k, v in credit.items() if k != "credit_rule_id"}], [source]
        )
        assert not quality._valid_required_inputs([{**credit, "amount": 1}], [source])
        assert not quality._valid_alternative_inputs(
            {**approval, "exchange_match": {**approval["exchange_match"], "amount": 1}},
            pair[rule_id]["dependency_witnesses"],
        )
        with pytest.raises(MigrationError, match="Unmatched UVEK market credit"):
            quality._check_credit_pairs({rule_id: pair[rule_id]})
        for key, value in (
            ("credit_rule_id", rule_id),
            ("comment", "Different source row"),
            ("amount", -0.8),
            ("location", "CH"),
        ):
            broken = deepcopy(pair)
            quality._paired_credit(_approval(broken[rule_id]))[key] = value
            with pytest.raises(MigrationError, match="Unmatched UVEK market credit"):
                quality._check_credit_pairs(broken)
        broken = deepcopy(pair)
        _approval(broken[rule_id])["runtime_foreground_codes"] = {}
        with pytest.raises(MigrationError, match="Unmatched UVEK market credit"):
            quality._check_credit_pairs(broken)


def test_route_a_keeps_the_declared_market_proxies_and_their_separate_mass_bases():
    pair = _pair()
    resource = load_uvek_technosphere_resource()
    rebuilt = deepcopy(resource)
    apply_clic_supplier_endpoints(rebuilt, {ACID: reviewed_clic_endpoints()[ACID]})
    assert rebuilt == resource
    activity = _route_a()
    published = activity["exchanges"]
    assert published[1]["amount"] == pytest.approx(0.28940251546)
    assert published[2]["amount"] == pytest.approx(0.561458226804)
    assert "proxy for ammonium bisulfate" in published[3]["comment"]
    assert published[3]["amount"] == pytest.approx(-0.55466406185567)
    assert published[4]["amount"] == pytest.approx(-0.17568457731959)
    for code in (activity["code"], *_approval(pair[ACID])["runtime_foreground_codes"]):
        result = _convert({**activity, "code": code})
        assert result.succeeded, result.report.to_json()
        parent, *helpers = result.value.data
        by_key = {item["brightpath_conversion"]["recipe_id"]: item for item in helpers}
        assert len(by_key) == len(helpers)
        exc = parent["exchanges"]
        assert exc[2]["amount"] == published[2]["amount"]
        assert exc[3]["name"] == "Ammonium sulphate, as N, at regional storehouse"
        assert exc[3]["amount"] == pytest.approx(0.212 * published[3]["amount"])
        assert exc[3].get("database") != "ecoinvent-3.12-cutoff"
        assert exc[4]["amount"] == published[4]["amount"]
        acid = by_key[DELIVERED]
        assert exc[4]["input"][1] == acid["code"]
        supplies = [e for e in acid["exchanges"] if e["type"] == "technosphere"]
        assert supplies[0]["name"] == "Hydrochloric acid, 30% in H2O, at plant" and supplies[0]["amount"] == 1
        assert [x["amount"] for x in supplies[1:]] == pytest.approx([0.130 / 0.30, 0.240 / 0.30, 0.270 / 0.30])
        for j in (3, 4):
            assert published[j]["comment"] in exc[j]["comment"]
            assert "unbalanced substitution scenario" in exc[j]["comment"]
        assert exc[8]["amount"] == pytest.approx(-published[8]["amount"])
        assert exc[9]["amount"] == published[9]["amount"]
        repeated = audit.execute_background_migration(
            result.value, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
        )
        assert repeated.succeeded and repeated.value.data == result.value.data


def test_route_a_blocks_edits_under_either_code_even_with_permissive_policy():
    activity = _route_a()
    rows = activity["exchanges"]
    variants = [rows[:i] + rows[i + 1 :] for i in (1, 2, 3, 4, 8, 9, 10)]
    variants.extend([*rows, rows[i]] for i in (0, 3, 4))
    for pos, changes in (
        (0, {"amount": 2}),
        (2, {"amount": 3 * rows[2]["amount"]}),
        (3, {"amount": -rows[3]["amount"]}),
        (3, {"comment": "Another sale"}),
        (4, {"amount": rows[4]["amount"] / 0.30}),
        (4, {"uncertainty type": 2, "scale": 0.2}),
        (9, {"amount": 0.5}),
    ):
        modified = deepcopy(rows)
        modified[pos].update(changes)
        variants.append(modified)
    for code in (activity["code"], *_approval(_pair()[SALT])["runtime_foreground_codes"]):
        for exchanges in variants:
            failed = _convert({**activity, "code": code, "exchanges": exchanges})
            assert not failed.succeeded
    assert not _convert({**activity, "code": "unreviewed-owner"}).succeeded
