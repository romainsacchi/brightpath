"""Limit the natural barium sulfate proxy to the recorded NGL copper purchase."""

import json
from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_supplier_endpoints import _copper_barite


def test_copper_barite_finishes_one_kg_with_separate_dust_sizes():
    endpoint = _copper_barite()
    recipe = load_uvek_technosphere_resource()["recipes"][endpoint["target"]["recipe_ref"]]
    assert recipe == endpoint["recipe"]
    feed, power, gas, balls, rolling, bag, freight, fine, medium, coarse = recipe["inputs"]
    assert feed["name"] == "Barite, at plant" and feed["location"] == "RER"
    assert power["location"] == "CN" and power["amount"] == pytest.approx(25.42 / 907.18474)
    assert gas["amount"] == pytest.approx(0.418 * 1055.05585262 * 0.90 / 907.18474)
    assert balls["amount"] == rolling["amount"] == pytest.approx(0.000073)
    assert freight["amount"] == pytest.approx(177 * (1 + bag["amount"]) / 1000)
    assert all(e["type"] == "biosphere" and e["categories"] == ["air"] for e in (fine, medium, coarse))
    assert fine["amount"] == pytest.approx(0.0125 / 1000)
    assert fine["amount"] + medium["amount"] == pytest.approx(0.0302 / 1000)
    assert feed["amount"] == pytest.approx(1.0000503)
    assert feed["amount"] - sum(e["amount"] for e in (fine, medium, coarse)) == pytest.approx(1)


def test_copper_barite_approval_keeps_the_unusual_quantity_and_excludes_other_sulfide_purchases():
    rule = "bp-fe875fa143011dc8"
    decision = load_uvek_quality_review()["decisions"][rule]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    scope = decision["recipe_alternative"]
    (owner,) = scope["foregrounds"]
    sand, lime, power = scope["required_inputs"]
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((note, link),) = [
        (note, link)
        for note in proof["reviewed_supplier_intent_notes"]
        for link in note["links"]
        if (link["consumer_id"], link["consumer_publication"], link["exchange_index"]) == (4477, 6678, 7)
    ]
    assert note["basis"] == scope["reason"] == _copper_barite()["recipe"]["rationale"]
    assert "unusually high dose" in note["basis"]
    assert note["archived_amount"] == 0.0603
    assert note["archived_identity"][0] == "market for barium sulfide"
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    product = {**identity, "type": "production", "amount": 1}
    mineral = dict(zip(audit.FIELDS, note["archived_identity"], strict=True), type="technosphere", amount=0.0603)
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def document(rows, code=owner["code"]):
        return audit.document([{**identity, "code": code, "exchanges": [product, *rows]}], source)

    rows = [sand, lime, power, mineral]
    for code in [owner["code"], *link["runtime_code_aliases"]]:
        original = document(deepcopy(rows), code)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, [(i.code, i.message) for i in result.report.issues if i.severity.value == "error"]
        assert original.data == document(rows, code).data
        parent, *helpers = result.value.data
        (supply,) = [d for d in helpers if d["brightpath_conversion"]["recipe_id"] == scope["recipe_id"]]
        (purchase,) = [e for e in parent["exchanges"] if e.get("input", (None, None))[1] == supply["code"]]
        assert purchase["amount"] == 0.0603
        again = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
        assert again.succeeded and again.value.data == result.value.data
    for other in (
        document(rows, "unrelated"),
        document([mineral]),
        document([sand, lime, mineral]),
        document([*rows, mineral]),
        document([*rows, sand]),
        document([lime, power, {**sand, "amount": 1}, mineral]),
        document([sand, lime, power, {**mineral, "amount": 0.00603}]),
        document([sand, lime, power, {**mineral, "comment": "sulfide"}]),
    ):
        failed = audit.execute_background_migration(other, audit.TARGET, provider, MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is other and not failed.report.changes
        assert any(issue.details.get("rule_id") == rule for issue in failed.report.issues)
