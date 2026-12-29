"""Check the South China lead additive independently of the Polish liquid binder."""

import json
from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_supplier_endpoints import reviewed_lead_cumenesulfonate

RULE = "bp-b754156ec9e348cf"
SALT = "clic-lead-sodium-cumenesulfonate"


def test_lead_cumenesulfonate_yield_carbon_sulfur_and_sodium():
    recipe = reviewed_lead_cumenesulfonate()
    assert load_uvek_technosphere_resource()["recipes"][SALT] == recipe
    assert (recipe["location"], recipe["unit"]) == ("CN", "kilogram")
    inputs = {row["name"]: row["amount"] for row in recipe["inputs"]}
    assert all(row["amount"] > 0 for row in recipe["inputs"])
    feed = inputs["Cumene, at plant"] / 120.195
    product = 1 / 222.24
    assert product / feed == pytest.approx(0.919)
    vent = inputs["Cumene"] / 120.195
    removed = inputs["Carbon dioxide, fossil"] / (9 * 44.009)
    residue = inputs["TOC, Total Organic Carbon"] / (9 * 12.011)
    assert feed == pytest.approx(product + vent + removed + residue)
    assert inputs["COD, Chemical Oxygen Demand"] == pytest.approx(residue * 12 * 31.998)
    acid = inputs["Sulphuric acid, liquid, at plant"] / 98.079
    assert acid == pytest.approx(product + residue + inputs["Sulfate"] / 96.06)
    alkali = inputs["Sodium hydroxide, 50% in H2O, production mix, at plant"] / 39.997
    assert alkali == pytest.approx(product + inputs["Sodium I"] / 22.99)
    assert inputs["Process-specific burdens, municipal waste incineration"] > 0
    assert "Disposal, raw sewage sludge, to municipal incineration" not in inputs
    assert "Sodium persulfate, at plant" not in inputs


def test_lead_cumenesulfonate_purchase_requires_both_adjacent_reagents():
    decision = load_uvek_quality_review()["decisions"][RULE]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    binder, scope = decision["recipe_alternative"]
    assert binder["recipe_id"] == "clic-glogow-liquid-binder" and scope["recipe_id"] == SALT
    (owner,) = scope["foregrounds"]
    acid, adhesive = scope["required_inputs"]
    assert (acid["amount"], adhesive["amount"]) == (0.01167, 0.0004)
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((note, link),) = [
        (note, link)
        for note in proof["reviewed_supplier_intent_notes"]
        for link in note["links"]
        if (link["consumer_id"], link["consumer_publication"], link["exchange_index"]) == (4622, 6823, 5)
    ]
    assert note["basis"] == scope["reason"] == reviewed_lead_cumenesulfonate()["rationale"]
    assert link["archived_amount"] == 0.0002
    assert note["archived_identity"][0] == "market for sodium cumenesulphonate"
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    salt = dict(
        zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True), type="technosphere", amount=0.0002
    )
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def document(rows, code=owner["code"]):
        return audit.document([{**identity, "code": code, "exchanges": [production, *rows]}], source)

    rows = [acid, adhesive, salt]
    for code in [owner["code"], *link["runtime_code_aliases"]]:
        original = document(deepcopy(rows), code)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, [(i.code, i.message) for i in result.report.issues if i.severity.value == "error"]
        assert original.data == document(rows, code).data
        parent, helper = result.value.data
        assert helper["brightpath_conversion"]["recipe_id"] == SALT
        demand = parent["exchanges"][-1]
        assert demand["input"][1] == helper["code"] and demand["amount"] == 0.0002
        again = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
        assert again.succeeded and again.value.data == result.value.data
    for other in (
        document(rows, "unrelated"),
        document([acid, salt]),
        document([adhesive, salt]),
        document([*rows, salt]),
        document([*rows, adhesive]),
        document([{**acid, "amount": 0.01}, adhesive, salt]),
        document([acid, adhesive, {**salt, "amount": 0.0005}]),
        document([acid, adhesive, {**salt, "comment": "lignosulfonate"}]),
    ):
        failed = audit.execute_background_migration(other, audit.TARGET, provider, MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is other and not failed.report.changes
        assert any(issue.details.get("rule_id") == RULE for issue in failed.report.issues)
