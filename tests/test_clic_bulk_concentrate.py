"""Keep the cost of joint beneficiation in the GENESIS germanium input only."""

import json
from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_supplier_endpoints import _genesis_bulk_concentrate


def test_genesis_concentrate_covers_a_single_kg_at_the_mill():
    endpoint = _genesis_bulk_concentrate()
    recipe_id = endpoint["target"]["recipe_ref"]
    recipe = load_uvek_technosphere_resource()["recipes"][recipe_id]
    assert recipe == endpoint["recipe"]
    zinc, lead = recipe["inputs"]
    assert [row["name"] for row in (zinc, lead)] == [
        "Zinc concentrate, at beneficiation",
        "Lead concentrate, at beneficiation",
    ]
    assert zinc["amount"] + lead["amount"] == pytest.approx(1)
    assert zinc["amount"] * 0.52 / (lead["amount"] * 0.55) == pytest.approx(0.332 / 0.198)
    assert all(row["unit"] == "kilogram" and row["location"] == "GLO" for row in (zinc, lead))


def test_genesis_concentrate_keeps_the_workbook_allocation_and_companion_supplies():
    rule = "bp-a08487b5f690cd53"
    decision = load_uvek_quality_review()["decisions"][rule]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    scope = decision["recipe_alternative"]
    (owner,) = scope["foregrounds"]
    chlorine, power, acid = scope["required_inputs"]
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((note, link),) = [
        (note, link)
        for note in proof["reviewed_supplier_intent_notes"]
        for link in note["links"]
        if (link["consumer_id"], link["exchange_index"]) == (4276, 24)
    ]
    assert note["basis"] == scope["reason"] == _genesis_bulk_concentrate()["recipe"]["rationale"]
    assert scope["exchange_match"] == {"amount": link["archived_amount"], "comment": link["archived_comment"]}
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    product = {**identity, "type": "production", "amount": 1}
    ore = {
        **dict(zip(audit.FIELDS, note["archived_identity"], strict=True)),
        "type": "technosphere",
        **scope["exchange_match"],
    }
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def document(rows, code=owner["code"]):
        return audit.document([{**identity, "code": code, "exchanges": [product, *rows]}], source)

    # The archive combines two purchases. The shared preparation step
    # separates these before supplier approvals are evaluated.
    combined = {**chlorine, "amount": 1869.303677005729, "database": "ecoinvent-3.12-cutoff"}
    assert combined["amount"] == pytest.approx(chlorine["amount"] + acid["amount"])
    rows = [combined, power, ore]
    for code in [owner["code"], *link["runtime_code_aliases"]]:
        original = document(deepcopy(rows), code)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, [(i.code, i.message) for i in result.report.issues if i.severity.value == "error"]
        assert original.data == document(rows, code).data
        parent, *helpers = result.value.data
        (supply,) = [d for d in helpers if d["brightpath_conversion"]["recipe_id"] == scope["recipe_id"]]
        (purchase,) = [e for e in parent["exchanges"] if e.get("input", (None, None))[1] == supply["code"]]
        assert purchase["amount"] == 2485
        assert sorted(e["amount"] for e in parent["exchanges"] if e["type"] == "technosphere") == sorted(
            [2485, *(x["amount"] for x in (chlorine, acid, power))]
        )
        again = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
        assert again.succeeded and again.value.data == result.value.data
    for other in (
        document(rows, "unrelated"),
        document([power, ore]),
        document([combined, ore]),
        document([chlorine, power, ore]),
        document([*rows, ore]),
        document([*rows, power]),
        document([combined, power, {**ore, "amount": 2485 / 4}]),
        document([combined, power, {**ore, "comment": "different use"}]),
    ):
        failed = audit.execute_background_migration(other, audit.TARGET, provider, MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is other and not failed.report.changes
        assert any(issue.details.get("rule_id") == rule for issue in failed.report.issues)
