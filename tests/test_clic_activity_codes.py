"""Check that the published CLIC code preserves each approved conversion."""

from copy import deepcopy
from types import SimpleNamespace

import pytest

from scripts import audit_clic_uvek_2025 as audit


@pytest.mark.parametrize(
    "rule, workbook, published, dose",
    [
        (
            "bp-298d4a1db293e750",
            "e9e423e529790e26dfdd86691c5e3f00",
            "clic-a4e979becca04883b2ab401c16463b7b",
            0.000304 * 0.08896150468047141,
        ),
        (
            "bp-64dd0ce5e42a50ef",
            "841501f003a3e4455b10e930499b79bd",
            "clic-8f172d8134bc42aea2444ad9b070e6fb",
            1,
        ),
        ("bp-9ff26f9cc56aec97", "rawclic-reviewed-0219", "clic-0b5ead224ad3439c983beeff78404f3d", 1),
        (
            "bp-155787c4bf1ee018",
            "rawclic-reviewed-0418",
            "clic-08a329891b1e4353ace02747b168ab86",
            4.8,
        ),
        (
            "bp-0930282b4ba7e381",
            "rawclic-reviewed-0312",
            "clic-a903b0498991499fb9ab52e17be11d0a",
            -31.7,
        ),
        ("bp-c58e827fcace3923", "rawclic-reviewed-0457", "clic-cb0cd5cd8909414090e107bc24372148", 1),
        (
            "bp-b1760645eb3dd03d",
            "rawclic-reviewed-0013",
            "clic-95609d2c2a844bffaffdc4cbfbc0b1a1",
            0.01754176660315955,
        ),
    ],
)
def test_workbook_and_published_codes_preserve_reviewed_quantity_supplier_and_helpers(rule, workbook, published, dose):
    decision = audit.load_uvek_quality_review()["decisions"][rule]
    entries = (decision, *audit.reviewed_native_alternatives(decision), *audit.reviewed_recipe_alternatives(decision))
    ((entry, owner),) = [
        (entry, row) for entry in entries for row in entry.get("foregrounds", []) if row["code"] == workbook
    ]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    purchase = {**source, "type": "technosphere", "amount": dose, **entry.get("exchange_match", {})}
    if rule == "bp-298d4a1db293e750":
        purchase["comment"] = "RECCS 2007"
    assert purchase["amount"] == dose
    snapshot = {**identity, "code": workbook, "exchanges": [{**identity, "type": "production", "amount": 1}, purchase]}
    before = deepcopy(snapshot)
    profile = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    original = audit.execute_background_migration(
        audit.document([snapshot], profile), audit.TARGET, provider, audit.POLICY
    )
    assert original.succeeded, original.report.to_json()
    converted = deepcopy(original.value.data)

    def check(code):
        return audit.check_activity_code(snapshot, code, profile, provider, (), original)

    assert check(None) == {"status": "missing_code"}
    assert check(workbook) == {"status": "same_code"}
    assert check(published) == {"status": "equivalent"}
    control = check("clic-unreviewed")
    assert control["status"] == "blocked"
    assert rule in control["blocking_rule_ids"]
    assert "migration.uvek_supplier_quality_blocked" in control["error_codes"]
    assert before == snapshot
    assert original.value.data == converted


@pytest.mark.parametrize(
    "change",
    [
        {"confidence": "high"},
        {"approval_scope": "supplier"},
        {"matching_paths": ("datasets[0].exchanges[2]",)},
    ],
)
def test_identical_outputs_cannot_hide_changed_approval_evidence(monkeypatch, change):
    path = "datasets[0].exchanges[1]"

    def run(code, **details):
        issue = SimpleNamespace(
            code="migration.uvek_supplier_quality_approved",
            message="Approved",
            path=path,
            details={"confidence": "medium", "approval_scope": "exchange", "matching_paths": (path,), **details},
        )
        return SimpleNamespace(
            succeeded=True,
            value=SimpleNamespace(data=[{"code": code}]),
            report=SimpleNamespace(issues=(issue,)),
        )

    monkeypatch.setattr(audit, "document", lambda data, profile: data)
    monkeypatch.setattr(audit, "execute_background_migration", lambda *args: run("published", **change))
    outcome = audit.check_activity_code({"code": "workbook"}, "published", None, None, (), run("workbook"))
    assert outcome == {"status": "different_result"}


@pytest.mark.parametrize("scope,verify", [("native", True), ("all", False)])
def test_published_code_check_requires_eligible_dry_runs(tmp_path, scope, verify):
    with pytest.raises(ValueError, match="ecoinvent dry runs"):
        audit.main(tmp_path, scope, verify, check_activity_codes=True)
