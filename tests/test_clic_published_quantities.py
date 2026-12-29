"""An explicit comparison can retain implausible purchases without changing their quantities."""

import json
from copy import deepcopy

import pytest

from brightpath.background import clic_preparation as preparation
from brightpath.core.policies import MigrationPolicy
from brightpath.core.reports import Severity
from scripts import audit_clic_uvek_2025 as audit


def _case():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [row for row in proof["published_quantity_reviews"] if row["consumer_id"] == 4058]
    owner = review["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    purchases = {}
    for hold in proof["open_supplier_intent_reviews"]:
        for link in hold["links"]:
            if link["consumer_id"] != 4058:
                continue
            assert preparation.published_quantity_covers(review, link)
            assert not preparation.published_quantity_covers({**review, "consumer_publication": 0}, link)
            purchases[link["exchange_index"]] = {
                **dict(zip(audit.FIELDS, hold["archived_identity"], strict=True)),
                "amount": hold["archived_amount"],
                "type": "technosphere",
                "comment": link["archived_comment"],
                "database": link["archived_database"],
            }
    assert sorted(purchases) == review["positions"] == [2, 10, 14]
    assert purchases[2] == purchases[10] and purchases[2]["amount"] == 1
    assert purchases[14]["amount"] == 1.21
    return review, {
        **identity,
        "code": owner["code"],
        "comment": "Original description",
        "exchanges": [{**identity, "type": "production", "amount": 1}, *[purchases[i] for i in review["positions"]]],
    }


def _comparison(monkeypatch):
    # The actual approval requires all 17 purchases. Use a smaller receipt to test the
    # public migration path without embedding a full third-party inventory in the tests.
    review, data = _case()
    assert not preparation.published_quantity_review(data, audit.UVEK_IMPORT_SOURCE)
    assert len(preparation.reviewed_clic_exchange_blockers([data], audit.UVEK_IMPORT_SOURCE)) == 3
    review["purchases_sha256"] = preparation.published_purchase_fingerprint(data)
    assert review["purchases_sha256"]
    index = preparation._quantity_reviews({"published_quantity_reviews": [review]})
    monkeypatch.setattr(preparation, "_packaged_quantity_reviews", lambda: index)
    return review, data


@pytest.mark.parametrize("published", [False, True])
def test_published_comparison_preserves_both_demands_and_warns_in_report_and_export(monkeypatch, published):
    review, data = _comparison(monkeypatch)
    if published:
        data["code"] = review["runtime_code_aliases"][0]
        data["exchanges"].reverse()
    original = deepcopy(data)
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    doc = audit.document([data], context)
    for _ in range(2):
        result = audit.execute_background_migration(
            doc, audit.TARGET, audit.PackageCatalogProvider(), MigrationPolicy.permissive()
        )
        assert result.succeeded, result.report.to_json()
        (converted,) = result.value.data
        (warning,) = [i for i in result.report.issues if i.code == "migration.clic_published_quantities"]
        assert warning.severity == Severity.WARNING
        assert warning.message == review["warning"] and "1.21 kg" in warning.message
        assert warning.details["positions"] == (2, 10, 14)
        assert converted["comment"] == "Original description\n" + warning.message
        assert sorted((e["name"], e["amount"]) for e in converted["exchanges"] if e["type"] == "technosphere") == [
            ("Capacitor, film, through-hole mounting, at plant", 1),
            ("Capacitor, film, through-hole mounting, at plant", 1),
            ("Tin, at regional storage", 1.21),
        ]
        assert doc.data == [original] and data == original


@pytest.mark.parametrize(
    "edit",
    ["merge", "one_missing", "extra", "production", "amount", "comment", "formula", "uncertainty", "database", "input"],
)
def test_changed_purchases_keep_the_original_hold(monkeypatch, edit):
    _, data = _comparison(monkeypatch)
    rows = data["exchanges"]
    if edit in {"merge", "one_missing"}:
        rows.pop(2)
        if edit == "merge":
            rows[1]["amount"] = 2
    elif edit == "extra":
        rows.append(deepcopy(rows[1]))
    elif edit == "production":
        rows[0]["amount"] = 2
    else:
        key, value = {
            "amount": ("amount", 0.00121),
            "comment": ("comment", "a different use"),
            "formula": ("formula", "mass"),
            "uncertainty": ("uncertainty type", 2),
            "database": ("database", "different"),
            "input": ("input", ("foreground", "another-supplier")),
        }[edit]
        rows[3][key] = value
    assert not preparation.published_quantity_review(data, audit.UVEK_IMPORT_SOURCE)
    assert preparation.reviewed_clic_exchange_blockers([data], audit.UVEK_IMPORT_SOURCE)
    doc = audit.document([data], audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE))
    failed = audit.execute_background_migration(
        doc, audit.TARGET, audit.PackageCatalogProvider(), MigrationPolicy.permissive()
    )
    assert not failed.succeeded and failed.value is doc and not failed.report.changes
    assert failed.report.issues[0].code == "migration.clic_supplier_intent_unresolved"


def test_quantity_warning_only_applies_to_the_reviewed_inventory_and_profile(monkeypatch):
    review, data = _comparison(monkeypatch)
    for changed in ({"code": "unknown"}, {"location": "CH"}):
        assert not preparation.published_quantity_review({**data, **changed}, audit.UVEK_IMPORT_SOURCE)
    for profile in (
        audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"),
        audit.TechnosphereProfile("ecoinvent", "3.12", "consequential"),
    ):
        assert not preparation.published_quantity_review(data, profile)
    review["warning"] = ""
    assert not preparation.published_quantity_review(data, audit.UVEK_IMPORT_SOURCE)
    with pytest.raises(ValueError, match="Overlapping"):
        preparation._quantity_reviews({"published_quantity_reviews": [review, review]})
