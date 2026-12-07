"""European delivered-water mapping preserves consumer kg and explicit review scopes."""

import json
from copy import deepcopy

import pytest
from test_uvek_reference_signs import consumer, contexts

from brightpath import DATA_DIR, BrightwayInventory, TechnosphereProfile
from brightpath.background.rule_approvals import compatibility_rule_fingerprint
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.exceptions import MigrationError
from brightpath.migrations.resources import load_uvek_technosphere_resource

REVIEW = json.loads((DATA_DIR / "export/uvek_european_delivered_water_review.json").read_text())["rules"][0]


def rule_and_scope(version):
    resource = load_uvek_technosphere_resource()
    rule = next(row for row in resource["replace"] if row["id"] == REVIEW["rule_id"])
    return rule, compatibility_rule_fingerprint(
        resource,
        "replace",
        rule,
        TechnosphereProfile("ecoinvent", version, "cutoff"),
        TechnosphereProfile("uvek", "2025", "cutoff"),
    )


@pytest.mark.parametrize("version", [p["source_profile"]["version"] for p in REVIEW["profiles"]])
@pytest.mark.parametrize("amount", [-2.5, 2.5])
@pytest.mark.parametrize("uncertainty", [2, 3])
def test_complete_european_delivered_water_retains_signed_units_statistics_and_caller(version, amount, uncertainty):
    rule, fingerprint = rule_and_scope(version)
    data = consumer(rule["source"], amount, uncertainty)
    before = deepcopy(data)
    result = BrightwayInventory.from_data(data, context=contexts("ecoinvent", version)).migrate_background(
        contexts("uvek", "2026").background,
        policy=MigrationPolicy(
            approved_compatibility_rules=(fingerprint,),
            on_information_loss=PolicyAction.WARN,
            on_inferred_reverse=PolicyAction.WARN,
        ),
    )
    assert len(result.data) == 1
    edge, original = result.data[0]["exchanges"][1], before[0]["exchanges"][1]
    assert all(edge[key] == value for key, value in REVIEW["target"].items())
    for field in ("amount", "formula", "uncertainty type", "loc", "scale", "minimum", "maximum", "negative"):
        if field in original:
            assert edge[field] == original[field]
    assert data == before
    assert any(issue.code == "migration.approved_correspondence" for issue in result.last_migration_report.issues)


@pytest.mark.parametrize(
    "version,grant", [("3.9", None), ("3.9", "3.8"), ("3.10", "3.9"), ("3.9.1", "3.9"), ("3.7", "3.8")]
)
def test_other_or_absent_source_scope_cannot_authorize_the_european_delivered_water(version, grant):
    rule, _ = rule_and_scope(version)
    source = BrightwayInventory.from_data(consumer(rule["source"], 1, 3), context=contexts("ecoinvent", version))
    before = deepcopy(source.data)
    with pytest.raises(MigrationError):
        source.migrate_background(
            contexts("uvek", "2026").background,
            policy=MigrationPolicy(
                approved_compatibility_rules=(rule_and_scope(grant)[1],) if grant else (),
                on_information_loss=PolicyAction.WARN,
            ),
        )
    assert source.data == before


def test_cutoff_scope_cannot_authorize_cross_system_model_conversion():
    rule, fingerprint = rule_and_scope("3.9")
    source = BrightwayInventory.from_data(
        consumer(rule["source"], 1, 3), context=contexts("ecoinvent", "3.9", "consequential")
    )
    with pytest.raises(MigrationError):
        source.migrate_background(
            contexts("uvek", "2026").background,
            policy=MigrationPolicy(
                approved_compatibility_rules=(fingerprint,),
                on_information_loss=PolicyAction.WARN,
            ),
        )


def test_authoring_changes_only_the_reviewed_component_and_replays_idempotently():
    from scripts.review_uvek_pilot_materials import apply_european_delivered_water_review

    resource = deepcopy(load_uvek_technosphere_resource())
    rule = next(r for r in resource["replace"] if r["id"] == REVIEW["rule_id"])
    current = deepcopy(rule)
    rule.clear()
    rule.update(deepcopy(REVIEW["previous_rule"]))
    unrelated = [deepcopy(r) for r in resource["replace"] if r["id"] != REVIEW["rule_id"]]
    apply_european_delivered_water_review(resource)
    # The archive contains a later exact 3.12 decision. The remaining
    # historical profiles and all supplier coordinates still match this stage.
    assert {k: v for k, v in rule.items() if k != "reference_flow_sign_review"} == {
        k: v for k, v in current.items() if k != "reference_flow_sign_review"
    }
    authored = rule["reference_flow_sign_review"]["profiles"]
    assert [entry["source_profile"] for entry in authored] == [p["source_profile"] for p in REVIEW["profiles"]]
    assert all(
        entry in current["reference_flow_sign_review"]["profiles"]
        for entry in authored
        if entry["source_profile"]["version"] != "3.12"
    )
    assert all(
        entry["conversion_factor"] == REVIEW["conversion_factor"]
        and entry["review"]["status"] == "verified"
        and entry["review"]["source_sign"] == REVIEW["source_reference_amount"]
        and entry["review"]["target_sign"] == REVIEW["native_reference_amount"]
        for entry in authored
    )
    assert [r for r in resource["replace"] if r["id"] != REVIEW["rule_id"]] == unrelated
    before = deepcopy(resource)
    apply_european_delivered_water_review(resource)
    assert resource == before
    rule["target"]["unit"] = "megajoule"
    before = deepcopy(resource)
    with pytest.raises(ValueError, match="source, supplier or unit changed"):
        apply_european_delivered_water_review(resource)
    assert resource == before


def test_retired_swiss_target_fingerprints_cannot_authorize_the_new_european_supplier():
    rule, _ = rule_and_scope("3.9")
    old_scopes = tuple(s["fingerprint"] for op in REVIEW["superseded_premise_operations"] for s in op["scopes"])
    with pytest.raises(MigrationError):
        BrightwayInventory.from_data(
            consumer(rule["source"], 1, 3), context=contexts("ecoinvent", "3.9")
        ).migrate_background(
            contexts("uvek", "2026").background,
            policy=MigrationPolicy(approved_compatibility_rules=old_scopes, on_information_loss=PolicyAction.WARN),
        )
