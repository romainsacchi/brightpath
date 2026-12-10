from io import StringIO

import pytest

from scripts.queue_clic_uvek_score_gaps import build_queue, read_gaps


def test_queue_retains_exact_treatment_context_and_ranks_known_blockers():
    candidates = read_gaps(
        StringIO(
            "# Example\nname\treference product\tlocation\tecoinvent version\n"
            "producer\tproduct\tCH\t3.12\nproducer\tproduct\tCH\t3.10\n"
        )
    )
    strict = {
        "scope": "all",
        "archive_sha256": "sample-digest",
        "priority_suppliers": [
            {
                "outcome": "outside_foreground_scope",
                "identity": ["producer", "product", "CH", "kilogram"],
                "rule_id": "exact-rule",
                "dataset_ids": [9, 2],
                "dependent_systems": 3,
                "systems_with_only_this_observed_blocker": 1,
                "dataset_ids_with_only_this_observed_blocker": [9],
            },
            {
                "outcome": "keep",
                "identity": ["producer", "product", "CH", "kilogram"],
                "rule_id": "exact-rule",
                "dataset_ids": [10],
            },
        ],
    }
    scoring = [
        {
            "version_id": 103,
            "blockers": [
                ["intent_unresolved", "3.10", ["producer", "product", "CH", "kilogram"]],
                ["wrong_location", "3.12", ["producer", "product", "RER", "kilogram"]],
            ],
        }
    ]
    queue = build_queue(candidates, strict, scoring)
    assert queue["archive_sha256"] == "sample-digest"
    assert queue["identities"] == 2
    assert queue["replay_status_counts"] == {"mixed_uses": 1, "not_observed_at_exact_version": 1}
    first, second = queue["queue"]
    assert first["identity"][-1] == "3.12"
    assert first["crosswalk"][0]["archive_dataset_ids"] == [2, 9]
    assert first["approved_replay_uses"] == [
        {"unit": "kilogram", "rule_id": "exact-rule", "archive_dataset_ids": [10]}
    ]
    assert first["scoring"] == []
    assert second["identity"][-1] == "3.10"
    assert second["crosswalk"] == []
    assert second["scoring"] == [{"version_id": 103, "issue": "intent_unresolved", "unit": "kilogram"}]
    with pytest.raises(ValueError, match="no matching evidence"):
        build_queue(candidates, strict, [])
    with pytest.raises(ValueError, match="Duplicate scoring version ID"):
        build_queue(candidates, strict, scoring * 2)


def test_read_gaps_refuses_duplicate_or_incomplete_rows():
    header = "name\treference product\tlocation\tecoinvent version\n"
    for rows in ("producer\tproduct\tCH\t3.12\n" * 2, "producer\tproduct\tCH\n"):
        with pytest.raises(ValueError, match="unique score-gap identities"):
            read_gaps(StringIO(header + rows))


def test_queue_distinguishes_a_newly_passing_use_from_information_loss():
    def finding(name, outcome, dataset_id):
        return {
            "outcome": outcome,
            "identity": [name, "product", "GLO", "kilogram"],
            "dataset_ids": [dataset_id],
            "rule_id": "exact-rule",
            "dependent_systems": 2,
            "systems_with_only_this_observed_blocker": 0,
            "dataset_ids_with_only_this_observed_blocker": [],
        }

    candidates = {(name, "product", "GLO", "3.12") for name in ("passing", "loss")}
    strict = {
        "scope": "all",
        "archive_sha256": "sample-digest",
        "migration_manifest_sha256": "sample-manifest",
        "priority_suppliers": [
            finding("passing", "keep", 101),
            finding("loss", "migration.technosphere_information_loss", 102),
        ],
    }
    result = build_queue(candidates, strict, [])

    assert result["migration_manifest_sha256"] == "sample-manifest"
    assert result["replay_status_counts"] == {"blocked_uses": 1, "only_approved_uses_observed": 1}
    blocked, approved = result["queue"]
    assert blocked["crosswalk"][0]["disposition"] == "migration.technosphere_information_loss"
    assert approved["crosswalk"] == []


def test_historical_block_is_not_counted_as_current_replay_evidence():
    identity = ("producer", "product", "CH", "3.12")
    strict = {"scope": "all", "archive_sha256": "sample-digest", "priority_suppliers": []}
    previous = {
        "archive_sha256": "sample-digest",
        "queue": [{"identity": identity, "crosswalk": [{"disposition": "reject"}], "scoring": []}],
    }

    result = build_queue({identity}, strict, [], previous_queue=previous)

    assert result["replay_status_counts"] == {"not_observed_at_exact_version": 1}
    assert result["queue"][0]["crosswalk"] == []
    with pytest.raises(ValueError, match="same CLIC archive"):
        build_queue({identity}, strict, [], previous_queue={**previous, "archive_sha256": "different"})
