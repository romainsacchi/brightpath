"""Regressions for the optional archive-wide priority check."""

from copy import deepcopy
from types import SimpleNamespace

import pytest

from brightpath import BackgroundContext, BiosphereProfile
from brightpath.core.context import TechnosphereProfile
from scripts.clic_priority_cohort import collect_profile, summarize_cohort, trace_publication_history

STEAM = ("market for heat", "heat", "RER", "megajoule")
FLUID = ("market for proxy", "fluid", "GLO", "kilogram")
MONOMER = ("market for monomer", "feed", "GLO", "kilogram")
OTHER = ("market for monomer", "feed", "RER", "kilogram")


def _edge(identity, amount=1):
    return {
        **dict(zip(("name", "reference product", "location", "unit"), identity, strict=True)),
        "amount": amount,
        "type": "technosphere",
    }


def _row(*edges):
    return {"dataset_id": 1, "inventory_snapshot": {"exchanges": list(edges)}}


def _profile(version):
    return SimpleNamespace(technosphere=SimpleNamespace(version=version))


def _lift(profile, identities):
    return {identity: (identity,) for identity in identities}, ()


def test_held_demand_reopens_both_versions_without_duplicating_positions():
    row = _row(_edge(STEAM), _edge(STEAM), _edge(STEAM, 0))
    original = deepcopy(row)
    uses = {(*STEAM[:3], v): {} for v in ("3.9", "3.12", "3.8")}
    decisions = {(1, 0): [("keep", STEAM)], (1, 1): [("foreground_review", None)]}
    collect_profile(uses, {1: row}, [row], _profile("3.9"), {STEAM}, decisions, _lift)
    report = summarize_cohort(uses)
    assert report["by_status"] == {"foreground_review": 2, "unobserved": 1}
    assert report["open_exchange_positions"] == report["open_inventories"] == 1
    assert row == original
    assert uses[(*STEAM[:3], "3.12")] == {(1, 0): "verified", (1, 1): "foreground_review"}
    assert uses[(*STEAM[:3], "3.8")] == {}


def test_published_foreground_link_does_not_require_a_catalog_identity():
    row = _row(_edge(FLUID))
    uses = {(*FLUID[:3], "3.12"): {}}
    decisions = {(1, 0): [("foreground", None)]}
    collect_profile(uses, {1: row}, [row], _profile("3.7"), set(), decisions, _lift)
    assert uses[(*FLUID[:3], "3.12")] == {(1, 0): "foreground_link"}
    assert summarize_cohort(uses)["by_status"] == {"resolved": 1}


def test_open_replacement_does_not_reopen_a_corrected_proxy():
    archived = _row(_edge(FLUID), _edge(STEAM))
    prepared = _row(_edge(MONOMER), _edge(STEAM, 0))
    uses = {(*x[:3], "3.12"): {} for x in (MONOMER, STEAM, FLUID)}
    decisions = {(1, 0): [("outside_foreground_scope", MONOMER)]}
    collect_profile(uses, {1: archived}, [prepared], _profile("3.12"), {MONOMER, FLUID, STEAM}, decisions, _lift)
    assert uses[(*FLUID[:3], "3.12")] == {(1, 0): "corrected"}
    assert uses[(*STEAM[:3], "3.12")] == {(1, 1): "corrected"}
    assert uses[(*MONOMER[:3], "3.12")] == {(1, 0): "supplier_review"}
    assert summarize_cohort(uses)["by_status"] == {"resolved": 2, "supplier_review": 1}


def test_priority_projection_reuses_background_census_and_lifts_archived_proxy():
    archived = _row(_edge(FLUID))
    prepared = _row(_edge(MONOMER))
    uses = {(*identity[:3], "3.12"): {} for identity in (FLUID, MONOMER)}

    def project_archived(profile, identities):
        assert identities == (FLUID,)
        return _lift(profile, identities)

    collect_profile(
        uses,
        {1: archived},
        [prepared],
        _profile("3.10"),
        {FLUID, MONOMER},
        {(1, 0): [("keep", MONOMER)]},
        project_archived,
        projected={MONOMER: (MONOMER,)},
    )
    assert uses[(*FLUID[:3], "3.12")] == {(1, 0): "corrected"}
    assert uses[(*MONOMER[:3], "3.12")] == {(1, 0): "verified"}


def test_split_keeps_branch_outcomes_and_source_version_separate():
    row = _row(_edge(FLUID))
    uses = {(*FLUID[:3], "3.10"): {}, (*MONOMER[:3], "3.12"): {}, (*OTHER[:3], "3.12"): {}}
    decisions = {(1, 0): [("keep", MONOMER), ("reject", OTHER)]}
    collect_profile(
        uses,
        {1: row},
        [row],
        _profile("3.10"),
        {FLUID},
        decisions,
        lambda *_: ({FLUID: (MONOMER, OTHER)}, ()),
    )
    assert uses[(*MONOMER[:3], "3.12")] == {(1, 0): "verified"}
    assert uses[(*OTHER[:3], "3.12")] == uses[(*FLUID[:3], "3.10")] == {(1, 0): "supplier_review"}
    assert summarize_cohort(uses)["open_exchange_positions"] == 1


def test_empty_census_projection_does_not_hide_unlinked_version():
    row = _row(_edge(FLUID))
    key = (*FLUID[:3], "3.10")
    uses = {key: {}}

    def unexpected_projection(*_):
        pytest.fail("A known empty projection must not be recomputed")

    collect_profile(
        uses,
        {1: row},
        [row],
        _profile("3.10"),
        {FLUID},
        {(1, 0): [("version_route_unlinked", FLUID)]},
        unexpected_projection,
        projected={FLUID: ()},
    )
    assert uses[key] == {(1, 0): "supplier_review"}


def test_missing_results_or_failed_projection_never_count_as_verified():
    row = _row(_edge(FLUID))
    args = ({(*FLUID[:3], "3.12"): {}}, {1: row}, [row], _profile("3.12"), {FLUID})
    with pytest.raises(ValueError, match="Incomplete priority projection"):
        collect_profile(*args, {}, lambda *_: ({}, ("version_route_error",)))
    with pytest.raises(ValueError, match="No replay outcome"):
        collect_profile(*args, {}, _lift)
    with pytest.raises(ValueError, match="Missing supplier branch"):
        collect_profile(*args, {(1, 0): [("keep", MONOMER)]}, _lift)


def test_resolved_identities_count_converted_consumers_without_inflating_coverage():
    uses = {
        (*identity[:3], "3.12"): observed
        for identity, observed in (
            (STEAM, {(1, 0): "verified", (1, 1): "verified"}),
            (FLUID, {(1, 0): "foreground_link", (2, 0): "foreground_link"}),
            (MONOMER, {(3, 0): "verified"}),
            (OTHER, {(1, 2): "supplier_review"}),
        )
    }
    report = summarize_cohort(uses, converted={1})
    assert report["by_status"] == {"resolved": 3, "supplier_review": 1}
    assert report["resolved_identities_by_consumer_conversion"] == {"all": 1, "none": 1, "some": 1}
    assert "resolved_identities_by_consumer_conversion" not in summarize_cohort(uses)
    by_key = {row["identity"][:3]: row for row in report["identities"]}
    assert by_key[STEAM[:3]]["consumer_conversion"] == "all"
    assert by_key[STEAM[:3]]["consumers"] == [
        {"dataset_id": 1, "positions": {"verified": [0, 1]}, "passed_with_dependencies": True}
    ]
    assert by_key[FLUID[:3]]["consumer_conversion"] == "some"
    assert by_key[FLUID[:3]]["consumers"] == [
        {"dataset_id": 1, "positions": {"foreground_link": [0]}, "passed_with_dependencies": True},
        {"dataset_id": 2, "positions": {"foreground_link": [0]}, "passed_with_dependencies": False},
    ]
    assert by_key[MONOMER[:3]]["consumer_conversion"] == "none"
    assert "consumer_conversion" not in by_key[OTHER[:3]]


def test_priority_consumer_details_retain_mixed_outcomes_and_do_not_infer_retirement():
    observations = {(12, 4): "corrected", (5, 1): "verified", (12, 3): "supplier_review", (12, 2): "corrected"}
    raw = {(*STEAM[:3], "3.9"): observations, (*OTHER[:3], "3.12"): {}}
    expected = deepcopy(raw)
    report = summarize_cohort(raw, converted=set())
    missing, open_row = sorted(report["identities"], key=lambda row: len(row["consumers"]))
    assert missing["status"] == "unobserved" and not missing["consumers"]
    assert "consumer_conversion" not in missing
    assert open_row["open_positions"] == [(12, 3)]
    assert open_row["consumers"] == [
        {"dataset_id": 5, "positions": {"verified": [1]}, "passed_with_dependencies": False},
        {
            "dataset_id": 12,
            "positions": {"corrected": [2, 4], "supplier_review": [3]},
            "passed_with_dependencies": False,
        },
    ]
    assert all("consumers" not in row for row in summarize_cohort(raw)["identities"])
    assert raw == expected


def _publication(version, *exchanges, **overrides):
    record = {
        **_row(*exchanges),
        "id": 13,
        "semantic_version": version,
        "status": "superseded",
        "background_family": "ecoinvent",
        "background_system_model": "cutoff",
    }
    return {**record, **overrides}


def test_only_active_historical_suppliers_can_retire_unobserved_priorities():
    current = _publication("1.0.10", _edge(OTHER), status="published", id=17)
    earlier = _publication("1.0.9", _edge(STEAM), _edge(STEAM, 0), _edge(FLUID), _edge(STEAM, -1))
    versions = [
        earlier,
        current,
        _publication("1.0.11", _edge(FLUID), id=18),
        _publication("1.0.1", _edge(FLUID), id=10, background_system_model="consequential"),
        _publication("1.0.2", _edge(FLUID), id=11, status="draft"),
        _publication("1.0.3", _edge(FLUID), id=12, background_family="uvek"),
    ]
    archived = (*STEAM[:3], "3.9")
    projected = (*MONOMER[:3], "3.12")
    foreground = (*FLUID[:3], "3.9")
    active = (*OTHER[:3], "3.12")
    uses = {archived: {}, projected: {}, foreground: {}, active: {(1, 0): "verified"}}
    original = deepcopy((uses, versions))

    def split(profile, identities):
        assert identities == (STEAM,)
        return {STEAM: (MONOMER, OTHER, MONOMER)}, ()

    history = trace_publication_history(
        uses,
        {1: current},
        versions,
        lambda row: BackgroundContext(
            TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BiosphereProfile("ecoinvent", "3.9")
        ),
        lambda profile, row, index, exchange: index != 2,
        split,
        converted={1},
    )
    assert history["retired_identities"] == history["supplier_inventory_pairs"] == 2
    assert history["untraced_identities"] == [foreground]
    assert history["earlier_exchange_positions"] == 2
    assert history["earlier_publications"] == 1
    assert history["revised_inventories"] == history["revised_inventories_passing_with_dependencies"] == 1
    observed = {row["identity"]: row["earlier_uses"] for row in history["identities"]}
    for key, match in [(archived, "archived"), (projected, "projected")]:
        assert observed[key] == [
            {
                "dataset_id": 1,
                "version_id": 13,
                "version": "1.0.9",
                "exchange_index": index,
                "source_version": "3.9",
                "match": match,
                "current_version": "1.0.10",
            }
            for index in (0, 3)
        ]
    assert (uses, versions) == original


@pytest.mark.parametrize("errors", [(), ("bad_route",)])
def test_incomplete_history_cannot_support_retirement(errors):
    current = _publication("1.1.0", id=17, status="published")
    earlier = _publication("1.0.0", _edge(STEAM))
    with pytest.raises(ValueError, match="Incomplete historical projection"):
        trace_publication_history(
            {(*STEAM[:3], "3.12"): {}},
            {1: current},
            [earlier],
            lambda row: BackgroundContext(
                TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BiosphereProfile("ecoinvent", "3.9")
            ),
            lambda *args: True,
            lambda *args: ({}, errors),
        )
