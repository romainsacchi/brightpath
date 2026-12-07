"""The active 3.12 route only executes evidence-backed supplier decisions."""

import json
from collections import Counter
from copy import deepcopy
from dataclasses import replace
from functools import cache
from itertools import product

import pytest

from brightpath import (
    BackgroundContext,
    BiosphereProfile,
    BrightwayInventory,
    FormatProfile,
    InventoryContext,
    TechnosphereProfile,
)
from brightpath.background import PackageCatalogProvider, execute_background_migration, uvek_quality
from brightpath.background.clic_preparation import CLIC_FOREGROUND_REVIEWS
from brightpath.background.migration import UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
from brightpath.background.rule_approvals import compatibility_rule_fingerprint
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.migrations.resources import load_uvek_technosphere_history, load_uvek_technosphere_resource
from brightpath.models import InventoryDocument
from scripts.audit_uvek_2025_quality import _collect_witnesses, audit_quality, candidate_kind

BIOSPHERE = BiosphereProfile("ecoinvent", "3.10")
SOURCE = BackgroundContext(UVEK_IMPORT_SOURCE, BIOSPHERE)
TARGET = BackgroundContext(UVEK_IMPORT_TARGET, BIOSPHERE)
REVIEWED = "bp-fe65c4020c8f8f4b"
REJECTED = "bp-1b4b649bc04e45db"


def rule(rule_id):
    return next(row for row in load_uvek_technosphere_resource()["replace"] if row["id"] == rule_id)


def foreground(*exchanges):
    identity = {"name": "Foreground quality probe", "reference product": "service", "location": "CH", "unit": "unit"}
    return InventoryDocument(
        data=[{**identity, "exchanges": [{**identity, "type": "production", "amount": 1}, *exchanges]}],
        context=InventoryContext(FormatProfile("brightway_excel"), SOURCE),
    )


@pytest.mark.parametrize("version", ["2025", "2026"])
@pytest.mark.parametrize(
    "rule_id,amount",
    [
        ("bp-fb36b57c4751ac7d", 2),  # Wafer market
        ("bp-c7c88174c5f11ce8", 2),  # Sodium hypochlorite market
        ("bp-ef0d29b6fa71b9c8", -2),  # Swiss mineral oil waste market
        ("bp-dc3ac2fe6b0e61bf", -2),  # Rest-of-world mineral oil waste market
    ],
)
def test_historical_market_reviews_do_not_authorize_unreviewed_hub_consumers(rule_id, amount, version):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": amount})
    before = deepcopy(doc.data)
    target = BackgroundContext(TechnosphereProfile("uvek", version, "cutoff"), BIOSPHERE)
    result = execute_background_migration(doc, target, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == before
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in result.report.issues
    )


def test_softwood_pulp_bark_preserves_dry_mass_without_approving_mixed_fibre_bark():
    ids = ("bp-a2c99befd2f10afa", "bp-b5418d14d6a6cc83", "bp-d697a42560ea7d02", "bp-4b4710e664557d8c")
    doc = foreground(*({**rule(k)["source"], "type": "technosphere", "amount": i} for i, k in enumerate(ids, 1)))
    before = deepcopy(doc.data)
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    assert doc.data == before and len(result.value.data) == 1
    for i, e in enumerate(result.value.data[0]["exchanges"][1:], 1):
        assert e["name"] == "Bark chips, softwood, wet, measured as dry mass, at sawmill"
        assert e["location"] == ("RER" if i < 3 else "CH")
        assert e["unit"] == "kilogram" and e["amount"] == i

    mixed = foreground({**rule("bp-e3c182b5a3fd83bd")["source"], "type": "technosphere", "amount": 1})
    blocked = execute_background_migration(mixed, TARGET, catalog, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is mixed


def test_european_carbon_monoxide_proxy_does_not_authorize_non_european_producers():
    european = ("bp-8297ed8e23e953c6", "bp-6369856abbba50e8")
    other = ("bp-f661c15b3c83dace", "bp-b7cef2289f941a59", "bp-c3d69ac9b7745a89", "bp-61092681042ce38a")

    def inventory(ids):
        return foreground(
            *({**rule(key)["source"], "type": "technosphere", "amount": amount} for amount, key in enumerate(ids, 1))
        )

    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(inventory(european), TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert [(e["name"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        ("Carbon monoxide, CO, at plant", 1),
        ("Carbon monoxide, CO, at plant", 2),
    ]

    original = inventory(european + other)
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, provider, policy)
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    rejected = {
        issue.details["rule_id"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked" and issue.details["disposition"] == "reject"
    }
    assert rejected == set(other)


def test_combine_work_proxy_does_not_authorize_unmatched_crop_and_feed_supplies():
    combine = ("bp-3b7d47a3af04c64a", "bp-79a687736e0b3ea8")
    rejected = (
        "bp-adfcb39d7837dc7c",  # Large Brazilian broadcaster
        "bp-2a64020564b61bc0",  # Global rye seed producer
        "bp-ab124a391a5c3e07",  # Global rye seed market
        "bp-ba706714a1a0249b",  # Fava feed mill
        "bp-de5b09199c3db1ed",  # Delivered fava feed
        "bp-f5a742f2e55279c9",  # Protein pea feed mill
        "bp-90dd6306470dc07c",  # Delivered protein pea feed
        "bp-2226fca042c3267f",  # South African feedlot maize
    )

    def inventory(ids):
        return foreground(
            *({**rule(key)["source"], "type": "technosphere", "amount": amount} for amount, key in enumerate(ids, 1))
        )

    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(inventory(combine), TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (migrated,) = result.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in migrated["exchanges"][1:]] == [
        ("Combine harvesting", "hectare", 1),
        ("Combine harvesting", "hectare", 2),
    ]

    original = inventory(combine + rejected)
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, provider, policy)
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_crushed_gravel_contract_distinguishes_joint_quarry_and_hard_rock_producers():
    joint_quarry = ("bp-38dc924841aa28dc", "bp-5cca0bab8f24d584", "bp-f0214b300f6864e5")
    hard_rock = ("bp-d13e043ca8202f58", "bp-ec8ad806caeb504e")

    def inventory(ids):
        return foreground(
            *({**rule(key)["source"], "type": "technosphere", "amount": amount} for amount, key in enumerate(ids, 1))
        )

    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    valid = execute_background_migration(inventory(joint_quarry), TARGET, provider, policy)
    assert valid.succeeded, valid.report.to_json()
    (converted,) = valid.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == [
        ("Gravel, crushed, at mine", "CH", "kilogram", amount) for amount in (1, 2, 3)
    ]

    mixed = inventory(joint_quarry + hard_rock)
    before = deepcopy(mixed.data)
    blocked = execute_background_migration(mixed, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is mixed and not blocked.report.changes
    assert mixed.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(hard_rock, "reject")


def test_pellet_facility_and_regional_iron_pellet_substitutions_remain_blocked():
    rejected = {
        "bp-86859003f6db7a98": "extruder",
        "bp-d96f00731e20968b": "extruder",
        "bp-f334157dc603db7a": "extruder",
        "bp-ec520b23890279e3": "concentrate transport",
        "bp-f2f00cf46a431d54": "blast-furnace-gas",
    }
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for amount, key in enumerate(rejected, 1))
    )
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == before
    failures = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert failures.keys() == rejected.keys()
    for key, fragment in rejected.items():
        assert failures[key].details["disposition"] == "reject" and fragment in failures[key].message


def test_generic_rest_of_world_iron_pellets_use_global_producer_without_rescaling():
    key = "bp-5e0b34415d5b2942"
    doc = foreground({**rule(key)["source"], "type": "technosphere", "amount": 3.75, "formula": "pellets"})
    before = deepcopy(doc.data)
    result = execute_background_migration(
        doc, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert doc.data == before
    (converted,) = result.value.data
    (_, pellets) = converted["exchanges"]
    assert pellets["name"] == pellets["reference product"] == "Pellets, iron, at plant"
    assert (pellets["location"], pellets["unit"], pellets["amount"], pellets["formula"]) == (
        "GLO",
        "kilogram",
        3.75,
        "pellets",
    )


def test_aluminium_cladding_does_not_change_specified_glazing_or_disposal():
    keys = ("bp-bbb0f69d9e70009e", "bp-1a6bce1ea202e6b3")
    exchanges = [{**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in keys]
    doc = foreground(*exchanges)
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == before
    assert {
        issue.details["rule_id"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
        and issue.details["disposition"] == "reject"
        and "thermal specification" in issue.message
    } == set(keys)


def test_tempering_and_loose_cellulose_map_to_the_material_or_service_before_installation():
    expected = {
        "bp-52f4644e29be42cc": ("Tempering, flat glass", "RER", 2),
        "bp-234fbab1cab58126": ("Tempering, flat glass", "RER", 3),
        "bp-2d36798997c7a7e8": ("Cellulose fibres (injected) (isofloc 2012)", "CH", 4),
        "bp-cd229cf309171e99": ("Cellulose fibres (injected) (isofloc 2012)", "CH", 5),
    }
    doc = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": amount}
            for key, (_, _, amount) in expected.items()
        )
    )
    before = deepcopy(doc.data)
    result = execute_background_migration(
        doc, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert doc.data == before
    (converted,) = result.value.data
    assert [(e["name"], e["location"], e["amount"]) for e in converted["exchanges"][1:]] == list(expected.values())
    assert all(e["unit"] == "kilogram" and e["reference product"] == e["name"] for e in converted["exchanges"][1:])


def test_generic_ready_mix_does_not_authorize_different_aerated_or_exposure_class_concrete():
    rows = {
        "bp-0b15a04d51660475": ("Concrete, normal, at plant", "cubic meter", 2),
        "bp-a4a9eb00e6b51b8b": ("Autoclaved aerated concrete block, at plant", "kilogram", 3),
    }
    rejected = ("bp-72b9cab2b9e8e400", "bp-5f27281535a39ef3", "bp-4b32fdcd4bdc6989", "bp-c169587420656375")
    exchanges = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount} for key, (_, _, amount) in rows.items()
    ]
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(foreground(*exchanges), TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == list(rows.values())

    mixed = foreground(*exchanges, *({**rule(key)["source"], "type": "technosphere", "amount": 4} for key in rejected))
    before = deepcopy(mixed.data)
    failed = execute_background_migration(mixed, TARGET, provider, policy)
    assert not failed.succeeded and failed.value is mixed and not failed.report.changes
    assert mixed.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in failed.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_parana_pine_preserves_forest_mill_and_port_boundaries_without_approving_delivered_markets():
    expected = {
        "bp-567dfc334018ba39": ("Roundwood, paraná pine (SFM), under bark, u=50%, at forest road", "BR", 1),
        "bp-41f6d97c0ce52fb8": ("Roundwood, paraná pine (SFM), under bark, u=50%, at forest road", "BR", 2),
        "bp-022d78942b6494f8": ("Sawn timber, paraná pine (SFM), kiln dried, u=15%, at sawmill", "BR", 3),
        "bp-1c681bf49d1cf3b2": ("Sawn timber, paraná pine (SFM), kiln dried, u=15%, at sawmill", "BR", 4),
        "bp-30c819d8efb6fd27": ("Sawn timber, paraná pine (SFM), u=15%, BR, at maritime harbour", "RER", 5),
    }
    approved = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount} for key, (_, _, amount) in expected.items()
    ]
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(foreground(*approved), TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(e["name"], e["location"], e["amount"]) for e in converted["exchanges"][1:]] == list(expected.values())
    assert all(e["unit"] == "cubic meter" for e in converted["exchanges"][1:])

    rejected = ("bp-464e47dc5b939e33", "bp-5064070049b8138d", "bp-1780d73d9f3e8343", "bp-4f53ef50208da6ef")
    doc = foreground(*approved, *({**rule(key)["source"], "type": "technosphere", "amount": 6} for key in rejected))
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, catalog, policy)
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_legacy_market_candidates_do_not_inherit_producer_approval():
    approved = {**rule("bp-daf56fa67da1b537")["source"], "type": "technosphere", "amount": 2}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(foreground(approved), TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    _, output = result.value.data[0]["exchanges"]
    assert (output["name"], output["unit"], output["amount"]) == (
        "Zinc monosulphate, ZnSO4.H2O, at plant",
        "kilogram",
        2,
    )

    rejected = ("bp-42273316fd26e3c9", "bp-7662bdda40c85a2b", "bp-24b6704674161119")
    doc = foreground(approved, *({**rule(key)["source"], "type": "technosphere", "amount": 3} for key in rejected))
    before = deepcopy(doc.data)
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
    assert doc.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_concentrate_links_do_not_replace_delivered_bulk_or_change_zinc_grade():
    approved = {**rule("bp-1d22f6343ee70bd2")["source"], "type": "technosphere", "amount": 2}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(foreground(approved), TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    _, output = result.value.data[0]["exchanges"]
    assert (output["name"], output["unit"], output["amount"]) == ("Lead concentrate, at beneficiation", "kilogram", 2)

    rejected = ("bp-f6bab24df4107e65", "bp-78e1198dde9f16be", "bp-510a67867a4f4539")
    doc = foreground(approved, *({**rule(key)["source"], "type": "technosphere", "amount": 3} for key in rejected))
    before = deepcopy(doc.data)
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
    assert doc.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_burnt_shale_is_not_approved_by_the_finished_cement_mapping():
    approved = {**rule("bp-621b20ba8a27193a")["source"], "type": "technosphere", "amount": 2}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(foreground(approved), TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    _, output = result.value.data[0]["exchanges"]
    assert (output["name"], output["unit"], output["amount"]) == ("CEM II, B cement, at plant", "kilogram", 2)

    rejected = ("bp-05658158a6593911", "bp-7abe019b2f056a2f", "bp-54d5992b88e9e18a")
    doc = foreground(approved, *({**rule(key)["source"], "type": "technosphere", "amount": 3} for key in rejected))
    before = deepcopy(doc.data)
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
    assert doc.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_flexible_foam_grades_are_not_replaced_by_one_generic_recipe():
    rejected = ("bp-369a2214aac3f672", "bp-ed8b6c1b6ee924be", "bp-e9d6ff673999ee1f")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in rejected))
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_borehole_heat_preserves_european_scope_and_blocks_inconsistent_combustion():
    approved = {**rule("bp-949777ed3e9e57ef")["source"], "type": "technosphere", "amount": 2}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(foreground(approved), TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    _, output = result.value.data[0]["exchanges"]
    assert (output["name"], output["unit"], output["amount"]) == (
        "Heat, borehole heat exchanger, at brine-water heat pump 10kW",
        "megajoule",
        2,
    )

    rejected = ("bp-ae0b6634e2fc877e", "bp-a4378b14ed8e8835", "bp-3f1ef97c968da524")
    doc = foreground(approved, *({**rule(key)["source"], "type": "technosphere", "amount": 3} for key in rejected))
    before = deepcopy(doc.data)
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
    assert doc.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_inorganic_potassium_markets_distinguish_chloride_and_compound_supply():
    approved = {**rule("bp-bc0cce12614575ab")["source"], "type": "technosphere", "amount": 2}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(foreground(approved), TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    _, output = result.value.data[0]["exchanges"]
    assert (output["name"], output["unit"], output["amount"]) == (
        "Average mineral fertiliser, as K2O, at regional storehouse",
        "kilogram",
        2,
    )

    rejected = ("bp-16c147abe22b322b", "bp-48cf1ddbc15bef79", "bp-98273ea5ce2b8f5c")
    doc = foreground(approved, *({**rule(key)["source"], "type": "technosphere", "amount": 3} for key in rejected))
    before = deepcopy(doc.data)
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
    assert doc.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_fertiliser_acid_construction_approval_does_not_extend_to_acid_or_rock_supplies():
    construction = rule("bp-4687e1740359cd2d")["source"]
    doc = foreground({**construction, "type": "technosphere", "amount": 2})
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    _, output = result.value.data[0]["exchanges"]
    assert (output["name"], output["location"], output["unit"], output["amount"]) == (
        "Phosphoric acid plant, fertiliser grade",
        "US",
        "unit",
        2,
    )

    rejected = (
        "bp-dd358bf0c51c6bef",
        "bp-2a67efbc66942c3c",
        "bp-85e85050112dd076",
        "bp-13f3a0f8dfd2252b",
        "bp-0425b769f39e0c75",
        "bp-73062d9bc205e3c5",
    )
    mixed = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in rejected))
    before = deepcopy(mixed.data)
    blocked = execute_background_migration(mixed, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is mixed and not blocked.report.changes
    assert mixed.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


@pytest.mark.parametrize(
    "pipe,code",
    [
        ("distribution", "7b4f5f8aa2a4569080b30a9b446bc3b0"),
        ("transmission", "b30a81d3da6d5068b1b12c2fddd55499"),
    ],
)
def test_mixed_orthophosphate_does_not_replace_trisodium_phosphate_in_pipe_cleaners(pipe, code):
    owner = {
        "name": f"aluminium-zinc-silicon coating production, hot-dip, on {pipe} pipe",
        "reference product": f"aluminium-zinc-silicon coating, on {pipe} pipe",
        "location": "RER",
        "unit": "kilogram",
    }
    keys = ("bp-c8f438394c9afbf2", "bp-efbb41b821c6445a")
    doc = foreground().replace(
        data=[
            {
                **owner,
                "code": code,
                "exchanges": [
                    {**owner, "type": "production", "amount": 1},
                    {**rule(keys[0])["source"], "type": "technosphere", "amount": 0.2},
                    {**rule(keys[1])["source"], "type": "technosphere", "amount": 0.3},
                ],
            }
        ]
    )
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(keys, "reject")


def test_historical_swiss_glass_preserves_each_colour_without_accepting_row_factory_supplies():
    swiss = ("bp-44e02e4e60488a5b", "bp-78f4ab87cde39af1", "bp-b4b77762d1223684")
    regional = ("bp-ff93f645ff72572d", "bp-276abeb30f7a391b", "bp-da3261bfb78e99ef")
    exchanges = [{**rule(key)["source"], "type": "technosphere", "amount": i} for i, key in enumerate(swiss, 1)]
    doc = foreground(*exchanges)
    before = deepcopy(doc.data)
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    assert doc.data == before and len(result.value.data) == 1
    for i, (colour, exchange) in enumerate(zip(("brown", "green", "white"), result.value.data[0]["exchanges"][1:]), 1):
        assert exchange["name"] == f"xx Packaging glass, {colour}, at plant"
        assert exchange["location"] == "CH" and exchange["unit"] == "kilogram" and exchange["amount"] == i

    for key in regional:
        mixed = foreground(*exchanges, {**rule(key)["source"], "type": "technosphere", "amount": 4})
        before = deepcopy(mixed.data)
        blocked = execute_background_migration(mixed, TARGET, catalog, policy)
        assert not blocked.succeeded and blocked.value is mixed and mixed.data == before
        assert any(issue.details.get("rule_id") == key for issue in blocked.report.issues)


def test_generic_sulfuric_acid_does_not_replace_specific_recovery_outputs():
    keys = (
        "bp-0537723c02db3b59",
        "bp-14250d7c4d9d3a5e",
        "bp-2a94facde483e62c",
        "bp-35b97c63de335858",
        "bp-c65c0049a34beaea",
    )
    generic = {**rule("bp-5657e8b7ef79a912")["source"], "type": "technosphere", "amount": 2.5}
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(foreground(generic), TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    exchange = result.value.data[0]["exchanges"][1]
    assert exchange["name"] == "Sulphuric acid, liquid, at plant"
    assert exchange["location"] == "RER" and exchange["unit"] == "kilogram" and exchange["amount"] == 2.5

    doc = foreground(generic, *({**rule(key)["source"], "type": "technosphere", "amount": 1.5} for key in keys))
    before = deepcopy(doc.data)
    blocked = execute_background_migration(doc, TARGET, catalog, policy)
    assert not blocked.succeeded and blocked.value is doc and doc.data == before
    assert set(keys).issubset({issue.details.get("rule_id") for issue in blocked.report.issues})


def test_inert_sanitary_landfill_keeps_treatment_mass_without_approving_collection():
    key = "bp-5ec1f9f7a6103c98"
    catalog = PackageCatalogProvider()
    doc = foreground({**rule(key)["source"], "type": "technosphere", "amount": -2.5})
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, catalog, MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    assert doc.data == original
    assert len(result.value.data) == 1
    (_, exchange) = result.value.data[0]["exchanges"]
    assert exchange["name"] == "Disposal, inert material, 0% water, to sanitary landfill"
    assert exchange["unit"] == "kilogram" and exchange["amount"] == 2.5

    waste_market = {**rule(key)["source"], "name": "market for inert waste"}
    market_doc = foreground({**waste_market, "type": "technosphere", "amount": -2.5})
    blocked = execute_background_migration(market_doc, TARGET, catalog, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is market_doc


def test_untreated_wood_sanitary_landfill_preserves_wet_mass():
    key = "bp-208ca3ac5bafc0dd"
    assert uvek_quality.load_uvek_quality_review()["decisions"][key]["confidence"] == "medium"
    doc = foreground({**rule(key)["source"], "type": "technosphere", "amount": -2.5})
    original = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert outcome.succeeded, outcome.report.to_json()
    (out,) = outcome.value.data
    _, exc = out["exchanges"]
    assert exc["name"] == "Disposal, wood untreated, 20% water, to sanitary landfill"
    assert (exc["location"], exc["unit"], exc["amount"]) == ("CH", "kilogram", 2.5)
    assert doc.data == original


def test_waste_transport_does_not_fall_back_to_mismatched_collection_or_treatment():
    keys = ("bp-1065225b399d986b", "bp-1624148d964ae6a2", "bp-f4851bb114682b50")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -2.5} for key in keys))
    original = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not outcome.succeeded and outcome.value is doc and not outcome.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in outcome.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(keys, "reject")
    assert doc.data == original


def test_historical_zambian_tailings_approval_cannot_bypass_current_foreground_scope():
    from brightpath import DATA_DIR

    review = json.loads((DATA_DIR / "export/uvek_direct_waste_services_39_review.json").read_text())
    historical = next(row for row in review["records"] if row["rule_id"] == "bp-d79552cf92e20874")
    doc = foreground({**historical["rule"]["source"], "type": "technosphere", "amount": -2.5})
    before = deepcopy(doc.data)
    policy = replace(
        MigrationPolicy.permissive(),
        approved_compatibility_rules=(historical["scope_fingerprint"],),
    )
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert not result.succeeded and result.value is doc and doc.data == before
    assert any(
        issue.details.get("rule_id") == historical["rule_id"]
        and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in result.report.issues
    )


def test_average_european_hypochlorite_preserves_active_mass_without_approving_markets():
    key = "bp-cc1cb75b69fb6c61"
    catalog = PackageCatalogProvider()
    doc = foreground({**rule(key)["source"], "type": "technosphere", "amount": 0.3})
    original = deepcopy(doc.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    exchange = result.value.data[0]["exchanges"][1]
    assert exchange["name"] == "Sodium hypochlorite, 15% in H2O, at plant"
    assert exchange["amount"] == pytest.approx(2)
    assert exchange["amount"] * 0.15 == pytest.approx(original[0]["exchanges"][1]["amount"])
    assert doc.data == original

    for unreconciled in ("bp-172446e59949fefa", "bp-e34a0a81f4b9a854"):
        other = foreground({**rule(unreconciled)["source"], "type": "technosphere", "amount": 0.3})
        blocked = execute_background_migration(other, TARGET, catalog, MigrationPolicy.permissive())
        assert not blocked.succeeded and blocked.value is other and not blocked.report.changes


@pytest.mark.parametrize("version, owner_index", [("3.12", 0), ("3.10", 1)])
def test_reviewed_row_hypochlorite_purchases_preserve_active_mass(version, owner_index):
    key = "bp-172446e59949fefa"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][key]
    owner = decision["foregrounds"][owner_index]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    purchase = {**rule(key)["source"], "type": "technosphere", "amount": 0.3}
    source = BackgroundContext(TechnosphereProfile("ecoinvent", version, "cutoff"), BIOSPHERE)
    original = foreground(purchase).replace(
        context=InventoryContext(FormatProfile("brightway_excel"), source),
        data=[
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, purchase],
            }
        ],
    )
    before = deepcopy(original.data)
    catalog = PackageCatalogProvider()
    result = execute_background_migration(
        original, TARGET, catalog, MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )

    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    (converted,) = result.value.data
    exchange = converted["exchanges"][1]
    assert exchange["name"] == "Sodium hypochlorite, 15% in H2O, at plant"
    assert (exchange["location"], exchange["unit"]) == ("RER", "kilogram")
    assert exchange["amount"] * 0.15 == pytest.approx(purchase["amount"])
    assert original.data == before

    unreviewed = original.replace(data=[{**before[0], "code": "unreviewed-hypochlorite-purchase"}])
    blocked = execute_background_migration(unreviewed, TARGET, catalog, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is unreviewed
    assert any(
        issue.details.get("rule_id") == key and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_finished_corrugated_boxes_use_native_box_production_without_approving_delivery():
    approved = ("bp-e964ee7b7e36d480", "bp-21e85fb613c5fbf0")
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    original = foreground(
        *({**rule(k)["source"], "type": "technosphere", "amount": i} for i, k in enumerate(approved, 1))
    )
    before = deepcopy(original.data)
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    for i, (exchange, key) in enumerate(zip(result.value.data[0]["exchanges"][1:], approved, strict=True), 1):
        decision = decisions[key]
        assert (decision["disposition"], decision["confidence"]) == ("keep", "medium")
        assert exchange["name"] == "Packaging, corrugated board, mixed fibre, single wall, at plant"
        assert exchange["amount"] == i and exchange["unit"] == "kilogram"
    assert original.data == before

    for key in ("bp-0983209c5d8a55bf", "bp-4008952d8edcea26"):
        doc = foreground({**rule(key)["source"], "type": "technosphere", "amount": 1})
        blocked = execute_background_migration(doc, TARGET, catalog, MigrationPolicy.permissive())
        assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes


def test_regional_paper_and_polymer_producers_reuse_reviewed_native_references():
    keys = (
        "bp-9b5b8f494e27ba44",
        "bp-b64925fd304386a4",
        "bp-ddc8945d9e126129",
        "bp-23c4138b6cbaf174",
        "bp-e8bfc6aa2675a27f",
        "bp-892292079acb28f3",
        "bp-8a33b5519c9fefc1",
    )
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": i} for i, key in enumerate(keys, 1))
    )
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, [(i.code, i.message) for i in result.report.issues]
    (converted,) = result.value.data
    for i, (exchange, key) in enumerate(zip(converted["exchanges"][1:], keys, strict=True), 1):
        review = decisions[key]
        assert review["disposition"] == "keep" and review["confidence"] == "medium"
        assert [exchange[f] for f in ("name", "reference product", "location", "unit")] == review["witnesses"]["target"][
            "identity"
        ]
        assert exchange["amount"] == i
    assert doc.data == before


def test_foam_replacements_cannot_use_the_unbalanced_native_resin():
    keys = (
        "bp-054ee08b911dedc4",
        "bp-8ae068099d4df9dd",
        "bp-2a9bf2e65093ff5e",
        "bp-44816f7ea7619c2c",
        "bp-61ddaa84c67b44b5",
        "bp-a0fca8088246a261",
        "bp-b8d55e82354006e5",
        "bp-d2bf06c3fd992ac5",
        "bp-dbd7f297e47be6e9",
        "bp-f2002b0b120cade1",
        "bp-24b7150da059f09b",
    )
    resin = ["Polystyrene, expandable, at plant"] * 2 + ["RER", "kilogram"]
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    for key in keys:
        decision = decisions[key]
        assert decision["disposition"] == "reject"
        assert any(w["identity"] == resin and w["role"] == "target" for w in decision["dependency_witnesses"])
    demands = {key: {**rule(key)["source"], "type": "technosphere", "amount": 1} for key in keys}
    doc = foreground(*demands.values())
    fields = ("name", "reference product", "location", "unit")
    identity = dict(
        zip(fields, ("perovskite wafer cleaning", "perovskite wafer, cleaned", "DE", "square meter"), strict=True)
    )
    doc = doc.replace(
        data=[
            *doc.data,
            {
                **identity,
                "code": "55de5042e33c01694ad578b0abaa1ea0",
                "exchanges": [{**identity, "type": "production", "amount": 1}, dict(demands["bp-24b7150da059f09b"])],
            },
        ]
    )
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes and doc.data == before
    assert {
        issue.details["rule_id"] for issue in result.report.issues if issue.details.get("disposition") == "reject"
    } == set(keys)


def test_corrected_eps_water_is_only_used_for_the_exact_clic_purchase():
    key = "bp-5b8870937f5c5812"
    alternative = uvek_quality.load_uvek_quality_review()["decisions"][key]["recipe_alternative"]
    (scope,) = alternative["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, scope["identity"], strict=True))
    production = {**identity, "amount": 1, "type": "production"}
    purchase = {**rule(key)["source"], **alternative["exchange_match"], "type": "technosphere"}
    owner = {**identity, "code": scope["code"], "exchanges": [production, purchase]}
    doc = foreground().replace(data=[owner])
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert doc.data == before
    converted, *generated = result.value.data
    assert len(generated) == 3
    helpers = {dataset["brightpath_conversion"]["recipe_id"]: dataset for dataset in generated}
    market = helpers[alternative["recipe_id"]]
    board = helpers["uvek-eps-foam-water-air-units"]
    resin = helpers["uvek-eps-resin-water-air-units"]
    assert converted["exchanges"][1]["input"][1] == market["code"]
    assert converted["exchanges"][1]["amount"] == purchase["amount"] == 94_000
    for parent, child, amount in ((market, board, 1.016), (board, resin, 1.04)):
        (linked,) = [
            e
            for e in parent["exchanges"]
            if e["type"] == "technosphere" and all(e[field] == child[field] for field in fields)
        ]
        assert linked["amount"] == amount
    water = [e for e in resin["exchanges"] if e["name"] == "Water" and tuple(e["categories"]) == ("air",)]
    assert sorted(e["amount"] for e in water) == pytest.approx([0.0042613, 0.012471])
    assert [
        e["amount"] for e in resin["exchanges"] if e["name"] == "Water" and tuple(e["categories"]) == ("water",)
    ] == [1.3141]
    for changed in (
        {**owner, "code": "unreviewed"},
        {**owner, "exchanges": [production, {**purchase, "amount": 93_999}]},
        {**owner, "exchanges": [production, purchase, purchase.copy()]},
    ):
        other = doc.replace(data=[changed])
        blocked = execute_background_migration(other, TARGET, provider, policy)
        assert not blocked.succeeded and blocked.value is other and not blocked.report.changes
        assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


@pytest.mark.parametrize(
    "key,name,location",
    [
        ("bp-c2dbf0a6df7562c0", "Rape oil, at oil mill", "RER"),
        ("bp-83f72b538cd6e092", "Rape oil, at oil mill", "CH"),
        ("bp-28e6219fc92c2104", "Rape oil, at oil mill", "CH"),
        ("bp-3fa151187142a6f8", "Rape oil, at regional storage", "CH"),
    ],
)
def test_crude_rapeseed_oil_keeps_mill_and_delivered_boundaries_distinct(key, name, location):
    document = foreground({**rule(key)["source"], "type": "technosphere", "amount": 2.5})
    before = deepcopy(document.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    _, oil = dataset["exchanges"]
    assert (oil["name"], oil["location"], oil["unit"], oil["amount"]) == (
        name,
        location,
        "kilogram",
        2.5,
    )
    assert document.data == before


def test_generic_dried_paddy_does_not_replace_regional_farming_or_basmati():
    key = "bp-be79185e17e98463"
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    generic = foreground({**rule(key)["source"], "type": "technosphere", "amount": 3.5})
    original = deepcopy(generic.data)
    converted = execute_background_migration(generic, TARGET, provider, policy)
    assert converted.succeeded, converted.report.to_json()
    assert generic.data == original
    _, rice = converted.value.data[0]["exchanges"]
    assert (rice["name"], rice["location"], rice["unit"], rice["amount"]) == ("Rice, at farm", "US", "kilogram", 3.5)

    rejected = ("bp-9c6bca26611b2b7d", "bp-a69bc90f1510d177", "bp-4c9a14d6a3e8a879", "bp-cf7bd2391493dcef")
    regional = foreground(*({**rule(rid)["source"], "type": "technosphere", "amount": 3.5} for rid in rejected))
    blocked = execute_background_migration(regional, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is regional and not blocked.report.changes
    assert {
        issue.details["rule_id"]
        for issue in blocked.report.issues
        if issue.details.get("disposition") == "reject"
    } == set(rejected)


def test_raw_bentonite_quarry_preserves_mass_without_activating_clay():
    keys = ("bp-21c866569e03b614", "bp-e211b4d3748c3054")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in keys))
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    assert doc.data == before and len(result.value.data) == 1
    assert [(x["name"], x["location"], x["unit"], x["amount"]) for x in result.value.data[0]["exchanges"][1:]] == [
        ("Bentonite, at mine", "DE", "kilogram", 2.5),
        ("Bentonite, at mine", "DE", "kilogram", 2.5),
    ]


def test_lithium_chloride_and_adipic_acid_keep_dry_mass_without_approving_coproducts():
    approved = ("bp-3d67524204abd6ab", "bp-b931d52314dd4c33")
    inputs = [{**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in approved]
    doc = foreground(*inputs)
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert doc.data == before
    (converted,) = result.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == [
        ("Lithium chloride, at plant", "kilogram", 2.5),
        ("Adipic acid, at plant", "kilogram", 2.5),
    ]
    coproducts = ("bp-6132f4beab2f2b86", "bp-78b7ebba0e5b7c2a")
    mixed = foreground(*inputs, *({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in coproducts))
    blocked = execute_background_migration(mixed, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is mixed and not blocked.report.changes
    assert {i.details["rule_id"] for i in blocked.report.issues if i.details.get("disposition") == "reject"} == set(
        coproducts
    )


def test_monoethyl_glycol_ether_uses_the_documented_native_product():
    keys = ("bp-c3bb30501743d935", "bp-a9f98495be0f0d5f")
    demands = [{**rule(key)["source"], "type": "technosphere", "amount": 2} for key in keys]
    doc = foreground(*demands)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(e["name"], e["location"], e["amount"]) for e in converted["exchanges"][1:]] == [
        ("Ethylene glycol monoethyl ether, at plant", "RER", 2),
    ] * 2
    assert doc.data[0]["exchanges"][1:] == demands


def test_leach_residue_and_restricted_refinery_coproducts_fail_closed():
    keys = (
        "bp-5e3c505147beec75",
        "bp-c0e284029ae2e2a2",
        "bp-0ed57169b1edb620",
        "bp-f285bdb80737903f",
        "bp-b5e51fd521311300",
    )
    amounts = (-2, -3, 4, 5, 6)
    inputs = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount}
        for key, amount in zip(keys, amounts, strict=True)
    ]
    russian_copper = {**rule("bp-fbfa9944071bfce6")["source"], "type": "technosphere", "amount": 6}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    kept = execute_background_migration(foreground(russian_copper), TARGET, provider, policy)
    assert kept.succeeded, kept.report.to_json()
    (converted,) = kept.value.data
    exchange = converted["exchanges"][1]
    assert (exchange["location"], exchange["unit"], exchange["amount"]) == ("RU", "kilogram", 6)

    doc = foreground(russian_copper, *inputs)
    before = deepcopy(doc.data)
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
    assert blocked.value.data == before
    assert {
        i.details["rule_id"]
        for i in blocked.report.issues
        if i.code == "migration.uvek_supplier_quality_blocked" and i.details["disposition"] == "reject"
    } == set(keys)


def test_candidate_filter_keeps_profile_deletions_and_same_identity_ambiguity():
    source = {"name": "Supplier", "reference product": "Material", "location": "GLO", "unit": "kg"}
    requested = ("Supplier", "Material", "GLO", "kilogram")
    delete = {
        "id": "profile-deletion",
        "source": source,
        "reference_flow_sign_review": {
            "evidence": [],
            "profiles": [
                {
                    "source_profile": {"family": "ecoinvent", "version": "3.12", "system_model": "cutoff"},
                    "operation": "delete",
                    "review_ref": "approved",
                }
            ],
        },
    }
    resource = {
        "replace": [delete, {**delete, "id": "second", "reference_flow_sign_review": {}}],
        "delete": [{"id": "wrong-unit", "source": {**source, "unit": "megajoule"}}],
        "disaggregate": [{"id": "different-supplier", "source": {**source, "name": "Other supplier"}}],
    }
    before = deepcopy(resource)
    for profile in (UVEK_IMPORT_SOURCE, TechnosphereProfile("ecoinvent", "3.11", "cutoff")):
        all_candidates = uvek_quality.reviewed_candidates(resource, profile)
        filtered = uvek_quality.reviewed_candidates(resource, profile, identities={requested})
        assert filtered == {requested: all_candidates[requested]}
        assert len(filtered[requested]) == 2
    assert all_candidates[requested][0][1]["reference_flow_sign_review"]["status"] == "unresolved"
    assert uvek_quality.reviewed_candidates(resource, UVEK_IMPORT_SOURCE, identities={requested})[requested][-1] == (
        "delete",
        {"id": "profile-deletion", "source": source, "approved_omission": True, "review_ref": "approved"},
    )
    assert resource == before


def test_reviewed_heat_references_keep_useful_megajoules_without_another_profile_fallback():
    keys = ("bp-258dc65ea1d5be21", "bp-beb4404bd4a00452")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 3.5} for key in keys))
    before = deepcopy(doc.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    (dataset,) = result.value.data
    boiler, mix = dataset["exchanges"][1:]
    assert (boiler["name"], boiler["location"]) == ("xx Heat, natural gas, at boiler modulating >100kW", "RER")
    assert (mix["name"], mix["location"]) == ("Heat, from natural gas", "CH")
    assert all((x["amount"], x["unit"]) == (3.5, "megajoule") for x in (boiler, mix))
    assert doc.data == before

    resource = load_uvek_technosphere_resource()
    other = TechnosphereProfile("ecoinvent", "3.11", "cutoff")
    index = uvek_quality.reviewed_candidates(resource, other)
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    for key in keys:
        identity = tuple(decisions[key]["witnesses"]["source"]["identity"])
        assert uvek_quality.supplier_review(resource, index[identity], decisions, other, UVEK_IMPORT_TARGET)[0] == (
            "unresolved"
        )


def test_regional_industrial_producers_keep_grade_and_coproduct_reference():
    keys = (
        "bp-14b3dc0c5bf2a90e",
        "bp-1f1d21180f0760b2",
        "bp-29fb12731244e43c",
        "bp-c38814d54d8be0f1",
        "bp-7efe4c82bbcc4413",
        "bp-ced4a1dbd4adf5f2",
        "bp-6662519d31e4c4bc",
        "bp-1aebe9bfc8d8987b",
        "bp-2e53b9a2c67e0ed8",
        "bp-570069ce5c01b6d1",
        "bp-5047164bcd4ffcca",
        "bp-e65b4653a6dc5bc9",
        "bp-011ffba3405f116e",
        "bp-cd6c70896dbe1312",
        "bp-cfcd8036baf24c1f",
        "bp-6d707cf18634a914",
        "bp-ae54cc43760717bb",
        "bp-d3645ef7bdd6aea6",
        "bp-5ac814935391dd7b",
        "bp-9b5b4fc9206c7f21",
        "bp-5035f50ce749863f",
        "bp-5b5966483046df79",
        "bp-77d881096280e917",
        "bp-13d44f81bad36f82",
    )
    fields = ("name", "reference product", "location", "unit")
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    original = foreground(
        *({**rule(k)["source"], "type": "technosphere", "amount": i + 1} for i, k in enumerate(keys))
    )
    before = deepcopy(original.data)
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    converted = execute_background_migration(original, TARGET, catalog, policy)
    assert converted.succeeded, [(i.code, i.message) for i in converted.report.issues]
    (dataset,) = converted.value.data
    for i, (exchange, key) in enumerate(zip(dataset["exchanges"][1:], keys, strict=True), 1):
        decision = decisions[key]
        assert (decision["disposition"], decision["confidence"]) == ("keep", "medium")
        assert [exchange[k] for k in fields] == decision["witnesses"]["target"]["identity"]
        assert exchange["amount"] == i
    assert original.data == before


def test_clic_casting_and_refining_chlorine_preserves_mass_across_regional_split():
    rule_id = "bp-9de0ca70214f2aa1"
    reviews = uvek_quality.load_uvek_quality_review()["decisions"]
    scope = reviews[rule_id]["foregrounds"][1:]
    assert scope == reviews["bp-2bb63f4b67e587b4"]["foregrounds"][1:] and len(scope) == 9
    background = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    context = InventoryContext(FormatProfile("brightway_excel"), background)
    purchase = {**rule(rule_id)["source"], "type": "technosphere"}
    doses = (
        9.466787522916784e-06,
        2.112840056256077e-05,
        0.0002,
        9.514759486599193e-05,
        2.854580629048213e-05,
        0.0003720146339063468,
        0.009302165025575628,
        0.0002684373452101006,
        3.67502849283822e-05,
    )
    data = []
    for item, amount in zip(scope, doses, strict=True):
        identity = dict(zip(("name", "reference product", "location", "unit"), item["identity"], strict=True))
        data.append(
            {
                **identity,
                "code": item["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, {**purchase, "amount": amount}],
            }
        )
    original = InventoryDocument(data=data, context=context)
    before = deepcopy(original.data)
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, catalog, policy)
    assert result.succeeded, [(i.code, i.message) for i in result.report.issues]
    for dataset, amount in zip(result.value.data, doses, strict=True):
        supplies = dataset["exchanges"][1:]
        assert {e["name"] for e in supplies} == {"Chlorine, gaseous, membrane cell, at plant"}
        assert sum(e["amount"] for e in supplies) == pytest.approx(amount)
    assert original.data == before
    unrelated = original.replace(data=[{**data[0], "code": "unreviewed"}])
    blocked = execute_background_migration(unrelated, TARGET, catalog, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is unrelated


def test_carbon_spent_pot_lining_maps_to_cement_stabilisation_not_dross():
    treatment_ids = ("bp-e3fb4632914e87c1", "bp-5df79389dfd0e3b6")
    doc = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": amount, "formula": "lining_mass"}
            for key, amount in product(treatment_ids, (-2, 2))
        )
    )
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    name = "xx Disposal, carbon SPL, Al elec.lysis, 0% water, to residual material landfill"
    for exchange, source_exchange in zip(converted["exchanges"][1:], original[0]["exchanges"][1:], strict=True):
        assert (exchange["name"], exchange["reference product"], exchange["location"], exchange["unit"]) == (
            name,
            name,
            "CH",
            "kilogram",
        )
        assert exchange["amount"] == -source_exchange["amount"]
        assert exchange["formula"] == "(lining_mass) * (-1.0)"
    assert doc.data == original


@pytest.mark.parametrize("rule_id", ["bp-67f8423a34757c5d", "bp-cd0d149812e04170"])
def test_spent_pot_lining_market_does_not_inherit_gate_treatment_approval(rule_id):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -2})
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded
    assert any(issue.code == "migration.uvek_supplier_quality_blocked" for issue in result.report.issues)
    assert doc.data == original


def test_bauxite_mine_gate_keeps_shipped_ore_mass_without_adding_delivery():
    mine_ids = (
        "bp-0561c4faf14bd459",
        "bp-5cf4db04cd38a26c",
        "bp-95da34175abc025e",
        "bp-ac793ba5a0fd5d92",
        "bp-bff882b129c16b8c",
        "bp-c48ac00ab3bea98b",
        "bp-e83b6976800f4dd9",
    )
    doc = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": amount, "formula": "ore"}
            for key, amount in product(mine_ids, (-2, 2))
        )
    )
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    for exchange, demand in zip(converted["exchanges"][1:], original[0]["exchanges"][1:], strict=True):
        assert (exchange["name"], exchange["reference product"], exchange["location"], exchange["unit"]) == (
            "Bauxite, at mine",
            "Bauxite, at mine",
            "GLO",
            "kilogram",
        )
        assert exchange["amount"] == demand["amount"]
        assert exchange["formula"] == demand["formula"]
    assert doc.data == original


def test_aluminium_chloride_remains_blocked_without_a_reconciled_dry_salt_inventory():
    mapping = rule("bp-e3788ef3079fb11f")
    doc = foreground({**mapping["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == "reject"
    assert "material inputs" in finding.message and "coproduct quantities" in finding.message


def test_bat4ever_matte_and_recycling_keep_bulk_mineral_purchase_masses():
    review = uvek_quality.load_uvek_quality_review()["decisions"]
    soda_key, sand_key = "bp-bdd23386b11f2233", "bp-dbd744f486420f56"
    names = {
        soda_key: ("Soda, powder, at plant", "RER"),
        sand_key: ("Silica sand, at plant", "DE"),
    }
    scopes = {
        "d53c17875f585cbbaf007a2f2557775c": (soda_key, sand_key),
        "c098e59117495aaaa1ec0bd3fb82829a": (soda_key,),
        "bcbcbf2db1415a978da13068b6355f56": (soda_key,),
    }
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    fields = ("name", "reference product", "location", "unit")
    for code, keys in scopes.items():
        (scope,) = [row for row in review[soda_key]["foregrounds"] if row["code"] == code]
        owner = dict(zip(fields, scope["identity"], strict=True))
        demands = [
            {**rule(key)["source"], "type": "technosphere", "amount": index, "formula": "mineral"}
            for index, key in enumerate(keys, 1)
        ]
        dataset = {
            **owner,
            "code": code,
            "exchanges": [{**owner, "type": "production", "amount": 1}, *demands],
        }
        original = foreground().replace(data=[dataset])
        before = deepcopy(original.data)
        result = execute_background_migration(original, TARGET, provider, policy)
        assert result.succeeded, result.report.to_json()
        for key, demand, row in zip(keys, demands, result.value.data[0]["exchanges"][1:], strict=True):
            name, region = names[key]
            assert tuple(row[field] for field in fields) == (name, name, region, "kilogram")
            assert (row["amount"], row["formula"]) == (demand["amount"], "mineral")
        assert original.data == before

    unrelated = foreground({**rule(soda_key)["source"], "type": "technosphere", "amount": 1})
    blocked = execute_background_migration(unrelated, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is unrelated and not blocked.report.changes
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_bat4ever_nickel_mine_keeps_its_purchased_mining_input_but_not_the_wrong_heat():
    key = "bp-7690fca0a61ae5f3"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][key]
    (scope,) = [
        row for row in decision["foregrounds"] if row["identity"][0] == "nickel ore mining, supply sensitivity, low case"
    ]
    fields = ("name", "reference product", "location", "unit")
    owner = dict(zip(fields, scope["identity"], strict=True))
    demand = {**rule(key)["source"], "type": "technosphere", "amount": 1, "formula": "mining_input"}
    dataset = {
        **owner,
        "code": scope["code"],
        "exchanges": [{**owner, "type": "production", "amount": 1}, demand],
    }
    original = foreground().replace(data=[dataset])
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    converted = execute_background_migration(original, TARGET, provider, policy)
    assert converted.succeeded, converted.report.to_json()
    supply = converted.value.data[0]["exchanges"][1]
    assert [supply[field] for field in fields] == decision["witnesses"]["target"]["identity"]
    assert (supply["amount"], supply["formula"]) == (1, "mining_input")
    assert original.data[0]["exchanges"][1] == demand

    heat = {**rule("bp-76d7635e77b9989d")["source"], "type": "technosphere", "amount": 1}
    with_heat = original.replace(data=[{**dataset, "exchanges": [*dataset["exchanges"], heat]}])
    blocked = execute_background_migration(with_heat, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is with_heat and not blocked.report.changes
    assert any(
        issue.details.get("rule_id") == "bp-76d7635e77b9989d" and "anthracite" in issue.message
        for issue in blocked.report.issues
    )


def test_bat4ever_generic_incineration_preserves_each_waste_row_and_blocks_unreviewed_signs():
    key = "bp-80731b3f645aa9b2"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][key]
    fields = ("name", "reference product", "location", "unit")
    scopes = uvek_quality.reviewed_native_alternatives(decision)
    assert len(scopes) == 6
    grouped = {}
    for scope in scopes:
        (owner,) = scope["foregrounds"]
        assert scope["exchange_match"]["amount"] < 0
        grouped.setdefault((owner["code"], tuple(owner["identity"])), []).append(
            {**rule(key)["source"], "type": "technosphere", **scope["exchange_match"]}
        )
    assert sorted(map(len, grouped.values())) == [1, 1, 2, 2]
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    for (code, owner_identity), demands in grouped.items():
        identity = dict(zip(fields, owner_identity, strict=True))
        dataset = {
            **identity,
            "code": code,
            "exchanges": [{**identity, "type": "production", "amount": 1}, *demands],
        }
        original = foreground().replace(data=[dataset])
        before = deepcopy(original.data)
        converted = execute_background_migration(original, TARGET, provider, policy)
        assert converted.succeeded, converted.report.to_json()
        name = "Disposal, municipal solid waste, 22.9% water, to municipal incineration"
        for row, demand in zip(converted.value.data[0]["exchanges"][1:], demands, strict=True):
            assert tuple(row[field] for field in fields) == (name, name, "CH", "kilogram")
            assert row["amount"] == -demand["amount"] and row["comment"] == demand["comment"]
        assert original.data == before

        opposite = {**demands[0], "amount": -demands[0]["amount"]}
        unreviewed = original.replace(data=[{**dataset, "exchanges": [dataset["exchanges"][0], opposite]}])
        blocked = execute_background_migration(unreviewed, TARGET, provider, policy)
        assert not blocked.succeeded and blocked.value is unreviewed and not blocked.report.changes
        assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_bat4ever_petrol_purchase_uses_regional_storage_and_stays_scoped():
    key = "bp-a3c515458cd0a130"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][key]
    scopes = [scope for scope in decision["foregrounds"] if "supply sensitivity, low case" in scope["identity"][0]]
    assert len(scopes) == 5
    fields = ("name", "reference product", "location", "unit")
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    demand = {**rule(key)["source"], "type": "technosphere", "amount": 0.02, "formula": "petrol"}
    for scope in scopes:
        identity = dict(zip(fields, scope["identity"], strict=True))
        dataset = {
            **identity,
            "code": scope["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
        }
        original = foreground().replace(data=[dataset])
        converted = execute_background_migration(original, TARGET, provider, policy)
        assert converted.succeeded, converted.report.to_json()
        (_, petrol) = converted.value.data[0]["exchanges"]
        assert tuple(petrol[field] for field in fields) == (
            "Petrol, at regional storage",
            "Petrol, at regional storage",
            "RER",
            "kilogram",
        )
        assert (petrol["amount"], petrol["formula"]) == (0.02, "petrol")
        assert original.data[0]["exchanges"][1] == demand

    unrelated = foreground(demand)
    blocked = execute_background_migration(unrelated, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is unrelated and not blocked.report.changes
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_tubular_particleboard_preserves_the_published_volume():
    keys = ("bp-0567557ac4a7bb37", "bp-4337e0f30aa3ea25")
    demands = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount, "formula": "board_volume"}
        for key, amount in product(keys, (-2, 2))
    ]
    original = foreground(*demands)
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    name = "Tubular particleboard, at plant"
    for exchange, demand in zip(dataset["exchanges"][1:], demands, strict=True):
        assert (exchange["name"], exchange["reference product"], exchange["location"], exchange["unit"]) == (
            name,
            name,
            "RER",
            "cubic meter",
        )
        assert (exchange["amount"], exchange["formula"]) == (demand["amount"], "board_volume")
    assert original.data == before


def test_fibreboard_producer_links_keep_the_factory_gate_volume():
    names = {
        "bp-5722bc2b35180a2a": "Fibreboard, hard, at plant",
        "bp-ad34b20ca8a7c636": "Fibreboard, soft, from wet & dry processes, at plant",
        "bp-ff50c5797466f20b": "Fibreboard, soft, from wet & dry processes, at plant",
    }
    demands = tuple(product(names, (-2, 2)))
    doc = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": amount, "formula": "panel_volume"}
            for key, amount in demands
        )
    )
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    for exchange, (key, amount) in zip(dataset["exchanges"][1:], demands, strict=True):
        name = names[key]
        assert (exchange["name"], exchange["reference product"], exchange["location"], exchange["unit"]) == (
            name,
            name,
            "RER",
            "cubic meter",
        )
        assert (exchange["amount"], exchange["formula"]) == (amount, "panel_volume")
    assert doc.data == before

    for key in ("bp-65083dd1660f3e95", "bp-9da15e4bb7b90077"):
        market = foreground({**rule(key)["source"], "type": "technosphere", "amount": 2})
        blocked = execute_background_migration(market, TARGET, provider, policy)
        assert not blocked.succeeded and blocked.value is market and not blocked.report.changes
        (finding,) = [
            issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"
        ]
        assert finding.details["disposition"] == "reject" and "distribution by road, rail and sea" in finding.message


def test_planed_softwood_preserves_grade_and_does_not_unlock_raw_sawmill_mixes():
    approved = ("bp-014433a93330c304", "bp-62425d1005e22180")
    doc = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": amount, "formula": "wood"}
            for key, amount in product(approved, (-2, 2))
        )
    )
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    converted = execute_background_migration(doc, TARGET, provider, policy)
    assert converted.succeeded, converted.report.to_json()
    (dataset,) = converted.value.data
    name = "Sawnwood, production mix, softwood, dried (u=20%), planed, at sawmill"
    for exchange, demand in zip(dataset["exchanges"][1:], before[0]["exchanges"][1:], strict=True):
        assert (exchange["name"], exchange["reference product"], exchange["location"], exchange["unit"]) == (
            name,
            name,
            "CH",
            "cubic meter",
        )
        assert exchange["amount"] == demand["amount"] and exchange["formula"] == "wood"
    assert doc.data == before

    for key in ("bp-3f271a50ad29b1a3", "bp-5645d8c0065af9db"):
        raw = foreground({**rule(key)["source"], "type": "technosphere", "amount": 2})
        blocked = execute_background_migration(raw, TARGET, provider, policy)
        assert not blocked.succeeded and blocked.value is raw and not blocked.report.changes
        (finding,) = [
            issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"
        ]
        assert finding.details["disposition"] == "reject" and "kiln" in finding.message


def test_field_spraying_keeps_matching_equipment_service_separate_from_other_work_rates():
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    us = {**rule("bp-de8d3a361fb62f2c")["source"], "type": "technosphere", "amount": 1.25}
    doc = foreground(us)
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert doc.data == original and len(result.value.data) == 1
    exchange = result.value.data[0]["exchanges"][1]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        "Application of plant protection products, by field sprayer",
        "CH",
        "hectare",
        1.25,
    )

    rejected = ("bp-2e660c2b600cf741", "bp-3a5c0faef0460c6e", "bp-55acd0e7fd9be061")
    mixed = foreground(us, *({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in rejected))
    original = deepcopy(mixed.data)
    result = execute_background_migration(mixed, TARGET, provider, policy)
    assert not result.succeeded and result.value is mixed and mixed.data == original and not result.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_dried_pea_proxies_preserve_the_farm_gate_and_do_not_drop_irrigation():
    approved = ("bp-03d73984d6f527d8", "bp-32ab2c6e121656f6", "bp-6963b933e9db0526", "bp-9cda98178a67d0fa")
    doc = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": amount, "formula": "peas"}
            for key, amount in product(approved, (-2, 2))
        )
    )
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    converted = execute_background_migration(doc, TARGET, provider, policy)
    assert converted.succeeded, converted.report.to_json()
    (dataset,) = converted.value.data
    for exchange, demand in zip(dataset["exchanges"][1:], before[0]["exchanges"][1:], strict=True):
        name = "Protein peas, IP, at farm"
        assert (exchange["name"], exchange["reference product"], exchange["location"], exchange["unit"]) == (
            name,
            name,
            "CH",
            "kilogram",
        )
        assert exchange["amount"] == demand["amount"] and exchange["formula"] == "peas"
    assert doc.data == before

    organic = foreground({**rule("bp-78e5ac3e6805a415")["source"], "type": "technosphere", "amount": 2})
    blocked = execute_background_migration(organic, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is organic and not blocked.report.changes
    (finding,) = [issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == "reject" and "irrigation" in finding.message


def test_board_bark_uses_matching_production_line_and_preserves_dry_mass():
    expected = {
        "bp-07735cf2064a0247": "hard fibreboard production",
        "bp-0fca139a1f28396d": "soft fibreboard production, from wet & dry processes",
        "bp-a7cebb0d1d065207": "soft fibreboard production, from wet & dry processes",
        "bp-30c68f95e3e857d6": "oriented strand board production",
        "bp-8c602abfed6233e8": "particle board production, uncoated, average glue mix",
    }
    doc = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": amount, "formula": "bark"}
            for key, amount in product(expected, (-2, 2))
        )
    )
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    for exchange, (key, amount) in zip(converted["exchanges"][1:], product(expected, (-2, 2)), strict=True):
        name = f"Bark chips, wet, from {expected[key]}, measured as dry mass, at plant"
        assert (exchange["name"], exchange["reference product"], exchange["location"], exchange["unit"]) == (
            name,
            name,
            "RER",
            "kilogram",
        )
        assert exchange["amount"] == amount
        assert exchange["formula"] == "bark"
    assert doc.data == original


def test_raw_sawmill_links_keep_dry_coproduct_mass_and_green_timber_volume():
    hardwood = "Slab and siding, hardwood, wet, measured as dry mass, at sawmill"
    cases = {
        "bp-011078af6dc51412": (hardwood, "RER", "kilogram"),
        "bp-501f30bc2df53a3f": (hardwood, "CH", "kilogram"),
        "bp-4f0e2f5a759dd98a": ("Sawnwood, softwood, raw, at saw", "CH", "cubic meter"),
        "bp-9b53f6f21de52eca": ("Saw dust, loose, softwood, wet, measured as dry mass, at saw", "CH", "kilogram"),
        "bp-e715b51b2f9e7ef4": ("Slab and siding, softwood, wet, measured as dry mass, at sawmill", "CH", "kilogram"),
    }
    doc = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": amount, "formula": "wood"}
            for key, amount in product(cases, (-2, 2))
        )
    )
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    for exchange, (key, amount) in zip(converted["exchanges"][1:], product(cases, (-2, 2)), strict=True):
        name, location, unit = cases[key]
        assert (exchange["name"], exchange["reference product"], exchange["location"], exchange["unit"]) == (
            name,
            name,
            location,
            unit,
        )
        assert exchange["amount"] == amount and exchange["formula"] == "wood"
    assert doc.data == original


@pytest.mark.parametrize(
    "rule_id", ("bp-1375bd3fff2b6460", "bp-2c469dce12e687b5", "bp-2d83e354f299d1c0", "bp-e3c182b5a3fd83bd")
)
def test_paper_mill_bark_does_not_use_a_sawmill_or_panel_mill_proxy(rule_id):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


@pytest.mark.parametrize(
    "rule_id",
    ("bp-1a49b89443446670", "bp-48904fd30d22e167", "bp-f3d28b04d89cf366"),
    ids=("spruce", "pine", "birch"),
)
def test_finnish_young_stand_energy_wood_does_not_use_swedish_slash(rule_id):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


def test_rest_of_world_extruded_clay_brick_keeps_fired_product_and_mass():
    rule_id = "bp-407be6f4c6ec0b8b"
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    original = deepcopy(doc.data)
    policy = replace(MigrationPolicy.strict(), on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (exchange,) = [exc for exc in result.value.data[0]["exchanges"] if exc["type"] == "technosphere"]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        "Brick, at plant",
        "RER",
        "kilogram",
        2,
    )
    assert len(result.value.data) == 1
    assert doc.data == original


@pytest.mark.parametrize("rule_id", ("bp-37db4201cde5e318", "bp-f47e0bfd6e19748a"), ids=("moulded", "extruded"))
def test_ecuadorian_fired_bricks_do_not_convert_to_unfired_light_clay(rule_id):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


@pytest.mark.parametrize(
    "rule_id",
    ("bp-425d6337cc546fe8", "bp-abc94d5dba9f4d68", "bp-af80dd2aacbd346f"),
    ids=("swiss-producer", "rest-of-world-producer", "global-market"),
)
def test_network_access_kits_do_not_lose_populated_circuit_boards(rule_id):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


@pytest.mark.parametrize(
    "rule_id",
    ("bp-4ebcbae6a887e7ad", "bp-9c5ed19a27019c82", "bp-fce12244829f7127"),
    ids=("quebec-high-voltage", "quebec-medium-voltage", "global-high-voltage-market"),
)
def test_quebec_grid_infrastructure_cannot_use_swiss_network_per_kilometre(rule_id):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


@pytest.mark.parametrize("rule_id", ("bp-d3605aa3982565fb", "bp-e82684c465c122fb"), ids=("hill", "mountain"))
def test_swiss_organic_barley_keeps_farm_gate_grain_mass(rule_id):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    original = deepcopy(doc.data)
    policy = replace(MigrationPolicy.strict(), on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    assert len(result.value.data) == 1
    (_, grain) = result.value.data[0]["exchanges"]
    assert (grain["name"], grain["location"], grain["unit"], grain["amount"]) == (
        "Barley grains organic, at farm",
        "CH",
        "kilogram",
        2,
    )
    assert doc.data == original


@pytest.mark.parametrize(
    "rule_id",
    (
        "bp-9bd6b60328e77b5e",
        "bp-36edd529b5d28dde",
        "bp-abe781dc62af9dca",
        "bp-f368232afd15414d",
        "bp-703952c59b419441",
        "bp-5bfd258aea10fe74",
    ),
    ids=("barley-plain", "barley-hill", "barley-mountain", "rye-plain", "rye-hill", "rye-mountain"),
)
def test_swiss_conventional_winter_grains_do_not_use_historical_ip_model(rule_id):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


@pytest.mark.parametrize(
    "rule_id, amount",
    [
        pytest.param("bp-127a976ed570dc52", 2, id="solar-glass-production-without-imports"),
        pytest.param("bp-70bef5a0239e9690", -2, id="glass-sanitary-landfill-with-collected-leachate"),
    ],
)
def test_glass_links_cannot_change_delivery_or_landfill_service(rule_id, amount):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": amount})
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


@pytest.mark.parametrize(
    "rule_id, name, unit",
    [
        ("bp-873d116feee7c892", "Heat, at cogen 1MWth, wood chips, allocation exergy", "megajoule"),
        ("bp-d677ebddd5112dc7", "Electricity, at cogen 1MWth, wood chips, allocation exergy", "kilowatt hour"),
        ("bp-e4e2358cd1cad76e", "Electricity, at cogen 1MWth, wood chips, allocation exergy", "kilowatt hour"),
    ],
    ids=("rest-of-world-heat", "swiss-power", "rest-of-world-power"),
)
def test_wood_chip_cogeneration_preserves_output_without_delivery(rule_id, name, unit):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    original = deepcopy(doc.data)
    policy = replace(MigrationPolicy.strict(), on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    assert len(result.value.data) == 1
    (_, output) = result.value.data[0]["exchanges"]
    assert (output["name"], output["location"], output["unit"], output["amount"]) == (name, "CH", unit, 2)
    assert doc.data == original


@pytest.mark.parametrize(
    "rule_id",
    ("bp-f7edeb84c8c45c0b", "bp-df515bc7f89a635c", "bp-7755b80bb128a539", "bp-f495faafeb822300"),
    ids=("europe-mono", "rest-of-world-mono", "europe-multi", "rest-of-world-multi"),
)
def test_legacy_silicon_cells_cannot_use_updated_models_by_area_alone(rule_id):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


@pytest.mark.parametrize(
    "rule_id",
    ("bp-487336db8891f0f0", "bp-4980eeaa7e0ffe88", "bp-91f70819dd30bf08", "bp-baf5f9e1f7f05dd7"),
    ids=("raw-with-fly-ash-extraction", "linked-swiss-with-extraction", "linked-europe", "linked-rest-of-world"),
)
def test_specialized_sludge_disposal_does_not_use_generic_raw_sludge_treatment(rule_id):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -2})
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


@pytest.mark.parametrize(
    "rule_id, amount",
    [
        pytest.param("bp-fbe3d33c06a2b691", 2, id="sorted-paper-delivered-to-paper-mill"),
        pytest.param("bp-d85dde662428c3ff", -2, id="decommissioned-road-with-material-haul"),
    ],
)
def test_market_helpers_cannot_add_unverified_second_freight_leg(rule_id, amount):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": amount})
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


@pytest.mark.parametrize(
    "rule_id, disposition",
    [
        pytest.param("bp-4e914b8b02eac19a", "reject", id="das1-global-delivery"),
        pytest.param("bp-fdbeaea4cd124403", "reject", id="dsbp-global-delivery"),
        pytest.param("bp-76088d56a8b87431", "reject", id="sodium-persulfate-global-delivery"),
        pytest.param("bp-e66ca3f5dc8a5e43", "reject", id="esterquat-market-coefficients"),
    ],
)
def test_chemical_market_delivery_requires_separate_review(rule_id, disposition):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, disposition)


@pytest.mark.parametrize(
    "rule_id, disposition",
    [
        pytest.param("bp-330ba7bbfa7c7958", "reject", id="carbonate-glycol-row"),
        pytest.param("bp-56390036041ba273", "reject", id="carbonate-glycol-cn"),
        pytest.param("bp-caa4af4949af4db5", "reject", id="carbonate-glycol-us"),
        pytest.param("bp-5b8bf003a8715609", "reject", id="glacial-acid-europe"),
        pytest.param("bp-299f1e9422e1c88b", "reject", id="glacial-acid-us"),
        pytest.param("bp-74ece06a86a0d950", "reject", id="glacial-acid-east-asia"),
        pytest.param("bp-8045b423a15ab643", "reject", id="glacial-acid-row"),
        pytest.param("bp-fef1ccef53021fc4", "reject", id="glacial-acid-india"),
        pytest.param("bp-de78e8182f6edec9", "reject", id="butane-acid-grade"),
    ],
)
def test_coproduct_plant_gate_mappings_preserve_the_production_route(rule_id, disposition):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, disposition)


@pytest.mark.parametrize("rule_id", ["bp-2f4c382157f48fec", "bp-d17aebb151582ea2"])
def test_alkyd_paint_solids_cannot_be_replaced_by_same_mass_of_wet_paint(rule_id):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


def test_acrylic_varnish_uses_the_same_wet_kilogram_at_factory_gate():
    doc = foreground({**rule("bp-b08527481799dce5")["source"], "type": "technosphere", "amount": 2})
    original = deepcopy(doc.data)
    policy = replace(MigrationPolicy.strict(), on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    _, exchange = dataset["exchanges"]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        "Acrylic varnish, 87.5% in H2O, at plant",
        "RER",
        "kilogram",
        2,
    )
    assert doc.data == original


@pytest.mark.parametrize(
    "rule_id",
    [
        "bp-0913809d7e68b550",
        "bp-1fc8452c01bb0c28",
        "bp-52047bb64084ca5f",
        "bp-55981d125c4b2976",
        "bp-606381d130986627",
        "bp-7f07b20fd52dc276",
        "bp-90e38302415b586e",
        "bp-a2ec320a3e66f717",
        "bp-a51c3a3b268bebc8",
        "bp-bf053b366144986f",
        "bp-db51cb1ad7f58064",
        "bp-ed28daaac74a7bdb",
    ],
)
def test_water_mass_balance_failures_block_previously_reviewed_suppliers(rule_id):
    doc = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == before
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


def test_regional_butane_oxidation_solvents_use_the_named_coproducts_at_the_plant_gate():
    approved = {
        "xx Acetone from butane, at plant": ("bp-1c3bae8a054a132f", "bp-788cdab19546201d", "bp-bcef837d3baadf6a"),
        "Ethyl acetate from butane, at plant": ("bp-a4b1f9e1eeb35379", "bp-b94891ecf1c1797a", "bp-cbe6f3ebe9e6559f"),
        "Methyl acetate, at plant": ("bp-50a8e76516297e65", "bp-657efbeb15043d50", "bp-f0d7d9ec81f2ee02"),
        "Methyl ethyl ketone from butane, at plant": (
            "bp-346e59d2eaa6a83a",
            "bp-7c5a1c6e388fe5ae",
            "bp-ee58b75035daaca7",
        ),
    }
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": 3.5} for keys in approved.values() for key in keys)
    )
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == [
        (target, "RER", "kilogram", 3.5) for target, keys in approved.items() for _ in keys
    ]
    assert doc.data == original


def test_cryogenic_liquid_nitrogen_proxy_keeps_venting_and_quebec_separate():
    approved = (
        "bp-0743ef540a6475a1",
        "bp-936b530ada0211fc",
        "bp-0609aa66140d78c3",
        "bp-70ffc6ea45614b15",
        "bp-de1bbbbfc2593d87",
    )
    blocked_keys = ("bp-172c5a2030e62910", "bp-47acaddf53e4b135", "bp-bd681b2ebb238e65")
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.5} for key in approved))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (out,) = result.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == [
        ("Nitrogen, liquid, at plant", "RER", "kilogram", 1.5)
    ] * len(approved)
    assert doc.data == original

    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.5} for key in blocked_keys))
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
    assert {
        i.details["rule_id"]: i.details["disposition"]
        for i in blocked.report.issues
        if i.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(blocked_keys, "reject")


def test_dedicated_potassium_brine_supply_does_not_replace_joint_chlor_alkali_output():
    approved = ("bp-31140265effa5e54", "bp-29fb12731244e43c")
    blocked_keys = ("bp-a20a617eacdde6fc", "bp-f47789fa8b1850fe", "bp-800debd32d5849c6", "bp-8c6d42bf9b451959")
    inputs = [{**rule(key)["source"], "type": "technosphere", "amount": 1.5} for key in approved]
    doc = foreground(*inputs)
    before = deepcopy(doc.data)
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    assert doc.data == before and len(result.value.data) == 1
    assert [(x["name"], x["unit"], x["amount"]) for x in result.value.data[0]["exchanges"][1:]] == [
        ("Potassium hydroxide, at regional storage", "kilogram", 1.5)
    ] * len(approved)
    mixed = foreground(*inputs, *({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in blocked_keys))
    before = deepcopy(mixed.data)
    blocked = execute_background_migration(mixed, TARGET, catalog, policy)
    assert not blocked.succeeded and blocked.value is mixed and mixed.data == before and not blocked.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(blocked_keys, "reject")


def test_delivered_bauxite_markets_do_not_inherit_mine_gate_approval():
    market_ids = (
        "bp-650696be31de942c",
        "bp-7c36d3a9bbe188a6",
        "bp-90631e981e800d06",
        "bp-ae84749094266ce7",
        "bp-b563f1829b248840",
        "bp-b610b82aa058cda8",
        "bp-c553ebb3e851e36e",
        "bp-c73b12226eaa717f",
    )
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.25} for key in market_ids))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original and not result.report.changes
    findings = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert findings.keys() == set(market_ids)
    for finding in findings.values():
        assert finding.details["disposition"] == "reject"
        assert "delivery" in finding.message


def test_iron_sinter_checks_return_fines_and_reference_moisture():
    expected = {
        "bp-0b777be472022fd9": ("reject", "return fines"),
        "bp-7a540cc5f8db8dcd": ("reject", "return fines"),
        "bp-614726efae9b806a": ("reject", "dry reference"),
        "bp-18b11a3eb803a8cb": ("reject", "output moisture"),
    }
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.25} for key in expected))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original and not result.report.changes
    findings = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert findings.keys() == expected.keys()
    for key, (status, explanation) in expected.items():
        assert findings[key].details["disposition"] == status
        assert explanation in findings[key].message


def test_pig_and_cast_iron_retain_mass_and_record_native_sinter_dependency():
    suppliers = {
        "bp-185442779381ca78": "Pig iron, at plant",
        "bp-4829e1b1b6a6a061": "Pig iron, at plant",
        "bp-9a7e41a299b5edcb": "Pig iron, at plant",
        "bp-dcaaea2ffff22dec": "Cast iron, at plant",
    }
    review = uvek_quality.load_uvek_quality_review()["decisions"]
    sinter = {"role": "target", **review["bp-0b777be472022fd9"]["witnesses"]["target"]}
    for key in suppliers:
        assert sinter in review[key]["dependency_witnesses"]
        assert "inherit this native background issue" in review[key]["reason"]
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.25} for key in suppliers))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    assert doc.data == original and len(result.value.data) == 1
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        (name, "RER", "kilogram", 2.25) for name in suppliers.values()
    ]


def test_reviewed_generic_cogeneration_supply_preserves_plant_gate_heat():
    approved = ("bp-d07c1276d4e6b9c6", "bp-dc26396b393e0cea", "bp-e20dbe82e1da3e77")
    lignite = ("bp-0bdaab2bdba46647", "bp-5004c68190bfe22e", "bp-c0eaad7bd0ea0ec5")
    rejected = (
        "bp-80fb7afb525cc07b",
        "bp-8148c7904bd19f0f",
        "bp-8218d1df0cecce9c",
        "bp-adf9bbf92aa5260c",
        "bp-b9b40b8b10d0061b",
        "bp-d223a3f313bb0f0a",
        "bp-daa4e05c260ec639",
        "bp-fd0ee72443073359",
    )
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.25} for key in approved + lignite))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == [
        ("Heat, hard coal, at cogen, allocation exergy", "ENTSO-E", "megajoule", 2.25)
    ] * len(approved) + [("Heat, lignite, at cogen, allocation exergy", "BA", "megajoule", 2.25)] * len(lignite)
    assert doc.data == original

    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.25} for key in rejected))
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
    assert {
        i.details["rule_id"]: i.details["disposition"]
        for i in blocked.report.issues
        if i.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_verified_low_sulfur_fuel_preserves_mass_without_replacing_alternative_refinery_routes():
    approved = {
        "bp-a43a93d9866cf2e7": "Diesel, at refinery",
        "bp-65dee036cdb2eb24": "Diesel, at refinery",
        "bp-20b167353dcb6465": "Petrol, at refinery",
        "bp-9ddb3329ade6f19a": "Petrol, at refinery",
        "bp-b6fbc8bff14dcf87": "Petrol, at refinery",
    }
    rejected = (
        "bp-039846aa4a34edf3",
        "bp-cee7d23ae60ccf86",
        "bp-f3ffd1d0fd9fa963",
        "bp-166b8dabb85402d7",
        "bp-425e83aab0494a65",
        "bp-7a20ec1da7edcd62",
        "bp-86f743d856bb6c09",
        "bp-925f6a35d4246d21",
    )
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.25} for key in approved))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert [(e["name"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        (name, "kilogram", 2.25) for name in approved.values()
    ]
    assert doc.data == original

    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.25} for key in rejected))
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_regional_fuel_oil_preserves_generic_distillate_and_residual_supply_by_mass():
    light = (
        "bp-26546e6d27170445",
        "bp-513ec530c2c9c612",
        "bp-b16dd2375d57c765",
        "bp-b1aa5507e1e5c1fc",
        "bp-bd36118219f39afe",
    )
    heavy = (
        "bp-21737a1fd5ac36fd",
        "bp-594c9dd7c1953512",
        "bp-914ad248cd4d897a",
        "bp-b219c6ef756bdb8e",
        "bp-c8beb1c6385abf10",
    )
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": i} for i, key in enumerate(light + heavy, 1))
    )
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    assert doc.data == original and len(result.value.data) == 1
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        (f"{'Light' if i <= len(light) else 'Heavy'} fuel oil, at refinery", "CH", "kilogram", i)
        for i in range(1, len(light + heavy) + 1)
    ]


@pytest.mark.parametrize(
    "rejected",
    [
        pytest.param(
            ("bp-19ba01760bb62cfa", "bp-1fbd423ba0682b4a", "bp-71f89a3532867b57", "bp-774a61e09c8867c4"),
            id="acetylene-quench-and-storehouse",
        ),
        pytest.param(
            ("bp-200fb247e39a2f5f", "bp-a3079c1dcf908bb6", "bp-94b49bacb8156cd2", "bp-a43d3d1471f175a8"),
            id="ferric-chloride-solution-grades",
        ),
    ],
)
def test_chemical_grade_and_supply_scope_cannot_be_inferred_from_active_kilograms(rejected):
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.25} for key in rejected))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original and not result.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_pesticide_active_ingredient_classes_do_not_erase_freight_boundaries():
    reasons = {
        "bp-1285871f60b95e4d": "before a separate market",
        "bp-38c971cacb5006c5": "before a separate market",
        "bp-52f3d3cc7a89afb8": "before a separate market",
        "bp-e139d9fdbdf44e91": "before a separate market",
        "bp-34e3b8eaa0ca6706": "ocean freight",
        "bp-6ada09f76dc83c5a": "ocean freight",
    }
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.25} for key in reasons))
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == before and not result.report.changes
    findings = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert findings.keys() == reasons.keys()
    for key, reason in reasons.items():
        assert findings[key].details["disposition"] == "reject"
        assert reason in findings[key].message


def test_methyl_methacrylate_producers_and_freight_free_markets_preserve_monomer_amounts():
    keys = (
        "bp-1076b662d4322a3f",
        "bp-464b0bf1425dcde1",
        "bp-4bfda41e43136a04",
        "bp-9e8e06b944e9f7b7",
        "bp-48f7d65d421ed30b",
        "bp-0809b662325bbaf8",
        "bp-db578a81d8b1a6fb",
        "bp-e6dec736ec224fd8",
    )
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": i} for i, key in enumerate(keys, 1)))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    assert doc.data == original and len(result.value.data) == 1
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        ("Methyl methacrylate, at plant", "RER", "kilogram", i) for i in range(1, len(keys) + 1)
    ]


def test_generic_extrusion_does_not_replace_monolayer_blown_film_service():
    legacy = {**rule("bp-a55ec6500f17f92f")["source"], "type": "technosphere", "amount": 1.25}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    legacy_doc = foreground(legacy)
    result = execute_background_migration(legacy_doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    exchange = result.value.data[0]["exchanges"][1]
    assert (exchange["name"], exchange["unit"], exchange["amount"]) == ("Extrusion, plastic film", "kilogram", 1.25)

    rejected = (
        "bp-07b5bd2fe4c1f1c0",
        "bp-2361532bf01874df",
        "bp-42b2c7d3fdf42714",
        "bp-98a919c7b0499d2a",
        "bp-d9a52effe9ee2ee0",
        "bp-f8fec16350b8c0d0",
    )
    doc = foreground(legacy, *({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in rejected))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert not result.succeeded and result.value is doc and doc.data == original and not result.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_legacy_polybutadiene_aggregate_does_not_replace_solution_polymerization():
    rejected = (
        "bp-141ce430df0efac8",
        "bp-33879e1631c7fb62",
        "bp-925bae4b22bbca98",
        "bp-e53088c6feed4a40",
    )
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in rejected))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original and not result.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_potassium_carrier_mix_preserves_k2o_without_approving_distinct_compound_mixtures():
    approved = ("bp-0324b1030351d676", "bp-9f8b61ef7c85b56a")
    rejected = (
        "bp-0df32055aff1afa9",
        "bp-1c770d69481d53c0",
        "bp-2007081f5443ef18",
        "bp-246afd17aadf7b4e",
        "bp-30f8886f43f2d173",
        "bp-428885e31ee9f115",
        "bp-993679aa85601eed",
        "bp-ce71d020471db047",
    )
    pending = ("bp-16c147abe22b322b", "bp-48cf1ddbc15bef79", "bp-98273ea5ce2b8f5c")
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in approved))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert [(e["name"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        ("Average mineral fertiliser, as K2O, at regional storehouse", "kilogram", 1.25)
    ] * len(approved)
    assert doc.data == original

    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in rejected + pending))
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
    assert {
        i.details["rule_id"]: i.details["disposition"]
        for i in blocked.report.issues
        if i.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject") | dict.fromkeys(pending, "pending")


def test_naphtha_dominant_ethylene_converts_without_approving_thailands_mixed_feed():
    approved = (
        "bp-0654190b673a4b34",
        "bp-192f9a7f66408344",
        "bp-1ca48a7868a31297",
        "bp-2775ee6da8bedf83",
        "bp-356664c1db740786",
        "bp-40bfc5037b8d63f4",
        "bp-43ca8b392a209723",
        "bp-807fa282606262f9",
        "bp-a4d55029109546b6",
    )
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in approved))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (out,) = result.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == [
        ("Ethylene, average, at plant", "kilogram", 1.25)
    ] * len(approved)

    mixed = "bp-0164819c1c332637"
    doc = foreground({**rule(mixed)["source"], "type": "technosphere", "amount": 1.25})
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
    (finding,) = [i for i in blocked.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["rule_id"] == mixed and finding.details["disposition"] == "reject"
    assert "substantial ethane" in finding.message


def test_finished_row_pellets_preserve_dry_mass_at_the_mill():
    supplier = rule("bp-7a29b5df17329fc6")
    doc = foreground({**supplier["source"], "type": "technosphere", "amount": 2.5})
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    exchange = result.value.data[0]["exchanges"][1]
    assert (exchange["name"], exchange["unit"], exchange["amount"]) == (
        "Wood pellet, measured as dry mass, at plant",
        "kilogram",
        2.5,
    )


def test_wood_fuel_blocks_wrong_fuel_supply_delivery_and_pellet_allocation():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    heat = {
        key
        for key, decision in decisions.items()
        if decision.get("family") == "industrial-residue chip preparation and fuel mix"
    }
    window = {
        key
        for key, decision in decisions.items()
        if decision.get("family") == "finished wood pellets"
        and decision["witnesses"]["source"]["identity"][0].startswith("window frame production")
    }
    assert (len(heat), len(window)) == (10, 5)
    keys = heat | window | {"bp-b724fe3a4f854450"}
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in sorted(keys)))
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert {
        issue.details["rule_id"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked" and issue.details["disposition"] == "reject"
    } == keys


def test_reviewed_chlor_alkali_links_preserve_cell_type_phase_and_active_mass():
    suppliers = {
        "bp-2a95aab178d50db0": "Chlorine, gaseous, membrane cell, at plant",
        "bp-ddbbd8892962547b": "Chlorine, gaseous, membrane cell, at plant",
        "bp-e9e5e3396d31c410": "Chlorine, gaseous, membrane cell, at plant",
        "bp-3fa540ec6ba1109c": "Chlorine, gaseous, diaphragm cell, at plant",
        "bp-b720e650abe5b466": "Chlorine, gaseous, diaphragm cell, at plant",
        "bp-6e588b9c29a14387": "Chlorine, gaseous, mercury cell, at plant",
        "bp-bc1b2170a0be7e21": "Sodium hydroxide, 50% in H2O, membrane cell, at plant",
        "bp-dbf232a286e4578b": "Sodium hydroxide, 50% in H2O, membrane cell, at plant",
        "bp-e23019acf94c71b7": "Sodium hydroxide, 50% in H2O, diaphragm cell, at plant",
        "bp-e480940d35804f11": "Sodium hydroxide, 50% in H2O, diaphragm cell, at plant",
    }
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.1} for key in suppliers))
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (mapped,) = result.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in mapped["exchanges"][1:]] == [
        (name, "kilogram", 2.1) for name in suppliers.values()
    ]


def test_chlor_alkali_rejects_unmatched_coproducts_and_mercury_only_neutraliser():
    rejected = {
        "bp-20bf4c7835f64a24",
        "bp-ea09e1950f906fb3",
        "bp-6c071fc314e0d1c1",
        "bp-6e853a0bdab1b7f5",
        "bp-0980fc986d364643",
        "bp-8464df3dd6bc05e8",
        "bp-cc501fc4fdbc0940",
        "bp-e6a7aae4500ae1a0",
        "bp-a14b1972a60d7e8d",
    }
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in sorted(rejected)))
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert {
        issue.details["rule_id"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked" and issue.details["disposition"] == "reject"
    } == rejected


def test_regional_nitric_acid_preserves_active_mass_without_solution_scaling():
    keys = (
        "bp-079121b1ee85aec3",
        "bp-658de6f83ff68e98",
        "bp-7a2585e638af322e",
        "bp-805d8921d6ec785b",
        "bp-9b36c42b0a91d733",
        "bp-b6feb68228bea0f8",
        "bp-ddb8bb53a6ce304a",
        "bp-e1cd970dd810b8da",
    )
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.5} for key in keys))
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (mapped,) = result.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in mapped["exchanges"][1:]] == [
        ("Nitric acid, 50% in H2O, at plant", "kilogram", 1.5)
    ] * len(keys)


def test_nanowire_nitric_acid_approval_does_not_cover_silver_nitrate_proxy():
    key = "bp-15fd1f39ad026cbc"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][key]
    (approval,) = uvek_quality.reviewed_native_alternatives(decision)
    acid = {**rule(key)["source"], "type": "technosphere", **approval["exchange_match"]}
    proxy = {**acid, "amount": 1.2275 * 63.012 / 169.87, "comment": "BAT4EVER row A223, silver nitrate proxy"}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()

    for owner in approval["foregrounds"]:
        identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
        production = {**identity, "type": "production", "amount": 1}
        doc = InventoryDocument(
            data=[{**identity, "code": owner["code"], "exchanges": [production, acid]}],
            context=InventoryContext(FormatProfile("brightway_excel"), SOURCE),
        )
        mapped = execute_background_migration(doc, TARGET, provider, policy)
        assert mapped.succeeded, mapped.report.to_json()
        assert mapped.value.data[0]["exchanges"][1]["amount"] == acid["amount"]

        combined = doc.replace(data=[{**doc.data[0], "exchanges": [production, acid, proxy]}])
        blocked = execute_background_migration(combined, TARGET, provider, policy)
        assert not blocked.succeeded and blocked.value is combined and not blocked.report.changes
        (finding,) = [i for i in blocked.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
        assert finding.details["rule_id"] == key and finding.details["disposition"] == "outside_foreground_scope"
        assert list(finding.details["matching_paths"]) == ["datasets[0].exchanges[2]"]


def test_generic_edc_and_eva_reuse_reviewed_native_suppliers_without_mass_change():
    sources = (
        "bp-54292d31eb5b4bfc",
        "bp-66de10db1e81ac8a",
        "bp-77f7eb3ec38bb18f",
        "bp-9900213f8ca8a88f",
        "bp-1bed82a9bf32ac41",
        "bp-2e7b0183104a8751",
    )
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in sources))
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    mapped = result.value.data[0]["exchanges"][1:]
    assert [e["name"] for e in mapped] == ["Ethylene vinyl acetate copolymer, at plant"] + [
        "Ethylene dichloride, at plant"
    ] * 5
    assert [e["amount"] for e in mapped] == [1.25] * 6


def test_standalone_edc_coproduct_and_allocated_white_spirit_remain_blocked():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    refinery = {
        key
        for key, d in decisions.items()
        if d.get("family") == "white-spirit purity and production scope"
        and d["witnesses"]["source"]["identity"][0] == "white spirit production, petroleum refinery operation"
    }
    assert len(refinery) == 7
    rejected = refinery | {"bp-7737480d06a6ec69"}
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in sorted(rejected)))
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert {
        issue.details["rule_id"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked" and issue.details["disposition"] == "reject"
    } == rejected


def test_woodfree_and_melamine_paper_keep_grade_and_mill_boundary():
    suppliers = {
        "bp-54a763d6abecdb09": "Paper, woodfree, uncoated, at integrated mill",
        "bp-72ec0aa3ad51e2ae": "Paper, woodfree, coated, at non-integrated mill",
        "bp-dc041d66de8d5f1a": "Paper, woodfree, uncoated, at non-integrated mill",
        "bp-ee773409b3670499": "Paper, woodfree, coated, at integrated mill",
        "bp-97524ed8f1cbd8cb": "Paper, melamine impregnated, at plant",
        "bp-5cc57f47bd5a3e4f": "Paper, melamine impregnated, at plant",
    }
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": i} for i, key in enumerate(suppliers, 1))
    )
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    mapped = result.value.data[0]["exchanges"][1:]
    assert [exchange["name"] for exchange in mapped] == list(suppliers.values())
    assert [exchange["amount"] for exchange in mapped] == list(range(1, len(suppliers) + 1))


def test_recycled_newsprint_matches_at_mill_gate_without_approving_delivered_markets():
    producers = {"bp-759094c19f69f9af", "bp-0108b04cda1a4de0"}
    markets = {"bp-db378a3c15d309de", "bp-3115b728b66597a2"}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    source = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.75} for key in sorted(producers)))
    before = deepcopy(source.data)
    mapped = execute_background_migration(source, TARGET, provider, policy)
    assert mapped.succeeded and source.data == before
    assert [
        (exc["name"], exc["location"], exc["unit"], exc["amount"]) for exc in mapped.value.data[0]["exchanges"][1:]
    ] == [("Paper, newsprint, at plant", "CH", "kilogram", 2.75)] * 2

    source = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.75} for key in sorted(markets)))
    blocked = execute_background_migration(source, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is source and not blocked.report.changes
    assert {
        issue.details["rule_id"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked" and issue.details["disposition"] == "reject"
    } == markets


def test_liquid_board_does_not_substitute_an_unverified_mill_finish():
    cases = {
        "bp-72a3e49fc5a9d8c7": "reject",
        "bp-a1e3d581e80c4066": "reject",
        "bp-ccaf010404d79768": "reject",
        "bp-3486ee89b4065047": "reject",
    }
    source = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.5} for key in cases))
    before = deepcopy(source.data)
    blocked = execute_background_migration(source, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is source and not blocked.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == cases
    assert source.data == before


def test_glycerine_preserves_the_esterification_coproduct_mass():
    cases = {
        "bp-09da87e1b5955454": ("soybean", "BR"),
        "bp-2fc10ba4c9ffa7a1": ("soybean", "US"),
        "bp-9731ee1961193db7": ("palm", "MY"),
    }
    source = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.125} for key in cases))
    before = deepcopy(source.data)
    migrated = execute_background_migration(source, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert migrated.succeeded, migrated.report.to_json()
    mapped = migrated.value.data[0]["exchanges"][1:]
    expected = [
        (f"xx Glycerine, from {oil} oil, at esterification plant", loc, "kilogram", 0.125) for oil, loc in cases.values()
    ]
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in mapped] == expected
    assert source.data == before


def test_generic_suppliers_do_not_replace_recycled_paper_or_styrene_route_toluene():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    keys = {"bp-3873ccb2d814eea8", "bp-9268829344340d0d", "bp-a66e75548a7e148b"}
    coproducts = {
        key
        for key, decision in decisions.items()
        if decision.get("family") == "liquid toluene production"
        and "ethyl benzene dehydrogenation" in decision["witnesses"]["source"]["identity"][0]
    }
    assert len(coproducts) == 6
    keys.update(coproducts)
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in sorted(keys)))
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert {
        issue.details["rule_id"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked" and issue.details["disposition"] == "reject"
    } == keys


def test_existing_dry_precipitated_carbonate_helper_is_reused_only_for_reviewed_mineral_purchases():
    from brightpath.background.reference_signs import select_profile_sign_rules

    key = "bp-391c1f3aaffca472"
    recipe_id = "clic-delivered-dry-precipitated-calcium-carbonate"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    owners = decisions[key]["foregrounds"]
    assert {owner["code"] for owner in owners} == {"rawclic-reviewed-0358", "rawclic-reviewed-0659"}
    exchange = {**rule(key)["source"], "type": "technosphere", "amount": 0.03, "custom": "keep"}
    fields = ("name", "reference product", "location", "unit")
    datasets = []
    for owner in owners:
        identity = dict(zip(fields, owner["identity"], strict=True))
        datasets.append(
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, deepcopy(exchange)],
            }
        )
    original = InventoryDocument(data=datasets, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    before = deepcopy(original.data)
    policy = replace(MigrationPolicy.permissive(), on_information_loss=PolicyAction.ERROR)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    assert len(result.value.data) == 3
    helper = result.value.data[2]
    assert helper["brightpath_conversion"]["recipe_id"] == recipe_id
    for dataset in result.value.data[:2]:
        linked = dataset["exchanges"][1]
        assert tuple(linked[f] for f in fields) == tuple(helper[f] for f in fields)
        assert (linked["amount"], linked["custom"]) == (0.03, "keep")

    unreviewed = foreground(exchange)
    stopped = execute_background_migration(unreviewed, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not stopped.succeeded and stopped.value is unreviewed and not stopped.report.changes
    (finding,) = [i for i in stopped.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == "outside_foreground_scope"

    legacy = select_profile_sign_rules(
        load_uvek_technosphere_resource(), TechnosphereProfile("ecoinvent", "3.9", "cutoff")
    )
    (archived,) = [r for r in legacy["replace"] if r["id"] == key]
    assert archived["target"] == {"recipe_ref": "pcc-39-precipitated-carbonate-row-market"}
    assert archived["technosphere_information_loss"]


def test_sichuan_calcium_chloride_purchase_does_not_approve_the_fluoride_credit():
    key = "bp-0cbbd373574b3465"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][key]
    (approval,) = [
        alternative
        for alternative in decision["native_alternative"]
        if any(owner["code"] == "rawclic-reviewed-0457" for owner in alternative["foregrounds"])
    ]
    (owner,) = approval["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    purchase = {**rule(key)["source"], "type": "technosphere", **approval["exchange_match"]}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()

    def run(*exchanges):
        original = InventoryDocument(
            data=[{**identity, "code": owner["code"], "exchanges": [production, *exchanges]}],
            context=InventoryContext(FormatProfile("brightway_excel"), SOURCE),
        )
        return original, execute_background_migration(original, TARGET, provider, policy)

    original, result = run(purchase)
    assert result.succeeded, result.report.to_json()
    exchange = result.value.data[0]["exchanges"][1]
    assert exchange["name"] == "Calcium chloride, CaCl2, at regional storage"
    assert exchange["amount"] == original.data[0]["exchanges"][1]["amount"]

    credit = {**purchase, "amount": -purchase["amount"], "comment": "Calcium fluoride coproduct credit"}
    original, refused = run(purchase, credit)
    assert not refused.succeeded and refused.value is original and not refused.report.changes
    (finding,) = [i for i in refused.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["rule_id"] == key and finding.details["disposition"] == "outside_foreground_scope"


def test_glacial_acetic_acid_cannot_use_unscoped_commercial_grade():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    family = "glacial acetic acid not established by native 98-percent inventory"
    rejected = {key for key, entry in decisions.items() if entry.get("family") == family}
    assert len(rejected) == 13
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": 0.05} for key in sorted(rejected))
    )
    before = deepcopy(original.data)
    blocked = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is original and not blocked.report.changes
    found = [issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"] for issue in found} == rejected
    assert all(issue.details["disposition"] == "reject" for issue in found)
    assert original.data == before
    assert all(decisions[key]["disposition"] == "keep" for key in ("bp-1001fdf1a6a2bcf1", "bp-389dc186ea4ec558"))


def test_crop_links_cannot_drop_irrigation_or_add_postharvest_drying():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    rejected = {
        "bp-5ee416f828a49863",
        "bp-6a922a48e31d8110",
        "bp-c503312af52a15e3",
        "bp-6927a4eae6ea1e7a",
    }
    family = "Swiss harvested grain versus dried UVEK supply"
    drying = {key for key, entry in decisions.items() if entry.get("family") == family}
    assert len(drying) == 10
    assert all("equal dry-matter basis" in decisions[key]["reason"] for key in drying)
    expected = dict.fromkeys(rejected | drying | {"bp-2d674fadd2e2f6ad"}, "reject")
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in sorted(expected)))
    before = deepcopy(original.data)
    blocked = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is original and not blocked.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == expected
    assert original.data == before


def test_refinery_gas_producers_and_market_preserve_the_full_demand_kilogram():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    family = "refinery fuel gas without finished gas distribution"
    cases = {key: rule(key) for key, entry in decisions.items() if entry.get("family") == family}
    assert {row["source"]["location"] for row in cases.values()} == {"BR", "CO", "GLO", "IN", "PE", "ZA"}
    assert len(cases) == 6 and all(decisions[key]["confidence"] == "medium" for key in cases)
    doc = foreground(*({**row["source"], "type": "technosphere", "amount": 2.8} for row in cases.values()))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        ("Refinery gas, at refinery", "CH", "kilogram", 2.8)
    ] * len(cases)
    assert doc.data == original


def test_regional_refinery_distillates_keep_the_named_cut_at_the_refinery_gate():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    family = "regional refinery-gate kerosene and naphtha proxies"
    cases = {key: rule(key) for key, entry in decisions.items() if entry.get("family") == family}
    products = {"naphtha": "Naphtha, at refinery", "kerosene": "Kerosene, at refinery"}
    assert {(row["source"]["reference product"], row["source"]["location"]) for row in cases.values()} == set(
        product(products, ("BR", "CO", "IN", "PE", "ZA"))
    )
    assert len(cases) == 10
    assert all(decisions[key]["confidence"] == "medium" for key in cases)
    doc = foreground(*({**row["source"], "type": "technosphere", "amount": 3.1} for row in cases.values()))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        (products[row["source"]["reference product"]], "CH", "kilogram", 3.1) for row in cases.values()
    ]
    assert doc.data == original


def test_clic_chrysotile_reuses_the_plant_only_for_the_two_published_aluminium_exchanges():
    key = "bp-7ebbb21cbb5b6425"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][key]
    assert decision["confidence"] == "medium"
    alternatives = decision["native_alternative"]
    assert {a["foregrounds"][0]["code"] for a in alternatives} == {"rawclic-reviewed-0046", "rawclic-reviewed-0047"}
    assert {a["exchange_match"]["amount"] for a in alternatives} == {8.999999999999999e-05, 0.00011}
    provider, policy = PackageCatalogProvider(), MigrationPolicy.permissive()
    for approval in alternatives:
        (owner,) = approval["foregrounds"]
        fields = ("name", "reference product", "location", "unit")
        identity = dict(zip(fields, owner["identity"], strict=True))
        exchange = {**rule(key)["source"], "type": "technosphere", **approval["exchange_match"], "custom": "preserve"}
        dataset = {
            **identity,
            "code": owner["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
        }
        doc = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
        before = deepcopy(doc.data)
        outcome = execute_background_migration(doc, TARGET, provider, policy)
        assert outcome.succeeded, outcome.report.to_json()
        assert len(outcome.value.data) == 1
        link = outcome.value.data[0]["exchanges"][1]
        assert tuple(link[f] for f in fields) == tuple(approval["target_witness"]["identity"])
        assert (link["amount"], link["custom"]) == (exchange["amount"], "preserve")
        assert doc.data == before

        changed_amount = doc.replace(
            data=[{**dataset, "exchanges": [dataset["exchanges"][0], {**exchange, "amount": exchange["amount"] * 2}]}]
        )
        changed_owner = doc.replace(data=[{**dataset, "code": "unreviewed-aluminium"}])
        for unreviewed in (changed_amount, changed_owner):
            blocked = execute_background_migration(unreviewed, TARGET, provider, policy)
            assert not blocked.succeeded and blocked.value is unreviewed and not blocked.report.changes
            assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_delivered_heating_oil_preserves_the_mass_without_adding_combustion():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    family = "delivered petroleum heating oil"
    approved = {key: rule(key) for key, row in decisions.items() if row.get("family") == family}
    assert len(approved) == 9
    assert all(decisions[key]["confidence"] == "medium" for key in approved)
    assert {row["source"]["location"] for row in approved.values()} == {"BR", "CO", "IN", "PE", "ZA"}
    provider = PackageCatalogProvider()
    amounts = [0.75 + i for i in range(len(approved))]
    doc = foreground(
        *(
            {**row["source"], "type": "technosphere", "amount": amount, "custom": "keep"}
            for row, amount in zip(approved.values(), amounts, strict=True)
        )
    )
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    assert len(result.value.data) == 1
    assert [(e["name"], e["location"], e["amount"], e["custom"]) for e in result.value.data[0]["exchanges"][1:]] == [
        (row["target"]["name"], "RER", amount, "keep")
        for row, amount in zip(approved.values(), amounts, strict=True)
    ]
    assert doc.data == original


def test_reviewed_market_candidates_that_change_the_service_remain_blocked():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    families = {
        "delivered nitric acid has material customer freight": 7,
        "delivered mineral loses material freight": 3,
        "landfill leachate market is not a product supply": 24,
        "wood board wastewater is not landfill leachate treatment": 4,
        "fossil diesel is not an implicit biodiesel blend": 3,
        "heavy fuel oil market includes coal-derived fuel": 1,
    }
    blocked = {key for key, row in decisions.items() if row.get("family") in families}
    assert {family: sum(decisions[key]["family"] == family for key in blocked) for family in families} == families
    doc = foreground(
        *(
            {
                **rule(key)["source"],
                "type": "technosphere",
                "amount": 2 * decisions[key]["witnesses"]["source"]["reference_outputs"][0][0],
            }
            for key in sorted(blocked)
        )
    )
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(blocked, "reject")
    assert doc.data == original


def test_chemical_markets_reuse_approved_producers_only_where_delivery_is_minor():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    approved = {
        key: rule(key)
        for key, row in decisions.items()
        if row.get("family") == "matching chemical supply with minor omitted standard delivery"
    }
    assert len(approved) == 13
    assert approved["bp-749975840ba7535f"]["target"]["name"] == "Propylene glycol, liquid, at plant"
    assert all(decisions[key]["confidence"] == "medium" for key in approved)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    doc = foreground(*({**row["source"], "type": "technosphere", "amount": 2.4} for row in approved.values()))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert len(result.value.data) == 1
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        (row["target"]["name"], row["target"]["location"], "kilogram", 2.4) for row in approved.values()
    ]
    assert doc.data == original

    blocked_cases = {
        "bp-573719debc9486c9": "reject",  # Glycerine mix is not the synthetic-only route.
        "bp-ea511208ad000b29": "reject",  # Cadmium sulfide market lacks unrestricted producer coverage.
        "bp-ad78e742db0946aa": "reject",  # The powder plant omits appreciable customer delivery.
        "bp-1136c40ea1065437": "reject",  # Solar silicon market includes unrepresented grades.
        "bp-d6eed8333eaacc02": "reject",  # The solvent market combines two production routes.
        "bp-14686a5e16256499": "reject",  # The solid silicate plant omits customer freight.
        "bp-ccbe87e452a5b87e": "reject",  # Ammonium carbonate
        "bp-65c80b9d82d02d75": "reject",  # Benzal chloride
        "bp-f0e15582d9f9a80f": "reject",  # Benzyl chloride
        "bp-591a969e924397c7": "reject",  # Chloromethyl methyl ether
        "bp-e81eb98933e27baa": "reject",  # Cyclohexane
        "bp-3e0f3e225f01fe70": "reject",  # Nitrobenzene
        "bp-69044f667b2d941f": "reject",  # Propanal
        "bp-810ad51b391baff4": "reject",  # Sodium arsenide
    }
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.4} for key in blocked_cases))
    outcome = execute_background_migration(doc, TARGET, provider, policy)
    assert not outcome.succeeded and outcome.value is doc and not outcome.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in outcome.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == blocked_cases


def test_crude_refinery_supply_and_swiss_delivered_fuels_keep_their_product_and_stage():
    crude_name = "Crude oil, market mix, at long distance transport"
    cases = {
        "bp-140dcdea92b21319": ("BR", crude_name),
        "bp-2224b3819f0949b1": ("IN", crude_name),
        "bp-7301376d9400ca16": ("CO", crude_name),
        "bp-7513c82bccd4017b": ("RNA", crude_name),
        "bp-7955ffa9db8ab9c7": ("CH", crude_name),
        "bp-7d2332a118299cc1": ("CN", crude_name),
        "bp-dffa9f73da127486": ("JP", crude_name),
        "bp-b0dd489a0176f48b": ("PE", crude_name),
        "bp-54d76695aff89ad6": ("CH", "Diesel, fossil, at regional storage"),
        "bp-6cf3dd248a0a6a4c": ("CH", "Diesel, fossil, at regional storage"),
        "bp-80ecbacefe273f8c": ("CH", "Diesel, fossil, at regional storage"),
        "bp-7dcb70227d0f36f6": ("CH", "Heavy fuel oil, at regional storage"),
        "bp-1bafaa0255174e66": ("CH", "Light fuel oil, at regional storage"),
        "bp-1b83f56994805f6e": ("CH", "Kerosene, at regional storage"),
    }
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(decisions[key]["confidence"] == "medium" for key in cases)
    amounts = tuple(n / 4 for n in range(1, len(cases) + 1))
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, amount in zip(cases, amounts))
    )
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    result = execute_background_migration(doc, TARGET, provider, MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (out,) = result.value.data
    assert [
        (e["name"], e["reference product"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]
    ] == [(name, name, location, "kilogram", amount) for (location, name), amount in zip(cases.values(), amounts)]
    assert doc.data == before

    # Unmatched crude geographies and fuel boundaries remain separate.
    unmatched = ("bp-8634ad4588d66882", "bp-11828b76ac02df80", "bp-f769a0cd396f7df7")
    assert "not the UVEK global average" in decisions["bp-8634ad4588d66882"]["reason"]
    distinct = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in unmatched))
    blocked = execute_background_migration(distinct, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is distinct and not blocked.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(unmatched, "reject")


def test_utility_mappings_keep_built_digester_units_and_useful_pellet_heat():
    cases = (
        ("bp-5f1e4a1fb76c2ada", "Anaerobic digestion plant, sewage sludge", "unit", 0.125),
        ("bp-c92e325948fb737f", "Heat, wood pellets, at furnace 50kW", "megajoule", 9.0),
    )
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(decisions[key]["confidence"] == "medium" for key, *_ in cases)
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, _, _, amount in cases)
    )
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert outcome.succeeded, outcome.report.to_json()
    (out,) = outcome.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == [
        (name, "CH", unit, amount) for _, name, unit, amount in cases
    ]


def test_global_pipeline_and_appliance_targets_without_matching_scope_are_blocked():
    keys = (
        "bp-9d2cb93dbba878a0",
        "bp-b47a324aed056008",
        "bp-a3fc8a7839162435",
        "bp-af2d7a30877d2c55",
        "bp-d227adf9ebd8764e",
    )
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in keys))
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not outcome.succeeded and outcome.value is doc and not outcome.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in outcome.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(keys, "reject")


def test_bilateral_natural_gas_imports_preserve_origin_destination_and_net_energy():
    families = {
        f"origin-specific natural gas import by {mode}": count
        for mode, count in (("pipeline", 14), ("LNG", 94), ("mixed", 11))
    }
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    cases = {key: entry for key, entry in decisions.items() if entry.get("family") in families}
    assert Counter(entry["family"] for entry in cases.values()) == families
    exchanges, targets = [], []
    for key, decision in cases.items():
        source = rule(key)["source"]
        assert source["reference product"] == "natural gas, high pressure"
        assert source["unit"] == "cubic meter"
        assert decision["confidence"] == "medium"
        origin = source["name"].removeprefix("natural gas, high pressure, import from ")
        amount = (len(exchanges) + 1) / 4
        exchanges.append({**source, "type": "technosphere", "amount": amount})
        targets.append(
            (
                f"Natural gas, production {origin}, at long-distance pipeline",
                source["location"],
                "megajoule",
                36 * amount,
            )
        )
    provider = PackageCatalogProvider()
    doc = foreground(*exchanges)
    before = deepcopy(doc.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    moved = execute_background_migration(doc, TARGET, provider, policy)
    assert moved.succeeded, moved.report.to_json()
    (out,) = moved.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == targets
    assert doc.data == before


def test_transit_only_gas_reuses_the_exporting_market_without_adding_transport():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    cases = {
        key: entry
        for key, entry in decisions.items()
        if entry.get("family") == "transit-only gas transfer reuses the exporter high-pressure market"
    }
    assert len(cases) == 57
    assert "bp-18e1573aeda3245d" in cases  # Belgium's supplying market, not the German consumer mix.
    exchanges, targets = [], []
    native = "Natural gas, high pressure, at consumer"
    for key, entry in cases.items():
        source = rule(key)["source"]
        origin = source["name"].removeprefix("natural gas, high pressure, import from ")
        assert origin != source["location"]
        assert entry["confidence"] == "medium"
        amount = (len(exchanges) + 1) / 4
        exchanges.append({**source, "type": "technosphere", "amount": amount})
        targets.append((native, native, origin, "megajoule", 36 * amount))
    provider = PackageCatalogProvider()
    doc = foreground(*exchanges)
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (out,) = result.value.data
    assert [
        (e["name"], e["reference product"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]
    ] == targets
    assert doc.data == before

    unmatched = (
        "bp-1a08c13d3b65dae4",  # Rest of Europe has only a foreground-specific approval.
        "bp-496e89e9b0cce173",  # The German approval is also foreground-specific.
        "bp-294494ebbe01c943",  # The Swiss exporter and transit activity use different energy bases.
    )
    transit = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in unmatched))
    blocked = execute_background_migration(transit, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is transit and not blocked.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(unmatched, "reject")


def test_delivered_natural_gas_preserves_pressure_location_and_net_energy():
    expected = {
        "high": {
            "AT",
            "BE",
            "CZ",
            "DK",
            "ES",
            "FI",
            "FR",
            "GB",
            "GR",
            "HU",
            "IE",
            "IT",
            "NL",
            "NO",
            "PL",
            "RO",
            "RU",
            "SE",
            "SK",
        },
        "low": {"CN", "JP", "KR", "RoE"},
    }
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    selected = {
        key: entry
        for key, entry in decisions.items()
        if entry.get("family") == "matched national delivered natural gas on net-energy basis"
    }
    got = {"high": set(), "low": set()}
    exchanges = []
    targets = []
    for key, decision in selected.items():
        source = rule(key)["source"]
        pressure = "high" if source["reference product"] == "natural gas, high pressure" else "low"
        assert source["reference product"] == f"natural gas, {pressure} pressure"
        country = source["location"]
        assert source["unit"] == "cubic meter"
        assert decision["confidence"] == "medium"
        got[pressure].add(country)
        amount = (len(exchanges) + 1) / 4
        exchanges.append({**source, "type": "technosphere", "amount": amount})
        targets.append((f"Natural gas, {pressure} pressure, at consumer", country, "megajoule", amount * 36))
    assert got == expected and len(selected) == 23
    doc = foreground(*exchanges)
    before = deepcopy(doc.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (out,) = result.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == targets
    assert doc.data == before


def test_shift6m_cell_links_component_purchases_without_replacing_the_cell():
    cases = (
        ("bp-a45f636175b4b6da", "Anode, lithium-ion battery, graphite, at plant", "CN", 0.4011),
        ("bp-487660780788dc2f", "Separator, lithium-ion battery, at plant", "CN", 0.053655),
        ("bp-e6c0494c59f30a9a", "Polyethylene, LDPE, granulate, at plant", "RER", 0.07329),
    )
    identity = {
        "name": "battery cell, li-ion supply",
        "reference product": "battery cell, li-ion",
        "location": "GLO",
        "unit": "kilogram",
    }
    exchanges = [{**identity, "type": "production", "amount": 1}]
    exchanges.extend({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, _, _, amount in cases)
    owner = {**identity, "code": "2248e649f79f5c2687f06b4fc254b503", "exchanges": exchanges}
    doc = InventoryDocument(data=[owner], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    moved = execute_background_migration(doc, TARGET, provider, policy)
    assert moved.succeeded, moved.report.to_json()
    (out,) = moved.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == [
        (name, location, "kilogram", amount) for _, name, location, amount in cases
    ]
    assert doc.data == before

    unrelated = doc.replace(data=[{**owner, "code": "unreviewed-battery-cell"}])
    blocked = execute_background_migration(unrelated, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is unrelated and not blocked.report.changes
    assert {
        issue.details["rule_id"]
        for issue in blocked.report.issues
        if issue.details.get("disposition") == "outside_foreground_scope"
    } == {key for key, *_ in cases}


def test_lmo_cell_and_finished_cathode_keep_distinct_boundaries():
    cases = (
        ("bp-197e33c3bd9a8c05", "Single cell, lithium-ion battery, lithium manganese oxide/graphite, at plant", 0.8),
        ("bp-1a8df94f55c477ed", "Cathode, lithium-ion battery, lithium manganese oxide, at plant", 0.3),
        ("bp-400906a8202537c9", "Cathode, lithium-ion battery, lithium manganese oxide, at plant", 0.4),
        ("bp-6a755db7592d2846", "Cathode, lithium-ion battery, lithium manganese oxide, at plant", 0.5),
    )
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(decisions[key]["confidence"] == "medium" for key, _, _ in cases)
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, _, amount in cases))
    before = deepcopy(doc.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (out,) = result.value.data
    assert [(e["name"], e["reference product"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == [
        (name, name, "CN", "kilogram", amount) for _, name, amount in cases
    ]
    assert doc.data == before


def test_legacy_bromine_plant_does_not_replace_specific_brine_seawater_or_market():
    dispositions = {
        "bp-8ea710409f79037a": "reject",
        "bp-90afec93d0074eea": "reject",
        "bp-55c632e7077bb9d9": "reject",
        "bp-f00a8584c0f1054e": "reject",
        "bp-0fa3691e610e96c8": "reject",
        "bp-2e62a772cd5aaed3": "reject",
        "bp-23d6fcb5e8f83544": "reject",
    }
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.25} for key in dispositions))
    before = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not outcome.succeeded and outcome.value is doc and not outcome.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in outcome.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dispositions
    assert doc.data == before


def test_manufacturing_substitutions_with_incompatible_or_unverified_boundaries_are_blocked():
    rejected = (
        "bp-533f311030277411",  # Wired mouse market
        "bp-a46ed29e0244d02e",  # Wired mouse producer
        "bp-9b47c6871ee35c09",  # European sealing tape
        "bp-f4b7dff27a9740e7",  # Rest-of-world sealing tape
        "bp-d5621b218557d47e",  # Indian air-jet cotton weaving
        "bp-bec50cb6f1963eed",  # Rest-of-world air-jet cotton weaving
        "bp-12f2d69b8ac67ec6",  # S500MC electric steel
        "bp-a9dcbc52f98c769d",  # Quebec forge stock
        "bp-16f3db49dd3d2e90",  # Chinese Pidgeon magnesium
        "bp-a1075bec8f097292",  # Israeli carnallite magnesium
        "bp-4074ef56a51c510c",  # North American PMMA of unspecified form
        "bp-754318783a2a3b76",  # Asian PMMA of unspecified form
        "bp-097bba89aeb5aa2a",  # Rest-of-world benzimidazole at the plant
        "bp-4d7eafd9cb3bb183",  # European benzimidazole at the plant
        "bp-9a2c45c2d82dc2ab",  # Delivered global DN 75 pipe
        "bp-951b64dcf68997c0",  # Quebec manure agitation and spreading
        "bp-eb1f33c49f26cd40",  # US manure agitation and spreading
        "bp-ae9e77c91eb25df9",  # Specified thin Quebec strand board
        "bp-3dfde9cf9b938c69",  # Unbalanced rest-of-world ethyl acetate
        "bp-243245b46c977317",  # Road infrastructure with wider material disposal
        "bp-325fde56dac75ff8",  # Anhydrous sulfate from viscose
        "bp-18080be1c2c37275",  # Chinese spodumene anhydrous sulfate
        "bp-91d9cc5180d583e9",  # Rest-of-world spodumene anhydrous sulfate
        "bp-b9fb547aeffa9b84",  # Québec shale facing brick
        "bp-f3f81e727f1f402d",  # Extrapolated Québec shale facing brick
        "bp-67aa7f1502f9cbf5",  # Swiss label-certified wind electricity
    )
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.25} for key in rejected))
    before = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not outcome.succeeded and outcome.value is doc and not outcome.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in outcome.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")
    assert doc.data == before


def test_regional_fleece_conversion_and_hot_rolling_preserve_separate_service_demands():
    cases = (
        ("bp-cf8fde5f332eb685", "Fleece production, polyethylene terephthalate", "RER", 3.0),
        ("bp-dd40ed938c68d969", "Hot rolling, steel", "CH", 2.0),
    )
    quality = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(quality[key]["confidence"] == "medium" for key, *_ in cases)
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, _, _, amount in cases)
    )
    original = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert outcome.succeeded, outcome.report.to_json()
    (out,) = outcome.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == [
        (name, location, "kilogram", amount) for _, name, location, amount in cases
    ]
    assert doc.data == original


def test_regional_petrol_blends_and_mine_power_preserve_products_and_amounts():
    cases = (
        ("bp-91bd8f18ca0fbab3", "RER", "kilogram", 1.1),
        ("bp-d7659449dca69472", "RER", "kilogram", 2.2),
        ("bp-908ac31c82c7af8c", "CN", "kilowatt hour", 3.3),
    )
    quality = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(quality[key]["confidence"] == "medium" for key, *_ in cases)
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, _, _, amount in cases)
    )
    original = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert outcome.succeeded, outcome.report.to_json()
    (out,) = outcome.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == [
        (rule(key)["target"]["name"], location, unit, amount) for key, location, unit, amount in cases
    ]
    assert doc.data == original


def test_brazilian_and_south_african_freight_do_not_fall_back_to_swiss_duties_and_fleets():
    keys = ("bp-6549df099cc16ebf", "bp-830dabe2a370d5c9", "bp-8c9ea634a6f58f36", "bp-f1b06903c98b44af")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.25} for key in keys))
    original = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not outcome.succeeded and outcome.value is doc and not outcome.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in outcome.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(keys, "reject")
    assert doc.data == original


def test_regional_timber_housing_and_lignite_approvals_preserve_demand():
    cases = (
        ("bp-1faabdc0b3570340", "RER", "cubic meter", 0.7),
        ("bp-23b28a88dc8bb9f1", "CH", "unit", 2.0),
        ("bp-2dd22d78297df851", "RER", "kilogram", 3.0),
    )
    quality = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(quality[key]["confidence"] == "medium" for key, *_ in cases)
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, _, _, amount in cases)
    )
    original = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert outcome.succeeded, outcome.report.to_json()
    (out,) = outcome.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == [
        (rule(key)["target"]["name"], location, unit, amount) for key, location, unit, amount in cases
    ]
    assert doc.data == original


def test_turbine_and_palm_variants_cannot_gain_additional_fuel_or_crop_delivery():
    keys = ("bp-778149f5158d0eef", "bp-6874f1cb48ab8362")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.25} for key in keys))
    original = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not outcome.succeeded and outcome.value is doc and not outcome.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in outcome.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(keys, "reject")
    assert doc.data == original


def test_generic_wind_generation_and_unglazed_tile_keep_reference_quantities():
    cases = (
        ("bp-eb7df61cf86db3e2", "Electricity, at wind farm", "CH", "kilowatt hour", 2.5),
        ("bp-f3ea92616b7f46b8", "Roof tile, at plant", "RER", "kilogram", 1.7),
    )
    quality = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(quality[key]["confidence"] == "medium" for key, *_ in cases)
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, _, _, _, amount in cases)
    )
    original = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert outcome.succeeded, outcome.report.to_json()
    (out,) = outcome.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == [
        (name, location, unit, amount) for _, name, location, unit, amount in cases
    ]
    assert doc.data == original


def test_generic_mineral_coproducts_and_cutoff_bagasse_ash_keep_mass():
    cases = (
        ("bp-3abf52cf5bbf6f6e", "Limestone, crushed, washed", "CH", 1.25),
        ("bp-9e206eaf9f6b98fe", "Limestone, milled, loose, at plant", "CH", 2.0),
        ("bp-80953a7a831a67ab", "Sand, at mine", "CH", 3.25),
        ("bp-5fb0a40b0307d474", "Barite, at plant", "RER", 4.0),
        ("bp-ee99a390ecd159d1", "Barite, at plant", "RER", 4.25),
        ("bp-e50987e59c292cd9", "Ash, bagasse, at fermentation plant", "BR", 0.25),
    )
    quality = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(quality[key]["confidence"] == "medium" for key, *_ in cases)
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, _, _, amount in cases)
    )
    original = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert outcome.succeeded, outcome.report.to_json()
    (out,) = outcome.value.data
    assert [
        (e["name"], e["reference product"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]
    ] == [(name, name, location, "kilogram", amount) for _, name, location, amount in cases]
    assert doc.data == original


def test_seed_producers_map_by_fresh_mass_without_approving_unverified_crop_and_fleece_links():
    cases = (
        ("bp-9bf9b4dbaba7a35d", "Maize seed IP, at farm", 2.0),
        ("bp-a0ae10b1c038114c", "Sugar beet seed IP, at regional storehouse", 3.0),
    )
    rejected = (
        "bp-293ac2c8a797ad8f",
        "bp-a40962ef1ffdc963",
        "bp-5105cc2ca958d021",
        "bp-5a7832a71391a35c",
        "bp-dfbe906dab680ed5",
    )
    quality = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(quality[key]["confidence"] == "medium" for key, *_ in cases)
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, _, amount in cases))
    original = deepcopy(doc.data)
    policy = MigrationPolicy.permissive()
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert outcome.succeeded, outcome.report.to_json()
    (out,) = outcome.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == [
        (name, "CH", "kilogram", amount) for _, name, amount in cases
    ]
    assert doc.data == original

    blocked = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.0} for key in rejected))
    outcome = execute_background_migration(blocked, TARGET, PackageCatalogProvider(), policy)
    assert not outcome.succeeded and outcome.value is blocked and not outcome.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in outcome.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_reviewed_wood_and_converting_markets_preserve_their_service_units():
    cases = (
        ("bp-7e9acd563f4ca634", "Sawnwood, softwood, raw, at saw", "CH", "cubic meter", 1.5),
        ("bp-45c5f9fd02d8beca", "Glued laminated timber, average glue mix, at plant", "CH", "cubic meter", 2.5),
        ("bp-f7b9b462eb0fc8b9", "Coating, with melamine impregnated paper, double-sided", "RER", "square meter", 3.0),
        (
            "bp-d3537bdd86ee0b1d",
            "xx Production of carton board boxes, offset printing, at plant",
            "CH",
            "kilogram",
            4.0,
        ),
    )
    quality = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(quality[key]["confidence"] == "medium" for key, *_ in cases)
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, _, _, _, amount in cases)
    )
    original = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert outcome.succeeded, outcome.report.to_json()
    (out,) = outcome.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]] == [
        (name, location, unit, amount) for _, name, location, unit, amount in cases
    ]
    assert doc.data == original


def test_cement_bonded_particleboard_producers_keep_factory_gate_volume():
    keys = ("bp-62e1f5542f90754f", "bp-7ab4b4ee7b7e53c0")
    quality = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(quality[key]["confidence"] == "medium" for key in keys)
    amounts = (0.25, 1.5)
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, amount in zip(keys, amounts))
    )
    original = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert outcome.succeeded, outcome.report.to_json()
    (out,) = outcome.value.data
    for exc, amount in zip(out["exchanges"][1:], amounts, strict=True):
        assert exc["name"] == exc["reference product"] == "Particle board, cement bonded, at plant"
        assert (exc["location"], exc["unit"], exc["amount"]) == ("RER", "cubic meter", amount)
    assert doc.data == original


def test_malaysian_palm_does_not_replace_distinct_irrigated_farms():
    keys = ("bp-4b3a1a1188d3ef6a", "bp-7dbf0449b689e752")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.25} for key in keys))
    original = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not outcome.succeeded and outcome.value is doc and not outcome.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in outcome.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(keys, "reject")
    assert doc.data == original


def test_row_semiconductor_cadmium_sulfide_maps_to_the_compound_not_the_metal():
    key = "bp-ab6008aec5ae4110"
    assert uvek_quality.load_uvek_quality_review()["decisions"][key]["confidence"] == "medium"
    assert rule(key)["source"]["location"] == "RoW"
    doc = foreground({**rule(key)["source"], "type": "technosphere", "amount": 0.003})
    original = deepcopy(doc.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert outcome.succeeded, outcome.report.to_json()
    (_, exc) = outcome.value.data[0]["exchanges"]
    assert exc["name"] == exc["reference product"] == "Cadmium sulphide, semiconductor-grade, at plant"
    assert (exc["location"], exc["unit"], exc["amount"]) == ("US", "kilogram", 0.003)
    assert doc.data == original


def test_palm_kernel_meal_producers_use_solid_meal_but_crop_markets_fail_closed():
    plant_ids = ("bp-e2a4cd6218191bdc", "bp-b147971ba6c7803e")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.25} for key in plant_ids))
    original = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        ("xx Palm kernel meal, at oil mill", "MY", "kilogram", 2.25),
        ("xx Palm kernel meal, at oil mill", "MY", "kilogram", 2.25),
    ]
    assert doc.data == original

    blocked = {
        "bp-3634f8f4dbdb8b52": "reject",  # Delivered hemp hurd
        "bp-d69443d0b7f428f4": "reject",  # Delivered flax shives
        "bp-78a8a8c9446502e1": "reject",  # Retted flax straw on a different moisture basis
        "bp-dcebfe53e86d22de": "reject",  # Delivered palm kernel meal
        "bp-dd5725d9c83664f5": "reject",  # Delivered dry loose straw
        "bp-43fa524d372c0166": "reject",  # Long flax fibre market
        "bp-6f5f8c32f2522aa5": "reject",  # Dew-retted hemp stem market
        "bp-5c5d1c2a13d1cc20": "reject",  # Long scutched flax fibre
        "bp-f1b44442332b9d13": "reject",  # Flax shives
        "bp-c91a8f6500aaecb3": "reject",  # Hemp hurds
        "bp-a2c340794abfd5c8": "reject",  # Dew-retted hemp stem production
        "bp-0f9ee5b4b2da23d7": "reject",  # Former GENESIS-specific flax proxy
    }
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.25} for key in blocked))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == blocked
    assert doc.data == original


def test_urea_formaldehyde_preserves_product_form_and_paper_mill_mixes_fail_closed():
    approved = {
        "bp-0d4701b199000946": ("Urea formaldehyde resin, at plant", "RER"),
        "bp-5b604cb3ae7ef907": ("xx Urea formaldehyde foam slab, hard, at plant", "CH"),
        "bp-bf9dedec7c9b21e3": ("Urea formaldehyde foam, in situ foaming, at plant", "CH"),
    }
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(decisions[key]["confidence"] == "medium" for key in approved)
    catalog = PackageCatalogProvider()
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in approved))
    before = deepcopy(doc.data)
    outcome = execute_background_migration(
        doc, TARGET, catalog, MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert outcome.succeeded, outcome.report.to_json()
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in outcome.value.data[0]["exchanges"][1:]] == [
        (name, region, "kilogram", 2.5) for name, region in approved.values()
    ]
    assert doc.data == before

    rejected = (
        "bp-0afd036ac989a079",  # Rest-of-world dry resin includes separate distribution.
        "bp-274eb71e7e0de589",  # European uncoated paper combines two mill types.
        "bp-4a50082daddf2cb2",  # Rest-of-world uncoated paper also includes recycled fibre.
        "bp-cc986dd6f42bd087",  # Rest-of-world coated paper combines two mill types.
        "bp-ea87014ef267d916",  # European mill does not preserve the named Quebec mill.
    )
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in rejected))
    before = deepcopy(doc.data)
    outcome = execute_background_migration(doc, TARGET, catalog, MigrationPolicy.permissive())
    assert not outcome.succeeded and outcome.value is doc and not outcome.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in outcome.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")
    assert doc.data == before


def test_6kw_log_stove_replaces_the_device_but_not_explicit_steel_waste_treatment():
    approved = {
        "bp-10becf10ab5e4814": "mixed",
        "bp-828ccb7eb7885547": "mixed",
        "bp-a4e8bb10ce0558f2": "softwood",
        "bp-c6c4dae19a043023": "softwood",
    }
    rejected = ("bp-740d8d1d1316ead0", "bp-d2bbb449240bd625")
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    assert all(decisions[key]["confidence"] == "medium" for key in approved)
    assert decisions["bp-10becf10ab5e4814"]["reason"].count("design proxy") == 1
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.25} for key in approved))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert len(result.value.data) == 1
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        (f"Furnace, logs, {wood}, 6kW", "CH", "unit", 0.25) for wood in approved.values()
    ]
    assert doc.data == original

    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": 0.25} for key in (*approved, *rejected))
    )
    original = deepcopy(doc.data)
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")
    assert doc.data == original


def test_primary_salt_preserves_powder_and_contained_brine_salt_at_the_plant_gate():
    primary = {
        "bp-7a8d1d732a3557de": "Sodium chloride, powder, at plant",
        "bp-fddd5ca9f3f3f30f": "Sodium chloride, brine solution, at plant",
        "bp-26c60dcd45adc6ba": "Sodium chloride, brine solution, at plant",
    }
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.3} for key in primary))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        (name, "RER", "kilogram", 2.3) for name in primary.values()
    ]
    assert doc.data == original

    blocked_salts = {
        "bp-43b6a9f0234e9538": "reject",
        "bp-9f6f2adde1016674": "reject",
        "bp-ace00364d9b1230f": "reject",
        "bp-d7d715792d86c05a": "reject",
        "bp-da8d14efacf69819": "reject",
    }
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.3} for key in blocked_salts))
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == blocked_salts


@pytest.mark.parametrize("consumer_id, publication", [(4504, 6705), (4970, 7171)])
def test_clic_brine_with_unconfirmed_solution_mass_remains_blocked(consumer_id, publication):
    source = rule("bp-26c60dcd45adc6ba")["source"]
    proof = json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes())
    ((review, link),) = [
        (review, link)
        for review in proof["open_supplier_intent_reviews"]
        for link in review["links"]
        if link["consumer_id"] == consumer_id and review["archived_identity"][0] == source["name"]
    ]
    owner = link["runtime_owner"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    exchange = {
        **source,
        "database": link["archived_database"],
        "type": "technosphere",
        "amount": review["archived_amount"],
    }
    doc = InventoryDocument(
        data=[
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
            }
        ],
        context=InventoryContext(
            FormatProfile("brightway_excel"),
            replace(SOURCE, technosphere=replace(SOURCE.technosphere, version=owner["source_version"])),
        ),
    )
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original
    assert not result.report.changes
    (finding,) = [i for i in result.report.issues if i.code == "migration.clic_supplier_intent_unresolved"]
    assert finding.details["consumer_publication"] == publication


def test_withdrawn_thiocyanate_market_scope_cannot_execute_after_312_normalization():
    exchange = {**rule("bp-42956ad6e6ba88f9")["source"], "type": "technosphere", "amount": 0.000075}
    identity = {
        "name": "copper production and refining, cathode, from scrap recycling",
        "reference product": "copper, cathode",
        "location": "CN",
        "unit": "kilogram",
    }
    doc = foreground(exchange).replace(
        data=[
            {
                **identity,
                "code": "rawclic-reviewed-0153",
                "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
            }
        ]
    )
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    (issue,) = [i for i in result.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert issue.details["rule_id"] == "bp-42956ad6e6ba88f9"
    assert issue.details["disposition"] == "reject" and "thiourea" in issue.message
    assert doc.data == before


def test_regional_glacial_acetic_acid_requires_a_confirmed_native_grade():
    expected = {
        "acetic acid grade unconfirmed for native butane oxidation": 5,
        "acetic acid grade unconfirmed for native acetaldehyde oxidation": 5,
    }
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    cases = {key: entry for key, entry in decisions.items() if entry.get("family") in expected}
    assert Counter(entry["family"] for entry in cases.values()) == expected
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.05} for key in cases))
    before = deepcopy(original.data)
    blocked = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is original and not blocked.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(cases, "pending")
    assert original.data == before


def test_formic_acid_from_butane_preserves_the_active_kilogram():
    cases = {
        "bp-190b0b6d9d680bf5": "RoW",
        "bp-524ba89ebdb1506f": "RER",
        "bp-a6a29253828685c6": "UN-EASIA",
        "bp-c14b8056752a5c08": "US",
        "bp-d30f4249235f94b0": "IN",
    }
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    for key, location in cases.items():
        assert rule(key)["source"]["location"] == location
        assert decisions[key]["confidence"] == "medium"
    amounts = (0.05, 0.5, 1.25, 2, 3)
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, amount in zip(cases, amounts))
    )
    before = deepcopy(original.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    moved = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert moved.succeeded, moved.report.to_json()
    (out,) = moved.value.data
    assert [
        (e["name"], e["reference product"], e["location"], e["unit"], e["amount"]) for e in out["exchanges"][1:]
    ] == [
        ("Formic acid from butane, at plant", "Formic acid from butane, at plant", "RER", "kilogram", amount)
        for amount in amounts
    ]
    assert original.data == before


def test_european_solvent_coproducts_keep_their_butane_oxidation_route():
    cases = {
        "bp-bfe00070034b0d6e": "xx Acetone from butane, at plant",
        "bp-65865ad23a1175ab": "Ethyl acetate from butane, at plant",
        "bp-d9e8efac18f61577": "Methyl ethyl ketone from butane, at plant",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in cases))
    before = deepcopy(original.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    moved = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert moved.succeeded, moved.report.to_json()
    (out,) = moved.value.data
    assert [(e["name"], e["location"], e["amount"]) for e in out["exchanges"][1:]] == [
        (name, "RER", 1.25) for name in cases.values()
    ]
    assert original.data == before


def test_mixed_butene_does_not_substitute_a_different_producer_route():
    rejected = ("bp-d4f9fb364dce9075", "bp-bcac022364c22bf5", "bp-4ae660003ece6069", "bp-984cd9ea35fc90dd")
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in rejected))
    blocked = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is original and not blocked.report.changes
    findings = [issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"] for issue in findings} == set(rejected)
    assert all(issue.details["disposition"] == "reject" for issue in findings)


def test_row_solvent_coproducts_match_reviewed_production_gates():
    cases = {
        "bp-08b664a9c4e129c3": "bp-bfe00070034b0d6e",
        "bp-6cdac4fe4e49a70a": "bp-65865ad23a1175ab",
        "bp-490d6b36f97fa8cd": "bp-7729fce0e403e30b",
        "bp-5f2084978ba8bdfb": "bp-d9e8efac18f61577",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in cases))
    before = deepcopy(original.data)
    moved = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert moved.succeeded, moved.report.to_json()
    (out,) = moved.value.data
    for key, converted in zip(cases.values(), out["exchanges"][1:], strict=True):
        assert {field: converted[field] for field in rule(key)["target"]} == rule(key)["target"]
        assert converted["amount"] == 1.25
    assert original.data == before


def test_row_naphtha_coproducts_preserve_the_named_plant_gate_output():
    cases = {
        "bp-0fc39ac0f49383fa": "bp-81d3cbdf40b2d867",
        "bp-12184cfb11ae1aed": "bp-621b1bddee8ce954",
        "bp-3455eece66053e7e": "bp-c9e84bd4b6aa4d32",
        "bp-362af6f508e3bc24": "bp-a9b60131caecd5b0",
        "bp-a6a9e7399a7e5851": "bp-86fb69cfbd25ff7a",
        "bp-ae6126cb365c5b1b": "bp-ae9dbbd5fa36c5e6",
        "bp-ba1f39e2b644dc64": "bp-015788f67d5a6a49",
        "bp-f4593a1da7596d2e": "bp-2ff44cfbf9622d26",
    }
    methylcyclohexane = ("bp-8b66306bcbbdf1f8", "bp-477aaed3fbd7c34e")
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in (*cases, *methylcyclohexane))
    )
    before = deepcopy(original.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    moved = execute_background_migration(original, TARGET, provider, policy)
    assert moved.succeeded, moved.report.to_json()
    (out,) = moved.value.data
    for key, converted in zip(cases.values(), out["exchanges"][1:-2], strict=True):
        assert {field: converted[field] for field in rule(key)["target"]} == rule(key)["target"]
        assert converted["amount"] == 1.25
    for converted in out["exchanges"][-2:]:
        assert (converted["name"], converted["location"], converted["unit"], converted["amount"]) == (
            "xx Methylcyclohexane, from naphtha, at plant",
            "RER",
            "kilogram",
            1.25,
        )
    assert original.data == before

    target_2026 = BackgroundContext(TechnosphereProfile("uvek", "2026", "cutoff"), BIOSPHERE)
    bridge_input = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in methylcyclohexane)
    )
    bridged = execute_background_migration(bridge_input, target_2026, provider, policy)
    assert bridged.succeeded, [(issue.code, issue.message) for issue in bridged.report.issues]
    assert [(e["name"], e["amount"]) for e in bridged.value.data[0]["exchanges"][1:]] == [
        ("xx Methylcyclohexane, from naphtha, at plant", 1.25),
    ] * 2

    other = ("bp-5c638625e0bad2bf", "bp-8ebf6006dee5a72f")
    unsupported = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in other))
    blocked = execute_background_migration(unsupported, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is unsupported and not blocked.report.changes
    assert {
        issue.details["rule_id"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == set(other)


def test_row_chemical_producers_keep_product_mass_and_methyl_formate_route():
    cases = {
        "bp-26c32708224a1f95": "Formic acid from methyl formate, at plant",
        "bp-49db98574684df9d": "Cumene, at plant",
        "bp-afc9db4bfd12c8f8": "Cumene, at plant",
        "bp-fb4dc496ccb25b9e": "xx N,N-dimethylformamide, at plant",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.75} for key in cases))
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == [
        (name, "RER", "kilogram", 0.75) for name in cases.values()
    ]
    assert original.data == before

    coproduct = "bp-8ab76070f8e30915"
    unsupported = foreground({**rule(coproduct)["source"], "type": "technosphere", "amount": 0.75})
    blocked = execute_background_migration(unsupported, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is unsupported and not blocked.report.changes
    assert any(
        issue.details.get("rule_id") == coproduct and issue.details.get("disposition") == "reject"
        for issue in blocked.report.issues
    )


def test_generic_carbide_and_glass_wool_markets_preserve_positive_mass():
    carbide = "Calcium carbide, technical grade, at plant"
    cases = (
        ("bp-69d04a1f1a0d77d2", carbide, "RER"),
        ("bp-6607eedf24c54885", carbide, "RER"),
        ("bp-948e02ed859796d6", "Glass wool mat, at plant", "CH"),
    )
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": i + 0.025} for i, (key, _, _) in enumerate(cases))
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in dataset["exchanges"][1:]] == [
        (name, location, "kilogram", i + 0.025) for i, (_, name, location) in enumerate(cases)
    ]
    assert original.data == before


def test_twenty_megawatt_solar_towers_do_not_fall_back_to_delivered_electricity():
    ids = (
        "bp-2ce51f3e91e5f2ba",
        "bp-3e3137f54c466879",
        "bp-47f77c72f3193d2d",
        "bp-5a92c0a88988337a",
        "bp-837fcbc178fc5848",
    )
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in ids))
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"] for issue in blocked} == set(ids)
    assert all(issue.details["disposition"] == "reject" and "Upington" in issue.message for issue in blocked)


@pytest.mark.parametrize("rule_id", ["bp-d4aedff52556584b", "bp-8e95d70b22a728c6"])
def test_packaging_rosin_approval_does_not_extend_to_solder_flux(rule_id):
    (scope,) = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    chemistry = {**rule(rule_id)["source"], "type": "technosphere", "amount": 0.0052}

    def document(code, key):
        identity = dict(zip(fields, key, strict=True))
        owner = {
            **identity,
            "code": code,
            "exchanges": [{**identity, "type": "production", "amount": 1}, chemistry],
        }
        return foreground().replace(data=[owner])

    original = document(scope["code"], scope["identity"])
    before = deepcopy(original.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    migrated = execute_background_migration(original, TARGET, provider, policy)
    assert migrated.succeeded, migrated.report.to_json()
    (converted,) = migrated.value.data
    assert converted["exchanges"][1]["name"] == "Rosin size, in paper production, at plant"
    assert converted["exchanges"][1]["amount"] == 0.0052
    assert original.data == before

    solder = document(
        "clic-74184dfcaf354b8da15aa0e85b339896",
        ("solder paste supply", "solder paste", "GLO", "kilogram"),
    )
    blocked = execute_background_migration(solder, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is solder and not blocked.report.changes
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


@pytest.mark.parametrize("index", [0, 1])
def test_packaging_waste_preserves_treatment_and_wet_mass(index):
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    rosin = ("bp-8e95d70b22a728c6", "bp-d4aedff52556584b")[index]
    (scope,) = decisions[rosin]["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, scope["identity"], strict=True))
    cases = (
        ("bp-67e4b56aa18d513b", 0.00016, "Disposal, bilge oil, 90% water, to hazardous waste incineration"),
        ("bp-86d40fed1e499150", 0.00105, "Disposal, hazardous waste, 0% water, to underground deposit"),
        ("bp-090187e1cd9f8fc7", 0.038, "Disposal, municipal solid waste, 22.9% water, to municipal incineration"),
    )
    solvent = {**rule("bp-2d9efe8f54fd84e5")["source"], "type": "technosphere", "amount": 0.0022}
    exchanges = [
        {**identity, "type": "production", "amount": 1},
        *({**rule(key)["source"], "type": "technosphere", "amount": -mass} for key, mass, _ in cases),
        solvent,
    ]
    owner = {**identity, "code": scope["code"], "exchanges": exchanges}
    original = foreground().replace(data=[owner])
    before = deepcopy(original.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(original, TARGET, provider, policy)
    assert migrated.succeeded, migrated.report.to_json()
    (converted,) = migrated.value.data
    assert [(exchange["name"], exchange["amount"]) for exchange in converted["exchanges"][1:]] == [
        *((name, mass) for _, mass, name in cases),
        ("Solvents, organic, unspecified, at plant", 0.0022),
    ]
    assert original.data == before
    outside = original.replace(data=[{**owner, "code": "unreviewed-printing-plant"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside


@pytest.mark.parametrize("rule_id", ["bp-78db26311113b93f", "bp-ff39a5560c417b24"])
def test_packaging_ink_helper_preserves_dry_mass_without_adding_diluent(rule_id):
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (approval,) = uvek_quality.reviewed_recipe_alternatives(decision)
    (scope,) = approval["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, scope["identity"], strict=True))
    ink = {**rule(rule_id)["source"], **approval["exchange_match"], "type": "technosphere", "uncertainty type": 2}
    owner = {
        **identity,
        "code": scope["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, ink],
    }
    original = foreground().replace(data=[owner])
    before = deepcopy(original.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(original, TARGET, provider, policy)
    assert migrated.succeeded, migrated.report.to_json()
    converted, helper = migrated.value.data
    assert converted["exchanges"][1]["name"] == helper["name"]
    assert converted["exchanges"][1]["amount"] == 0.0183
    assert converted["exchanges"][1]["uncertainty type"] == 2
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-offset-ink-without-diluent"
    ingredients = [exchange for exchange in helper["exchanges"] if exchange["type"] == "technosphere"]
    names = {exchange["name"] for exchange in ingredients}
    assert {"Penta-erythritol, at plant", "Xylene, at plant", "Carbon black, at plant"} <= names
    assert not names & {"White spirit, at plant", "Light fuel oil, at refinery"}
    (carbon_black,) = [exchange for exchange in ingredients if exchange["name"] == "Carbon black, at plant"]
    assert carbon_black["amount"] == pytest.approx(0.07 / 0.525)
    assert sum(exchange["type"] == "biosphere" for exchange in helper["exchanges"]) == 4
    assert original.data == before

    outside = original.replace(data=[{**owner, "exchanges": [owner["exchanges"][0], {**ink, "amount": 0.0366}]}])
    blocked = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_cardboard_packaging_keeps_southern_china_medium_voltage():
    rule_id = "bp-989cfdaa7a5b22b0"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (approval,) = uvek_quality.reviewed_recipe_alternatives(decision)
    (scope,) = approval["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, scope["identity"], strict=True))
    demand = {**rule(rule_id)["source"], **approval["exchange_match"], "type": "technosphere"}
    owner = {**identity, "code": scope["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, demand]}
    original = foreground().replace(data=[owner])
    before = deepcopy(original.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(original, TARGET, provider, policy)
    assert migrated.succeeded, migrated.report.to_json()
    converted, helper = migrated.value.data
    assert converted["exchanges"][1]["name"] == helper["name"]
    assert converted["exchanges"][1]["amount"] == 0.325
    assert helper["location"] == "CN-CSG" and helper["unit"] == "kilowatt hour"
    recipes = load_uvek_technosphere_resource()["recipes"]
    actual = recipes["clic-southern-china-medium-voltage-electricity"]["inputs"]
    southwest = recipes["clic-southwest-china-medium-voltage-electricity"]["inputs"]
    assert [e for e in actual if e["unit"] != "kilowatt hour"] == [e for e in southwest if e["unit"] != "kilowatt hour"]
    mix = [e["amount"] for e in actual if e["unit"] == "kilowatt hour"]
    southwest_mix = [e["amount"] for e in southwest if e["unit"] == "kilowatt hour"]
    assert len(mix) == 9 and sum(mix) == pytest.approx(sum(southwest_mix))
    assert mix != southwest_mix
    assert original.data == before
    outside = original.replace(data=[{**owner, "code": "not-the-reviewed-cardboard-owner"}])
    blocked = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_cardboard_packaging_uses_unburned_lpg_without_reopening_the_market():
    rule_id = "bp-37fe097bd92fa3a1"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (approval,) = uvek_quality.reviewed_native_alternatives(decision)
    (scope,) = approval["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, scope["identity"], strict=True))
    lpg = {**rule(rule_id)["source"], **approval["exchange_match"], "type": "technosphere", "uncertainty type": 2}
    production = {**identity, "type": "production", "amount": 1}
    owner = {**identity, "code": scope["code"], "exchanges": [production, lpg]}
    original = foreground().replace(data=[owner])
    before = deepcopy(original.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    converted = execute_background_migration(original, TARGET, provider, policy)
    assert converted.succeeded, converted.report.to_json()
    (activity,) = converted.value.data
    received = activity["exchanges"][1]
    assert (received["name"], received["location"], received["unit"], received["amount"]) == (
        "Propane, butane, at refinery",
        "RER",
        "kilogram",
        0.0001,
    )
    assert received["uncertainty type"] == 2 and original.data == before
    outside = original.replace(data=[{**owner, "exchanges": [production, {**lpg, "amount": 0.01}]}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside and not blocked.report.changes
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_sorted_iron_scrap_accepts_generic_prepared_product_only():
    accepted = ("bp-e4307d9cef13afb5", "bp-327d0c866d27be98", "bp-5035f50ce749863f")
    policy = MigrationPolicy.permissive()
    provider = PackageCatalogProvider()
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": n} for n, key in enumerate(accepted, start=1))
    )
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    assert [(e["name"], e["location"], e["amount"]) for e in dataset["exchanges"][1:]] == [
        ("Iron scrap, at plant", "CH", 1),
        ("Iron scrap, at plant", "CH", 2),
        ("Iron scrap, at plant", "CH", 3),
    ]
    assert original.data == before

    tinplate = "bp-5a774436be729a17"
    unreviewed = foreground({**rule(tinplate)["source"], "type": "technosphere", "amount": 1})
    blocked = execute_background_migration(unreviewed, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is unreviewed and not blocked.report.changes
    assert {
        (issue.details.get("rule_id"), issue.details.get("disposition"))
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == {(tinplate, "reject")}


def test_regional_paper_and_stone_groundwood_use_reviewed_native_grades():
    groups = {
        "Paper, woodcontaining, LWC, at plant": (
            "bp-18b3c63fd780a0fb",
            "bp-74b8ebabc22a6d77",
            "bp-051e4ca6fc5d9f6b",
            "bp-de6fddfdfa8da2f1",
        ),
        "Paper, woodcontaining, supercalendred (SC), at plant": (
            "bp-8bd5df117aac1074",
            "bp-aec7baa508760161",
            "bp-791a04ea55db4a54",
            "bp-7f35c81858ea066d",
        ),
        "Stone groundwood pulp, SGW, at plant": ("bp-e0bc9ff1cae5d488", "bp-71107ba85407e898"),
    }
    cases = [(name, rule(key)) for name, ids in groups.items() for key in ids]
    original = foreground(
        *({**row["source"], "type": "technosphere", "amount": i + 0.5} for i, (_, row) in enumerate(cases))
    )
    before = deepcopy(original.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in dataset["exchanges"][1:]] == [
        (destination, "kilogram", i + 0.5) for i, (destination, _) in enumerate(cases)
    ]
    assert original.data == before


def test_pulp_links_that_lose_the_residue_treatment_cannot_run():
    ids = (
        "bp-587a2796fdd68658",
        "bp-5d5d3cc3ce9e9036",
        "bp-179ac987680d246a",
        "bp-56a8c7c55ee08190",
        "bp-967675e971d76c0d",
        "bp-38473562c786f0e4",
    )
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in ids))
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"] for issue in blocked} == set(ids)
    assert all(
        issue.details["disposition"] == "reject" and "untreated-wood treatment" in issue.message for issue in blocked
    )


def test_bleached_sulfite_mill_and_global_market_keep_pulp_mass():
    ids = ("bp-39e81545a0a8aa1e", "bp-499f7f014472e00e")
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in ids))
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == [
        ("xx Sulphite pulp, bleached, at plant", "kilogram", 1.25)
    ] * 2
    assert original.data == before


def test_mixed_fibre_kraft_plant_does_not_supply_a_named_fibre_grade():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    ids = sorted(k for k, d in decisions.items() if d.get("family") == "kraft pulp fibre grade not retained")
    assert len(ids) == 13
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in ids))
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"] for issue in blocked} == set(ids)
    assert all(issue.details["disposition"] == "reject" for issue in blocked)


def test_meadow_silage_cannot_replace_alfalfa_or_catch_crop_silage():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    families = {
        "alfalfa-grass silage crop or mass basis not retained": 3,
        "catch crop silage production system not retained": 15,
    }
    ids = set()
    for family, expected in families.items():
        selected = {key for key, decision in decisions.items() if decision.get("family") == family}
        assert len(selected) == expected
        ids.update(selected)
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in sorted(ids)))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"] for issue in blocked} == ids
    assert all(issue.details["disposition"] == "reject" for issue in blocked)


def test_native_swiss_grass_silage_still_preserves_the_dry_mass():
    ids = ("bp-11deac7301f78ec0", "bp-3e68bd541ea3eaeb")
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in ids))
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(ex["name"], ex["amount"]) for ex in converted["exchanges"][1:]] == [
        ("xx Grass silage IP, at farm", 1.25),
        ("xx Grass silage organic, at farm", 1.25),
    ]


def test_eaf_dust_does_not_fall_back_to_native_landfill_or_legacy_helper():
    landfill_links = ("bp-434f170fb4106a3a", "bp-48a25254b225ab37", "bp-585d406274212d17", "bp-c18ecb96190b0d92")
    row_treatment = "bp-74f6b87ceceb64ff"
    indian_market = "bp-931ffdf3eed25136"
    ids = (*landfill_links, row_treatment, indian_market)
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -1} for key in ids))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"] for issue in blocked} == set(ids)
    assert {issue.details["disposition"] for issue in blocked} == {"reject"}
    reasons = {issue.details["rule_id"]: issue.message for issue in blocked}
    assert all("chromium VI" in reasons[key] and "native proxy is withdrawn" in reasons[key] for key in landfill_links)
    assert "same rejected" in reasons[indian_market] and "rest-of-world treatment" in reasons[indian_market]


def test_sodium_dichromate_supply_with_wrong_chromium_speciation_is_blocked():
    ids = ("bp-cf58139492981231", "bp-37ac715ff7c29c1d", "bp-8055e0914e51068c")
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.01} for key in ids))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"] for issue in blocked} == set(ids)
    assert all(issue.details["disposition"] == "reject" and "chromium III" in issue.message for issue in blocked)


@pytest.mark.parametrize("target_version", ["2025", "2026"])
def test_ferrochromium_does_not_use_relabelled_chromium(target_version):
    metal = ("bp-20d6cc6fceb46d84", "bp-2fc225951e454d7e", "bp-d41411d94bc7b3a1")
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in metal))
    before = deepcopy(original.data)
    target = replace(TARGET, technosphere=replace(TARGET.technosphere, version=target_version))
    result = execute_background_migration(original, target, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"]: issue.details["disposition"] for issue in blocked} == {
        metal[0]: "outside_foreground_scope",
        metal[1]: "reject",
        metal[2]: "reject",
    }


@pytest.mark.parametrize("owner_index", [0, 1])
def test_reviewed_ferrochromium_purchases_use_only_the_corrected_plant(owner_index):
    market = "bp-20d6cc6fceb46d84"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][market]
    approval = uvek_quality.reviewed_recipe_alternatives(decision)[owner_index]
    (owner,) = approval["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    exchange = {**rule(market)["source"], "type": "technosphere", **approval["exchange_match"]}
    document = foreground().replace(
        data=[
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
            }
        ]
    )
    before = deepcopy(document.data)
    policy = MigrationPolicy.permissive()
    provider = PackageCatalogProvider()
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    product, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == approval["recipe_id"]
    assert product["exchanges"][1]["name"] == helper["name"]
    assert product["exchanges"][1]["amount"] == exchange["amount"]
    chromium = [e for e in helper["exchanges"] if e["name"].startswith("Chromium")]
    assert Counter((e["name"], e["categories"][0]) for e in chromium) == {
        ("Chromium III", "air"): 1,
        ("Chromium VI", "air"): 1,
        ("Chromium III", "water"): 1,
    }
    assert Counter(e["type"] for e in helper["exchanges"]) == {"production": 1, "technosphere": 12, "biosphere": 19}
    assert document.data == before

    changed = deepcopy(before)
    changed[0]["exchanges"][1]["amount"] *= 2
    result = execute_background_migration(document.replace(data=changed), TARGET, provider, policy)
    assert not result.succeeded and not result.report.changes
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in result.report.issues)


@pytest.mark.parametrize("direction", [-1, 1], ids=["waste-demand", "treatment-credit"])
def test_public_landfarming_recipes_keep_the_waste_amount_and_distinct_soils(direction):
    groups = (
        (("bp-74209bb3aff5ad90", "bp-59a11c7a85ee3532"), "industrial", 0.00005, 19),
        (("bp-263e52a8ecb636b1", "bp-3fa9e166438f7344", "bp-eff6b97ccd0a4c41"), "agricultural", 0.0001949, 23),
    )
    ids = [key for group, *_ in groups for key in group]
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": direction * (i + 0.5)} for i, key in enumerate(ids))
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    activity, *helpers = result.value.data
    assert original.data == before
    exchanges = activity["exchanges"][1:]
    assert [e["amount"] for e in exchanges] == [-direction * (i + 0.5) for i in range(len(exchanges))]
    names = [e["name"] for e in exchanges]
    assert names[:2] == [names[0]] * 2
    assert names[2:] == [names[-1]] * 3
    assert len(helpers) == 2
    by_name = {h["name"]: h for h in helpers}
    for name, (_, soil, chromium, releases) in zip((names[0], names[-1]), groups, strict=True):
        helper = by_name[name]
        assert (helper["location"], helper["unit"]) == ("CH", "kilogram")
        (service,) = [e for e in helper["exchanges"] if e["type"] == "technosphere"]
        assert (service["name"], service["unit"], service["amount"]) == (
            "Slurry spreading, by vacuum tanker",
            "cubic meter",
            0.001,
        )
        soil_exchanges = [e for e in helper["exchanges"] if tuple(e.get("categories") or ()) == ("soil", soil)]
        assert len(soil_exchanges) == releases
        assert {e["name"]: e["amount"] for e in soil_exchanges if e["name"].startswith("Chromium")} == {
            "Chromium III": chromium
        }


def test_standalone_dichromate_residue_treatment_preserves_waste_mass():
    ids = ("bp-2eca6c7e519317e0", "bp-85a9c7de74f4f960")
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": -i - 0.5} for i, key in enumerate(ids))
    )
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in dataset["exchanges"][1:]] == [
        (rule(key)["target"]["name"], "kilogram", i + 0.5) for i, key in enumerate(ids)
    ]


def test_carma_olivine_preserves_both_bed_material_rows_and_checks_intent():
    review = uvek_quality.load_uvek_quality_review()["decisions"]["bp-2c31977a8dd582df"]["recipe_alternative"]
    owner, *_ = review["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    markets = (
        ("market for magnesium", "magnesium", "GLO"),
        ("market for iron scrap, sorted, pressed", "iron scrap, sorted, pressed", "GLO"),
    )
    exchanges = [
        {
            **dict(zip(("name", "reference product", "location"), coords, strict=True)),
            "amount": 0.0001307,
            "type": "technosphere",
            "unit": "kilogram",
            "comment": "Bed material",
        }
        for coords in markets
    ]
    activity = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, *exchanges],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.6", "cutoff"), BIOSPHERE)
    ctx = InventoryContext(FormatProfile("brightway_excel"), source)
    original = InventoryDocument(data=[activity], context=ctx)
    before = deepcopy(original.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    provider = PackageCatalogProvider()
    result = execute_background_migration(original, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    uses = converted["exchanges"][1:]
    assert len(uses) == 3
    assert all(e["name"] == helper["name"] for e in uses)
    assert sum(e["amount"] for e in uses) == pytest.approx(0.0002614)
    assert original.data == before
    assert {e["name"]: e["amount"] for e in helper["exchanges"] if e["type"] == "technosphere"} == {
        "Quarrying of olivine": 1,
        "Electricity, medium voltage, at grid": 0.00817,
    }
    changed = deepcopy(before)
    changed[0]["exchanges"][1]["comment"] = "Metal purchase"
    changed_doc = InventoryDocument(data=changed, context=ctx)
    blocked = execute_background_migration(changed_doc, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is changed_doc and not blocked.report.changes


def test_bof_landfill_inconsistent_chromium_blocks_direct_and_market_links():
    ids = (
        "bp-8dbc88c61473a21a",
        "bp-2970ebacb54711eb",
        "bp-f66297b7077d7dc3",
        "bp-f06cc703900ba298",
        "bp-3df20fd7ff691da9",
        "bp-c07001b67e6f2758",
    )
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -1} for key in ids))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"] for issue in blocked} == set(ids)
    assert {issue.details["disposition"] for issue in blocked} == {"reject"}
    assert all("additional 240 mg per kg to surface water" in issue.message for issue in blocked)


def test_controlled_wood_cogeneration_selects_allocated_plant_gate_heat():
    rows = [rule(key) for key in ("bp-2ec37c8c43061630", "bp-4ec308ff3576966c")]
    original = foreground(*({**row["source"], "type": "technosphere", "amount": i + 2} for i, row in enumerate(rows)))
    before = deepcopy(original.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    both = converted["exchanges"][1:]
    assert {exc["name"] for exc in both} == {
        "xx Heat, at cogen ORC 1400kWth, wood, emission control, allocation exergy"
    }
    assert [(exc["unit"], exc["amount"]) for exc in both] == [("megajoule", 2), ("megajoule", 3)]
    assert original.data == before


def test_controlled_wood_cogeneration_does_not_infer_voltage_or_larger_plant_heat():
    ids = ("bp-b00463aef12202fd", "bp-e0c011935cb7eed3")
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in ids))
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    blocked = {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert blocked == dict.fromkeys(ids, "reject")


def test_reviewed_wood_heat_preserves_useful_megajoules():
    ids = (
        "bp-e9cc3bec0a9f1f11",
        "bp-3e7f6bd0e201427c",
        "bp-186003a975e10735",
        "bp-21733edb08042137",
        "bp-6bb625db6a780230",
    )
    rows = [rule(key) for key in ids]
    document = foreground(
        *({**row["source"], "type": "technosphere", "amount": i + 0.25} for i, row in enumerate(rows))
    )
    before = deepcopy(document.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    (dataset,) = result.value.data
    for i, (exc, row) in enumerate(zip(dataset["exchanges"][1:], rows, strict=True)):
        assert exc["name"] == row["target"]["name"]
        assert (exc["unit"], exc["amount"]) == ("megajoule", i + 0.25)
    assert document.data == before


def test_boiler_without_precipitator_cannot_replace_controlled_wood_heat():
    ids = (
        "bp-ddd772cec00486f0",
        "bp-15701822947ae8a9",
        "bp-0c6b770928deef0e",
        "bp-acbcdeb2d9b7e570",
        "bp-a0745763f26787b5",
        "bp-677bba4c15b7d6ed",
        "bp-4a4c63830d499a8f",
        "bp-0ce551b12fdaee6e",
        "bp-5655544f47302dbb",
        "bp-db7e8f031567804c",
        "bp-717ed5987ce94599",
        "bp-c4cb292166fed02d",
    )
    document = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in ids))
    before = deepcopy(document.data)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded
    assert result.value is document and not result.report.changes and document.data == before
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert len(blocked) == len(ids)
    assert {issue.details["disposition"] for issue in blocked} == {"reject"}
    assert all("electrostatic precipitator" in issue.message for issue in blocked)


def test_reviewed_isover_and_akd_matches_preserve_mass_and_distinguish_binders():
    ids = ("bp-14b925da6faf6c2d", "bp-7cdd220dd3d38ee8", "bp-8233aa611a97d849")
    rows = [rule(key) for key in ids]
    doc = foreground(
        *({**row["source"], "type": "technosphere", "amount": index + 0.25} for index, row in enumerate(rows))
    )
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    (dataset,) = result.value.data
    supplied = dataset["exchanges"][1:]
    assert [exc["amount"] for exc in supplied] == [0.25, 1.25, 2.25]
    assert [exc["name"] for exc in supplied] == [
        "Glass wool mat, phenolic binder ISOVER, at plant",
        "Glass wool mat, bio-based binder ISOVER, at plant",
        "AKD sizer, in paper production, at plant",
    ]
    assert {exc["unit"] for exc in supplied} == {"kilogram"}


def test_reviewed_board_and_paper_additive_proxies_preserve_mass_and_grade():
    board_ids = (
        "bp-08043008a05a79c7",
        "bp-858345f412d2dd73",
        "bp-d9a707bf6ede3339",
        "bp-b7ae8f277ffd17e2",
        "bp-5beeefadae0e52a7",
        "bp-c2c1839f6202c0db",
        "bp-fb4b72487aeb4aeb",
    )
    rows = [rule(key) for key in (*board_ids, "bp-aaa359a9c88eb15b")]
    exchanges = [{**row["source"], "type": "technosphere", "amount": index + 0.5} for index, row in enumerate(rows)]
    document = foreground(*exchanges)
    before = deepcopy(document.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    (converted,) = result.value.data
    fields = ("name", "reference product", "location", "unit")
    for source, row, target in zip(exchanges, rows, converted["exchanges"][1:], strict=True):
        assert all(target[field] == row["target"][field] for field in fields)
        assert target["unit"] == "kilogram" and target["amount"] == source["amount"]
        if row["id"] in board_ids:
            assert ("Pb free" in source["name"]) == ("Pb free" in target["name"])
            assert ("Pb containing" in source["name"]) == ("Pb containing" in target["name"])
    assert document.data == before


@pytest.mark.parametrize("location", ["CA-QC", "RoW"])
def test_sawmill_matches_keep_product_moisture_and_quantity(location):
    exchanges = []
    expected = []
    for shape, wood in product(("beam", "board", "lath"), ("hardwood", "softwood")):
        variants = [
            (
                f"{shape}, {wood}, raw, {mode} drying to u={moisture}%",
                f"sawnwood, {shape}, {wood}, raw, dried (u={moisture}%)",
                f"Sawnwood, {shape}, {wood}, raw, {mode} dried (u={moisture}%), at sawmill",
                "cubic meter",
            )
            for mode, moisture in (("air", 20), ("kiln", 10), ("kiln", 20))
        ]
        for moisture in (10, 20):
            activity = f"planing, {shape}, {wood}, u={moisture}%"
            variants.extend(
                [
                    (
                        activity,
                        f"sawnwood, {shape}, {wood}, dried (u={moisture}%), planed",
                        f"Sawnwood, {shape}, {wood}, dried (u={moisture}%), planed, at sawmill",
                        "cubic meter",
                    ),
                    (
                        activity,
                        f"shavings, {wood}, dry, loose, measured as dry mass",
                        f"Shavings, loose, {wood}, from planing, {shape}, u={moisture}%, "
                        "measured as dry mass, at planing machine",
                        "kilogram",
                    ),
                ]
            )
        for activity, reference, name, unit in variants:
            exchanges.append(
                {
                    "name": activity,
                    "reference product": reference,
                    "unit": unit,
                    "location": location,
                    "type": "technosphere",
                    "amount": 2,
                }
            )
            expected.append((name, name, "CH", unit, 2))

    document = foreground(*exchanges)
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues[1:]]
    (dataset,) = result.value.data
    keys = ("name", "reference product", "location", "unit", "amount")
    assert [tuple(exchange[key] for key in keys) for exchange in dataset["exchanges"][1:]] == expected
    approvals = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_approved"]
    assert len(approvals) == len(expected) == 42
    assert {issue.details["confidence"] for issue in approvals} == {"medium"}


def test_packaged_quality_review_covers_the_source_catalog():
    audit = audit_quality()
    catalog_size = audit["source_catalog_identities"]
    assert len(audit["records"]) == catalog_size == sum(audit["after"].values())
    assert sum(audit["before"].values()) == catalog_size
    assert audit["pending_by_review_status"]["awaiting_review"] == 0
    assert audit["after"].get("stale", 0) == 0
    unresolved = audit["unresolved_by_candidate_status"]
    assert sum(unresolved.values()) == audit["after"].get("unresolved", 0)
    assert unresolved["reference_flow_unresolved"] == sum(
        row["after"] == "unresolved" and row["rule_id"] is not None for row in audit["records"]
    )
    fibre_ids = {"bp-84f973799887d640", "bp-fec3588e767a07ac"}
    fibre = {row["rule_id"]: row for row in audit["records"] if row["rule_id"] in fibre_ids}
    assert fibre.keys() == fibre_ids
    for row in fibre.values():
        assert row["after"] == "direct"
        assert row["mass_basis"]["source_mass_fraction"] == 0.979
        assert row["mass_basis"]["target_mass_fraction"] == 1
    (lng,) = (row for row in audit["records"] if row["rule_id"] == "bp-bd6915c9bdfd9628")
    assert lng["after"] == "direct"
    assert lng["net_energy_basis"] == {"source_mj_per_cubic_meter": 36, "target_mj_per_cubic_meter": 37.2}


@pytest.mark.parametrize(
    "candidates, kind",
    [
        ([], "unresolved"),
        ([("delete", {}), ("replace", {"target": {}})], "unresolved"),
        ([("replace", {"reference_flow_sign_review": {"status": "unresolved"}})], "unresolved"),
        ([("replace", {"target": {}})], "direct"),
        ([("replace", {"target": {"recipe_ref": "recipe"}})], "helper"),
        ([("delete", {})], "omission"),
        ([("disaggregate", {})], "disaggregation"),
    ],
)
def test_crosswalk_baseline_classifies_candidates_without_approving_them(candidates, kind):
    assert candidate_kind(candidates) == kind


def test_row_inert_waste_market_cannot_use_gate_only_sanitary_landfill():
    key = "bp-a526637dbb91dc55"
    original = foreground({**rule(key)["source"], "type": "technosphere", "amount": -2})
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and original.data == before and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == "reject"
    assert finding.details["rule_id"] == key
    assert "incoming collection" in finding.message


@pytest.mark.parametrize("consumer_id", [3971, 4406])
def test_row_inert_waste_clic_intent_finding_remains_bound_to_the_archived_exchange(consumer_id):
    key = "bp-a526637dbb91dc55"
    fields = ("name", "reference product", "location", "unit")
    source = rule(key)["source"]
    proof = json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes())
    ((review, link),) = [
        (review, link)
        for review in proof["open_supplier_intent_reviews"]
        for link in review["links"]
        if link["consumer_id"] == consumer_id and review["archived_identity"] == [source[f] for f in fields]
    ]
    owner = link["runtime_owner"]
    coords = dict(zip(fields, owner["identity"], strict=True))
    exchange = {
        **source,
        "database": link["archived_database"],
        "type": "technosphere",
        "amount": review["archived_amount"],
    }
    original = foreground().replace(
        data=[{**coords, "code": owner["code"], "exchanges": [{**coords, "type": "production", "amount": 1}, exchange]}],
        context=InventoryContext(
            FormatProfile("brightway_excel"),
            replace(SOURCE, technosphere=replace(SOURCE.technosphere, version=owner["source_version"])),
        ),
    )
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is original and original.data == before and not result.report.changes
    (finding,) = [i for i in result.report.issues if i.code == "migration.clic_supplier_intent_unresolved"]
    assert finding.details["consumer_publication"] == link["consumer_publication"]


@pytest.mark.parametrize(
    "rule_id, color",
    [("bp-a87f911ed63daab5", "brown"), ("bp-da0c10e0ea5e5261", "green"), ("bp-cc68a73b8c92f512", "white")],
)
def test_european_colored_packaging_glass_uses_the_native_factory(rule_id, color):
    exchange = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.75}
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    provider = PackageCatalogProvider()
    original = foreground(exchange)
    result = execute_background_migration(original, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (activity,) = result.value.data
    target = activity["exchanges"][1]
    assert (target["name"], target["location"], target["unit"], target["amount"]) == (
        f"xx Packaging glass, {color}, at plant",
        "RER",
        "kilogram",
        2.75,
    )
    swiss = foreground({**exchange, "location": "CH"})
    swiss_result = execute_background_migration(swiss, TARGET, provider, policy)
    assert swiss_result.succeeded, swiss_result.report.to_json()
    (swiss_activity,) = swiss_result.value.data
    swiss_target = swiss_activity["exchanges"][1]
    assert (swiss_target["name"], swiss_target["location"], swiss_target["unit"], swiss_target["amount"]) == (
        f"xx Packaging glass, {color}, at plant",
        "CH",
        "kilogram",
        2.75,
    )

    unrelated = foreground({**exchange, "location": "RoW"})
    blocked = execute_background_migration(unrelated, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is unrelated and not blocked.report.changes
    (finding,) = [issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == "reject"
    assert "non-European electricity" in finding.message


def test_packaged_quality_witnesses_are_complete_and_consistent():
    review = uvek_quality.load_uvek_quality_review()
    witnesses, count = _collect_witnesses(review)
    assert set(witnesses) == {"source", "target"}
    assert count >= len(review["decisions"])


@pytest.mark.parametrize("rule_id", ["bp-8c2627408e6921e1", "bp-49c7a052957b9b07", "bp-0c5054d0212f9eaa"])
def test_strawberry_seedlings_with_incompatible_peat_supply_are_rejected(rule_id):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 3})
    blocked = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is original and not blocked.report.changes
    (finding,) = [issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert "cubic-metre purchase" in finding.message and "coefficient in kilograms" in finding.message


@pytest.mark.parametrize(
    "rule_id",
    [
        "bp-1f9004d93e5dbf28",
        "bp-47561834c1fd075f",
        "bp-fec0a2562680d754",
        "bp-4a2951eb5533e0d1",
        "bp-5666991300182c9c",
        "bp-35c85209e47c711c",
        "bp-fa5a877ee317e33f",
        "bp-fcd0fb477b9da335",
    ],
)
def test_aircraft_class_label_does_not_approve_the_legacy_manufacturing_model(rule_id):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 1})
    blocked = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is original and not blocked.report.changes
    (finding,) = [issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert "fleet-weighted" in finding.message and "aircraft-testing fuel" in finding.message


@pytest.mark.parametrize("rule_id", ["bp-11d3d074fc339bd5", "bp-32a6b8320dbc70de"])
def test_jakobsberg_engine_heat_uses_the_native_exergy_reference(rule_id):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 3.75})
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (activity,) = result.value.data
    exchange = activity["exchanges"][1]
    assert (exchange["name"], exchange["unit"], exchange["location"], exchange["amount"]) == (
        "Heat, at cogen 160kWe Jakobsberg, allocation exergy",
        "megajoule",
        "CH",
        3.75,
    )


@pytest.mark.parametrize(
    "rule_id, level",
    [
        ("bp-1d6319716f2827b3", "module"),
        ("bp-a98fd1152315571f", "module"),
        ("bp-8789c93bfe9dbbae", "module"),
        ("bp-b35af24ba59c0b3c", "system"),
        ("bp-d009454f6f744ff2", "system"),
        ("bp-43a3980a3d6b795b", "system"),
        ("bp-6ff3f7b424b20c3d", "system"),
    ],
)
def test_jakobsberg_combined_heat_keeps_its_own_boundary(rule_id, level):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 3.75})
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    (activity,) = result.value.data
    exchange = activity["exchanges"][1]
    assert (exchange["name"], exchange["unit"], exchange["location"], exchange["amount"]) == (
        f"Heat, at {level} cogen 160kWe Jakobsberg, allocation exergy",
        "megajoule",
        "CH",
        3.75,
    )


@pytest.mark.parametrize("rule_id", ["bp-3bd1459b34d5793d", "bp-835b1fe882c4f354"])
@pytest.mark.parametrize("amount", [-2.5, 2.5])
def test_secondary_anode_slime_market_links_directly_to_the_refinery(rule_id, amount):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": amount})
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    (activity,) = result.value.data
    exchange = activity["exchanges"][1]
    target = "Precious metals from electric waste, in anode slime, at refinery"
    assert (exchange["name"], exchange["reference product"], exchange["location"], exchange["unit"]) == (
        target,
        target,
        "SE",
        "kilogram",
    )
    assert exchange["amount"] == amount == original.data[0]["exchanges"][1]["amount"]


def test_legacy_solar_heat_preserves_collector_building_and_service():
    groups = {
        "flat plate collector, one-family house, for hot water": (
            "bp-16eabd63bc51db2b",
            "bp-4c848861f0f4bee9",
        ),
        "flat plate collector, one-family house, for combined system": (
            "bp-ab983eea6a10443e",
            "bp-99d8feb07aebb331",
        ),
        "flat plate collector, multiple dwelling, for hot water": (
            "bp-415c6aa421ae4d48",
            "bp-d7b06e834bc89f45",
        ),
        "tube collector, one-family house, for combined system": (
            "bp-3a4573ac94753f50",
            "bp-6feb390ccb6778ab",
            "bp-ee7569541c837dc9",
        ),
    }
    expected = [(key, f"xxx Heat, at {group}") for group, keys in groups.items() for key in keys]
    inputs = [
        {**rule(key)["source"], "type": "technosphere", "amount": number + 1.5}
        for number, (key, _) in enumerate(expected)
    ]
    document = foreground(*inputs)
    before = deepcopy(document.data)
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(e["name"], e["reference product"], e["location"], e["unit"]) for e in converted["exchanges"][1:]] == [
        (target, target, "CH", "megajoule") for _, target in expected
    ]
    assert [e["amount"] for e in converted["exchanges"][1:]] == [e["amount"] for e in inputs]
    assert document.data == before


def test_mineral_packing_services_are_not_finished_products():
    grouped = {
        "Packing, clay products": ("bp-7165089ef9ba6fbd", "bp-896c7e4f5d8e06db"),
        "Packing, fibre cement products": ("bp-722a16cb102b8410", "bp-8d1374d001adf6da"),
        "Packing, lime products": ("bp-b909dc22597a3d18", "bp-9213d2db32a17eb6"),
    }
    expected = [(key, target) for target, keys in grouped.items() for key in keys]
    inputs = [
        {**rule(key)["source"], "type": "technosphere", "amount": number + 1.5}
        for number, (key, _) in enumerate(expected)
    ]
    document = foreground(*inputs)
    before = deepcopy(document.data)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [
        (e["name"], e["reference product"], e["location"], e["unit"], e["amount"])
        for e in converted["exchanges"][1:]
    ] == [
        (target, target, "CH", "kilogram", exchange["amount"])
        for (_, target), exchange in zip(expected, inputs, strict=True)
    ]
    assert document.data == before


def test_lng_import_keeps_shipping_and_storage_on_the_source_energy_basis():
    reviewed = {"bp-1b083d3dacc5f6c4": "US", "bp-22b67cc32016b3c1": "TT", "bp-61ed77f63bf98b6e": "NG"}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    inputs = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount}
        for key, amount in zip(reviewed, (2, 3.5, 1), strict=True)
    ]
    doc = foreground(*inputs)
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == [
        (f"Natural gas, production {origin}, at long-distance pipeline", "RoE", "megajoule", exchange["amount"] * 36)
        for origin, exchange in zip(reviewed.values(), inputs, strict=True)
    ]
    assert doc.data == before


@pytest.mark.parametrize(
    "policy",
    [MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN), MigrationPolicy.permissive()],
    ids=("strict-information-loss", "permissive"),
)
def test_swiss_feed_helpers_add_only_delivery_after_the_mill(policy):
    cases = (
        ("bp-334fb58af21610e5", "wheat", "Wheat IP, at feed mill", -2),
        ("bp-71b4c2284642b508", "maize", "Grain maize IP, at feed mill", 3),
    )
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": a} for key, _, _, a in cases))
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    converted, *helpers = result.value.data
    assert len(helpers) == len(cases)
    by_code = {helper["code"]: helper for helper in helpers}
    for (_, crop, mill, demand), exchange in zip(cases, converted["exchanges"][1:], strict=True):
        assert (exchange["amount"], exchange["unit"]) == (demand, "kilogram")
        helper = by_code[exchange["input"][1]]
        assert helper["brightpath_conversion"]["recipe_id"] == f"uvek-swiss-feed-delivery-{crop}"
        assert {
            (e["name"], e["location"], e["unit"], e["amount"])
            for e in helper["exchanges"]
            if e["type"] == "technosphere"
        } == {
            (mill, "CH", "kilogram", 1),
            ("Transport, freight, lorry, 16t-32t gross weight, fleet average", "CH", "ton kilometer", 0.07),
        }
        (product,) = [e for e in helper["exchanges"] if e["type"] == "production"]
        assert (product["amount"], product["unit"]) == (1, "kilogram")
        assert len(helper["exchanges"]) == 3
    assert doc.data == before


def test_lng_storage_helpers_keep_shipped_gas_and_add_only_native_storage():
    reviewed = {
        "bp-5f47a79a76605ea6": "AE",
        "bp-b9bedc5cff5bbe50": "AU",
        "bp-c90dbd96f5b1d205": "PE",
        "bp-edfc81b5c64ac6fe": "DZ",
    }
    inputs = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount}
        for key, amount in zip(reviewed, (1, 2, 3, -1), strict=True)
    ]
    doc = foreground(*inputs)
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    converted, *helpers = result.value.data
    by_code = {helper["code"]: helper for helper in helpers}
    assert len(by_code) == len(helpers) == len(reviewed)
    for origin, original, exchange in zip(reviewed.values(), inputs, converted["exchanges"][1:], strict=True):
        assert exchange["amount"] == original["amount"] and exchange["unit"] == "cubic meter"
        helper = by_code[exchange["input"][1]]
        assert helper["brightpath_conversion"]["recipe_id"] == f"uvek-lng-storage-{origin.lower()}-row"
        assert {
            (e["name"], e["location"], e["unit"], e["amount"]) for e in helper["exchanges"] if e["type"] == "technosphere"
        } == {
            (f"Natural gas, production {origin}, at evaporation plant", "RoW", "cubic meter", 0.027781 * 36),
            ("Natural gas, burned in gas turbine", origin, "megajoule", 0.00225 * 36),
        }
        (product,) = [e for e in helper["exchanges"] if e["type"] == "production"]
        assert (product["amount"], product["unit"]) == (1, "cubic meter")
        emissions = [e for e in helper["exchanges"] if e["type"] == "biosphere"]
        assert len(emissions) == 7 and all(e["uncertainty type"] == 2 for e in emissions)
        assert {e["name"] for e in emissions} == {
            "Butane",
            "Carbon dioxide, fossil",
            "Ethane",
            "Mercury II",
            "Methane, fossil",
            "NMVOC, non-methane volatile organic compounds",
            "Propane",
        }
    assert doc.data == before


def test_alpine_reservoir_proxy_does_not_erase_distinct_regional_land_or_water():
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    approved = "bp-3249a1b794956e5d"
    rejected = {
        key
        for key, decision in uvek_quality.load_uvek_quality_review()["decisions"].items()
        if decision.get("family") == "Alpine reservoir candidate loses regional land or water inputs"
    }
    assert len(rejected) == 22
    assert {"bp-06d33840e71d00fb", "bp-a27be6d81817f030", "bp-af7ae232d4abe71e", "bp-0ae741600d110e5f"} <= rejected

    doc = foreground({**rule(approved)["source"], "type": "technosphere", "amount": 2.1})
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    exchange = converted["exchanges"][1]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        "Electricity, hydropower, at reservoir power plant, alpine region",
        "RER",
        "kilowatt hour",
        2.1,
    )
    assert doc.data[0]["exchanges"][1]["amount"] == 2.1

    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in sorted(rejected)))
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert {
        i.details["rule_id"]: i.details["disposition"]
        for i in result.report.issues
        if i.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


@pytest.mark.parametrize(
    "variant,code,sensitiser,sensitiser_amount,target_sensitiser",
    [
        (
            "sulfur hexafluoride",
            "06e16dbc5ddb556bb68c9315abde2e54",
            "bp-31d7335a1d0c9bda",
            0.004733960000000001,
            "Sulphur hexafluoride, liquid, at plant",
        ),
        (
            "ethylene",
            "2cf51e9443ea515f8758cde281dd3e73",
            "bp-31bcb1899faae883",
            0.02479362,
            "Ethylene, average, at plant",
        ),
    ],
)
def test_nanoparticle_gases_keep_mass_and_do_not_apply_to_unreviewed_foregrounds(
    variant, code, sensitiser, sensitiser_amount, target_sensitiser
):
    gases = [("bp-6850bc6a799c3090", 0.311261561914251), (sensitiser, sensitiser_amount)]
    gases.append(("bp-33cdedc674c8f78b", 0.00175218))
    identity = {
        "name": f"silicon nanoparticle production, {variant} photosensitiser",
        "reference product": "silicon nanoparticle",
        "location": "GLO",
        "unit": "kilogram",
    }
    exchanges = [
        {**rule(rule_id)["source"], "type": "technosphere", "amount": amount, "formula": "dose"}
        for rule_id, amount in gases
    ]
    data = [{**identity, "code": code, "exchanges": [{**identity, "type": "production", "amount": 1}, *exchanges]}]
    document = InventoryDocument(data=data, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    result = execute_background_migration(document, TARGET, provider, MigrationPolicy.permissive())
    assert result.succeeded and document.data == data
    mapped = result.value.data[0]["exchanges"][1:]
    assert [e["name"] for e in mapped] == [
        "Hydrogen production, steam methane reforming of natural gas, 25 bar",
        target_sensitiser,
        "Helium, at plant",
    ]
    assert [e["amount"] for e in mapped] == [amount for _, amount in gases]
    assert all(e["unit"] == "kilogram" and e["formula"] == "dose" for e in mapped)
    unrelated = document.replace(data=[{**data[0], "code": "not-reviewed"}])
    refused = execute_background_migration(unrelated, TARGET, provider, MigrationPolicy.permissive())
    assert not refused.succeeded and refused.value is unrelated and not refused.report.changes


def test_organometallic_pvdf_uses_reviewed_reagents_without_changing_the_recipe():
    identity = {
        "name": "polyvinylidene fluoride production, organometallic polymerisation",
        "reference product": "polyvinylidene fluoride",
        "location": "Europe without Switzerland",
        "unit": "kilogram",
    }
    reagents = (
        ("bp-d3f9737d70620971", 2.17, "Trichloroethylene, at plant"),
        ("bp-6266394c5017e628", 1.085, "Hydrogen fluoride, at plant"),
        ("bp-6850bc6a799c3090", 0.13, "Hydrogen production, steam methane reforming of natural gas, 25 bar"),
        ("bp-12a50a02dac97d63", 0.1, "Sodium tetrahydroborate, at plant"),
    )
    inputs = [
        {**rule(rid)["source"], "type": "technosphere", "amount": amount, "formula": "as published"}
        for rid, amount, _ in reagents
    ]
    data = [
        {
            **identity,
            "code": "c074980cd8bb5916835fe2df8a532cb2",
            "exchanges": [{**identity, "type": "production", "amount": 1}, *inputs],
        }
    ]
    document = InventoryDocument(data=data, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    permissive = MigrationPolicy.permissive()
    result = execute_background_migration(document, TARGET, provider, permissive)
    assert result.succeeded and document.data == data
    assert len(result.value.data) == 1
    converted = result.value.data[0]["exchanges"][1:]
    assert [(x["name"], x["amount"]) for x in converted] == [(name, amount) for _, amount, name in reagents]
    assert all(x["unit"] == "kilogram" and x["formula"] == "as published" for x in converted)
    other = document.replace(data=[{**data[0], "code": "unreviewed-pvdf"}])
    rejected = execute_background_migration(other, TARGET, provider, permissive)
    assert not rejected.succeeded and rejected.value is other and not rejected.report.changes


def test_gas_phase_pvdf_restores_copper_and_reuses_only_the_reviewed_carbon_grade():
    identity = {
        "name": "polyvinylidene fluoride production, gas-phase polymerisation",
        "reference product": "polyvinylidene fluoride",
        "location": "Europe without Switzerland",
        "unit": "kilogram",
    }
    materials = (
        ("bp-dd3e07b2dd28af80", 0.1065),
        ("bp-7c0adef31558ba8f", 0.0107),
        ("bp-f23821c38567da88", 0.0017),
    )
    data = [
        {
            **identity,
            "code": "ae76be8e81a05d15882c743338194025",
            "exchanges": [
                {**identity, "type": "production", "amount": 1},
                *(
                    {
                        **rule(rule_id)["source"],
                        "type": "technosphere",
                        "database": "ecoinvent-3.12-cutoff",
                        "amount": amount,
                        "formula": "dose",
                    }
                    for rule_id, amount in materials
                ),
            ],
        }
    ]
    document = InventoryDocument(data=data, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded and document.data == data
    foreground_data, helper = result.value.data
    carbon, copper, wax = foreground_data["exchanges"][1:]
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-virgin-granular-hard-coal-activated-carbon"
    assert carbon["input"][1] == helper["code"]
    assert copper["name"] == "Copper, at regional storage"
    assert wax["name"] == "Paraffin, at plant"
    assert [x["amount"] for x in (carbon, copper, wax)] == [amount for _, amount in materials]
    assert all(x["unit"] == "kilogram" and x["formula"] == "dose" for x in (carbon, copper, wax))
    other = document.replace(data=[{**data[0], "code": "unreviewed-pvdf"}])
    rejected = execute_background_migration(other, TARGET, provider, policy)
    assert not rejected.succeeded and rejected.value is other and not rejected.report.changes


@pytest.mark.parametrize("blocker", ["other_solvent", "duplicate", "missing_comment", "changed_amount"])
def test_clic_dimethyl_carbonate_approval_does_not_cover_identical_looking_purchases(blocker):
    rule_id = "bp-30a490e8e65d619a"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    registration = decision["recipe_alternative"][0]
    (owner,) = registration["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    reviewed = {**rule(rule_id)["source"], **registration["exchange_match"], "type": "technosphere"}
    if blocker == "other_solvent":
        demand = {**reviewed, "comment": "Proxy for ethyl methyl carbonate"}
    elif blocker == "duplicate":
        demand = {**reviewed}
    elif blocker == "missing_comment":
        demand = {key: value for key, value in reviewed.items() if key != "comment"}
    else:
        demand = {**reviewed, "amount": 0.40}
    production = {**identity, "type": "production", "amount": 1}

    def electrolyte(*inputs):
        return InventoryDocument(
            data=[{**identity, "code": owner["code"], "exchanges": [production, *inputs]}],
            context=InventoryContext(FormatProfile("brightway_excel"), SOURCE),
        )

    provider, policy = PackageCatalogProvider(), MigrationPolicy.permissive()
    original = electrolyte(reviewed)
    approved = execute_background_migration(original, TARGET, provider, policy)
    assert approved.succeeded
    to_solvent = approved.value.data[0]["exchanges"][1]
    helper = approved.value.data[1]
    assert to_solvent["amount"] == reviewed["amount"] == 0.375
    assert to_solvent["input"][1] == helper["code"]
    assert helper["brightpath_conversion"]["recipe_id"] == registration["recipe_id"]
    unresolved = electrolyte(reviewed, demand)
    refused = execute_background_migration(unresolved, TARGET, provider, policy)
    assert not refused.succeeded and refused.value is unresolved and not refused.report.changes
    assert any(
        issue.details.get("disposition") == "outside_foreground_scope"
        for issue in refused.report.issues
    )


def test_clic_copper_refining_reuses_separate_lime_and_ferrous_sulfate_suppliers():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    lime_scope = decisions["bp-bf11d565cb47b1ca"]["foregrounds"]
    iron_scope = decisions["bp-c72d44ff0bcd02b4"]["native_alternative"]["foregrounds"]
    (owner,) = [item for item in lime_scope if item["code"] == "rawclic-reviewed-0188"]
    assert owner in iron_scope and len(iron_scope) == 6
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    lime = {
        "name": "market for lime, hydrated, loose weight",
        "reference product": "lime, hydrated, loose weight",
        "location": "RoW",
        "unit": "kilogram",
        "type": "technosphere",
        "amount": 0.01259679917398038,
    }
    ferrous = {**rule("bp-c72d44ff0bcd02b4")["source"], "type": "technosphere", "amount": 0.004574083634486319}
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    data = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, lime, ferrous],
    }
    inventory = InventoryDocument(data=[data], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()

    converted = execute_background_migration(inventory, TARGET, provider, policy)

    assert converted.succeeded and len(converted.value.data) == 1
    assert [(e["name"], e["amount"]) for e in converted.value.data[0]["exchanges"][1:]] == [
        ("Lime, hydrated, loose, at plant", lime["amount"]),
        ("Iron sulphate, at plant", ferrous["amount"]),
    ]
    other = inventory.replace(data=[{**data, "code": "unreviewed-copper-producer"}])
    refused = execute_background_migration(other, TARGET, provider, policy)
    assert not refused.succeeded and refused.value is other and not refused.report.changes


def test_clic_cyanex_reuses_the_two_named_precursors_and_leaves_butane_blocked():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    alcohol, phosphorus, butane = "bp-5ae1c7528389a5e1", "bp-548c151eafe8725b", "bp-82568298dcb8c4d3"
    (owner,) = decisions[alcohol]["foregrounds"]
    assert owner in decisions[phosphorus]["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    approved = ((alcohol, 0.595133), (phosphorus, 0.149674))
    inputs = [{**rule(rule_id)["source"], "type": "technosphere", "amount": mass} for rule_id, mass in approved]

    def probe(*exchanges, code=owner["code"]):
        data = {**identity, "code": code, "exchanges": [{**identity, "type": "production", "amount": 1}, *exchanges]}
        return InventoryDocument(data=[data], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))

    provider, policy = PackageCatalogProvider(), MigrationPolicy.permissive()
    result = execute_background_migration(probe(*inputs), TARGET, provider, policy)
    assert result.succeeded and len(result.value.data) == 1
    assert [(e["name"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        ("Isobutanol, at plant", 0.595133),
        ("Phosphorus, white, liquid, at plant", 0.149674),
    ]
    demand = {**rule(butane)["source"], "type": "technosphere", "amount": 0.46665}
    for inventory, rule_id in [(probe(*inputs, demand), butane), (probe(*inputs, code="unreviewed-cyanex"), alcohol)]:
        refused = execute_background_migration(inventory, TARGET, provider, policy)
        assert not refused.succeeded and refused.value is inventory and not refused.report.changes
        assert any(i.details.get("rule_id") == rule_id and i.severity.value == "error" for i in refused.report.issues)


def test_provisional_wastewater_approval_warns_and_cannot_leak_to_other_owners(monkeypatch):
    rule_id = "bp-abc1d07ff55a5bbe"
    source_exchange = {**rule(rule_id)["source"], "type": "technosphere", "amount": -1}
    owner = foreground(source_exchange).data[0]
    owner["code"] = "provisional-test-owner"
    identity = [owner[key] for key in ("name", "reference product", "location", "unit")]
    data = [owner, {**owner, "code": "unreviewed-test-owner"}]
    resource = load_uvek_technosphere_resource()
    published = uvek_quality.load_uvek_quality_review()
    original, _, _ = uvek_quality.audit_uvek_supplier_quality(
        data, resource, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET, ()
    )
    assert original.has_errors
    assert {issue.details["disposition"] for issue in original.issues} == {"outside_foreground_scope"}

    decisions = dict(published["decisions"])
    decisions[rule_id] = {
        **decisions[rule_id],
        "provisional_foregrounds": [{"code": owner["code"], "identity": identity}],
        "provisional_reason": "Use the modelled generic treatment for this experiment.",
    }
    monkeypatch.setattr(
        uvek_quality, "load_uvek_quality_review", lambda: {"experimental": True, "decisions": decisions}
    )
    report, _, recipes = uvek_quality.audit_uvek_supplier_quality(
        data, resource, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET, ()
    )
    assert recipes == {}
    by_code = {issue.code: issue for issue in report.issues}
    provisional = by_code["migration.uvek_supplier_quality_provisional"]
    blocked = by_code["migration.uvek_supplier_quality_blocked"]
    assert provisional.severity.value == "warning"
    assert provisional.details["confidence"] == "low"
    assert tuple(provisional.details["matching_paths"]) == ("datasets[0].exchanges[1]",)
    assert blocked.details["disposition"] == "outside_foreground_scope"


def test_provisional_foil_recipe_is_bound_to_the_exact_recipe_and_owner(monkeypatch):
    from scripts.clic_38_provisional import fallbacks

    rule_id = "bp-6e3f61d03dd09ea6"
    scopes, fallback = fallbacks()[rule_id]
    code, identity, _ = scopes[0]
    # The real owner now has an evidence-backed approval. Exercise the
    # experimental fallback on a synthetic owner outside all real scopes.
    code = f"provisional-test-{code}"
    supplier = {**rule(rule_id)["source"], "type": "technosphere", "amount": -1}
    owner = dict(zip(("name", "reference product", "location", "unit"), identity, strict=True))
    owner.update(code=code, exchanges=[supplier])
    resource = load_uvek_technosphere_resource()
    recipe_id = fallback["target"]["recipe_ref"]
    resource = {**resource, "recipes": {**resource["recipes"], recipe_id: fallback["recipe"]}}
    (candidate,) = uvek_quality.reviewed_candidates(resource, UVEK_IMPORT_SOURCE)[uvek_quality._identity(supplier)]
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    foregrounds = [{"code": code, "identity": list(identity)}]
    decisions = {
        rule_id: {
            **decision,
            "provisional_foregrounds": foregrounds,
            "provisional_reason": fallback["reason"],
            "provisional_recipe": {
                "recipe_id": recipe_id,
                "foregrounds": foregrounds,
                "reason": fallback["reason"],
                "evidence": fallback["evidence"],
                "fingerprint": compatibility_rule_fingerprint(
                    resource,
                    "replace",
                    {**candidate[1], "target": fallback["target"]},
                    UVEK_IMPORT_SOURCE,
                    UVEK_IMPORT_TARGET,
                ),
            },
        }
    }
    monkeypatch.setattr(
        uvek_quality, "load_uvek_quality_review", lambda: {"experimental": True, "decisions": decisions}
    )
    report, _, recipes = uvek_quality.audit_uvek_supplier_quality(
        [owner], resource, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET, ()
    )
    assert not report.has_errors
    assert report.issues[0].details["confidence"] == "low"
    assert recipes[0, 0][0]["target"] == fallback["target"]
    resource["recipes"][recipe_id] = {**fallback["recipe"], "name": "Changed recipe"}
    report, _, recipes = uvek_quality.audit_uvek_supplier_quality(
        [owner], resource, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET, ()
    )
    assert report.has_errors
    assert report.issues[0].details["disposition"] == "stale"
    assert not recipes


def test_vanadium_freight_uses_the_scoped_native_supplier():
    rule_id, amount, supplier = "bp-17557527b93c3bc6", 3, "Transport, freight, lorry, fleet average"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    alternative = next(
        alternative
        for alternative in uvek_quality.reviewed_native_alternatives(decision)
        if alternative["target_witness"]["identity"][0] == supplier
    )
    owner = alternative["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": amount},
        ],
    }
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    policy = replace(MigrationPolicy.strict(), on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded
    assert len(result.value.data) == 1
    assert result.value.data[0]["exchanges"][1]["name"] == supplier
    assert result.value.data[0]["exchanges"][1]["amount"] == abs(amount)
    assert not any(loss.code == "migration.technosphere_information_loss" for loss in result.report.losses)


@pytest.mark.parametrize(
    "rule_id, name, product, code, amount",
    [
        (
            "bp-48a25254b225ab37",
            "vanadium pentoxide bearing cast iron, production",
            "vanadium pentoxide bearing cast iron",
            "7fbfb934cfe474030f109b470e2a7971",
            -0.007272727272727272,
        ),
        (
            "bp-c18ecb96190b0d92",
            "vanadium slag production",
            "vanadium slag",
            "7e96da2b80521f2dace4460c79f852ec",
            -0.07830342577487764,
        ),
    ],
    ids=["clic-1407", "clic-1417"],
)
def test_weber_furnace_dust_stays_rejected_in_formerly_approved_foregrounds(rule_id, name, product, code, amount):
    identity = {"name": name, "reference product": product, "location": "ZA", "unit": "kilogram"}
    technology = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BIOSPHERE)
    original = InventoryDocument(
        data=[
            {
                **identity,
                "code": code,
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {**rule(rule_id)["source"], "type": "technosphere", "amount": amount},
                ],
            }
        ],
        context=InventoryContext(FormatProfile("brightway_excel"), technology),
    )
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    assert any(
        issue.code == "migration.uvek_supplier_quality_blocked"
        and issue.details["rule_id"] == rule_id
        and issue.details["disposition"] == "reject"
        for issue in result.report.issues
    )


@pytest.mark.parametrize(
    "name,product,unit,disposition,rule_id",
    [
        (
            "cable production, unspecified",
            "cable, unspecified",
            "kilogram",
            "outside_foreground_scope",
            "bp-5cf391e403d6bc65",
        ),
        (
            "machine operation, diesel, >= 74.57 kW, high load factor",
            "machine operation, diesel, >= 74.57 kW, high load factor",
            "hour",
            "outside_foreground_scope",
            "bp-9e135fbcb0ded21f",
        ),
    ],
)
def test_cable_and_machine_inputs_stay_blocked_outside_reviewed_foregrounds(name, product, unit, disposition, rule_id):
    demand = {
        "type": "technosphere",
        "amount": 1,
        "name": name,
        "reference product": product,
        "location": "GLO",
        "unit": unit,
    }
    original = foreground(demand)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded
    assert result.value is original
    (issue,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert issue.details["disposition"] == disposition
    assert issue.details["rule_id"] == rule_id
    assert not any(key.startswith("cable-39-") for key in load_uvek_technosphere_resource()["recipes"])


def test_salt_pond_machine_uses_public_fuel_basis_with_native_supplier():
    rule_id = "bp-9e135fbcb0ded21f"
    mapping = rule(rule_id)
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["confidence"] == "medium"
    assert len(decision["foregrounds"]) == 6
    reviewed = decision["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), reviewed["identity"], strict=True))
    demand = {**mapping["source"], "type": "technosphere", "amount": 0.5}
    original = foreground(demand).replace(
        data=[
            {
                **identity,
                "code": reviewed["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
            }
        ]
    )
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    (exchange,) = [exchange for exchange in converted["exchanges"] if exchange["type"] == "technosphere"]
    assert exchange["name"] == "Diesel, burned in building machine, average"
    assert exchange["unit"] == "megajoule"
    assert exchange["amount"] == pytest.approx(898.8)
    assert original.data[0]["exchanges"][1] == demand


def test_shift_capacitor_preserves_material_masses_with_native_suppliers():
    titanium_row = "bp-c97e0ad679099caa"
    materials = {
        "Titanium dioxide, production mix, at plant": ("bp-011b0c14ef8a369d", titanium_row),
        "Flat glass, uncoated, at plant": ("bp-2be1399569d5de28", "bp-b913b38d48164faa"),
        "Barite, at plant": ("bp-bf25b1ee28b51441",),
        "Palladium, at regional storage": ("bp-e9cdd018f5d75d22",),
    }
    scopes = uvek_quality.load_uvek_quality_review()["decisions"][titanium_row]["foregrounds"]
    assert len(scopes) == 6
    owner = scopes[0]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    exchanges = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount}
        for keys in materials.values()
        for amount, key in enumerate(keys, start=1)
    ]
    original = foreground(*exchanges).replace(
        data=[
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, *exchanges],
            }
        ]
    )
    provider = PackageCatalogProvider()
    result = execute_background_migration(original, TARGET, provider, MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    inputs = [exchange for exchange in converted["exchanges"] if exchange["type"] == "technosphere"]
    assert len(inputs) == len(exchanges)
    for target, keys in materials.items():
        purchases = [exchange for exchange in inputs if exchange["name"] == target]
        assert len(purchases) == len(keys)
        assert all(exchange["unit"] == "kilogram" for exchange in purchases)
        assert sorted(exchange["amount"] for exchange in purchases) == list(range(1, 1 + len(keys)))
    unreviewed = foreground(*exchanges)
    blocked = execute_background_migration(unreviewed, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is unreviewed
    assert titanium_row in {
        issue.details.get("rule_id")
        for issue in blocked.report.issues
        if issue.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE
    }


def test_shift_tantalum_capacitor_uses_direct_pig_iron_and_grade_specific_powder():
    pig_iron = ("bp-3373d44a210b5187", "bp-6853e731d5c35586")
    tantalum = "bp-b71da2d46fa8d8de"
    retired = "trucks-312-delivered-3373d44a210b5187"
    resource = load_uvek_technosphere_resource()
    assert retired not in resource["recipes"]
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    tantalum_scopes = decisions[tantalum]["foregrounds"]
    scopes = [scope for scope in decisions[pig_iron[1]]["foregrounds"] if scope in tantalum_scopes]
    assert len(scopes) == 6
    assert all(scope in decisions[pig_iron[0]]["foregrounds"] for scope in scopes)
    owner = scopes[0]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    inputs = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount}
        for amount, key in enumerate((*pig_iron, tantalum), start=1)
    ]
    original = foreground(*inputs).replace(
        data=[
            {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, *inputs]}
        ]
    )
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    converted = execute_background_migration(original, TARGET, catalog, policy)
    assert converted.succeeded, converted.report.to_json()
    (dataset,) = converted.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in dataset["exchanges"][1:]] == [
        ("Pig iron, at plant", "GLO", "kilogram", 1),
        ("Pig iron, at plant", "GLO", "kilogram", 2),
        ("Tantalum, powder, capacitor-grade, at regional storage", "GLO", "kilogram", 3),
    ]
    unreviewed = foreground(*inputs)
    blocked = execute_background_migration(unreviewed, TARGET, catalog, policy)
    assert not blocked.succeeded and blocked.value is unreviewed
    assert {i.details.get("rule_id") for i in blocked.report.issues} >= {*pig_iron, tantalum}


@pytest.mark.parametrize(
    "rule_id, target_name, target_location, owner_names",
    [
        (
            "bp-0796f98112cdcbb6",
            "Boric acid, anhydrous, powder, at plant",
            "RER",
            {
                "electricity production, nuclear, small modular reactor (smr)",
                "farming and supply of eucalyptus",
                "nickel production, in gansu, china, through gfem",
            },
        ),
        (
            "bp-e318b0d0853d1965",
            "Wood pellet, measured as dry mass, at plant",
            "RER",
            {"nickel matte production, nickel-cobalt sulphide and nickel sub materials, supply sensitivity, low case"},
        ),
        ("bp-5326d41f1daeee1a", "Maize starch, at plant", "DE", {"printed matter supply"}),
        (
            "bp-a4b707b702f109b7",
            "xx Ethoxylated alcohols (AE11), palm oil, at plant",
            "RER",
            {"battery pack production, lithium-air, for regional aircraft"},
        ),
        (
            "bp-f3ccd2cad6ee607d",
            "Sodium silicate, furnace liquor, 37% in H2O, at plant",
            "RER",
            {"copper cathode production and refining, pyrometallurgical"},
        ),
        (
            "bp-8c6d4dad8974f59a",
            "Heat, hard coal, at cogen, allocation exergy",
            "US",
            {
                "nickel sulfate production, supply sensitivity, low case",
                "nickel ore beneficiation, supply sensitivity, low case",
            },
        ),
    ],
    ids=[
        "boric-acid",
        "wood-pellets",
        "maize-starch",
        "palm-ae11",
        "sodium-silicate",
        "nickel-coal-heat",
    ],
)
def test_existing_native_plant_stays_scoped_to_reviewed_clic_foreground(
    rule_id, target_name, target_location, owner_names
):
    approval = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    assert approval["confidence"] == "medium"
    assert {scope["identity"][0].casefold() for scope in approval["foregrounds"]} == owner_names
    exchange = {**rule(rule_id)["source"], "type": "technosphere", "amount": 0.0125}
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    for scope in approval["foregrounds"]:
        identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
        document = foreground(exchange).replace(
            data=[
                {
                    **identity,
                    "code": scope["code"],
                    "exchanges": [{**identity, "type": "production", "amount": 1}, deepcopy(exchange)],
                }
            ]
        )
        result = execute_background_migration(document, TARGET, catalog, policy)
        assert result.succeeded, result.report.to_json()
        (activity,) = result.value.data
        converted = activity["exchanges"][1]
        assert (converted["name"], converted["location"], converted["amount"]) == (target_name, target_location, 0.0125)
        assert document.data[0]["exchanges"][1] == exchange
    other = foreground(exchange)
    blocked = execute_background_migration(other, TARGET, catalog, policy)
    assert not blocked.succeeded and blocked.value is other
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


@pytest.mark.parametrize(
    "rule_id, owner_code, amount, supplier",
    [
        (
            "bp-12872d805d95ab97",
            "clic-6a54bee94c7d4dc0b648791ac2289efa",
            0.3951562044603966,
            "Manganese dioxide, acid disproportionation",
        ),
        (
            "bp-b16c64b2ed0f8102",
            "1193719fcc96518c9e6380f406665f1a",
            0.05301537500508606,
            "Aluminium oxide, at plant",
        ),
    ],
    ids=["lsm-manganese-dioxide", "soec-seal-alumina"],
)
def test_reviewed_ceramic_precursors_keep_the_published_kilograms(rule_id, owner_code, amount, supplier):
    review = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (owner,) = [scope for scope in review["foregrounds"] if scope["code"] == owner_code]
    source = replace(SOURCE, technosphere=replace(SOURCE.technosphere, version="3.9"))
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    purchase = {**rule(rule_id)["source"], "type": "technosphere", "amount": amount}
    dataset = {
        **identity,
        "code": owner_code,
        "exchanges": [{**identity, "type": "production", "amount": 1}, purchase],
    }
    doc = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    converted = execute_background_migration(
        doc, TARGET, provider, MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert converted.succeeded, [(issue.code, issue.message) for issue in converted.report.issues]
    (foreground_dataset,) = [entry for entry in converted.value.data if entry.get("code") == owner_code]
    exchange = foreground_dataset["exchanges"][1]
    assert (exchange["amount"], exchange["unit"]) == (amount, "kilogram")
    if recipe_id := rule(rule_id)["target"].get("recipe_ref"):
        (helper,) = [
            entry
            for entry in converted.value.data
            if entry.get("brightpath_conversion", {}).get("recipe_id") == recipe_id
        ]
        assert helper["name"].startswith(f"{supplier} [BrightPath UVEK conversion ")
        assert exchange["name"] == helper["name"]
    else:
        assert exchange["name"] == supplier
    assert doc.data == before
    outside = doc.replace(data=[{**dataset, "code": "unreviewed-ceramic"}])
    blocked = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outside
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_swiss_smr_final_repository_preserves_packaged_volume_and_scope():
    rule_id = "bp-6568dece736f15da"
    row = rule(rule_id)
    volume = 6.196363636363635e-8
    waste = {**row["source"], "type": "technosphere", "amount": -volume, "database": "ecoinvent-3.8-cutoff"}
    identity = {
        "name": "electricity production, nuclear, small modular reactor (SMR)",
        "reference product": "electricity, high voltage",
        "location": "CH",
        "unit": "kilowatt hour",
    }
    dataset = {
        **identity,
        "code": "c89e7f8a766d1fec87a635bd8cdcd7af",
        "exchanges": [{**identity, "type": "production", "amount": 1}, waste],
    }
    source = replace(SOURCE, technosphere=replace(SOURCE.technosphere, version="3.8"))
    document = InventoryDocument(
        data=[dataset],
        context=InventoryContext(FormatProfile("brightway_excel"), source),
    )
    original = deepcopy(document.data)
    catalog = PackageCatalogProvider()
    result = execute_background_migration(
        document, TARGET, catalog, MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    (activity,) = result.value.data
    converted = activity["exchanges"][1]
    assert (converted["name"], converted["location"], converted["unit"], converted["amount"]) == (
        "Radioactive waste, in final repository for nuclear waste LLW",
        "CH",
        "cubic meter",
        volume,
    )
    assert document.data == original

    outside = document.replace(data=[{**dataset, "code": "outside-reviewed-smr-scope"}])
    blocked = execute_background_migration(outside, TARGET, catalog, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outside
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_nickel_hydrogen_sulfide_reuses_the_helper_only_for_reviewed_purchases():
    rule_id = "bp-42413d0c0ab90f1f"
    approval = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    assert approval["confidence"] == "medium"
    assert {scope["identity"][0] for scope in approval["foregrounds"]} == {
        "nickel sulfate production, supply sensitivity, low case",
        "nickel refining, class 1, supply sensitivity, low case",
        "nickel production, matte",
        "nickel sulfate production, multiproduct hydrometallurgical route",
    }
    exchange = {**rule(rule_id)["source"], "type": "technosphere", "amount": 0.0125}
    provider, policy = PackageCatalogProvider(), MigrationPolicy.permissive()
    for scope in approval["foregrounds"]:
        identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
        doc = foreground(exchange).replace(
            data=[
                {
                    **identity,
                    "code": scope["code"],
                    "exchanges": [{**identity, "type": "production", "amount": 1}, deepcopy(exchange)],
                }
            ]
        )
        result = execute_background_migration(doc, TARGET, provider, policy)
        assert result.succeeded, result.report.to_json()
        activity, helper = result.value.data
        demand = activity["exchanges"][1]
        assert helper["brightpath_conversion"]["recipe_id"] == "clic-hydrogen-sulphide-with-refinery-sulphur"
        assert (demand["amount"], demand["unit"], demand["name"]) == (exchange["amount"], "kilogram", helper["name"])
        assert doc.data[0]["exchanges"][1] == exchange
    doc = foreground(exchange)
    blocked = execute_background_migration(doc, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is doc
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_joint_vanadium_uses_ammonium_sulfate_without_approving_tungsten():
    rule_id = "bp-b415c79ef3395000"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["confidence"] == "medium"
    owner = next(item for item in decision["foregrounds"] if item["code"] == "debeef010e9940d31f52d931a7ecb6b2")
    fields = ("name", "reference product", "location", "unit")
    supplier = {**rule(rule_id)["source"], "amount": 0.001868, "type": "technosphere"}
    base = foreground(supplier)

    def document(code, values):
        identity = dict(zip(fields, values, strict=True))
        return base.replace(
            data=[{**identity, "code": code, "exchanges": [{**identity, "amount": 1, "type": "production"}, supplier]}]
        )

    reviewed = document(owner["code"], owner["identity"])
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    converted = execute_background_migration(reviewed, TARGET, catalog, policy)
    assert converted.succeeded, converted.report.to_json()
    (mapped,) = [item for item in converted.value.data[0]["exchanges"] if item["type"] == "technosphere"]
    assert mapped["name"] == "Ammonium sulphate, as N, at regional storehouse"
    assert mapped["amount"] == pytest.approx(0.001868 * 0.21)
    assert reviewed.data[0]["exchanges"][1]["amount"] == 0.001868

    tungsten = document(
        "rawclic-reviewed-0659",
        ("tungsten carbide production and refining, powder", "tungsten carbide powder", "CN", "kilogram"),
    )
    blocked = execute_background_migration(tungsten, TARGET, catalog, policy)
    assert not blocked.succeeded and blocked.value is tungsten
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_shehong_steam_purchase_and_sulfate_credit_preserve_signed_amounts():
    steam, sulfate = "bp-05200779ee64a17f", "bp-11409c785a2bd0a7"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    owner = decisions[sulfate]["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    inputs = [
        {**rule(steam)["source"], "type": "technosphere", "amount": 2},
        {**rule(sulfate)["source"], "type": "technosphere", "amount": -3},
    ]
    unreviewed = foreground(*inputs)
    reviewed = unreviewed.replace(
        data=[
            {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, *inputs]}
        ]
    )
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    converted = execute_background_migration(reviewed, TARGET, catalog, policy)
    assert converted.succeeded, converted.report.to_json()
    (dataset,) = converted.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in dataset["exchanges"][1:]] == [
        ("Heat, unspecific, in chemical plant", "megajoule", 2),
        ("Sodium sulphate, from natural sources, at plant", "kilogram", -3),
    ]
    assert reviewed.data[0]["exchanges"][1:] == inputs

    blocked = execute_background_migration(unreviewed, TARGET, catalog, policy)
    assert not blocked.succeeded and blocked.value is unreviewed
    assert any(
        issue.details.get("rule_id") == sulfate and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


@pytest.mark.parametrize(
    "foreground_name",
    ["coke production", "steel production and refining, in russia"],
)
def test_ammonium_sulfate_credit_uses_the_native_nitrogen_basis(foreground_name):
    rule_id = "bp-46185417341f0cf5"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (approval,) = [
        candidate
        for candidate in uvek_quality.reviewed_native_alternatives(decision)
        if any(owner["identity"][0] == foreground_name for owner in candidate["foregrounds"])
    ]
    direct_rule = rule(rule_id)
    assert uvek_quality.native_alternative_factor(approval, {**direct_rule, "conversion_factor": 0.21}, 1) is None
    incorrect_target = {**direct_rule, "target": {**direct_rule["target"], "location": "GLO"}}
    assert uvek_quality.native_alternative_factor(approval, incorrect_target, 1) is None
    (owner,) = approval["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    credit = {**direct_rule["source"], "type": "technosphere", **approval["exchange_match"]}
    original = foreground(credit).replace(
        data=[
            {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, credit]}
        ]
    )
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    converted = execute_background_migration(original, TARGET, catalog, policy)
    assert converted.succeeded, converted.report.to_json()
    (dataset,) = converted.value.data
    _, link = dataset["exchanges"]
    assert (link["name"], link["location"], link["unit"]) == (
        "Ammonium sulphate, as N, at regional storehouse",
        "RER",
        "kilogram",
    )
    assert link["amount"] == pytest.approx(credit["amount"] * 0.212)
    assert link["amount"] < 0

    purchase = deepcopy(original.data)
    purchase[0]["exchanges"][1]["amount"] *= -1
    unreviewed = original.replace(data=purchase)
    blocked = execute_background_migration(unreviewed, TARGET, catalog, policy)
    assert not blocked.succeeded and blocked.value is unreviewed
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_thermochemical_assembly_bricks_keep_delivered_mass_across_the_hub_split():
    rule_ids = ("bp-1426b8ea13710ea0", "bp-338b9e118c85603d")
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (owner,) = decisions[rule_ids[0]]["foregrounds"]
    assert decisions[rule_ids[1]]["foregrounds"] == [owner]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    purchase = {
        "name": "market for clay brick",
        "reference product": "clay brick",
        "location": "GLO",
        "unit": "kilogram",
        "type": "technosphere",
        "amount": 2,
    }
    dataset = {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, purchase]}
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded and result.value.context.background == TARGET
    (converted,) = result.value.data
    first, second = converted["exchanges"][1:]
    assert first["amount"] > 0 and second["amount"] > 0
    assert first["amount"] + second["amount"] == pytest.approx(2)
    assert {
        (exchange["name"], exchange["location"], exchange["unit"]) for exchange in (first, second)
    } == {("Brick, market mix, at regional storage", "CH", "kilogram")}
    assert document.data == [dataset]

    outside = document.replace(data=[{**dataset, "code": "unreviewed-construction"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside and not blocked.report.changes
    assert {
        issue.details.get("rule_id")
        for issue in blocked.report.issues
        if issue.details.get("disposition") == "outside_foreground_scope"
    } == set(rule_ids)


def test_taranto_coking_coal_uses_one_delivered_supply_after_version_migration():
    key = "bp-3c23a0e236bb18e9"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][key]
    (approval,) = uvek_quality.reviewed_recipe_alternatives(decision)
    (owner,) = approval["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    purchase = {
        "name": "market for hard coal",
        "reference product": "hard coal",
        "location": "Europe, without Russia and Türkiye",
        "unit": "kilogram",
        "type": "technosphere",
        "amount": 2,
    }
    data = [
        {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, purchase]}
    ]
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=data, context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded and result.value.context.background == TARGET
    converted, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == approval["recipe_id"]
    demands = converted["exchanges"][1:]
    assert len(demands) == 22 and {e["input"][1] for e in demands} == {helper["code"]}
    assert sum(e["amount"] for e in demands) == pytest.approx(2)
    inputs = helper["exchanges"][1:]
    assert len(inputs) == 6 and all(e["type"] == "technosphere" for e in inputs)
    mines = {e["location"]: e["amount"] for e in inputs if e["name"] == "Hard coal, at mine"}
    assert mines.keys() == {"US", "AU", "RNA", "RLA"} and sum(mines.values()) == pytest.approx(1)

    unreviewed = document.replace(data=[{**data[0], "code": "other-coke-production"}])
    blocked = execute_background_migration(unreviewed, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is unreviewed
    assert all(e["name"] != helper["name"] for e in document.data[0]["exchanges"])


def test_airframes_and_tanks_share_prepreg_and_battery_packs_use_moulded_composite():
    rule_id = "bp-03942baa1554f280"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (prepreg,) = uvek_quality.reviewed_recipe_alternatives(decision)
    assert len(prepreg["foregrounds"]) == 8
    assert sum("cryogenic insulated liquid hydrogen storage" in s["identity"][0] for s in prepreg["foregrounds"]) == 2
    assert any("compressed hydrogen insulated storage" in s["identity"][0] for s in prepreg["foregrounds"])
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
    fields = ("name", "reference product", "location", "unit")
    datasets = []
    for scope in (*prepreg["foregrounds"], decision["foregrounds"][0]):
        identity = dict(zip(fields, scope["identity"], strict=True))
        datasets.append(
            {**identity, "code": scope["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, demand]}
        )
    document = foreground(demand).replace(data=datasets)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()

    *buyers, battery = result.value.data[: len(datasets)]
    helpers = result.value.data[len(datasets) :]
    by_recipe = {helper["brightpath_conversion"]["recipe_id"]: helper["code"] for helper in helpers}
    assert len(helpers) == 2
    assert {item["exchanges"][1]["input"][1] for item in buyers} == {by_recipe[prepreg["recipe_id"]]}
    assert battery["exchanges"][1]["input"][1] == by_recipe["clic-battery-pack-moulded-carbon-fibre-composite"]
    assert all(item["exchanges"][1]["amount"] == 2 for item in (*buyers, battery))
    assert document.data == datasets

    unreviewed = document.replace(data=[{**datasets[0], "code": "unreviewed-composite-buyer"}])
    blocked = execute_background_migration(unreviewed, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is unreviewed


def test_bat4ever_coating_solvent_preserves_purchase_and_recovery_credit():
    rule_id = "bp-0aad4bc42cf9b4c7"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (owner,) = (
        row
        for row in decision["foregrounds"]
        if row["identity"][0] == "self-healing cathode slurry mixing, baseline supply scenario"
    )
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    supplier = {**rule(rule_id)["source"], "type": "technosphere"}
    inputs = [{**supplier, "amount": 1.0}, {**supplier, "amount": -0.95}]
    activities = [
        {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, *inputs]}
    ]
    original = InventoryDocument(data=activities, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))

    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )

    assert result.succeeded, result.report.to_json()
    converted, solvent = result.value.data
    assert solvent["brightpath_conversion"]["recipe_id"] == "uvek-nmp-methylamine-supplier-correction"
    assert [(e["input"][1], e["amount"]) for e in converted["exchanges"][1:]] == [
        (solvent["code"], 1.0),
        (solvent["code"], -0.95),
    ]
    amines = {e["name"]: e["amount"] for e in solvent["exchanges"] if e["type"] == "technosphere"}
    assert amines["Methylamine, at plant"] == 0.32961
    assert "Dimethylamine, at plant" not in amines
    assert original.data == activities


def test_nmp_producers_share_the_same_corrected_amine_supplier():
    keys = ("bp-126893235cf73d5f", "bp-e8a4381295dbb4c4")
    inputs = [{**rule(key)["source"], "type": "technosphere", "amount": 2} for key in keys]
    doc = foreground(*inputs)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    converted, solvent = result.value.data
    assert [(e["input"][1], e["amount"]) for e in converted["exchanges"][1:]] == [(solvent["code"], 2)] * 2
    assert [(e["name"], e["amount"]) for e in solvent["exchanges"] if e["name"] == "Methylamine, at plant"] == [
        ("Methylamine, at plant", 0.32961)
    ]
    assert doc.data[0]["exchanges"][1:] == inputs


@pytest.mark.parametrize("sludge_is_credit", [False, True])
def test_fuel_station_approves_sludge_treatment_for_verified_foregrounds(sludge_is_credit):
    municipal, sludge = "bp-090187e1cd9f8fc7", "bp-dfd19ab20aef043f"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    station = next(
        owner
        for owner in decisions[municipal]["foregrounds"]
        if (owner not in decisions[sludge]["foregrounds"]) == sludge_is_credit
    )
    identity = dict(zip(("name", "reference product", "location", "unit"), station["identity"], strict=True))
    exchanges = [
        {**identity, "type": "production", "amount": 1},
        {**rule(municipal)["source"], "type": "technosphere", "amount": -2},
        {**rule(sludge)["source"], "type": "technosphere", "amount": 3 if sludge_is_credit else -3},
    ]
    document = foreground().replace(data=[{**identity, "code": station["code"], "exchanges": exchanges}])
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, catalog, policy)
    if sludge_is_credit:
        assert not migrated.succeeded and migrated.value is document
        assert any(
            issue.details.get("rule_id") == sludge and issue.details.get("disposition") == "outside_foreground_scope"
            for issue in migrated.report.issues
        )
        return

    assert migrated.succeeded, migrated.report.to_json()
    (dataset,) = migrated.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in dataset["exchanges"][1:]] == [
        ("Disposal, municipal solid waste, 22.9% water, to municipal incineration", "kilogram", 2),
        ("Disposal, separator sludge, 90% water, to hazardous waste incineration", "kilogram", 3),
    ]


def test_station_useful_heat_and_oily_runoff_use_existing_uvek_suppliers():
    heat, runoff = "bp-f1810846999bc5bf", "bp-6dd0791575d822ca"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    owner = decisions[heat]["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    inputs = [
        {**rule(heat)["source"], "type": "technosphere", "amount": 2},
        {**rule(runoff)["source"], "type": "technosphere", "amount": -3},
    ]
    outside = foreground(*inputs)
    reviewed = outside.replace(
        data=[
            {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, *inputs]}
        ]
    )
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(reviewed, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in dataset["exchanges"][1:]] == [
        ("Heat, light fuel oil, at boiler 100kW, average", "megajoule", 2),
        ("Treatment, rainwater mineral oil storage, to wastewater treatment, class 2", "cubic meter", 3),
    ]
    assert reviewed.data[0]["exchanges"][1:] == inputs

    rejected = execute_background_migration(outside, TARGET, catalog, policy)
    assert not rejected.succeeded and rejected.value is outside
    assert {
        issue.details.get("rule_id")
        for issue in rejected.report.issues
        if issue.details.get("disposition") == "outside_foreground_scope"
    } == {heat, runoff}


def test_hydrogen_migration_selects_each_reviewed_native_supplier():
    rule_id = "bp-cf83bb724223e5b7"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    alternatives = uvek_quality.reviewed_native_alternatives(decision)
    assert alternatives
    scopes = [decision["foregrounds"][0], *(entry["foregrounds"][0] for entry in alternatives)]
    expected = [
        decision["witnesses"]["target"]["identity"],
        *(entry["target_witness"]["identity"] for entry in alternatives),
    ]
    assert len({tuple(identity) for identity in expected}) >= 5
    fields = ("name", "reference product", "location", "unit")
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 0.5}
    datasets = []
    for scope in scopes:
        identity = dict(zip(fields, scope["identity"], strict=True))
        datasets.append(
            {**identity, "code": scope["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, demand]}
        )
    original = foreground(demand).replace(data=datasets)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    assert len(result.value.data) == len(datasets)
    for dataset, identity in zip(result.value.data, expected, strict=True):
        exchange = dataset["exchanges"][1]
        assert [exchange[field] for field in fields] == identity
        assert exchange["amount"] == 0.5

    blocked = original.replace(data=[{**datasets[-1], "code": "unreviewed-hydrogen-user"}])
    denied = execute_background_migration(blocked, TARGET, PackageCatalogProvider(), policy)
    assert not denied.succeeded
    assert any(i.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE for i in denied.report.issues)


def test_dac_hydrogen_replacement_preserves_mass_across_release_branches():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    alternatives = uvek_quality.reviewed_native_alternatives(decisions["bp-cf83bb724223e5b7"])
    (capture_fuel,) = [
        scope
        for alternative in alternatives
        for scope in alternative["foregrounds"]
        if scope["identity"][0].startswith("carbon dioxide, captured,") and "solvent-based" in scope["identity"][0]
    ]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, capture_fuel["identity"], strict=True))
    legacy_gas = {
        "name": "market for hydrogen, gaseous",
        "reference product": "hydrogen, gaseous",
        "location": "GLO",
        "unit": "kilogram",
        "type": "technosphere",
        "amount": 2.5,
    }
    dataset = {
        **identity,
        "code": capture_fuel["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, legacy_gas],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    provider = PackageCatalogProvider()
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    hydrogen = converted["exchanges"][1:]
    target = ("Hydrogen production, steam methane reforming of natural gas, 25 bar",) * 2 + ("CH", "kilogram")
    assert len(hydrogen) == 4
    assert all(tuple(exchange[field] for field in fields) == target for exchange in hydrogen)
    assert sum(exchange["amount"] for exchange in hydrogen) == pytest.approx(2.5)
    assert document.data == [dataset]

    unrelated = document.replace(data=[{**dataset, "code": "unreviewed-hydrogen-heat-scenario"}])
    denied = execute_background_migration(unrelated, TARGET, provider, policy)
    assert not denied.succeeded and denied.value is unrelated


def test_a100_gold_uses_the_primary_refinery():
    rule_id = "bp-ff83b71c804cabb4"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (alternative,) = uvek_quality.reviewed_native_alternatives(decision)
    (a100,) = alternative["foregrounds"]
    assert "nvidia a100" in a100["identity"][0].lower()
    fields = ("name", "reference product", "location", "unit")
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 0.5}
    datasets = []
    for scope in (a100, decision["foregrounds"][0]):
        identity = dict(zip(fields, scope["identity"], strict=True))
        datasets.append(
            {**identity, "code": scope["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, demand]}
        )
    document = foreground(demand).replace(data=datasets)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    expected = (
        ("Gold, primary, at refinery", "Gold, primary, at refinery", "GLO", "kilogram"),
        ("Gold, at regional storage", "Gold, at regional storage", "RER", "kilogram"),
    )
    for dataset, target in zip(result.value.data, expected, strict=True):
        exchange = dataset["exchanges"][1]
        assert tuple(exchange[field] for field in fields) == target
        assert exchange["amount"] == demand["amount"]


def test_native_alternative_scopes_cannot_overlap():
    rule_id = "bp-cf83bb724223e5b7"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    first, second, *remaining = uvek_quality.reviewed_native_alternatives(decision)
    assert uvek_quality._valid_native_alternative(decision)
    for repeated in (first["foregrounds"][0], decision["foregrounds"][0], remaining[-1]["foregrounds"][0]):
        overlap = {**second, "foregrounds": [*second["foregrounds"], repeated]}
        assert not uvek_quality._valid_native_alternative(
            {**decision, "native_alternative": [first, overlap, *remaining]}
        )


@pytest.mark.parametrize("oil_rule", ["bp-2149df101fadeeb2", "bp-ef0d29b6fa71b9c8"])
def test_residential_pem_hydrogen_keeps_fuel_losses_and_oil_treatment_separate(oil_rule):
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (owner,) = (item for item in decisions[oil_rule]["foregrounds"] if ", residential," in item["identity"][0])
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    oil = {**rule(oil_rule)["source"], "type": "technosphere", "amount": -0.02}
    gas = {
        "name": "market for hydrogen, gaseous",
        "reference product": "hydrogen, gaseous",
        "location": "GLO",
        "unit": "kilogram",
        "type": "technosphere",
    }
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**gas, "amount": 5, "comment": "fuel"},
            {**gas, "amount": 0.05, "comment": "end-use losses"},
            oil,
        ],
    }
    source_context = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BIOSPHERE)
    document = InventoryDocument(
        data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source_context)
    )
    before = deepcopy(document.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert document.data == before
    (converted,) = result.value.data
    gas_target = decisions["bp-6850bc6a799c3090"]["witnesses"]["target"]["identity"]
    for purpose, quantity in (("fuel", 5), ("end-use losses", 0.05)):
        parts = [exchange for exchange in converted["exchanges"] if exchange.get("comment") == purpose]
        assert len(parts) == 4
        assert all([exchange[key] for key in fields] == gas_target for exchange in parts)
        assert sum(exchange["amount"] for exchange in parts) == pytest.approx(quantity)
    treatment_name = "Disposal, used mineral oil, 10% water, to hazardous waste incineration"
    (treatment,) = [x for x in converted["exchanges"] if x["name"] == treatment_name]
    assert treatment["amount"] == 0.02

    outside = document.replace(data=[{**dataset, "code": "unreviewed-residential-hydrogen-consumer"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside


def test_polish_smelter_native_alternative_preserves_fuel_energy_and_keeps_feedstock_scope():
    rule_id = "bp-4e6019819b258601"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (alternative,) = [
        entry
        for entry in uvek_quality.reviewed_native_alternatives(decision)
        if entry["target_witness"]["identity"][2] == "PL"
    ]
    (smelter,) = alternative["foregrounds"]
    (diamond,) = [owner for owner in decision["foregrounds"] if owner["identity"][0] == "synthetic diamond production"]
    fields = ("name", "reference product", "location", "unit")
    exchange = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
    datasets = []
    for owner in (smelter, diamond):
        identity = dict(zip(fields, owner["identity"], strict=True))
        datasets.append(
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
            }
        )
    document = foreground(exchange).replace(data=datasets)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded
    smelter_input, diamond_input = (dataset["exchanges"][1] for dataset in result.value.data)
    assert (smelter_input["location"], smelter_input["unit"], smelter_input["amount"]) == ("PL", "megajoule", 72)
    assert (diamond_input["location"], diamond_input["unit"]) == ("RoW", "megajoule")
    assert diamond_input["amount"] == pytest.approx(2 * 36 * 273.15 / 288.15)
    assert document.data == datasets

    outside = document.replace(data=[{**datasets[0], "code": "unreviewed-gas-user"}])
    denied = execute_background_migration(outside, TARGET, provider, policy)
    assert not denied.succeeded and denied.value is outside
    assert any(i.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE for i in denied.report.issues)

    inherited = {k: v for k, v in alternative.items() if k != "conversion_factor"}
    assert uvek_quality.native_alternative_factor(inherited, rule(rule_id), 1) is None
    assert uvek_quality.native_alternative_factor({**alternative, "conversion_factor": -36}, rule(rule_id), 1) is None
    assert not uvek_quality._valid_native_alternative_entry({**alternative, "conversion_factor": float("inf")})


def test_silica_gel_reagents_use_the_published_solution_mass_basis():
    acid = "bp-7532c17fac15ff33"
    silicate = "bp-2b86a55ab1009223"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][acid]
    (alternative,) = (
        item
        for item in uvek_quality.reviewed_native_alternatives(decision)
        if "mass_basis" in item and "silica-gel foreground" in item["reason"]
    )
    (owner,) = alternative["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    acid_input = {
        **rule(acid)["source"],
        "type": "technosphere",
        "amount": 0.66,
        "uncertainty type": 4,
        "minimum": 0.6,
        "maximum": 0.7,
    }
    silicate_input = {**rule(silicate)["source"], "type": "technosphere", "amount": 3.9}
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, acid_input, silicate_input],
    }
    document = foreground(acid_input, silicate_input).replace(data=[dataset])
    original = deepcopy(document.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    _, mapped_acid, mapped_silicate = converted["exchanges"]
    assert mapped_acid["name"] == "Sulphuric acid, liquid, at plant"
    assert mapped_acid["unit"] == mapped_silicate["unit"] == "kilogram"
    assert mapped_acid["amount"] == pytest.approx(0.66 * 0.96)
    assert mapped_acid["minimum"] == pytest.approx(0.6 * 0.96)
    assert mapped_acid["maximum"] == pytest.approx(0.7 * 0.96)
    assert mapped_silicate["name"] == "Sodium silicate, furnace liquor, 37% in H2O, at plant"
    assert mapped_silicate["amount"] == pytest.approx(3.9 * 0.27 * (1 + 1 / 3.3))
    changes = {c.details["rule_id"]: c for c in result.report.changes if c.code == "migration.uvek_native_alternative"}
    assert changes.keys() == {acid, silicate}
    assert changes[acid].details["factor"] == 0.96
    assert changes[acid].details["mass_basis"]["source_mass_fraction"] == 0.96
    assert changes[silicate].details["factor"] == pytest.approx(0.27 * (1 + 1 / 3.3))
    assert document.data == original
    outside = document.replace(data=[{**dataset, "code": "unreviewed-reagent-use"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside and not blocked.report.changes
    assert {acid, silicate} == {
        i.details.get("rule_id")
        for i in blocked.report.issues
        if i.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE
    }

    basis = alternative["mass_basis"]
    assert uvek_quality.native_alternative_factor(alternative, rule(acid), -1) is None
    assert uvek_quality.native_alternative_factor({**alternative, "conversion_factor": 0.96}, rule(acid), 1) is None
    assert not uvek_quality._valid_native_alternative_entry(
        {
            **alternative,
            "mass_basis": {**basis, "target_mass_fraction": 0},
        }
    )


def test_allocated_swiss_sewage_gas_keeps_its_cutoff_volume():
    exchange = {
        **rule("bp-126729272c9c1747")["source"],
        "type": "technosphere",
        "amount": 2,
    }
    context = InventoryContext(
        FormatProfile("brightway_excel"),
        BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BIOSPHERE),
    )
    document = foreground(exchange).replace(context=context)
    result = execute_background_migration(
        document,
        TARGET,
        PackageCatalogProvider(),
        MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN),
    )
    assert result.succeeded
    parent, helper = result.value.data
    mapped = parent["exchanges"][1]
    assert mapped["name"] == helper["name"]
    assert (mapped["amount"], mapped["unit"]) == (2, "cubic meter")
    assert [entry["type"] for entry in helper["exchanges"]] == ["production"]
    assert not any(issue.code == "migration.technosphere_information_loss" for issue in result.report.issues)


@pytest.mark.parametrize(
    "activity, location, source_version",
    [
        ("oxide electrolyte production, lithium lanthanum zirconium oxide, for all-solid-state battery", None, "3.12"),
        ("mining and concentration of bauxite", "GLO", "3.10"),
        ("mining and concentration of bauxite", "AU", "3.10"),
        ("mining, concentration and production of tungsten trioxide", "IAI Area, EU27 & EFTA", "3.10"),
        ("cobalt sulfate production, from copper mining, mass allocation", "CN", "3.12"),
    ],
)
def test_generic_hazardous_incineration_keeps_the_reviewed_waste_mass(activity, location, source_version):
    rule_id = "bp-ef673f7bc19f4581"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    approved_owners = [
        *decision["foregrounds"],
        *(
            owner
            for alternative in uvek_quality.reviewed_native_alternatives(decision)
            for owner in alternative["foregrounds"]
        ),
    ]
    (owner,) = (
        owner
        for owner in approved_owners
        if owner["identity"][0] == activity and (location is None or owner["identity"][2] == location)
    )
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": -0.1},
        ],
    }
    background = BackgroundContext(TechnosphereProfile("ecoinvent", source_version, "cutoff"), BIOSPHERE)
    context = InventoryContext(FormatProfile("brightway_excel"), background)
    document = InventoryDocument(data=[dataset], context=context)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, [issue.code for issue in result.report.issues]
    (parent,) = result.value.data
    mapped = parent["exchanges"][1]
    assert mapped["name"] == "Disposal, hazardous waste, 25% water, to hazardous waste incineration"
    assert (mapped["amount"], mapped["unit"]) == (0.1, "kilogram")
    assert document.data == [dataset]

    outside = document.replace(data=[{**dataset, "code": "unreviewed-hazardous-incineration"}])
    default = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
    assert not default.succeeded and default.value is outside and not default.report.changes
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in default.report.issues
    )
    assert "train-312-hazardous-waste-market" not in load_uvek_technosphere_resource()["recipes"]


def test_clic_fkm_incineration_keeps_the_two_reviewed_manufacturing_losses():
    rule_id = "bp-ef673f7bc19f4581"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    alternatives = [
        row
        for row in uvek_quality.reviewed_native_alternatives(decision)
        if row["foregrounds"][0]["code"] == "9896afa77453c6fc97b177e7cb0e65e6"
    ]
    assert len(alternatives) == 2 and decision["confidence"] == "medium"
    owner = alternatives[0]["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    waste = [{**rule(rule_id)["source"], **row["exchange_match"], "type": "technosphere"} for row in alternatives]
    original = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, *waste],
    }
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    document = foreground().replace(data=[original])
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    mapped = dataset["exchanges"][1:]
    assert [exchange["amount"] for exchange in mapped] == [0.011688792628799414, 0.03748580083301776]
    assert {exchange["name"] for exchange in mapped} == {
        "Disposal, hazardous waste, 25% water, to hazardous waste incineration"
    }
    assert document.data == [original]
    for unreviewed in (
        {**original, "code": "unreviewed-gasket"},
        {**original, "exchanges": [original["exchanges"][0], {**waste[0], "amount": -0.08}, waste[1]]},
    ):
        probe = document.replace(data=[unreviewed])
        blocked = execute_background_migration(probe, TARGET, provider, policy)
        assert not blocked.succeeded and blocked.value is probe and not blocked.report.changes
        assert any(
            issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
            for issue in blocked.report.issues
        )


def test_biogas_silica_gel_follows_only_the_reviewed_drying_demand():
    silica = "bp-c6828ba55cd05f7d"
    (owner,) = uvek_quality.load_uvek_quality_review()["decisions"][silica]["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    context = InventoryContext(
        FormatProfile("brightway_excel"),
        BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BIOSPHERE),
    )
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(silica)["source"], "type": "technosphere", "amount": 0.1},
        ],
    }
    document = InventoryDocument(data=[dataset], context=context)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, [issue.code for issue in result.report.issues]
    parent, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-silica-gel-for-biogas-drying"
    mapped = parent["exchanges"][1]
    assert mapped["name"] == helper["name"]
    assert (mapped["amount"], mapped["unit"]) == (0.1, "kilogram")
    (silicate,) = [
        exchange
        for exchange in helper["exchanges"]
        if exchange["type"] == "technosphere" and exchange["name"].startswith("Sodium silicate, furnace liquor")
    ]
    assert silicate["unit"] == "kilogram"
    # UVEK's liquor inventory is normalized to dry solids, despite its concentration label.
    assert silicate["amount"] == pytest.approx(3.9 * 0.27 * (1 + 1 / 3.3))
    (release,) = [exchange for exchange in helper["exchanges"] if exchange["type"] == "biosphere"]
    assert (release["name"], release["amount"]) == ("Particulate Matter, < 2.5 um", 0.0013)
    assert document.data == [dataset]

    outside = document.replace(data=[{**dataset, "code": "unreviewed-use-of-activated-silica"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_battery_surface_cleaning_preserves_alkalinity_and_wastewater_volume():
    carbonate = "bp-c0c6ae8881712f37"
    effluent = "bp-abc1d07ff55a5bbe"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (owner,) = decisions[carbonate]["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BIOSPHERE)
    neutralising_amount = 0.001
    treatment_volume = 0.016
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(carbonate)["source"], "location": "GLO", "type": "technosphere", "amount": neutralising_amount},
            {**rule(effluent)["source"], "type": "technosphere", "amount": -treatment_volume},
        ],
    }
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, provider, policy)

    assert migrated.succeeded, migrated.report.to_json()
    (converted,) = migrated.value.data
    soda = [exchange for exchange in converted["exchanges"] if exchange["name"] == "Soda, powder, at plant"]
    assert soda and all(exchange["unit"] == "kilogram" and exchange["location"] == "RER" for exchange in soda)
    assert sum(exchange["amount"] for exchange in soda) * (2 * 40) / 106 == pytest.approx(neutralising_amount)
    (treatment,) = [
        exchange
        for exchange in converted["exchanges"]
        if exchange["name"] == "Treatment, sewage, to wastewater treatment, class 3"
    ]
    assert (treatment["unit"], treatment["amount"]) == ("cubic meter", treatment_volume)
    assert document.data == [dataset]

    outside = document.replace(data=[{**dataset, "code": "unreviewed-cleaning-process"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert {
        issue.details.get("rule_id")
        for issue in blocked.report.issues
        if issue.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE
    } == {carbonate, "bp-7c27ffa9177e6568", effluent}


def test_battery_container_steel_nylon_and_rail_use_existing_uvek_suppliers():
    steel, nylon, rail = "bp-ac05197a0852076a", "bp-1d02d57e06e24b45", "bp-7e6ad253b8455774"
    scopes = uvek_quality.load_uvek_quality_review()["decisions"][steel]["foregrounds"]
    (owner,) = [scope for scope in scopes if scope["identity"][0] == "21700 container production, for SIB battery"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    rail_input = {
        "name": "market group for transport, freight train",
        "reference product": "transport, freight train",
        "location": "RER",
        "unit": "ton kilometer",
        "type": "technosphere",
        "amount": 3,
    }
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(steel)["source"], "type": "technosphere", "amount": 2},
            {**rule(nylon)["source"], "type": "technosphere", "amount": 0.1},
            rail_input,
        ],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(edge["name"], edge["location"], edge["unit"], edge["amount"]) for edge in converted["exchanges"][1:]] == [
        ("Steel, converter, low-alloyed, at plant", "RER", "kilogram", 2),
        ("Nylon 6, at plant", "RER", "kilogram", 0.1),
        ("Transport, freight, rail", "RER", "ton kilometer", 3),
    ]
    assert document.data == [dataset]

    outside = document.replace(data=[{**dataset, "code": "unreviewed-steel-and-nylon-buyer"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert {
        issue.details.get("rule_id")
        for issue in blocked.report.issues
        if issue.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE
    } == {steel, nylon}

    rail_only = outside.replace(
        data=[{**outside.data[0], "exchanges": [dataset["exchanges"][0], {**rail_input, "amount": -3}]}]
    )
    approved = execute_background_migration(rail_only, TARGET, provider, policy)
    assert approved.succeeded, approved.report.to_json()
    rail_credit = approved.value.data[0]["exchanges"][1]
    assert (rail_credit["name"], rail_credit["unit"], rail_credit["amount"]) == (
        "Transport, freight, rail",
        "ton kilometer",
        -3,
    )
    assert any(issue.details.get("rule_id") == rail for issue in approved.report.issues)


def test_francini_virgin_filter_carbon_keeps_plant_gate_and_exact_foreground_scope():
    rule_id = "bp-849014459a4d0101"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (owner,) = decision["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    virgin = dict(zip(fields, decision["witnesses"]["source"]["identity"], strict=True))
    purchase = {**virgin, "type": "technosphere", "amount": 2}
    dataset = {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, purchase]}
    original = foreground().replace(data=[dataset])
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    migrated = execute_background_migration(original, TARGET, provider, policy)
    assert migrated.succeeded and original.data == [dataset]
    parent, helper = migrated.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-virgin-granular-hard-coal-activated-carbon-plant"
    assert parent["exchanges"][1]["input"][1] == helper["code"]
    assert (parent["exchanges"][1]["amount"], parent["exchanges"][1]["unit"]) == (2, "kilogram")
    inputs = [e for e in helper["exchanges"] if e["type"] == "technosphere"]
    assert len(inputs) == 5
    assert all(e["unit"] != "ton kilometer" for e in inputs)

    outside = original.replace(data=[{**dataset, "code": "unreviewed-carbon-filter"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside and not blocked.report.changes
    assert any(
        i.details.get("rule_id") == rule_id and i.details.get("disposition") == "outside_foreground_scope"
        for i in blocked.report.issues
    )


def test_francini_recycling_recipes_follow_foreground_and_preserve_treatment_mass():
    rule_id = "bp-ac05197a0852076a"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    steel, plastic = uvek_quality.reviewed_recipe_alternatives(decision)
    fields = ("name", "reference product", "location", "unit")
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
    datasets = []
    for scope in (steel["foregrounds"][0], plastic["foregrounds"][0], decision["foregrounds"][0]):
        identity = dict(zip(fields, scope["identity"], strict=True))
        datasets.append(
            {**identity, "code": scope["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, demand]}
        )
    document = foreground(demand).replace(data=datasets)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)

    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    steel_owner, plastic_owner, stock_owner, *helpers = result.value.data
    assert len(helpers) == 2
    by_recipe = {helper["brightpath_conversion"]["recipe_id"]: helper for helper in helpers}
    assert set(by_recipe) == {"clic-francini-steel-recycling-service", "clic-francini-abs-offcut-recycling"}
    for owner, scope in ((steel_owner, steel), (plastic_owner, plastic)):
        assert owner["exchanges"][1]["input"][1] == by_recipe[scope["recipe_id"]]["code"]
        assert owner["exchanges"][1]["amount"] == 2
    assert [stock_owner["exchanges"][1][key] for key in fields] == decision["witnesses"]["target"]["identity"]
    assert document.data == datasets

    conflicting = {**decision, "recipe_alternative": [steel, {**plastic, "foregrounds": steel["foregrounds"]}]}
    assert not uvek_quality._valid_recipe_alternative(conflicting)
    outside = document.replace(data=[{**datasets[1], "code": "unreviewed-plastics-treatment"}])
    assert not execute_background_migration(outside, TARGET, provider, policy).succeeded


def test_power_plant_construction_keeps_primary_steel_mass_through_release_migration():
    steel = "bp-ac05197a0852076a"
    scopes = uvek_quality.load_uvek_quality_review()["decisions"][steel]["foregrounds"]
    owners = [scope for scope in scopes if scope["identity"][0].startswith("construction, ")]
    assert {owner["identity"][0] for owner in owners} == {
        "construction, BIGCC power plant 450MW",
        "construction, hard coal IGCC power plant 450MW",
    }
    fields = ("name", "reference product", "location", "unit")
    demand = {**rule(steel)["source"], "type": "technosphere", "amount": 2}
    datasets = []
    for owner in owners:
        identity = dict(zip(fields, owner["identity"], strict=True))
        datasets.append(
            {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, demand]}
        )
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.6", "cutoff"), BIOSPHERE)
    document = foreground(demand).replace(
        data=datasets, context=InventoryContext(FormatProfile("brightway_excel"), source)
    )
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)

    assert migrated.succeeded, migrated.report.to_json()
    target = ("Steel, converter, low-alloyed, at plant",) * 2 + ("RER", "kilogram")
    for original, converted in zip(datasets, migrated.value.data, strict=True):
        assert converted["exchanges"][0] == original["exchanges"][0]
        exchange = converted["exchanges"][1]
        assert tuple(exchange[key] for key in fields) == target
        assert exchange["amount"] == 2
    assert document.data == datasets


def test_high_pressure_storage_keeps_aluminium_rolling_and_epoxy_separate():
    rules = ("bp-8d83e6b7c6fd6e59", "bp-08f2432b62895931")
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (owner,) = [
        scope
        for scope in decisions[rules[0]]["foregrounds"]
        if scope["identity"][0] == "high pressure hydrogen storage tank"
    ]
    assert owner in decisions[rules[1]]["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    demands = [{**rule(key)["source"], "type": "technosphere", "amount": 2} for key in rules]
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, *demands],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.7", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, provider, policy)

    assert migrated.succeeded, migrated.report.to_json()
    (converted,) = migrated.value.data
    for key, exchange in zip(rules, converted["exchanges"][1:], strict=True):
        assert [exchange[field] for field in fields] == decisions[key]["witnesses"]["target"]["identity"]
        assert exchange["amount"] == 2
    assert document.data == [dataset]

    outside = document.replace(data=[{**dataset, "code": "unreviewed-tank"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded
    assert {
        issue.details.get("rule_id")
        for issue in blocked.report.issues
        if issue.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE
    } == set(rules)


def test_chaerhan_brine_preserves_active_reagent_mass_through_version_changes():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    acid_rule = "bp-6f58476b963abe8c"
    caustic_rule = "bp-d7d358d48a007a28"
    salt_rule = "bp-4d3399f22574aeb4"
    owner = next(item for item in decisions[acid_rule]["foregrounds"] if item["code"] == "rawclic-reviewed-0338")
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    inputs = [
        {**rule(rule_id)["source"], "type": "technosphere", "amount": amount}
        for rule_id, amount in ((acid_rule, 2), (caustic_rule, 3), (salt_rule, 4))
    ]
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, *inputs],
    }
    pre_hub = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), pre_hub))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, provider, policy)

    assert migrated.succeeded, migrated.report.to_json()
    (converted,) = migrated.value.data
    demands = Counter()
    for exchange in converted["exchanges"][1:]:
        assert exchange["unit"] == "kilogram"
        demands[exchange["name"]] += exchange["amount"]
    assert demands == pytest.approx(
        {
            "Hydrochloric acid, 30% in H2O, at plant": 2,
            "Sodium hydroxide, 50% in H2O, membrane cell, at plant": 3,
            "Ammonium chloride, at plant": 4,
        }
    )
    assert document.data == [dataset]

    outside = document.replace(data=[{**dataset, "code": "unreviewed-brine"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    blocked_rules = {
        issue.details.get("rule_id")
        for issue in blocked.report.issues
        if issue.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE
    }
    assert blocked_rules == {acid_rule, caustic_rule, "bp-c7663e128351eb8f", salt_rule}


def test_chaerhan_precipitation_preserves_dry_soda_ash_through_the_market_split():
    regional_rules = {"bp-bdd23386b11f2233", "bp-b5f918f3f46c2bf1"}
    decision = uvek_quality.load_uvek_quality_review()["decisions"]["bp-b5f918f3f46c2bf1"]
    (owner,) = [
        scope
        for scope in decision["foregrounds"]
        if scope["identity"]
        == ["lithium carbonate precipitation 1", "lithium carbonate, precipitated", "CN", "kilogram"]
    ]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {
                "name": "market for soda ash, light, crystalline, heptahydrate",
                "reference product": "soda ash, light, crystalline, heptahydrate",
                "location": "GLO",
                "unit": "kilogram",
                "type": "technosphere",
                "amount": 2,
            },
        ],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.8", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    soda = converted["exchanges"][1:]
    assert {(exchange["name"], exchange["location"], exchange["unit"]) for exchange in soda} == {
        ("Soda, powder, at plant", "RER", "kilogram")
    }
    assert sum(exchange["amount"] for exchange in soda) == pytest.approx(2)
    assert document.data == [dataset]

    unrelated = document.replace(data=[{**dataset, "code": "unreviewed-soda-ash-buyer"}])
    blocked = execute_background_migration(unrelated, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is unrelated
    assert {
        issue.details.get("rule_id")
        for issue in blocked.report.issues
        if issue.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE
    } == regional_rules


def test_older_us_ethanol_migration_preserves_separate_tap_water_demands():
    rule_id = "bp-182cd513cb8969f1"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    tap_water = "Tap water, water balance according to MoeK 2013, at user"
    (owner,) = [
        foreground
        for entry in uvek_quality.reviewed_native_alternatives(decision)
        if entry["target_witness"]["identity"] == [tap_water, tap_water, "US", "kilogram"]
        for foreground in entry["foregrounds"]
        if foreground["identity"][0] == "ethanol production, via fermentation, from switchgrass, system expansion"
    ]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    demands = [{**rule(rule_id)["source"], "type": "technosphere", "amount": amount} for amount in (0.75, 1.25)]
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, *demands],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.8", "cutoff"), BiosphereProfile("ecoinvent", "3.8"))
    inventory = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)

    result = execute_background_migration(inventory, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (migrated,) = result.value.data
    water = [exchange for exchange in migrated["exchanges"] if exchange["type"] == "technosphere"]
    assert [[exchange[field] for field in fields] for exchange in water] == [
        [tap_water, tap_water, "US", "kilogram"],
        [tap_water, tap_water, "US", "kilogram"],
    ]
    assert [exchange["amount"] for exchange in water] == [0.75, 1.25]

    unreviewed = inventory.replace(data=[{**dataset, "code": "unreviewed-us-water-user"}])
    denied = execute_background_migration(unreviewed, TARGET, provider, policy)
    assert not denied.succeeded
    assert any(
        issue.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE for issue in denied.report.issues
    )


def test_graphite_ore_nitrate_maps_product_mass_to_nitrogen_mass():
    rule_id = "bp-472bde018c06b135"
    (owner,) = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": 2},
        ],
    }
    context = InventoryContext(FormatProfile("brightway_excel"), SOURCE)
    inventory = InventoryDocument(data=[dataset], context=context)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)

    result = execute_background_migration(inventory, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    nitrate = converted["exchanges"][1]
    assert nitrate["name"] == "Ammonium nitrate, as N, at regional storehouse"
    assert (nitrate["unit"], nitrate["amount"]) == ("kilogram", pytest.approx(0.67))
    assert inventory.data == [dataset]

    unreviewed = inventory.replace(data=[{**dataset, "code": "unreviewed-nitrate-use"}])
    denied = execute_background_migration(unreviewed, TARGET, provider, policy)
    assert not denied.succeeded and denied.value is unreviewed
    assert any(
        issue.details.get("rule_id") == rule_id
        and issue.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE
        for issue in denied.report.issues
    )


def test_regional_bisphenol_and_acrylate_producers_preserve_plant_gate_mass():
    groups = {
        ("Bisphenol A, powder, at plant", "RER"): (
            "bp-0e595c20f5314ca8",
            "bp-51fd03e3cc7c4f48",
            "bp-5e3bc4aff639559f",
            "bp-8e90430a8e69ca34",
        ),
        ("Butyl acrylate, at plant", "RER"): ("bp-15d5bd2adf88234b", "bp-2f3f0f5552e6f90a", "bp-c2553f9f432ccac0"),
        ("Methyl acrylate, at plant", "GLO"): ("bp-55416fdb489c95ad", "bp-56179c9e2f36b9cc", "bp-e3fdae5a8ba6fbfd"),
    }
    exchanges, expected, rule_ids = [], [], set()
    for (name, location), group in groups.items():
        for rule_id in group:
            amount = len(exchanges) + 0.375
            exchanges.append({**rule(rule_id)["source"], "type": "technosphere", "amount": amount})
            expected.append((name, name, location, "kilogram", amount))
            rule_ids.add(rule_id)
    document = foreground(*exchanges)
    before = deepcopy(document.data)
    outcome = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert outcome.succeeded, outcome.report.to_json()
    assert document.data == before
    fields = ("name", "reference product", "location", "unit", "amount")
    migrated = outcome.value.data[0]["exchanges"][1:]
    assert [tuple(exchange[field] for field in fields) for exchange in migrated] == expected
    approved = [issue for issue in outcome.report.issues if issue.code == "migration.uvek_supplier_quality_approved"]
    assert {issue.details["rule_id"] for issue in approved} == rule_ids
    assert all(issue.details["confidence"] == "medium" for issue in approved)
    assert len(outcome.value.data) == 1


def test_regional_dimethyl_ether_and_nitrobenzene_use_the_reviewed_plant_gates():
    targets = {
        "bp-79d0ffc431f62273": "Dimethyl ether, at plant",
        "bp-a3b1ceb9c4dded62": "Dimethyl ether, at plant",
        "bp-4af99b5f37507a71": "Nitrobenzene, at plant",
        "bp-52e49a941e482814": "Nitrobenzene, at plant",
        "bp-58202f6a09c05306": "Nitrobenzene, at plant",
    }
    demands = [
        {**rule(rule_id)["source"], "type": "technosphere", "amount": i + 0.5} for i, rule_id in enumerate(targets)
    ]
    document = foreground(*demands)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert len(result.value.data) == 1 and document.data[0]["exchanges"][1:] == demands
    assert [
        (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"])
        for exchange in result.value.data[0]["exchanges"][1:]
    ] == [(name, "RER", "kilogram", demand["amount"]) for name, demand in zip(targets.values(), demands, strict=True)]
    approved = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_approved"]
    assert {issue.details["rule_id"] for issue in approved} == targets.keys()
    assert all(issue.details["confidence"] == "medium" for issue in approved)


def test_oxide_precursor_and_copper_sulfate_hydration_cannot_be_inferred_from_names():
    cases = {
        "bp-dd444350291f9f44": (0.6377896625582049, "a proposed foreground correction, not a direct supplier mapping"),
        "bp-2fe923231e331f54": (1.25, "the dominant producer description says pentahydrate"),
    }
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, (amount, _) in cases.items())
    )
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == original
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, (_, reason) in cases.items():
        assert issues[key].details["disposition"] == "reject"
        assert reason in issues[key].message


def test_pan_migration_preserves_methyl_acrylate_branch_quantities():
    decision = uvek_quality.load_uvek_quality_review()["decisions"]["bp-9101e3d3dc224502"]
    owner = next(row for row in decision["foregrounds"] if row["identity"][1] == "polyacrylonitrile")
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    demand = {
        "name": "market for methyl acrylate",
        "reference product": "methyl acrylate",
        "location": "GLO",
        "unit": "kilogram",
        "type": "technosphere",
        "amount": 0.5,
    }
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BiosphereProfile("ecoinvent", "3.9"))
    inventory = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(inventory, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    (migrated,) = result.value.data
    branches = [exchange for exchange in migrated["exchanges"] if exchange["type"] == "technosphere"]
    assert len(branches) == 2
    assert all(
        [exchange[field] for field in fields] == decision["witnesses"]["target"]["identity"] for exchange in branches
    )
    assert all(exchange["amount"] > 0 for exchange in branches)
    assert sum(exchange["amount"] for exchange in branches) == pytest.approx(0.5)

    outsider = inventory.replace(data=[{**dataset, "code": "unreviewed-methyl-acrylate-user"}])
    denied = execute_background_migration(outsider, TARGET, provider, policy)
    assert not denied.succeeded
    assert any(
        issue.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE for issue in denied.report.issues
    )


@pytest.mark.parametrize(
    "product,supplies,waste",
    [
        (
            "Swiss timber component",
            (("bp-9368f1c93fe415ab", 0.0025), ("bp-67f651b7065701f4", 0.25), ("bp-15d3e659d9435a7d", 0.08)),
            None,
        ),
        (
            "PET packaging material",
            (("bp-e7d2c2cbd99a3a86", 0.035), ("bp-67f651b7065701f4", 0.05)),
            None,
        ),
        (
            "Photovoltaic control cabinet",
            (("bp-c3dc6346ebdf7d52", 0.2), ("bp-39f348d895b612eb", 1)),
            None,
        ),
        (
            "Slag-cement concrete component",
            (("bp-171f85a5debb2d93", 0.015),),
            ("bp-ee23a489d49b64ab", -0.25),
        ),
        (
            "Installed rooftop photovoltaic system",
            (("bp-05b26e9dd644e23f", 1),),
            None,
        ),
        (
            "Fodder beet crop and loading",
            (("bp-bca6c234eeb676b2", 120), ("bp-c7246e4b49c5983e", 0.4)),
            None,
        ),
        (
            "Prefabricated wall assembly",
            (("bp-8e558e64ea9c7b70", 0.09), ("bp-4e6634c4144012ed", 0.015)),
            None,
        ),
        (
            "Welded structural component",
            (("bp-67138f26fbafbaeb", 0.015),),
            None,
        ),
        (
            "Lithium iron phosphate cathode active materials",
            (("bp-921ecbe325b3a82b", 0.2), ("bp-225791e954b03903", 0.1)),
            None,
        ),
        (
            "Vinyl acetate and isopropyl acetate at plant",
            (("bp-124a18c3f8b2a2f3", 0.5), ("bp-1c41d0be0d0141c5", 0.1)),
            None,
        ),
        (
            "Dry-mass grass from a temporary meadow",
            (("bp-850c151b63fa40d9", 2),),
            None,
        ),
        (
            "Aluminium component with pigment coating",
            (("bp-02a04ffdaba60d3b", 1.2), ("bp-365e1fe694ada522", 0.04)),
            None,
        ),
        (
            "Farm digester and wooden hall",
            (("bp-7d5b0f1c3055c304", 1), ("bp-3a5afb765fb6dc2f", 100)),
            None,
        ),
        (
            "Butanol solvent blend",
            (("bp-1b3cbf7768e254cf", 0.6), ("bp-f714e69cd2b21c07", 0.4)),
            None,
        ),
        (
            "Cement-bonded board installation",
            (("bp-7483b8fc2b7371c8", 0.025), ("bp-92143887c6ef4f3e", 2)),
            None,
        ),
        (
            "Combined-cycle power plant construction",
            (("bp-8048c2b73279c472", 1),),
            None,
        ),
        (
            "Forest nursery stock",
            (("bp-a1c518650e6f20f1", 0.25), ("bp-2766f99b6ad96a82", 0.75)),
            None,
        ),
        (
            "Sodium silicate in detergent manufacture",
            (("bp-e9670e782e08b619", 0.37), ("bp-ec4954e6494b5b79", 0.48)),
            None,
        ),
        (
            "Moulded packaging components",
            (("bp-30cb5f706b6cb274", 0.6), ("bp-d971a3bed8cf84b6", 0.4)),
            None,
        ),
        (
            "Whey and cork supplies at the factory gate",
            (("bp-8c266319ae7fa467", 2.0), ("bp-e9f32b8660a89690", 0.5)),
            None,
        ),
        (
            "Brass parts drilled conventionally and by CNC",
            (("bp-67669f30558279fc", 0.25), ("bp-83aec4b84c64046e", 0.1)),
            None,
        ),
        (
            "Factory-gate detergent ingredients",
            (("bp-b4cf5de07d6c4fb5", 0.15), ("bp-82e9a1cfa23b14c9", 0.4)),
            None,
        ),
        (
            "Desktop and laptop optical drives",
            (("bp-4e30456ce552a808", 1), ("bp-ee4d24f8291d2e17", 2)),
            None,
        ),
        (
            "Mini cogeneration unit heat and electricity components",
            (("bp-634201254db2bc8f", 1), ("bp-88d16202a0196045", 1)),
            None,
        ),
        (
            "Synthetic rubber and resin feedstock",
            (("bp-4c8c9c9eb20d6c6d", 0.25), ("bp-2d2fdc45407a6577", 0.75)),
            None,
        ),
        (
            "Chromium-alloy supply",
            (("bp-f91c426026b3b7a5", 0.15),),
            None,
        ),
        (
            "Ventilation duct and outlet",
            (("bp-73fb7f276807c7ea", 2), ("bp-871a5285874f2ffe", 3.5)),
            None,
        ),
        (
            "Delivered office equipment",
            (("bp-262eef70014733cc", 4), ("bp-04cf679eefb55a9c", 1)),
            None,
        ),
        (
            "Room doors and delivered sawmill coproduct",
            (("bp-849a52662bf18006", 1.6), ("bp-9bce64c2e1fc82c5", 35)),
            None,
        ),
        (
            "Rye sowing seed and delivered active ingredient",
            (("bp-21923ff35abdd118", 18), ("bp-e03629e3c58c1bbc", 0.2)),
            None,
        ),
        (
            "Chiller and solar heat storage",
            (("bp-8f4d230cad6f5cc3", 1), ("bp-e8cc231e21207818", 2)),
            None,
        ),
        (
            "Packaged mortar and wood-aluminium entrance doors",
            (("bp-11d2b858d4743640", 20), ("bp-fdf90c492f8c3782", 1.6)),
            None,
        ),
        (
            "Solar hay storage construction and operation",
            (("bp-c10de64ae7a65675", 1.5), ("bp-a0480746478a00c1", 65)),
            None,
        ),
        (
            "Delivered crop protection and dried poultry manure",
            (("bp-4382077b943d2b90", 0.2), ("bp-e98963429bb0dfef", 8)),
            None,
        ),
        (
            "Packaged logic chip and PCI connector at plant",
            (("bp-2e9ca182a98af8dc", 0.03), ("bp-b377b689987f8379", 0.02)),
            None,
        ),
        (
            "Insulating double glazing and delivered cut stone",
            (("bp-f20a196a0980dfed", 1.5), ("bp-aa00c4379254ebe8", 20)),
            None,
        ),
        (
            "Factory-gate hydrogen peroxide and EDTA",
            (("bp-8c86583f2b8e8744", 0.25), ("bp-34ef44618d45300f", 0.03)),
            None,
        ),
        (
            "Low-temperature radiant floor and 600-litre tank",
            (("bp-b090a47c49dd723b", 1), ("bp-b60c2b9899b6626e", 2)),
            None,
        ),
        (
            "CRT manufacturing inputs and frit treatment",
            (("bp-f43cace5b9e00abe", 0.03), ("bp-551344078c3da655", 0.2)),
            ("bp-b87a7705043b9aa2", -0.02),
        ),
        (
            "Chromium steel drilled and powder coated",
            (("bp-386a524dfea88487", 0.2), ("bp-4a11a8b2d48ed311", 0.3)),
            None,
        ),
        (
            "Wood drying kiln infrastructure",
            (("bp-2dbff5239faf215f", 0.02),),
            None,
        ),
        (
            "Electric scooter electronics and Swiss motor scooter disposal",
            (("bp-53a594a6dcf005e6", 0.25),),
            ("bp-d64343312d416cf9", -1),
        ),
        (
            "Water storage and polyethylene ground heat exchanger pipe",
            (("bp-1ccc7d0bdd4c467e", 0.01), ("bp-8d75ff7d1d968667", 8)),
            None,
        ),
        (
            "Conventional and CNC drilling for a fabricated steel part",
            (("bp-44fc415f17b9a480", 0.18), ("bp-5074bd6a1f71001b", 0.04)),
            None,
        ),
        (
            "Computer plugs and lead-free solder bar",
            (("bp-ebce36ca951ee07a", 2), ("bp-76a7d177b72ade5c", 0.06)),
            None,
        ),
        (
            "Uranium mill construction and tailings treatment",
            (("bp-2e4c0a4e76e7a54a", 0.002),),
            ("bp-0e1eb5e7c357983f", -0.25),
        ),
        (
            "Two glycol coproducts for a solvent mix",
            (("bp-3235282d7117cdd6", 0.4), ("bp-81517c626f3657e4", 0.6)),
            None,
        ),
        (
            "Cross-laminated timber and a pallet for packaging",
            (("bp-34d856ecc4940d28", 0.8), ("bp-38cc83e844640958", 1)),
            None,
        ),
        (
            "Packed adhesive mortar and lightweight mortar",
            (("bp-3b6c6b3c6554378d", 10), ("bp-66a096cd6d8ba15f", 35)),
            None,
        ),
        (
            "Recycled insulation and process fuel",
            (("bp-d7d27453dc873966", 1.5), ("bp-86ac5f15f37053cc", 8)),
            None,
        ),
    ],
    ids=[
        "timber",
        "pet-packaging-material",
        "photovoltaic-cabinet",
        "concrete-with-treatment",
        "rooftop-pv",
        "fodder-beet-and-loading",
        "uncoated-wood-panels",
        "purified-liquid-argon",
        "battery-cathode-active-materials",
        "acetates-at-plant",
        "dry-mass-temporary-meadow-grass",
        "aluminium-and-chloride-pigment",
        "farm-digester-and-wooden-hall",
        "butanol-solvent-blend",
        "cement-bonded-board-and-quicklime",
        "combined-cycle-power-plant-construction",
        "forest-nursery-stock",
        "sodium-silicate-active-mass",
        "conventional-and-stretch-blow-moulding",
        "raw-dairy-whey-and-cork-slab",
        "conventional-and-cnc-brass-drilling",
        "coconut-ae3-and-polycarboxylate-solution",
        "desktop-and-laptop-optical-drives",
        "mini-cogeneration-components",
        "purified-butadiene-and-abs",
        "delivered-chromium",
        "ventilation-duct-and-outlet",
        "delivered-keyboard-and-colour-printer",
        "room-door-and-delivered-hardwood-slab",
        "rye-seed-and-delivered-active-ingredient",
        "absorption-chiller-and-heat-storage",
        "packed-mortar-and-entrance-door",
        "solar-hay-store-and-dry-mass-operation",
        "delivered-fosetyl-and-dried-poultry-manure",
        "packaged-chip-and-pci-connector",
        "double-glazing-and-delivered-cut-stone",
        "active-hydrogen-peroxide-and-edta",
        "radiant-floor-and-600-litre-tank",
        "crt-frit-and-clamp-with-frit-treatment",
        "chromium-steel-drilling-and-coating",
        "wood-drying-kiln",
        "scooter-controller-and-swiss-disposal",
        "water-storage-and-ground-heat-exchanger-pipe",
        "conventional-and-cnc-steel-drilling",
        "computer-plugs-and-lead-free-solder",
        "uranium-mill-and-tailings-treatment",
        "diethylene-and-triethylene-glycol",
        "cross-laminated-timber-and-pallet",
        "adhesive-and-lightweight-mortar",
        "recycled-insulation-and-pulverised-lignite",
    ],
)
def test_reviewed_foreground_survives_brightway_excel_round_trip(tmp_path, product, supplies, waste):
    provider = PackageCatalogProvider()
    biosphere = {"name": "Carbon dioxide, fossil", "categories": ("air",), "unit": "kilogram"}
    identity = {"name": f"{product} production", "reference product": product, "location": "CH", "unit": "unit"}
    demands = (*supplies, waste) if waste else supplies
    exchanges = [
        {**identity, "type": "production", "amount": 1},
        *[{**rule(rule_id)["source"], "type": "technosphere", "amount": amount} for rule_id, amount in demands],
        {**biosphere, "type": "biosphere", "amount": 0.01},
    ]
    input_context = InventoryContext(
        FormatProfile("brightway_excel"), BackgroundContext(UVEK_IMPORT_SOURCE, BiosphereProfile("ecoinvent", "3.12"))
    )
    source_file = BrightwayInventory.from_data(
        [{**identity, "comment": "Synthetic foreground for exchange-format validation.", "exchanges": exchanges}],
        context=input_context,
    ).write_excel(tmp_path / "ecoinvent.xlsx")
    source = BrightwayInventory.from_excel(source_file)
    original = source.data
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=PolicyAction.WARN)

    converted = source.migrate_background(TARGET, policy=policy, catalog_provider=provider)
    restored = BrightwayInventory.from_excel(converted.write_excel(tmp_path / "uvek.xlsx"))

    assert source.context == input_context and source.data == original
    assert restored.context.background == TARGET
    assert not restored.validate(check_background_links=True, catalog_provider=provider).has_errors
    converted_fg, *helpers = restored.data
    expected = [(rule(rule_id)["target"]["name"], amount) for rule_id, amount in supplies]
    assert [
        (exchange["name"], exchange["amount"]) for exchange in converted_fg["exchanges"][1 : 1 + len(supplies)]
    ] == expected
    assert converted_fg["exchanges"][-1]["amount"] == pytest.approx(0.01)
    if waste:
        treatment = converted_fg["exchanges"][-2]
        assert treatment["amount"] == pytest.approx(-waste[1])
        target = rule(waste[0])["target"]
        if "recipe_ref" in target:
            assert any(helper["name"] == treatment["name"] for helper in helpers)
        else:
            assert treatment["name"] == target["name"]
            assert not helpers
    else:
        assert not helpers


@pytest.mark.parametrize("release", ["2025", "2026"])
def test_reviewed_supplier_reaches_both_uvek_releases(release):
    selected = rule(REVIEWED)
    original = foreground({**selected["source"], "amount": -2, "type": "technosphere", "custom": "keep"})
    target = BackgroundContext(TechnosphereProfile("uvek", release, "cutoff"), BIOSPHERE)
    result = execute_background_migration(
        original, target, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    exchanged = result.value.data[0]["exchanges"][1]
    assert exchanged["name"] == "Electricity, low voltage, at grid"
    assert (exchanged["amount"], exchanged["custom"]) == (-2, "keep")
    assert result.value.context.background == target
    finding = next(issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_approved")
    assert finding.details["confidence"] == "medium"


def test_european_pipeline_preserves_mixed_infrastructure_and_transport_amount():
    selected = rule("bp-4fd882396f980397")
    original = foreground({**selected["source"], "amount": 17, "type": "technosphere"})
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    exchanged = result.value.data[0]["exchanges"][1]
    assert (exchanged["name"], exchanged["location"], exchanged["unit"], exchanged["amount"]) == (
        "Transport, natural gas, pipeline, long distance",
        "RER",
        "ton kilometer",
        17,
    )
    assert original.data[0]["exchanges"][1]["location"] == "RER w/o DE+NL+RU"


def test_global_coke_oven_gas_proxy_is_blocked_without_disabling_german_supply():
    global_gas = rule("bp-83be8adf0e2ea901")
    original = foreground({**global_gas["source"], "amount": 3, "type": "technosphere"})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["rule_id"] == global_gas["id"] and finding.details["disposition"] == "reject"

    german_gas = rule("bp-9f2cb86c249c2a56")
    matched = foreground({**german_gas["source"], "amount": 3, "type": "technosphere"})
    converted = execute_background_migration(
        matched, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert converted.succeeded, converted.report.to_json()
    exchange = converted.value.data[0]["exchanges"][1]
    assert (exchange["name"], exchange["unit"], exchange["amount"]) == ("xx Coke oven gas, at plant", "megajoule", 3)


def test_mixed_butene_approvals_preserve_mass_for_naphtha_routes_only():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    ids = sorted(
        key for key, row in decisions.items() if row.get("family") == "mixed butenes from naphtha-dominant cracking"
    )
    assert len(ids) == 12 and all(decisions[key]["confidence"] == "medium" for key in ids)
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.5} for key in ids))
    before = deepcopy(original.data)
    converted = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert converted.succeeded, converted.report.to_json()
    assert original.data == before
    assert [(e["name"], e["unit"], e["amount"]) for e in converted.value.data[0]["exchanges"][1:]] == [
        ("Butene, mixed, at plant", "kilogram", 1.5)
    ] * 12
    blocked = sorted(
        key for key, row in decisions.items() if row.get("family") == "mixed butenes from ethane-dominant cracking"
    )
    assert len(blocked) == 12
    ethane = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.5} for key in blocked))
    rejected = execute_background_migration(ethane, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not rejected.succeeded and rejected.value is ethane and not rejected.report.changes
    findings = [issue for issue in rejected.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {(issue.details["rule_id"], issue.details["disposition"]) for issue in findings} == {
        (key, "reject") for key in blocked
    }


def test_recovered_technical_hydrochloric_acid_links_preserve_active_mass_and_sign():
    ids = ("bp-6ed7ba3b3d3bb081", "bp-7518114f4cfffdc3", "bp-8c55d7a2705c240d")
    amounts = (0.4, -0.8, 1.2)
    original = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": value}
            for key, value in zip(ids, amounts, strict=True)
        )
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    assert [(e["name"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        ("Hydrochloric acid, 30% in H2O, at plant", "kilogram", value) for value in amounts
    ]


def test_finished_acid_does_not_replace_titanium_chlorination_or_chlor_alkali_coproducts():
    rejected = ("bp-61eeb7e02a1e37d3", "bp-96b8f4c1359e89b0", "bp-f4b3e25a04c5cb89", "bp-cc501fc4fdbc0940")
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in rejected))
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    findings = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"]: issue.details["disposition"] for issue in findings} == dict.fromkeys(
        rejected, "reject"
    )


def test_acrylic_acid_preserves_mass_and_requires_a_comparable_propylene_route():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    approved = sorted(
        key for key, v in decisions.items() if v.get("family") == "acrylic acid from naphtha-based propylene"
    )
    blocked = sorted(
        key
        for key, v in decisions.items()
        if v.get("family")
        in {
            "acrylic acid loses principal propylene supply route",
            "acrylic acid candidate replaces major ethane or propane-based precursor supply",
        }
    )
    assert len(approved) == 6
    assert len(blocked) == 10
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in approved))
    converted = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert converted.succeeded, converted.report.to_json()
    assert [(e["name"], e["unit"], e["amount"]) for e in converted.value.data[0]["exchanges"][1:]] == [
        ("Acrylic acid, at plant", "kilogram", 2)
    ] * 6
    other = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in blocked))
    refused = execute_background_migration(other, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not refused.succeeded and refused.value is other and not refused.report.changes
    assert {
        (issue.details["rule_id"], issue.details["disposition"])
        for issue in refused.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == {(key, "reject") for key in blocked}


def test_legacy_styrene_mix_does_not_replace_either_named_production_route():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    ids = sorted(
        key
        for key, decision in decisions.items()
        if decision.get("family") == "mixed styrene inventory does not retain named production route"
    )
    assert len(ids) == 12
    assert sum("PO/SM" in rule(key)["source"]["name"] for key in ids) == 6
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in ids))
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert {
        (issue.details["rule_id"], issue.details["disposition"])
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == {(key, "reject") for key in ids}


def test_coal_cogeneration_uses_same_country_heat_and_preserves_useful_megajoules():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    ids = sorted(
        key
        for key, decision in decisions.items()
        if decision.get("family") == "same-country allocated heat from coal cogeneration"
    )
    assert len(ids) == 13
    sources = [rule(key)["source"] for key in ids]
    original = foreground(*({**source, "type": "technosphere", "amount": 17} for source in sources))
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    actual = result.value.data[0]["exchanges"][1:]
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in actual] == [
        (f'Heat, {s["name"].rsplit(", ", 1)[-1]}, at cogen, allocation exergy', s["location"], "megajoule", 17)
        for s in sources
    ]


def test_gas_cogeneration_preserves_busbar_electricity_and_blocks_electricity_only_proxy():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    approved_ids = sorted(
        key
        for key, v in decisions.items()
        if v.get("family") == "same-country electricity from conventional gas cogeneration"
    )
    rejected_ids = sorted(
        key
        for key, v in decisions.items()
        if v.get("family")
        in {
            "combined-cycle CHP cannot use legacy electricity-only plant",
            "unavailable regional gas cogeneration cannot use Swiss plant",
        }
    )
    rejected_ids.extend(("bp-ee8a4c767018b14a", "bp-f68849912b5096ec"))
    assert len(rejected_ids) == 24
    expected_locations = set("AT BE BG CZ DE ES FR GB GR HR HU IE IT NL PT RO RU SI SK".split())
    assert {rule(key)["source"]["location"] for key in approved_ids} == expected_locations
    assert all(decisions[key]["confidence"] == "medium" for key in approved_ids)
    sources = [rule(key)["source"] for key in approved_ids]
    original = foreground(*({**s, "type": "technosphere", "amount": 3} for s in sources))
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    observed = [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]]
    assert observed == [
        ("Electricity, natural gas, at CHP power plant", s["location"], "kilowatt hour", 3) for s in sources
    ]

    unmatched = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 3} for key in rejected_ids))
    refused = execute_background_migration(unmatched, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not refused.succeeded and refused.value is unmatched and not refused.report.changes
    assert {
        (issue.details["rule_id"], issue.details["disposition"])
        for issue in refused.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == {(key, "reject") for key in rejected_ids}


@pytest.mark.parametrize(
    "rule_id,disposition",
    [
        (REJECTED, "reject"),
        pytest.param("bp-6acf6b0fbbacc946", "reject", id="row-pipeline-market-loses-capacity-and-route"),
        pytest.param("bp-de7ee89fabca73b3", "reject", id="row-pipeline-process-loses-capacity-and-route"),
        pytest.param("bp-cd2f21b6b5c0bb59", "reject", id="ferronickel-mine-tailings-omitted"),
        pytest.param("bp-f62dd92ab7b297c6", "outside_foreground_scope", id="normal-strength-concrete-unreviewed-use"),
        pytest.param("bp-45b288aaf76baa5a", "reject", id="molten-aluminium-inert-waste-scope"),
        pytest.param("bp-1e1bc05dded30f16", "reject", id="electronics-wafer-area-different-thickness"),
        pytest.param("bp-d9521ecfbb6552d6", "outside_foreground_scope", id="lead-free-solder-unreviewed-use"),
        pytest.param("bp-66a68dd9dc2aab4b", "reject", id="industrial-coproduct-supply-unverified"),
        pytest.param("bp-e9d800f280161641", "reject", id="tailings-market-collection-omitted"),
        pytest.param("bp-2d3f2389f8956707", "reject", id="offshore-turbine-copper-treatment-omitted"),
        pytest.param("bp-890a831792cce052", "reject", id="uranium-reference-mass-unverified"),
        pytest.param("bp-1dcdeeb013b32a77", "outside_foreground_scope", id="inorganic-proxy-salt-versus-nitrogen-mass"),
        pytest.param("bp-e3a420c9df6e4b09", "outside_foreground_scope", id="r134a-manufacturing-release-basis"),
        pytest.param("bp-6b53adcf9c52f648", "reject", id="skidder-waste-steel-versus-purchased-scrap"),
        pytest.param("bp-d20eeb94a98befa3", "reject", id="lime-mortar-versus-portland-cement-binder"),
        pytest.param("bp-500dc7e85f0cdb95", "reject", id="eps-recycled-content-and-delivery"),
        pytest.param("bp-6bc966c9e61a4705", "outside_foreground_scope", id="low-pressure-gas-network-unreviewed-use"),
        pytest.param("bp-523c71f13c41f304", "outside_foreground_scope", id="high-pressure-gas-network-unreviewed-use"),
        pytest.param(
            "bp-bcce1e75e09e77c0", "outside_foreground_scope", id="high-pressure-pipe-material-unreviewed-use"
        ),
        pytest.param("bp-0b6d25635c95d5e6", "reject", id="wrong-inverter-capacity"),
        pytest.param("bp-0d1fada13a96a314", "outside_foreground_scope", id="surface-mount-board-unreviewed-use"),
        pytest.param("bp-cfaaba11d054ec79", "reject", id="engine-production-adds-end-of-life"),
        pytest.param("bp-b6d9dc529be86e84", "reject", id="rock-mass-to-phosphorus-equivalent"),
        pytest.param("bp-2eaef702065355c8", "reject", id="recovered-slag-stock-to-steelmaking"),
        pytest.param("bp-510a67867a4f4539", "pending", id="zinc-concentrate-assay"),
        pytest.param("bp-28c7b95964b6b9bd", "reject", id="cotton-finishing-includes-dyeing"),
        pytest.param("bp-35d107c23927f323", "reject", id="cotton-finishing-market-includes-dyeing"),
        pytest.param("bp-aa8b741825dce67b", "reject", id="anode-slime-grade-and-allocation"),
        pytest.param("bp-429ceb894fe308a7", "reject", id="primary-anode-slime-producer-grade"),
        pytest.param("bp-3eed2c93472355ee", "reject", id="uk-coal-not-australian"),
        pytest.param("bp-59d65fbc575ff4ce", "reject", id="row-coal-not-australian"),
        pytest.param("bp-79dd716af64e854c", "reject", id="czech-coal-not-australian"),
        pytest.param("bp-824abdaf104a51b9", "reject", id="polish-coal-not-australian"),
        pytest.param("bp-97cc52e2e3c43911", "reject", id="indonesian-coal-not-australian"),
        pytest.param("bp-9b58eae7dce87c71", "reject", id="norwegian-coal-not-australian"),
        pytest.param("bp-2d674fadd2e2f6ad", "reject", id="maize-at-harvest-not-dried-grain"),
        pytest.param("bp-8ab1f5d522098eca", "reject", id="organic-pea-harvest-not-national-dried-crop"),
        pytest.param("bp-142d89709609798a", "reject", id="spring-wheat-harvest-not-national-dried-crop"),
        pytest.param("bp-65a0ab4bcd82b8da", "reject", id="row-epichlorohydrin-calcium-chloride-geography"),
        pytest.param("bp-41b36451d9fa0f9d", "reject", id="row-deicer-branch-needs-delivery"),
        pytest.param("bp-8a7cb1408b6bb4e2", "reject", id="european-deicer-branch-needs-delivery"),
        pytest.param("bp-3c2b1bb9a5488f86", "reject", id="minas-gerais-eucalyptus-not-swiss-fuelwood"),
        pytest.param("bp-4ce53d07e92e5283", "reject", id="sao-paulo-eucalyptus-not-swiss-fuelwood"),
        pytest.param("bp-a94831633b479fb4", "reject", id="goias-eucalyptus-not-swiss-fuelwood"),
        pytest.param("bp-cf768e11c41caab9", "reject", id="row-eucalyptus-not-swiss-fuelwood"),
        pytest.param("bp-09d0725d2bb690e9", "reject", id="quebec-boreal-sawlogs-not-swiss-forestry"),
        pytest.param("bp-f0423c6b21eb78db", "reject", id="finnish-birch-residues-not-generic-chips"),
        pytest.param("bp-3c3075a694bc1e5a", "reject", id="finnish-pine-residues-not-generic-chips"),
        pytest.param("bp-d6b32cdf57caade7", "reject", id="finnish-spruce-residues-not-generic-chips"),
        pytest.param("bp-249d14245c0bcd9c", "reject", id="quebec-pure-glycerine-not-digestion-feed"),
        pytest.param("bp-4691b66933a3285a", "reject", id="row-pure-glycerine-not-digestion-feed"),
        pytest.param("bp-bc6750de7a30f33f", "reject", id="french-pure-glycerine-not-digestion-feed"),
        *[
            pytest.param(rule_id, "reject", id=f"conventional-refinery-diesel-{country}")
            for rule_id, country in (
                ("bp-12a1e5c3f960f297", "pe"),
                ("bp-1f2167f948800574", "co"),
                ("bp-317d17354c0094bc", "za"),
                ("bp-d0566c5743ea58ef", "in"),
                ("bp-d53353ba05132b55", "br"),
            )
        ],
        pytest.param("bp-425e83aab0494a65", "reject", id="peruvian-low-sulfur-diesel-grade"),
        pytest.param("bp-0585e34adb93af3f", "reject", id="us-boiling-water-reactor-changes-plant-scope"),
        pytest.param("bp-51f22b672bf6a6ff", "reject", id="chinese-pressure-water-reactor-changes-cooling-scope"),
        *[
            pytest.param(rule_id, "reject", id=f"polyol-grade-{grade}")
            for rule_id, grade in (
                ("bp-1c8a077c14f54076", "short-isopa-production"),
                ("bp-3e60022a99685f33", "long-isopa-market"),
                ("bp-5c88cbd454785bb5", "long-isopa-production"),
                ("bp-8a9259949b6335d0", "short-isopa-market"),
                ("bp-992a7cf68b0013e2", "short-europe"),
                ("bp-a2a791528192369e", "long-europe"),
                ("bp-aee8e544886f6d9b", "long-row"),
                ("bp-f8029bdcb230c4fe", "short-row"),
            )
        ],
        pytest.param("bp-e13cda86901e7d49", "outside_foreground_scope", id="waste-steel-market-unreviewed-retirement"),
        pytest.param("bp-5628eae0217325fa", "outside_foreground_scope", id="single-stroke-unreviewed-use"),
        pytest.param("bp-4e81495c8b5f7c25", "reject", id="market-for-one-stroke-versus-two"),
        pytest.param("bp-71904dcfa254a7fe", "reject", id="rest-of-world-electric-warming"),
        pytest.param("bp-fd1205b7caae07b4", "reject", id="global-market-for-electric-warming"),
        pytest.param("bp-5521d1157c05c79b", "reject", id="helper-switches-from-sea-to-air"),
        pytest.param("bp-f66297b7077d7dc3", "reject", id="indian-bof-landfill-chromium-balance"),
        pytest.param("bp-0d24d3bfb5b8395c", "reject", id="tram-track-concrete-recycling-omitted"),
        pytest.param("bp-2d2b80140d7f768a", "outside_foreground_scope", id="liquid-ammonia-unreviewed-use"),
        pytest.param("bp-b740cb9f662ab94f", "outside_foreground_scope", id="protein-credit-unreviewed-use"),
        pytest.param("bp-8fa6bb43a07f3b4e", "outside_foreground_scope", id="manganese-sulfate-unreviewed-use"),
        pytest.param("bp-7b57882e271d26d2", "outside_foreground_scope", id="mixed-plastic-disposal-unreviewed-use"),
        pytest.param("bp-34ba86add143613d", "outside_foreground_scope", id="swiss-road-construction-unreviewed-use"),
        pytest.param("bp-20eda04218234aad", "outside_foreground_scope", id="zeolite-slurry-unreviewed-use"),
        pytest.param("bp-473d497e4a30c161", "outside_foreground_scope", id="selenium-feedstock-unreviewed-use"),
        pytest.param("bp-3aedb5762ff23e68", "outside_foreground_scope", id="inert-waste-composition-unreviewed-use"),
        pytest.param("bp-2884ba578c4664f2", "outside_foreground_scope", id="zinc-oxide-feedstock-unreviewed-use"),
        pytest.param("bp-bcad2f7b7f75c634", "reject", id="potassium-nitrate-salt-mass-to-nitrogen"),
        pytest.param("bp-b24ba882ab717e13", "reject", id="ammonium-nitrate-phosphate-changes-nutrient-ratio"),
        pytest.param("bp-f1fe23240ddc45e8", "reject", id="regional-phosphorus-mix-to-single-fertiliser"),
        pytest.param("bp-d274cc119a177d9b", "reject", id="monoammonium-phosphate-grade-difference"),
        pytest.param("bp-df15a2bca0e87173", "reject", id="organic-soybean-moisture-basis"),
        pytest.param("bp-dcebfe53e86d22de", "reject", id="delivered-palm-kernel-meal-to-mill"),
        pytest.param("bp-a6504f76e7b51c1f", "reject", id="bagasse-electricity-to-national-grid"),
        pytest.param("bp-f3a1b2d3e771711c", "reject", id="starch-cumulative-fermentation-boundary"),
        pytest.param("bp-770a13aabf4f9b10", "reject", id="beet-molasses-to-whole-beets"),
        pytest.param("bp-f851349add92ca8d", "reject", id="biodiesel-lorry-to-fleet-average"),
        pytest.param("bp-a404ac3a9fa5022c", "reject", id="ethoxylation-grade-to-ae11"),
        pytest.param("bp-24f2729d67f04011", "reject", id="rest-of-world-ethoxylation-grade-to-ae11"),
        pytest.param("bp-93122109eb8b07cc", "reject", id="glycerine-row-soybean-feed-mix-unverified"),
        pytest.param("bp-379d81e9d680b2d1", "reject", id="stalk-market-omits-irrigated-jute"),
        pytest.param("bp-851343e19719df8d", "reject", id="shavings-market-ignores-glued-timber"),
        pytest.param(
            "bp-baf6539c2cb435dc", "outside_foreground_scope", id="agricultural-tractor-market-unreviewed-use"
        ),
        pytest.param("bp-47bae6018aa8ed9d", "reject", id="agricultural-tractor-operation-to-long-haul-lorry"),
        pytest.param("bp-d12604282fb2d2ff", "reject", id="cargo-cooling-to-ordinary-freight"),
        pytest.param("bp-2e187f74681aeb13", "reject", id="frozen-barge-freight-to-road"),
        pytest.param("bp-9c499d38e80b1eb4", "reject", id="all-lorry-sizes-to-one-weight-class"),
        pytest.param("bp-830dabe2a370d5c9", "pending", id="swiss-lorry-for-brazilian-freight"),
        pytest.param("bp-7085ee0670b7d3ea", "reject", id="nitrotoluene-to-toluene"),
        pytest.param("bp-12b23b4822d314ef", "reject", id="fishing-vessel-to-stationary-generator"),
        pytest.param("bp-db280c2ea7e24d9a", "reject", id="brazilian-delivered-kerosene-to-refinery"),
        pytest.param("bp-1b6dd6da296fc949", "reject", id="diesel-market-group-to-refinery"),
        pytest.param("bp-c980781e54b85738", "reject", id="ridge-planting-to-conventional"),
        pytest.param("bp-881629da969a1724", "reject", id="ridge-planting-market-to-conventional"),
        pytest.param("bp-3ad5dd86fa355199", "reject", id="no-till-planting-to-conventional"),
        pytest.param("bp-d635d4d3d790d20b", "reject", id="no-till-planting-market-to-conventional"),
        pytest.param("bp-d0ad25c2106b2991", "reject", id="no-till-drilling-to-conventional"),
        pytest.param("bp-3b891dcb97531d0d", "reject", id="no-till-drilling-market-to-conventional"),
        pytest.param("bp-6b40aa10eebc78ab", "reject", id="asparagus-fr-nursery-to-delivered"),
        pytest.param("bp-e552415a15dda2e9", "reject", id="asparagus-row-nursery-to-delivered"),
        pytest.param("bp-dfbe906dab680ed5", "pending", id="asparagus-market-delivery-and-crown"),
        pytest.param("bp-4db920c873b5258f", "reject", id="strawberry-mixed-market-to-unheated-nursery"),
        pytest.param("bp-08343f53da322af8", "reject", id="green-asparagus-market-to-cultivation"),
        pytest.param("bp-b29bf27c32f3f2aa", "reject", id="white-asparagus-market-to-cultivation"),
        pytest.param("bp-5a7832a71391a35c", "pending", id="swiss-green-asparagus-grade-and-storage"),
        pytest.param("bp-142872ec5b1a645d", "reject", id="white-asparagus-fr-undocumented-target-grade"),
        pytest.param("bp-147f6815647188a7", "reject", id="white-asparagus-row-undocumented-target-grade"),
        pytest.param("bp-54f59fc92712b738", "reject", id="white-asparagus-cn-undocumented-target-grade"),
        pytest.param("bp-82c5f692866fdca9", "reject", id="quebec-barite-unverified-plant-grade"),
        pytest.param("bp-efd70ebe8230741e", "reject", id="row-barite-unverified-plant-grade"),
        pytest.param("bp-2226fca042c3267f", "pending", id="south-african-maize-feed-delivery"),
        pytest.param("bp-1b97cd518d39c6e5", "reject", id="swiss-2014-log-heater-vintage"),
        pytest.param("bp-e7663bf9f7fe9304", "reject", id="row-2014-log-heater-vintage"),
        pytest.param("bp-51895fa30b9f9b85", "reject", id="swiss-2014-log-boiler-vintage"),
        pytest.param("bp-9cdf00ddedae1818", "reject", id="row-2014-log-boiler-vintage"),
        pytest.param("bp-e70a2abd7edfb165", "reject", id="ethane-dominant-cracker-to-naphtha-average"),
        pytest.param("bp-6e77604ebec532a8", "outside_foreground_scope", id="copolymer-market-unreviewed-use"),
        pytest.param("bp-cfdb004f4cbee281", "reject", id="mixed-butene-thai-mixed-feed"),
        pytest.param("bp-fcefb8952c7fb2fb", "reject", id="resin-transfer-to-injection-moulding"),
        pytest.param("bp-96c94a550f560a56", "reject", id="recycled-foam-to-primary-foam"),
        pytest.param("bp-24d4ba4786e139de", "reject", id="sbr-grade-and-wastewater-unit"),
        pytest.param("bp-10bc75f676e0a9b4", "reject", id="recycled-flakes-helper-to-fleece-energy"),
        pytest.param("bp-81a681f3cf44064c", "reject", id="polypropylene-mix-to-incineration"),
        pytest.param("bp-0329b6ad1f417fd3", "reject", id="pet-collection-container-to-construction-sorting"),
        pytest.param("bp-434f170fb4106a3a", "reject", id="eaf-dust-landfill-chromium-balance"),
        pytest.param("bp-121a07b9bf0b887a", "outside_foreground_scope", id="canadian-rolling-sludge-helper-scope"),
        pytest.param("bp-0c8337f4e655b1fc", "outside_foreground_scope", id="row-rolling-sludge-helper-scope"),
        pytest.param("bp-f06cc703900ba298", "reject", id="mapochs-bof-landfill-chromium-balance"),
        pytest.param("bp-7ec4c65942aab8ac", "reject", id="coffee-beans-to-green-beans"),
        pytest.param("bp-873a146cd1f1cff2", "reject", id="geothermal-well-design"),
        pytest.param("bp-4628371ce4d1d61f", "reject", id="steel-market-drops-recovery-routing"),
        pytest.param("bp-7d1cbd89fff74546", "outside_foreground_scope", id="waste-steel-market-unreviewed-use"),
        pytest.param("bp-271bde391551d7de", "reject", id="log-volume-including-bark"),
        pytest.param("bp-3bb829d58d7b3649", "reject", id="delivered-hardwood-logs-to-roadside"),
        pytest.param("bp-aeeae707214f2a76", "reject", id="printer-service-omits-paper"),
        pytest.param("bp-571453801c5138e3", "reject", id="mixed-fluting-market-to-semichemical"),
        pytest.param("bp-3d94bf6dd62d8f21", "reject", id="kraft-pulp-bleaching-and-fibre-grade"),
        pytest.param("bp-f9ef4bec009e76cd", "reject", id="wood-ash-treatment-mix-to-landfarming"),
        pytest.param("bp-2e7ddf81cc3b0901", "outside_foreground_scope", id="plywood-without-reviewed-outdoor-grade"),
        pytest.param("bp-72626e4436bc581c", "reject", id="bark-market-helper-adds-chipping"),
        pytest.param("bp-877fd54f0e2c6050", "reject", id="ferrous-chloride-to-ferric-chloride"),
        pytest.param("bp-1001fdf1a6a2bcf1", "outside_foreground_scope", id="glacial-acetic-acid-basis"),
        pytest.param("bp-9957915a0cf41d1c", "reject", id="legacy-caustic-soda-cell-mix"),
        pytest.param("bp-31bf9327e3a0bc7b", "outside_foreground_scope", id="compressed-air-delivery-basis"),
        pytest.param("bp-dbd744f486420f56", "outside_foreground_scope", id="silica-sand-outside-reviewed-uses"),
        pytest.param("bp-5943576bea71c0de", "outside_foreground_scope", id="dolomite-outside-reviewed-biofuels"),
        pytest.param("bp-46b87a43a45c92f8", "outside_foreground_scope", id="gas-plant-outside-reviewed-biofuels"),
        pytest.param("bp-521cdbc6ec8f1e0d", "outside_foreground_scope", id="gas-furnace-outside-reviewed-biofuels"),
        pytest.param("bp-22fb05598c337210", "outside_foreground_scope", id="dry-chips-outside-reviewed-biofuels"),
        pytest.param("bp-67ec8a3692c883f5", "reject", id="compressed-air-pressure"),
        pytest.param(
            "bp-80f398e38b650c04", "outside_foreground_scope", id="merchant-hydrogen-compression-and-delivery"
        ),
        pytest.param("bp-96a0736abf7d8584", "outside_foreground_scope", id="swiss-cogeneration-heat-unreviewed-use"),
        pytest.param("bp-bd2302bb093b13bc", "reject", id="hdpe-flakes-helper-to-fleece-and-pet"),
        pytest.param("bp-bf7fa62b102a6da2", "reject", id="paperboard-helper-to-coal-tailings"),
        pytest.param("bp-ed4b9610676d0def", "reject", id="sweet-corn-to-mature-grain"),
        pytest.param("bp-2d674fadd2e2f6ad", "reject", id="maize-grain-moisture-basis"),
        pytest.param("bp-ada2fb05dd98d3b5", "reject", id="strawberry-plastic-disposal-quantity"),
        pytest.param("bp-db07ed73952d8bf7", "reject", id="strawberry-heated-swiss-water-unit"),
        pytest.param("bp-8ec42cb3567b6e5f", "reject", id="strawberry-heated-row-water-unit"),
        pytest.param("bp-a93c8cf9424d4ba0", "reject", id="bale-mass-and-wrapping"),
        pytest.param("bp-effc55a36474d7e7", "reject", id="planting-omits-starter-fertiliser-application"),
        pytest.param("bp-3b891dcb97531d0d", "reject", id="no-till-planting-service"),
        pytest.param("bp-baa9ce13e9c294d6", "reject", id="cerium-oxide-to-metallic-alloy"),
        pytest.param("bp-95b53b1a07c1aecd", "reject", id="oxide-heavy-market-to-metallic-alloy"),
        pytest.param("bp-53cae62566faa4d4", "reject", id="mixed-ingot-to-refined-gold"),
        pytest.param("bp-efbdef436b7ea53f", "reject", id="recovered-palladium-to-primary-led-supply"),
        pytest.param("bp-5e210c9bf9089846", "reject", id="zinc-coproduct-to-copper-intermediate"),
        pytest.param("bp-e9cdd018f5d75d22", "outside_foreground_scope", id="regional-palladium-market-proxy"),
        pytest.param("bp-a138001dc732d3fa", "reject", id="separative-work-to-facility-construction"),
        pytest.param("bp-fce1b7a9006ecb3c", "reject", id="single-xylene-isomer-to-mixed-xylenes"),
        pytest.param("bp-3791123404491680", "reject", id="calcium-nitrate-product-to-nitrogen-mass"),
        pytest.param("bp-1d4fe875f2a9680b", "reject", id="forestry-machine-to-telecom-equipment"),
        pytest.param("bp-18773e6a6e4e7a95", "reject", id="waterworks-construction-capacity"),
        pytest.param("bp-417260ee2d49fd3f", "reject", id="ip-core-videoconference-to-subscriber-access"),
        pytest.param("bp-6b879a30ee5b18ee", "reject", id="nonoverlapping-short-haul-distance-bands"),
        pytest.param("bp-df523400a2378de6", "reject", id="dedicated-cargo-to-belly-freight"),
        pytest.param("bp-25ba567c5cfa1540", "reject", id="mixed-cargo-aircraft-market"),
        pytest.param("bp-cc07691346d6fb0b", "reject", id="airport-construction-omits-lifetime-services"),
        pytest.param("bp-0f4ea044d8ad1b29", "reject", id="low-voltage-cogeneration-to-utility-busbar"),
        pytest.param("bp-5e7c6b4a20944271", "reject", id="subzero-cooling-to-chilled-water"),
        pytest.param("bp-f213645e93d8945d", "reject", id="foreign-gas-cogeneration-to-swiss-power-plant"),
        pytest.param("bp-c6fff7eac5f8eadc", "reject", id="liquefied-gas-target-omits-tanker-freight"),
        pytest.param("bp-6c1bfc3c83c0152f", "reject", id="south-african-heavy-fuel-oil-coal-route"),
        pytest.param("bp-333cf74abb0d212c", "reject", id="lubricating-oil-additive-grade"),
        pytest.param("bp-94a09d9a7d2e2fa9", "reject", id="row-sodium-borate-concentrate-not-mined-mineral"),
        pytest.param("bp-abf30d3b662532fb", "reject", id="us-sodium-borate-concentrate-not-mined-mineral"),
        pytest.param("bp-7ff672604adf00b7", "reject", id="european-acrylic-filler-binder-basis"),
        pytest.param("bp-c36eac320e27b89d", "reject", id="row-acrylic-filler-binder-basis"),
        pytest.param("bp-c8a821585aba5f93", "reject", id="spent-cartridge-to-printed-toner"),
        pytest.param("bp-3e43100f56430f0c", "outside_foreground_scope", id="paperboard-treatment-unreviewed-use"),
        pytest.param("bp-a441e15838352c80", "reject", id="pellet-furnace-hardware-capacity"),
        pytest.param("bp-0fb8b3de633f0025", "reject", id="floor-heat-loses-hydronic-distribution"),
        pytest.param("bp-dda11c0f2c15c6e8", "reject", id="computer-controlled-to-conventional-turning"),
        pytest.param("bp-89a34697ce114a57", "reject", id="machine-operation-to-manufacture"),
        pytest.param("bp-13efc785eaf13e7e", "reject", id="cullet-free-to-recycled-content-foam-glass"),
        pytest.param("bp-702ae5109b548b78", "outside_foreground_scope", id="acrylic-varnish-solution-basis"),
        pytest.param("bp-8645ee2451fce6c2", "reject", id="brick-market-loses-treatment-mix"),
        pytest.param("bp-9547755286ac9445", "reject", id="power-line-maintenance-to-railway-bridge"),
        pytest.param("bp-08ffba2f2849a614", "reject", id="sewer-concrete-recycling-to-landfill"),
        pytest.param("bp-a55379609518ba5a", "reject", id="drilled-pile-primary-to-recycled-aggregate"),
        pytest.param("bp-b7606642f4256898", "outside_foreground_scope", id="mixed-plastic-treatment-unreviewed-use"),
        pytest.param("bp-4f6086064bd5f383", "reject", id="solid-coke-to-coke-oven-gas"),
        pytest.param("bp-dfd2878531975448", "reject", id="building-pv-gains-public-grid"),
        pytest.param("bp-e0d6ac38699684b9", "reject", id="amorphous-silicon-to-cadmium-telluride"),
        pytest.param("bp-09e7fa3e0c240bbf", "reject", id="wood-furnace-material-disposal"),
        pytest.param("bp-22022a917d85faf3", "reject", id="mounting-components-gain-site-delivery"),
        pytest.param("bp-f37adcd3a1c722fa", "reject", id="facade-mounting-to-circuit-board-soldering"),
        pytest.param("bp-689361c6ede9febf", "reject", id="candu-to-1000-mw-light-water-reactor"),
        pytest.param("bp-b4314d883d63964b", "reject", id="reactor-fuel-market-omits-delivery"),
        pytest.param("bp-9280fe7d05b4d0e6", "reject", id="virgin-dimethyl-sulfoxide-to-solvent-recovery"),
        pytest.param("bp-0855fe43ba88e1af", "reject", id="sodium-hydrosulfide-to-sodium-arsenide"),
        pytest.param("bp-a8da93328b311e8a", "reject", id="nuclear-grade-zirconium-sponge-to-gallium"),
        pytest.param("bp-85917244dd7bfdcc", "reject", id="gadolinium-oxide-to-alumina"),
        pytest.param("bp-10aadeb3efadf22a", "reject", id="rapeseed-glycerine-reference-grade"),
        pytest.param("bp-100a3f1cc0f81374", "reject", id="pulp-sludge-market-loses-collection"),
        pytest.param("bp-e3eafa8222d4f0ad", "reject", id="permanent-grassland-gains-arable-rotation"),
        pytest.param("bp-683d6e05ea549fe7", "reject", id="shavings-market-loses-delivery"),
        pytest.param("bp-3c3b11b24c7478fa", "reject", id="synthetic-rutile-to-mined-rutile"),
        pytest.param("bp-a2a791528192369e", "reject", id="polyether-polyol-molecular-weight"),
        pytest.param("bp-87fd0ea7deb3ec13", "reject", id="foaming-agent-to-expansion-service"),
        pytest.param("bp-81ec656e43c4e395", "reject", id="larger-methane-recovery-digester-to-smaller-plant"),
        pytest.param("bp-4433b0151d6fc8e4", "outside_foreground_scope", id="low-level-waste-repository-haul"),
        pytest.param("bp-049d986e84e0bcff", "reject", id="delivered-butanol-to-factory-gate"),
        pytest.param("bp-55c632e7077bb9d9", "reject", id="named-dead-sea-brine-not-matched"),
        pytest.param("bp-5671484beab0c73f", "reject", id="cold-pressed-cake-to-solvent-extracted-meal"),
        pytest.param("bp-72a3e49fc5a9d8c7", "reject", id="packaging-board-reference-grade"),
        pytest.param("bp-dcae5ed875d56036", "reject", id="dense-hou-to-light-solvay-soda"),
        pytest.param("bp-4481f93f7be0c215", "reject", id="electricity-attribute-mix-to-physical-grid"),
        pytest.param("bp-023f7765de659691", "outside_foreground_scope", id="unreviewed-congolese-industrial-grid"),
        pytest.param("bp-9933159c82121682", "reject", id="dismantled-electronics-market-freight"),
        pytest.param("bp-625500b8ac93c30a", "reject", id="cooling-tower-landfill-market-loses-collection"),
        pytest.param("bp-a9a94478dd0ce084", "reject", id="high-speed-track-loses-lifecycle-stages"),
        pytest.param("bp-e1e9b2785ec13107", "reject", id="dry-screed-to-cured-floor"),
        pytest.param("bp-d507a39992b3b5f1", "pending", id="global-barley-seed-moisture"),
        pytest.param("bp-1824e49db175bc6e", "outside_foreground_scope", id="reinforcement-steel-sorting-freight"),
        pytest.param("bp-42192a588e3c87ba", "reject", id="calcium-nitrate-plant-to-fertiliser-nitrogen"),
        pytest.param("bp-ac280b60e4d953bf", "reject", id="ferrochromium-55-to-68-percent"),
        pytest.param("bp-3f2306d42e4ea3b9", "reject", id="pv-electrical-installation-capacity"),
        pytest.param("bp-4b5463088eceb034", "outside_foreground_scope", id="acrylic-binder-wet-mass-to-active-basis"),
        pytest.param("bp-7ff672604adf00b7", "pending", id="acrylic-filler-solids-basis"),
        pytest.param("bp-29fc79a3a4f85e0d", "reject", id="offset-ink-gains-carrier-oil"),
        pytest.param("bp-205c5c0f21315d1f", "reject", id="whey-protein-concentrate-loses-delivery"),
        pytest.param("bp-518c921b0044e8a2", "reject", id="mechanical-oil-purification-gains-esterification"),
        pytest.param("bp-72b9cab2b9e8e400", "reject", id="aerated-block-different-density-and-recipe"),
        pytest.param(
            "bp-a0ab98820bad5589", "outside_foreground_scope", id="radioactive-waste-market-loses-treatment-routes"
        ),
        pytest.param("bp-3b97f3203fd133fc", "outside_foreground_scope", id="delivered-ae3-market-stays-scoped"),
        pytest.param("bp-d9aed37a6d25789d", "reject", id="ae-over-20-to-ae3"),
        pytest.param("bp-3b242b7a01d7508e", "reject", id="quebec-network-loses-medium-voltage"),
        pytest.param("bp-2b66618ff0c10885", "reject", id="photovoltaic-import-to-generic-grid-import"),
        pytest.param("bp-a46ed29e0244d02e", "pending", id="wired-mouse-overseas-freight-scope"),
    ],
)
@pytest.mark.parametrize("kind", ["technosphere", "substitution"])
def test_unreviewed_and_rejected_links_cannot_borrow_policy_approval(rule_id, disposition, kind):
    selected = rule(rule_id)
    original = foreground(
        {**rule(REVIEWED)["source"], "amount": 3, "type": "technosphere"},
        {**selected["source"], "amount": 2, "type": kind},
    )
    saved = original.data
    approval = compatibility_rule_fingerprint(
        load_uvek_technosphere_resource(), "replace", selected, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
    )
    policy = replace(
        MigrationPolicy.permissive(),
        approved_compatibility_rules=(approval,),
        validate_source=False,
        validate_target=False,
    )
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert not result.succeeded and result.value is original
    assert result.value.data == saved and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.path, finding.details["rule_id"], finding.details["disposition"]) == (
        "datasets[0].exchanges[2]",
        rule_id,
        disposition,
    )


@pytest.mark.parametrize("stale_field", ["fingerprint", "source", "target"])
def test_a_stale_review_blocks_the_supplier(monkeypatch, stale_field):
    ledger = uvek_quality.load_uvek_quality_review()
    decision = ledger["decisions"][REVIEWED].copy()
    if stale_field == "fingerprint":
        decision["fingerprint"] = "0" * 64
    else:
        witnesses = decision["witnesses"].copy()
        witnesses[stale_field] = {**witnesses[stale_field], "identity": ("another supplier", "service", "CH", "unit")}
        decision["witnesses"] = witnesses
    monkeypatch.setattr(uvek_quality, "load_uvek_quality_review", lambda: {"decisions": {REVIEWED: decision}})
    original = foreground({**rule(REVIEWED)["source"], "amount": 2, "type": "technosphere"})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original
    assert any(issue.details.get("disposition") == "stale" for issue in result.report.issues)


def test_unresolved_supplier_reports_its_exact_reference_review(monkeypatch):
    rule_id = "bp-ae3a127d0bb53da7"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"].copy()
    decisions.pop(rule_id)
    monkeypatch.setattr(uvek_quality, "load_uvek_quality_review", lambda: {"decisions": decisions})
    original = foreground({**rule(rule_id)["source"], "amount": 2, "type": "technosphere"})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded
    assert result.value is original
    finding = next(issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked")
    assert finding.details["disposition"] == "unresolved"
    assert "No reference-flow sign decision for the exact source profile" in finding.message


def test_allocated_starch_and_acids_preserve_evidence_boundaries():
    families = {
        "allocated citric acid inventory is not standalone maize starch",
        "specific formic acid coproduct is not a merchant production mix",
        "generic hydrochloric acid is not the fluorochemical acid coproduct",
    }
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    blocked = {key for key, decision in decisions.items() if decision.get("family") in families}
    assert len(blocked) == 12
    approved = ("bp-95b184c1199be57d", "bp-470d1f0c38698c77", "bp-f6cd236a45bc3568", "bp-deed36b4058b75f3")
    inputs = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount}
        for key, amount in zip(approved, (1, 2, -3, 4))
    ]
    doc = foreground(*inputs)
    before = deepcopy(doc.data)
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    assert doc.data == before and len(result.value.data) == 1
    assert [(e["name"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        ("Maize starch, at plant", "kilogram", 1),
        ("Formic acid from methyl formate, at plant", "kilogram", 2),
        ("Hydrochloric acid, 30% in H2O, at plant", "kilogram", -3),
        ("Hydrochloric acid, 30% in H2O, at plant", "kilogram", 4),
    ]
    mixed = foreground(*inputs, *({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in sorted(blocked)))
    before = deepcopy(mixed.data)
    rejected = execute_background_migration(mixed, TARGET, catalog, policy)
    assert not rejected.succeeded and rejected.value is mixed and mixed.data == before and not rejected.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in rejected.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(blocked, "reject")


def test_wood_and_paper_production_proxy_does_not_unlock_delivery_or_specific_fluting():
    approved = ("bp-668b901d7b92144a", "bp-b79132ee101803fa", "bp-e49a9159d6423b61")
    blocked = ("bp-b8b50c313102b2b0", "bp-e4d4800393cc4ac6", "bp-34676806b7a9ff83", "bp-70333e5d80e40fb3")
    inputs = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount}
        for key, amount in zip(approved, (1.25, 2, 3))
    ]
    doc = foreground(*inputs)
    original = deepcopy(doc.data)
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    assert doc.data == original and len(result.value.data) == 1
    assert [(x["name"], x["location"], x["unit"], x["amount"]) for x in result.value.data[0]["exchanges"][1:]] == [
        ("Glued laminated timber, average glue mix, at plant", "RER", "cubic meter", 1.25),
        ("Corrugated board base paper, testliner, at plant", "RER", "kilogram", 2),
        ("Corrugated board base paper, testliner, at plant", "RER", "kilogram", 3),
    ]
    mixed = foreground(*inputs, *({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in blocked))
    before = deepcopy(mixed.data)
    rejected = execute_background_migration(mixed, TARGET, catalog, policy)
    assert not rejected.succeeded and rejected.value is mixed and mixed.data == before and not rejected.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in rejected.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(blocked, "reject")


def test_vinyl_chloride_markets_pass_through_but_mixed_supply_is_not_one_plant():
    approved = ("bp-00cd528cea13eebe", "bp-5aeff3ecf756c5ce", "bp-7fcae938f811ff71", "bp-9fd8856f6a365bc0")
    blocked = ("bp-1136c40ea1065437", "bp-9b93f2d3584ae3c7")
    inputs = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount}
        for key, amount in zip(approved, (1, 2, 3, 4))
    ]
    doc = foreground(*inputs)
    original = deepcopy(doc.data)
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    assert doc.data == original and len(result.value.data) == 1
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        ("Vinyl chloride, at plant", "RER", "kilogram", i) for i in range(1, 5)
    ]
    mixed = foreground(*inputs, *({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in blocked))
    original = deepcopy(mixed.data)
    rejected = execute_background_migration(mixed, TARGET, catalog, policy)
    assert not rejected.succeeded and rejected.value is mixed and mixed.data == original and not rejected.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in rejected.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(blocked, "reject")


def test_zircon_sand_preserves_mass_without_approving_the_integrated_or_delivered_routes():
    approved = ("bp-79edc5f9eb89a0eb", "bp-4b5fb0c83206fbf1")
    blocked = ("bp-e91e481299b57472", "bp-ea3aedf71e1949d6", "bp-a8da93328b311e8a")
    inputs = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount}
        for key, amount in zip(approved, (1.25, -2.5))
    ]
    doc = foreground(*inputs)
    before = deepcopy(doc.data)
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    assert doc.data == before and len(result.value.data) == 1
    assert [(x["name"], x["location"], x["unit"], x["amount"]) for x in result.value.data[0]["exchanges"][1:]] == [
        ("Zircon, 50% zirconium, at plant", "AU", "kilogram", 1.25),
        ("Zircon, 50% zirconium, at plant", "AU", "kilogram", -2.5),
    ]
    mixed = foreground(*inputs, *({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in blocked))
    before = deepcopy(mixed.data)
    rejected = execute_background_migration(mixed, TARGET, catalog, policy)
    assert not rejected.succeeded and rejected.value is mixed and mixed.data == before and not rejected.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in rejected.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(blocked, "reject")


def test_exact_sulfate_and_dolomite_production_preserve_signed_kilograms():
    keys = ("bp-61027fe0527d5950", "bp-3140d15674640776")
    amounts = (-2.5, 1.25)
    doc = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, amount in zip(keys, amounts))
    )
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    assert doc.data == before and len(result.value.data) == 1
    assert [(x["name"], x["location"], x["unit"], x["amount"]) for x in result.value.data[0]["exchanges"][1:]] == [
        ("Sodium sulphate, from natural sources, at plant", "RER", "kilogram", -2.5),
        ("Dolomite, at plant", "RER", "kilogram", 1.25),
    ]


def test_waste_outputs_and_finished_boxes_do_not_adopt_unrelated_products():
    families = {
        "sewage sludge is not dry wood or mineral product",
        "finished corrugated box is not base paper",
        "industrial ash is not the proposed fuel or different ash",
        "discarded equipment is not new plant construction",
        "discarded material is not the proposed product or stock",
    }
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    keys = {key for key, decision in decisions.items() if decision.get("family") in families}
    assert len(keys) == 19
    doc = foreground(
        *(
            {
                **rule(key)["source"],
                "type": "technosphere",
                "amount": 2 * decisions[key]["witnesses"]["source"]["reference_outputs"][0][0],
            }
            for key in sorted(keys)
        )
    )
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == before and not result.report.changes
    findings = {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert findings == dict.fromkeys(keys, "reject")


def test_exact_rejections_report_why_no_reference_sign_can_make_the_pair_usable():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    kiln = {
        key
        for key, decision in decisions.items()
        if decision.get("family") == "cement kiln waste acceptance is not product supply"
    }
    grid = {"bp-13e01da40d1788b2", "bp-a421df50d034f3d3"}
    assert len(kiln) == 21
    doc = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": -2 if key in kiln else 2}
            for key in sorted(kiln | grid)
        )
    )
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    findings = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert set(findings) == kiln | grid
    assert all(issue.details["disposition"] == "reject" for issue in findings.values())
    assert "lacks geothermal generation" in findings["bp-13e01da40d1788b2"].message
    assert "national generation mix" in findings["bp-a421df50d034f3d3"].message
    assert doc.data == original


def test_medium_voltage_grid_rejections_preserve_the_requested_geography():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    national = {
        key
        for key, decision in decisions.items()
        if decision.get("family") == "national medium-voltage grid is not a global average"
    }
    canada = "bp-2421dac185e1c9c1"
    assert len(national) == 22
    keys = national | {canada}
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in sorted(keys)))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and doc.data == original and not result.report.changes
    findings = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert set(findings) == keys
    assert all(finding.details["disposition"] == "reject" for finding in findings.values())
    assert "excludes the Quebec market" in findings[canada].message
    assert all("global electricity mix" in findings[key].message for key in national)


@pytest.mark.parametrize("altered", [{"fingerprint": "0" * 64}, {"disposition": "keep"}])
def test_unresolved_sign_does_not_run_even_with_an_incompatible_quality_decision(monkeypatch, altered):
    key = "bp-13e01da40d1788b2"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][key]
    monkeypatch.setattr(uvek_quality, "load_uvek_quality_review", lambda: {"decisions": {key: {**decision, **altered}}})
    doc = foreground({**rule(key)["source"], "amount": 2, "type": "technosphere"})
    outcome = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not outcome.succeeded and outcome.value is doc and not outcome.report.changes
    assert any(issue.details.get("disposition") == "unresolved" for issue in outcome.report.issues)


def test_rejected_identity_can_be_owned_by_the_foreground():
    owned = rule(REJECTED)["source"]
    original = foreground({**owned, "amount": 1, "type": "technosphere"})
    data = original.data
    data.append({**owned, "exchanges": [{**owned, "amount": 1, "type": "production"}]})
    original = original.replace(data=data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert result.value.data == original.data


def test_delivered_electricity_does_not_approve_the_voltage_transformation_stage():
    delivered = rule("bp-67f651b7065701f4")["source"]
    transformation = rule("bp-15d716cf630b204c")["source"]
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    catalog = PackageCatalogProvider()
    approved = foreground({**delivered, "type": "technosphere", "amount": 5})
    converted = execute_background_migration(approved, TARGET, catalog, policy)
    assert converted.succeeded, converted.report.to_json()
    exchange = converted.value.data[0]["exchanges"][1]
    assert (exchange["name"], exchange["location"], exchange["amount"]) == (
        "Electricity, medium voltage, at grid",
        "CH",
        5,
    )

    original = foreground(
        {**delivered, "type": "technosphere", "amount": 5},
        {**transformation, "type": "technosphere", "amount": 5},
    )
    blocked = execute_background_migration(original, TARGET, catalog, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is original and not blocked.report.changes
    (finding,) = [issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == "reject"
    assert "network and direct releases" in finding.message


def test_reviewed_ash_treatment_preserves_demand_and_credit_direction():
    supplier = rule("bp-51d81216209fa5bb")["source"]
    original = foreground(
        {**supplier, "type": "technosphere", "amount": -3},
        {**supplier, "type": "technosphere", "amount": 2},
    )
    result = execute_background_migration(
        original,
        TARGET,
        PackageCatalogProvider(),
        MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=PolicyAction.WARN),
    )
    assert result.succeeded, result.report.to_json()
    assert [
        (exchange["name"], exchange["location"], exchange["amount"])
        for exchange in result.value.data[0]["exchanges"][1:]
    ] == [
        ("Disposal, hard coal ash, 0% water, to residual material landfill", "DE", 3),
        ("Disposal, hard coal ash, 0% water, to residual material landfill", "DE", -2),
    ]
    assert [exchange["amount"] for exchange in original.data[0]["exchanges"][1:]] == [-3, 2]


def test_reviewed_ash_market_keeps_landfill_and_freight():
    supplier = rule("bp-5b02d925a202b1f5")["source"]
    original = foreground(
        {**supplier, "type": "technosphere", "amount": -3},
        {**supplier, "type": "technosphere", "amount": 2},
    )
    result = execute_background_migration(
        original,
        TARGET,
        PackageCatalogProvider(),
        MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=PolicyAction.WARN),
    )
    assert result.succeeded, result.report.to_json()
    parent, market = result.value.data
    assert [(exc["name"], exc["amount"]) for exc in parent["exchanges"][1:]] == [
        (market["name"], 3),
        (market["name"], -2),
    ]
    _, landfill, freight = market["exchanges"]
    assert (landfill["name"], landfill["location"], landfill["amount"]) == (
        "Disposal, hard coal ash, 0% water, to residual material landfill",
        "DE",
        1,
    )
    assert (freight["name"], freight["unit"]) == ("Transport, freight, lorry, fleet average", "ton kilometer")
    assert freight["amount"] > 0


def test_reviewed_tailings_preserve_the_treatment_and_signed_quantity():
    coal_market = rule("bp-688a3e2e64af8792")["source"]
    offsite_market = rule("bp-6ebc0285d15772a7")["source"]
    coal_gate = rule("bp-222d3477b15715aa")["source"]
    original = foreground(
        {**coal_market, "type": "technosphere", "amount": -3},
        {**offsite_market, "type": "technosphere", "amount": -2},
        {**coal_gate, "type": "technosphere", "amount": -1.5},
    )
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    _, coal, offsite, gate = parent["exchanges"]
    assert (coal["name"], coal["amount"], coal["unit"]) == (helper["name"], 3, "kilogram")
    assert (gate["input"], gate["amount"], gate["unit"]) == (coal["input"], 1.5, "kilogram")
    assert (offsite["name"], offsite["amount"], offsite["unit"]) == (
        "Disposal, non-sulfidic tailings, off-site",
        2,
        "kilogram",
    )
    _, impoundment, indicator = helper["exchanges"]
    assert (impoundment["name"], impoundment["amount"], impoundment["unit"]) == (
        "Disposal, tailings from hard coal milling, in impoundment",
        1,
        "kilogram",
    )
    assert (indicator["name"], tuple(indicator["categories"]), indicator["unit"], indicator["amount"]) == (
        "Hazardous waste disposed",
        ("inventory indicator", "waste"),
        "kilogram",
        1,
    )
    assert not {loss.code for loss in result.report.losses} - {"migration.heuristic_mapping"}
    assert [exchange["amount"] for exchange in original.data[0]["exchanges"][1:]] == [-3, -2, -1.5]


def test_coal_slurry_warns_when_only_its_reporting_counter_is_unavailable():
    class WithoutDisposalCounter(PackageCatalogProvider):
        def load_biosphere(self, profile):
            catalog = super().load_biosphere(profile)
            identities = {identity for identity in catalog.identities if identity[0] != "Hazardous waste disposed"}
            return replace(
                catalog,
                identities=identities,
                references={key: value for key, value in catalog.references.items() if key in identities},
                digest="",
            )

    source = rule("bp-688a3e2e64af8792")["source"]
    original = foreground({**source, "type": "technosphere", "amount": -2})
    result = execute_background_migration(original, TARGET, WithoutDisposalCounter(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert parent["exchanges"][1]["amount"] == 2
    _, impoundment = helper["exchanges"]
    assert (impoundment["name"], impoundment["amount"], impoundment["unit"]) == (
        "Disposal, tailings from hard coal milling, in impoundment",
        1,
        "kilogram",
    )
    (omission,) = [loss for loss in result.report.losses if loss.code != "migration.heuristic_mapping"]
    assert omission.code == "migration.recipe_input_omission"
    assert omission.details["source_exchange"]["name"] == "Hazardous waste disposed"
    assert original.data[0]["exchanges"][1]["amount"] == -2


@pytest.mark.parametrize("rule_id", ["bp-b0496dbb6ecc1442", "bp-15878bf2f6151f5c"], ids=["market", "producer"])
def test_reviewed_glider_treatment_preserves_waste_demand(rule_id):
    supplier = rule(rule_id)["source"]
    original = foreground({**supplier, "type": "technosphere", "amount": -2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    _, exchange = dataset["exchanges"]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        "Disposal, glider, for passenger car",
        "RER",
        "kilogram",
        2,
    )
    assert original.data[0]["exchanges"][1]["amount"] == -2


@pytest.mark.parametrize(
    "rule_id, target_name, location",
    [
        ("bp-d03775d3fcbee4f5", "Discharge, produced water, offshore", "OCE"),
        ("bp-156b72bc4da504a7", "Discharge, produced water, offshore", "OCE"),
        ("bp-0f456a31d11c9c67", "Discharge, produced water, onshore", "GLO"),
        ("bp-66dd88eee9909069", "Discharge, produced water, onshore", "GLO"),
    ],
    ids=["offshore-market", "offshore-treatment", "onshore-market", "onshore-treatment"],
)
def test_reviewed_produced_water_preserves_receiving_environment(rule_id, target_name, location):
    supplier = rule(rule_id)["source"]
    original = foreground({**supplier, "type": "technosphere", "amount": -2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    _, discharge = dataset["exchanges"]
    assert (discharge["name"], discharge["location"], discharge["unit"], discharge["amount"]) == (
        target_name,
        location,
        "kilogram",
        2,
    )
    assert original.data[0]["exchanges"][1]["amount"] == -2


@pytest.mark.parametrize("amount", [-2, 2])
@pytest.mark.parametrize(
    "rule_id,target_name",
    [
        ("bp-b656a3a902368ef7", "Disposal, building, concrete gravel, to sorting plant"),
        ("bp-55e0e197b736ad20", "xx Disposal, building, plaster-cardboard sandwich, to sorting plant"),
        ("bp-1b73b04ee979ad9d", "Disposal, wood pole, chrome preserved, 20% water, to municipal incineration"),
        ("bp-13a532f36bfb8290", "Disposal, refinery sludge, 89.5% water, to hazardous waste incineration"),
        ("bp-1bf35cb1c8a899c7", "Disposal, building, mineral wool, to sorting plant"),
        ("bp-d3684a537568321a", "Disposal, nickel smelter slag, 0% water, to residual material landfill"),
        ("bp-87f7a46df5981dc9", "Disposal, building, concrete, not reinforced, to final disposal"),
        ("bp-2aeaefc49dde9a0b", "Disposal, gypsum, 19.4% water, to construction waste landfill"),
        ("bp-687ccd7b06d73001", "Disposal, bilge oil, 90% water, to hazardous waste incineration"),
        ("bp-0a57fa3ccc093cf0", "Disposal, wood untreated, 20% water, to municipal incineration"),
        ("bp-7e1ef4016690a274", "Disposal, wood ash mixture, pure, 0% water, to municipal incineration"),
        ("bp-798954a60c5e190c", "Disposal, wood ash mixture, pure, 0% water, to sanitary landfill"),
        ("bp-115dd18b7dc707e3", "Disposal, building, bulk iron (excluding reinforcement), to sorting plant"),
        ("bp-5b6f9886ecb3d8f3", "Disposal, building, polystyrene isolation, flame-retardant, to final disposal"),
        ("bp-0f624ffbe92367f6", "Disposal, solvents mixture, 16.5% water, to hazardous waste incineration"),
        ("bp-f21a6d77f5c0d093", "Disposal, residue from cooling tower, 30% water, to sanitary landfill"),
        ("bp-f16b1aa32024d3a7", "Disposal, building, reinforcement steel, to recycling"),
        ("bp-708cfedb8dc19e10", "Disposal, ash from deinking sludge, 0% water, to residual material landfill"),
        ("bp-9d173554cd8a7996", "xx Disposal, building, reinforced plaster board, to recycling"),
        ("bp-492cef130b4e5ea8", "Disposal, building wood, chrome preserved, 20% water, to municipal incineration"),
        pytest.param(
            "bp-2eca6c7e519317e0",
            "Disposal, residues Na-dichromate prod., 0% water, to residual material landfill",
            id="dichromate-residue-at-gate",
        ),
        pytest.param(
            "bp-ce66c7a05f19c1c2",
            "Disposal, antifreezer liquid, 51.8% water, to hazardous waste incineration",
            id="antifreeze-signed-reference",
        ),
        pytest.param(
            "bp-ea7222dbcc12a502",
            "Disposal, building, mineral plaster, to sorting plant",
            id="mineral-plaster-sorting",
        ),
        pytest.param(
            "bp-afa16d37809b2f2f",
            "Disposal, anion exchange resin f. water, 50% water, to municipal incineration",
            id="anion-resin-ordinary-incineration",
        ),
        pytest.param(
            "bp-825213d4e963d32d",
            "xx Disposal, catalyst for EDC production, 0% water, to hazardous waste incineration",
            id="oxychlor-catalyst-incineration",
        ),
    ],
)
def test_reviewed_swiss_treatment_preserves_waste_demand_and_credit(rule_id, target_name, amount):
    supplier = rule(rule_id)["source"]
    original = foreground({**supplier, "type": "technosphere", "amount": amount})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    _, exchange = dataset["exchanges"]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        target_name,
        "CH",
        "kilogram",
        -amount,
    )
    assert original.data[0]["exchanges"][1]["amount"] == amount


def test_swiss_nickel_slag_market_keeps_collection_and_landfill():
    key = "bp-b0dad359a20fa310"
    provider = PackageCatalogProvider()
    exchange = {**rule(key)["source"], "type": "technosphere", "amount": -2.5}
    original = foreground(exchange)
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, provider, MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    migrated, helper = result.value.data
    out = migrated["exchanges"][1]
    assert (out["name"], out["amount"], out["location"], out["unit"]) == (
        helper["name"],
        2.5,
        "CH",
        "kilogram",
    )
    inputs = [e for e in helper["exchanges"] if e["type"] == "technosphere"]
    assert [(e["name"], e["location"], e["amount"], e["unit"]) for e in inputs] == [
        ("Disposal, nickel smelter slag, 0% water, to residual material landfill", "CH", 1, "kilogram"),
        ("Transport, freight, lorry, 16t-32t gross weight, fleet average", "CH", 0.05, "ton kilometer"),
    ]
    assert {e["type"] for e in helper["exchanges"]} == {"production", "technosphere"}


def test_swiss_bicycle_disposal_does_not_replace_unmanaged_plastic_waste_fates():
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    cases = {
        "bp-de84221d332291a6": "Disposal, bicycle",
        "bp-ded39ca2094d51fd": "Disposal, electric bicycle",
    }
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    owner = decisions[next(iter(cases))]["foregrounds"][0]
    assert all(owner in decisions[key]["foregrounds"] for key in cases)
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    exchanges = [
        {**rule(key)["source"], "type": "technosphere", "amount": -amount}
        for key, amount in zip(cases, (0.25, 0.5), strict=True)
    ]
    doc = foreground().replace(
        data=[{**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, *exchanges]}]
    )
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (migrated,) = result.value.data
    assert [(e["name"], e["amount"], e["unit"]) for e in migrated["exchanges"][1:]] == [
        (name, amount, "unit") for name, amount in zip(cases.values(), (0.25, 0.5), strict=True)
    ]

    rejected = ("bp-763cab791ff01d83", "bp-8673ebb728ff775b", "bp-b98e5c61de4776a2", "bp-df8b334ac142b893")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -2} for key in rejected))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == original
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"]: issue.details["disposition"] for issue in blocked} == dict.fromkeys(
        rejected, "reject"
    )
    assert all("open dumping and open burning" in issue.message for issue in blocked)


def test_bicycle_manufacturing_helper_preserves_the_scooters_separate_retirement():
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    key = "bp-276764d654b95632"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (scooter,) = decisions[key]["foregrounds"]
    glider = {**rule(key)["source"], "type": "technosphere", "amount": 7 / 17}
    retirement = {**rule("bp-de84221d332291a6")["source"], "type": "technosphere", "amount": -7 / 17}

    def document(owner, *exchanges):
        identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
        return foreground().replace(
            data=[
                {
                    **identity,
                    "code": owner["code"],
                    "exchanges": [{**identity, "type": "production", "amount": 1}, *exchanges],
                }
            ]
        )

    original = document(scooter, glider, retirement)
    result = execute_background_migration(original, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert [e["amount"] for e in parent["exchanges"][1:]] == [7 / 17, 7 / 17]
    assert parent["exchanges"][2]["name"] == "Disposal, bicycle"
    assert [(e["name"], e["amount"]) for e in helper["exchanges"][1:]] == [
        ("Bicycle, at regional storage", 1),
        ("Transport, freight, lorry, fleet average", -17),
        ("Transport, transoceanic freight ship", -221),
    ]

    urban = {
        "identity": ["bicycle, conventional, urban", "Bicycle, conventional, urban", "CH", "unit"],
        "code": "c755317d828a5a14c776cc2b05d8cfe0",
    }
    rejected = ("bp-a638629702d918dd", "bp-9cb2c0cf964c7b3c")
    cases = (
        (document(urban, glider), {key: "outside_foreground_scope"}),
        (
            foreground(*({**rule(k)["source"], "type": "technosphere", "amount": 1} for k in rejected)),
            dict.fromkeys(rejected, "reject"),
        ),
    )
    for doc, expected in cases:
        before = deepcopy(doc.data)
        result = execute_background_migration(doc, TARGET, provider, policy)
        assert not result.succeeded and result.value is doc and not result.report.changes
        assert doc.data == before
        assert {
            issue.details["rule_id"]: issue.details["disposition"]
            for issue in result.report.issues
            if issue.code == "migration.uvek_supplier_quality_blocked"
        } == expected


def test_clic_tram_construction_does_not_authorize_bundled_retirement():
    key = "bp-c2a34c50c9124a25"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    alternative = decisions[key]["recipe_alternative"]
    track = {**rule(key)["source"], "type": "technosphere", **alternative["exchange_match"]}
    (owner,) = alternative["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    assert identity["name"] == "tram, electric"
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()

    def document(*exchanges):
        return foreground().replace(
            data=[
                {
                    **identity,
                    "code": owner["code"],
                    "exchanges": [{**identity, "type": "production", "amount": 1}, *exchanges],
                }
            ]
        )

    result = execute_background_migration(document(track), TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    migrated, helper = result.value.data
    e = migrated["exchanges"][1]
    assert (e["name"], e["location"], e["unit"], e["amount"]) == (helper["name"], "CH", "meter-year", 0.00456)
    assert [(e["name"], e["amount"]) for e in helper["exchanges"] if e["type"] == "technosphere"] == [("Tram track", 1)]
    assert [(e["name"], e["unit"], e["amount"]) for e in helper["exchanges"] if e["type"] == "biosphere"] == [
        ("Occupation, traffic area, road network", "square meter-year", 6.5),
        ("Transformation, from unspecified", "square meter", 0.0065),
        ("Transformation, to traffic area, road network", "square meter", 0.0065),
    ]

    unknown = execute_background_migration(foreground(track), TARGET, provider, policy)
    assert not unknown.succeeded
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in unknown.report.issues)
    changed = execute_background_migration(document({**track, "amount": 0.005}), TARGET, provider, policy)
    assert not changed.succeeded
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in changed.report.issues)

    end = {"bp-5920efd4e10aa362": 2.06, "bp-d8a8e649a6b280a0": -0.00456}
    original = document(track, *({**rule(k)["source"], "type": "technosphere", "amount": a} for k, a in end.items()))
    before = deepcopy(original.data)
    blocked = execute_background_migration(original, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is original and not blocked.report.changes
    assert original.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(end, "reject")


def test_swiss_videoconference_hours_keep_ordinary_and_certified_electricity_separate():
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    approved = ("bp-4e233d554a5f66fd", "bp-f83214bb46d6a4c7")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 3} for key in approved))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, [issue.code for issue in result.report.issues]
    assert doc.data == original
    parent, *helpers = result.value.data
    assert len(helpers) == 2
    assert [(e["unit"], e["amount"]) for e in parent["exchanges"][1:]] == [("hour", 3), ("hour", 3)]
    links = {}
    for helper in helpers:
        prod, native = helper["exchanges"]
        assert (helper["unit"], prod["type"], prod["amount"]) == ("hour", "production", 1)
        assert (native["type"], native["unit"], native["amount"]) == ("technosphere", "year", 1)
        links[helper["reference product"]] = native["name"]
    basic = "operation, computer, laptop, videoconference"
    assert links == {
        basic: "xx Videoconference, laptop, participant",
        basic + ", electricity from renewable energy products": (
            "xx Videoconference, laptop, participant, certified electricity mix"
        ),
    }

    rejected = ("bp-1e54d18ae4070d34", "bp-2eee3c4742d29fb9", "bp-ae1ca6373c9e3cd6", "bp-36ce0d392fac025e")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 3} for key in rejected))
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert not result.succeeded and result.value is doc and not result.report.changes
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"]: issue.details["disposition"] for issue in blocked} == dict.fromkeys(
        rejected, "reject"
    )


def test_fava_moisture_and_virgin_glass_require_matching_reference_basis():
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    approved = ("bp-ccd427a85b80414b", "bp-44e02e4e60488a5b", "bp-78f4ab87cde39af1", "bp-b4b77762d1223684")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in approved))
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, [issue.code for issue in result.report.issues]
    assert [(e["name"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        (rule(key)["target"]["name"], "kilogram", 2.5) for key in approved
    ]

    glass = ("bp-09f73e428070a640", "bp-0d9d11e8624b9285", "bp-65d8d6d4f01be10f")
    beans = ("bp-208792e019e59d13", "bp-ba1b590970380813", "bp-d2eed8d56fc802f9", "bp-f58f7c04c395f2cb")
    rejected = (*glass, *beans)
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in rejected))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == original
    blocked = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert set(blocked) == set(rejected)
    assert all(issue.details["disposition"] == "reject" for issue in blocked.values())
    assert all("made without cullet" in blocked[key].message for key in glass)
    assert all("does not preserve the documented dry mass" in blocked[key].message for key in beans)


def test_cumenesulfonate_does_not_map_to_inorganic_salts():
    rejected = ("bp-b754156ec9e348cf", "bp-88c1df5f9a354646", "bp-f51f76c3f274816c")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.0002} for key in rejected))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == original
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"]: issue.details["disposition"] for issue in blocked} == dict.fromkeys(
        rejected, "reject"
    )
    assert all("different inorganic salt" in issue.message for issue in blocked)


def test_south_china_lead_adhesive_approval_is_limited_to_the_archived_purchase():
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    rule_id = "bp-991fb6828df58d00"
    identity = {
        "name": "lead production and refining, in south china",
        "reference product": "lead, refined",
        "location": "CN",
        "unit": "kilogram",
    }
    purchase = {**rule(rule_id)["source"], "type": "technosphere", "amount": 0.0004}
    owner = {
        **identity,
        "code": "rawclic-reviewed-0298",
        "exchanges": [{**identity, "type": "production", "amount": 1}, purchase],
    }
    doc = foreground().replace(data=[owner])
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, [issue.code for issue in result.report.issues]
    assert doc.data == original
    (converted,) = result.value.data
    _, exchange = converted["exchanges"]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        "Adhesive for metals, at plant",
        "DE",
        "kilogram",
        0.0004,
    )

    changed_dose = {**owner, "exchanges": [owner["exchanges"][0], {**purchase, "amount": 0.0005}]}
    for unreviewed in ({**owner, "code": "other-consumer"}, changed_dose):
        blocked_doc = doc.replace(data=[unreviewed])
        blocked = execute_background_migration(blocked_doc, TARGET, provider, policy)
        assert not blocked.succeeded and blocked.value is blocked_doc and not blocked.report.changes
        assert any(issue.details.get("rule_id") == rule_id for issue in blocked.report.issues)


def test_integrated_catch_crop_does_not_gain_a_mineral_nitrogen_application():
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    approved = {
        "bp-dfb682a195a7c888": "Green manure organic, until January",
        "bp-6fedf493a5a0c9a2": "xx Green manure organic, until February",
        "bp-b1ddc8812857eefc": "Green manure organic, until march",
        "bp-a73332a5d192df3e": "Green manure organic, until April",
    }
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.2} for key in approved))
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, [issue.code for issue in result.report.issues]
    assert [(e["name"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        (name, "hectare", 0.2) for name in approved.values()
    ]

    rejected = ("bp-ca3c48ad4e2ac0e2", "bp-312bc7f9b3beeca6", "bp-504011c7d5a3375d", "bp-0e46da927a5b2e42")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.2} for key in rejected))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == original
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"]: issue.details["disposition"] for issue in blocked} == dict.fromkeys(
        rejected, "reject"
    )
    assert all("no direct mineral fertiliser" in issue.message for issue in blocked)


def test_forestry_harvester_keeps_productive_hours_without_converting_the_native_year_label():
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    approved = ("bp-6d6e837c0489598c", "bp-d8128bf0bdda00ba")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in approved))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, [issue.code for issue in result.report.issues]
    assert doc.data == original
    migrated, helper = result.value.data
    assert helper["unit"] == "hour"
    assert [(e["name"], e["unit"], e["amount"]) for e in migrated["exchanges"][1:]] == [
        (helper["name"], "hour", 2.5),
    ] * len(approved)
    production, native = helper["exchanges"]
    assert (production["type"], production["unit"], production["amount"]) == ("production", "hour", 1)
    assert (native["name"], native["location"], native["unit"], native["amount"]) == (
        "Harvesting, forestry harvester",
        "RER",
        "year",
        1,
    )

    rejected = ("bp-7c4874ebf7b28630", "bp-1855d04d13515d9f", "bp-cbbd9a33d8a172b1", "bp-985b73a258a2a13c")
    blocked_doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in rejected))
    result = execute_background_migration(blocked_doc, TARGET, provider, policy)
    assert not result.succeeded and result.value is blocked_doc and not result.report.changes
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"]: issue.details["disposition"] for issue in blocked} == dict.fromkeys(
        rejected, "reject"
    )


def test_very_short_air_freight_proxy_does_not_extend_to_dedicated_or_other_mixed_flights():
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    approved = ("bp-36e1b201b46ce41c", "bp-c3b334e5ce03400a")
    exchanges = [{**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in approved]
    doc = foreground(*exchanges)
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, [issue.code for issue in result.report.issues]
    assert doc.data == original
    freight = [e for e in result.value.data[0]["exchanges"] if e["type"] == "technosphere"]
    assert [(e["name"], e["amount"], e["unit"]) for e in freight] == [
        ("Transport, aircraft, freight, short-haul", 2.5, "ton kilometer"),
    ] * len(approved)

    rejected = (
        "bp-0335e9fcc1357582",
        "bp-e66a35b79107f770",
        "bp-372a43969b58923b",
        "bp-25ba567c5cfa1540",
        "bp-fdf839a2f647c6a9",
    )
    blocked_doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in rejected))
    result = execute_background_migration(blocked_doc, TARGET, provider, policy)
    assert not result.succeeded and result.value is blocked_doc and not result.report.changes
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"]: issue.details["disposition"] for issue in blocked} == dict.fromkeys(
        rejected, "reject"
    )


def test_hardwood_chip_furnace_does_not_replace_average_storage_market():
    rejected = ("bp-77cadacc4019cd7e", "bp-10f7f3c4e2d48da1", "bp-b77722de6fe8d419")
    doc = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 0.2} for key in rejected))
    original = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == original
    blocked = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"]: issue.details["disposition"] for issue in blocked} == dict.fromkeys(
        rejected, "reject"
    )
    assert all("steel input into mineral-wool disposal" in issue.message for issue in blocked)


def test_swiss_waste_collection_uses_the_reviewed_treatment_for_each_residue():
    cases = {
        "bp-0493280bc8381938": "Disposal, decarbonising waste, 30% water, to residual material landfill",
        "bp-275fb6b590d57893": "Disposal, ash from paper prod. sludge, 0% water, to residual material landfill",
        "bp-3d722e5bec5aacaf": "Disposal, filter dust Al electrolysis, 0% water, to residual material landfill",
        "bp-5f62f68fb445bf91": "xx Disposal, carbon SPL, Al elec.lysis, 0% water, to residual material landfill",
        "bp-984c823d7e6de115": "Disposal, average incineration residue, 0% water, to residual material landfill",
        "bp-b3d0883187b67679": "Disposal, pollutants from rail ballast, 0% water, to residual material landfill",
        "bp-de309cf26e006494": "Disposal, cement, hydrated, 0% water, to residual material landfill",
        "bp-e1f9beee71423e42": "Disposal, ash from deinking sludge, 0% water, to residual material landfill",
    }
    exchanges = [
        {**rule(key)["source"], "type": "technosphere", "amount": -n / 2}
        for n, key in enumerate(cases, 1)
    ]
    doc = foreground(*exchanges)
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    foreground_data, *helpers = result.value.data
    assert len(helpers) == len(cases)
    by_code = {helper["code"]: helper for helper in helpers}
    for (key, native), old, new in zip(cases.items(), exchanges, foreground_data["exchanges"][1:], strict=True):
        assert (new["unit"], new["amount"]) == ("kilogram", -old["amount"])
        helper = by_code[new["input"][1]]
        if key == "bp-984c823d7e6de115":
            assert helper["brightpath_conversion"]["recipe_id"] == "clic-collected-average-incineration-residue-landfill"
        assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in helper["exchanges"][1:]] == [
            (native, "CH", "kilogram", 1),
            ("Transport, freight, lorry, 16t-32t gross weight, fleet average", "CH", "ton kilometer", 0.05),
        ]
    assert doc.data == before


@pytest.mark.parametrize("amount", [-3, 2])
def test_underground_sludge_treatment_preserves_signed_demand(amount):
    selected = rule("bp-ffd63ead1f01081f")
    original = foreground({**selected["source"], "type": "technosphere", "amount": amount})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    _, treatment = dataset["exchanges"]
    assert (treatment["name"], treatment["location"], treatment["unit"]) == (
        "Disposal, sludge from FeCl3 production, 30% water, to underground deposit",
        "DE",
        "kilogram",
    )
    assert treatment["amount"] == -amount
    assert original.data[0]["exchanges"][1]["amount"] == amount


@pytest.mark.parametrize(
    "rule_id,reason",
    [
        ("bp-82dbca814b39f333", "fractions assigned to other methods"),
        ("bp-7ec5e2d3fa0dc597", "freight exchanges are for outgoing residues"),
        ("bp-c29072abf5b7be27", "feed before incineration"),
        ("bp-afc2272c106327aa", "different named treatment methods"),
        ("bp-077cfbc6efbbef3a", "assign the solid waste treatment to the sludge"),
        ("bp-a5bf6d810f212d7a", "add building demolition"),
        ("bp-6612b60d452aa0ab", "wastewater from a different process"),
        ("bp-a6cea615d28570a7", "explicitly empty UVEK placeholder"),
        ("bp-cf643eadb73cf124", "corresponding groundwater compartments"),
        ("bp-70aec2e1819e4c04", "incineration of construction wood"),
        ("bp-f894c27ebd10e1a3", "incinerates the waste material before it becomes ash"),
        ("bp-fb58fb32549797ac", "substantial shares to mineral wool recycling"),
        ("bp-940dc711fc78410e", "spreads the original refinery sludge on land"),
        ("bp-398d99a2bc37a011", "adds truck transport of the original waste"),
        ("bp-96f56bc4c7188c9a", "without that extraction process"),
        ("bp-705bcb5aaebc032b", "sends a share of nickel smelter slag to cement production"),
        ("bp-44635f1359c29357", "all mineral wool through sorting and construction waste landfill"),
        ("bp-8a929b8bd7efa35c", "deliberately removed that branch"),
        ("bp-03a247d66126e440", "leaves out that recovery stage"),
        pytest.param("bp-4c2fb9f501a9e6c1", "waste collection leg would disappear", id="dichromate-collection"),
        pytest.param("bp-45b9c6653ef8cfa4", "steel fraction to municipal incineration", id="door-steel-recycling"),
        pytest.param("bp-fe7b9b7359d158f5", "market collection stage", id="underground-sludge-market-freight"),
        pytest.param("bp-eaff6c40394287ef", "dedicated incineration residue", id="sealing-sheet-is-distinct-pvc-waste"),
        pytest.param("bp-ab2da6a2fb554db4", "omit transport of the original waste", id="crt-frit-collection"),
        pytest.param("bp-06961e0ad1b0c8af", "separate hazardous fraction", id="lcd-lamp-hazardous-disposal"),
        pytest.param(
            "bp-a1f5de6dc969b0ef", "acid extraction of incinerator fly ash", id="lcd-module-fly-ash-extraction"
        ),
        pytest.param(
            "bp-5e90a9b72aeafd6c", "lorry trip for the excavated materials", id="direct-road-decommissioning-freight"
        ),
        pytest.param("bp-8490b8f68fb10366", "separates sorted copper scrap", id="copper-shredder-residue-recovery"),
        pytest.param("bp-bd5718bbfd73a5fe", "separated plastics entirely", id="scooter-glider-disposal"),
        pytest.param("bp-d41082310dab1d94", "without that extraction stage", id="anion-resin-fly-ash-extraction"),
        pytest.param("bp-5423c7a7cad299fc", "formaldehyde production", id="wrong-spent-catalyst-carrier"),
    ],
)
def test_waste_treatment_boundary_mismatch_stops_signed_migration(rule_id, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -3})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert reason in finding.message
    assert original.data[0]["exchanges"][1]["amount"] == -3


def test_carma_lignite_dismantling_uses_four_scoped_native_services():
    services = {
        "bp-143362ac3ac8e3b2": "Disposal, aluminium, 0% water, to municipal incineration",
        "bp-6ac94483d465e40b": "Disposal, building, bulk iron (excluding reinforcement), to sorting plant",
        "bp-e6c831a29eb4d1fa": "Disposal, building, concrete, not reinforced, to sorting plant",
        "bp-bcbf9e1008a58e4b": "Disposal, glass, 0% water, to construction waste landfill",
    }
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (owner,) = decisions["bp-e6c831a29eb4d1fa"]["foregrounds"]
    assert "lignite IGCC" in owner["identity"][0]
    assert all(owner in decisions[rule_id]["foregrounds"] for rule_id in services)
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    demands = [{**rule(rule_id)["source"], "type": "technosphere", "amount": -3} for rule_id in services]
    unreviewed = foreground(*demands)
    reviewed = unreviewed.replace(
        data=[
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, *demands],
            }
        ]
    )
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(reviewed, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    (activity,) = result.value.data
    assert [(edge["name"], edge["location"], edge["unit"], edge["amount"]) for edge in activity["exchanges"][1:]] == [
        (service, "CH", "kilogram", 3) for service in services.values()
    ]
    assert all(edge["amount"] == -3 for edge in reviewed.data[0]["exchanges"][1:])

    blocked = execute_background_migration(unreviewed, TARGET, catalog, policy)
    assert not blocked.succeeded and blocked.value is unreviewed and not blocked.report.changes
    assert {
        issue.details["rule_id"]
        for issue in blocked.report.issues
        if issue.details.get("disposition") == "outside_foreground_scope"
    } == services.keys()


@pytest.mark.parametrize(
    "rule_id",
    [
        "bp-2e4fe2848f2a607e",
        "bp-0f0a3c170e78acba",
        "bp-943a609a2022cec2",
        "bp-8fa9359441861150",
        "bp-422c4b58d7be6301",
    ],
)
def test_helper_with_rejected_dependency_is_blocked(rule_id):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -3})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert "dependency pair as rejected rule" in finding.message


@pytest.mark.parametrize(
    "rule_id,reason",
    [
        ("bp-18e63081b7fb8e17", "different, smaller cogeneration design"),
        ("bp-33423d15a2aac950", "only about three fifths as much fuel"),
        ("bp-11678fefb3c0a147", "about twice as much fuel"),
        ("bp-a256aa6cf7c5e237", "about one fifth from agricultural co-fermentation"),
        ("bp-26dc794043ba0bc6", "erase the burdens carried by this energy"),
        ("bp-dcc24d1750d453c4", "specified hazardous-waste incineration process"),
        ("bp-c1265e1f5c1ccfdb", "lose the specified waste or geographic origin"),
        ("bp-ca995e98ccd053d9", "weighted mix of plants from several countries"),
        ("bp-231a6fe1214ce33d", "regional fuel supply and conversion basis"),
        ("bp-47ea4dee22c42b4c", "installed capacity per kilowatt-hour"),
        ("bp-2414037c19710ffd", "loses the original heating mix"),
        pytest.param("bp-17db590bbdbf21c8", "one tenth of a cubic metre", id="mixed-biogas-reference"),
    ],
)
def test_energy_generation_mismatch_stops_migration(rule_id, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 3})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,reason",
    [
        ("bp-50aeebcf8e7729b0", "one kilogram of the named fertiliser product"),
        ("bp-fc589d79743146b8", "a third of the normalized nutrient share"),
        ("bp-f4baa074a5ec913a", "manufactured mineral carriers"),
        ("bp-2a9f89b5e1e3d2ef", "five times the rail freight"),
        ("bp-179ae81ca3070dee", "different field operation or application technology"),
    ],
)
def test_fertiliser_and_field_mismatches_stop_migration(rule_id, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert reason in finding.message


def test_bat4ever_synthesis_preserves_the_methanol_and_urea_credits():
    methanol_id, urea_id = "bp-bb8a79f93fdd449d", "bp-27c6e14dd981fd39"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (owner,) = decisions[urea_id]["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    (alternative,) = (
        entry for entry in uvek_quality.reviewed_native_alternatives(decisions[methanol_id]) if owner in entry["foregrounds"]
    )
    methanol = {**rule(methanol_id)["source"], "type": "technosphere", **alternative["exchange_match"]}
    urea = {**rule(urea_id)["source"], "type": "technosphere", "amount": -2}
    production = {**identity, "type": "production", "amount": 1}
    dataset = {**identity, "code": owner["code"], "exchanges": [production, methanol, urea]}
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded
    (converted,) = result.value.data
    _, mapped_methanol, mapped_urea = converted["exchanges"]
    assert (mapped_methanol["name"], mapped_methanol["amount"]) == (
        "Methanol, at regional storage",
        methanol["amount"],
    )
    assert (mapped_urea["name"], mapped_urea["amount"]) == ("Urea, as N, at regional storehouse", pytest.approx(-0.932))
    assert document.data == [dataset]

    different_sign = {**methanol, "amount": -methanol["amount"]}
    wrong_demand = document.replace(data=[{**dataset, "exchanges": [production, different_sign, urea]}])
    blocked = execute_background_migration(wrong_demand, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is wrong_demand
    assert any(issue.details.get("rule_id") == methanol_id for issue in blocked.report.issues)

    outside = document.replace(data=[{**dataset, "code": "unreviewed-synthesis"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert {methanol_id, urea_id} <= {issue.details.get("rule_id") for issue in blocked.report.issues}


def test_shift_pigment_urea_preserves_product_mass_on_the_native_nitrogen_basis():
    rule_id = "bp-ba826351b85eebe0"
    (scope,) = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    activity = {
        **identity,
        "code": scope["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.5},
        ],
    }
    document = foreground().replace(data=[activity])
    provider = PackageCatalogProvider()
    result = execute_background_migration(
        document, TARGET, provider, MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    exchange = converted["exchanges"][1]
    assert (exchange["name"], exchange["unit"]) == ("Urea, as N, at regional storehouse", "kilogram")
    assert exchange["amount"] == pytest.approx(1.15)
    assert document.data[0]["exchanges"][1]["amount"] == 2.5

    outside_scope = document.replace(data=[{**activity, "code": "another-urea-user"}])
    blocked = execute_background_migration(outside_scope, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outside_scope
    (finding,) = [issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "outside_foreground_scope")


def test_fujian_repository_preserves_disposal_volume_within_reviewed_scope():
    rule_id = "bp-877571a08b036056"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["confidence"] == "medium"
    (scope,) = decision["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": -0.01}
    activity = {
        **identity,
        "code": scope["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    document = foreground().replace(data=[activity])
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    exchange = result.value.data[0]["exchanges"][1]
    assert (exchange["name"], exchange["unit"], exchange["amount"]) == (
        "Radioactive waste, in final repository for nuclear waste LLW",
        "cubic meter",
        0.01,
    )

    other = document.replace(data=[{**activity, "code": "unrelated-waste-user"}])
    blocked = execute_background_migration(other, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is other
    (finding,) = [issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "outside_foreground_scope")


@pytest.mark.parametrize(
    "rule_id,expected_scopes",
    (
        ("bp-5484396eb5e79c5d", 7),
        ("bp-6b08bbe4d92bd7c7", 1),
        ("bp-6d6bd5e2524913cf", 6),
        ("bp-c56f5f3c2b9a021a", 1),
    ),
    ids=("market", "production", "ronnskar-archived-label", "tungsten-trioxide"),
)
def test_dry_sulfite_keeps_salt_mass_within_reviewed_scope(rule_id, expected_scopes):
    scopes = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
    assert len(scopes) == expected_scopes
    scope = scopes[-1]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    activity = {
        **identity,
        "code": scope["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.5},
        ],
    }
    document = foreground().replace(data=[activity])
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    exchange = result.value.data[0]["exchanges"][1]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        "Sulphite, at plant",
        "RER",
        "kilogram",
        2.5,
    )

    outside_scope = document.replace(data=[{**activity, "code": "another-dry-sulfite-user"}])
    blocked = execute_background_migration(outside_scope, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside_scope
    (finding,) = [issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "outside_foreground_scope")


def test_swiss_tillage_keeps_hectares_and_reports_emission_differences():
    supplier = rule("bp-da9d84fdfc49033d")["source"]
    original = foreground({**supplier, "type": "technosphere", "amount": 2})
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    exchange = result.value.data[0]["exchanges"][1]
    assert (exchange["name"], exchange["unit"], exchange["amount"]) == ("xx Tillage, rotary cultivator", "hectare", 2)
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_approved"]
    assert "hexavalent" in finding.message and "trivalent" in finding.message and "waste heat" in finding.message


@pytest.mark.parametrize(
    "rule_id,reason",
    [
        ("bp-f42da1177f6d6386", "selected ecoinvent output is crude helium"),
        ("bp-325a629b394956d9", "linear low-density polyethylene"),
        ("bp-c374c27cac8045e4", "virgin monomer and resin production"),
        ("bp-2d7bd6f9508a4c17", "co-product of aluminium scrap treatment"),
        ("bp-6f2b212907e24621", "substantial ocean and rail freight"),
        ("bp-9db1ecf407083e57", "uses the cumene route"),
        ("bp-0a9ce2359dab4bf9", "delivery of the finished monomer"),
        ("bp-5b123acae7e9a1ff", "bundles that original distribution"),
        ("bp-3696e77f293c5503", "95 percent prebaked anodes"),
        ("bp-3b60e0bdec1aea6c", "provides no chemical-grade specification"),
        ("bp-cc43c05bc6e1c8ed", "the same solids sum to 45 percent"),
        pytest.param("bp-2beb1e580714d176", "includes delivery of the active ingredient", id="glyphosate-at-factory"),
        pytest.param("bp-2fe925b88a8d0c69", "long-distance air leg with road freight", id="indium-air-freight"),
        pytest.param("bp-dd444350291f9f44", "a different compound", id="barium-oxide-is-not-boric-oxide"),
        pytest.param("bp-e3788ef3079fb11f", "not ammonium chloride", id="aluminium-chloride-is-not-ammonium-chloride"),
        pytest.param("bp-76550e671c6cacbd", "different chemical substances", id="methyl-chloride-is-not-iodide"),
        pytest.param("bp-7eacb18b103a3ef8", "a global electricity mix", id="regional-liquid-aluminium-power"),
    ],
)
def test_chemical_product_and_delivery_mismatches_stop_migration(rule_id, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,amount,reason",
    [
        ("bp-6a39dd74a636c0cc", 2, "add the distribution stage"),
        ("bp-4c3fd8f210767aab", 2, "no operating pump or withdrawal exchanges"),
        ("bp-7cdd49860f7499c2", -2, "measures of organic loading differ by a factor of two"),
        ("bp-5e5abd821def4318", -2, "at most four fifths of the market volume"),
        ("bp-2448851449466424", 2, "nearly four times as much cast iron per kilometre"),
        ("bp-e3da73ee3b298f7c", 2, "produces drinking water from seawater"),
        ("bp-5ab52190dd921ac9", 2, "heat reference with no operating exchanges"),
        ("bp-b07891653c9229c4", 2, "changes installed treatment capacity"),
        ("bp-f6f8a9d204b62220", -2, "nitrogen trifluoride"),
        ("bp-155020f3556a97d5", -2, "unfermented raw sludge"),
    ],
)
def test_water_service_mismatches_stop_migration(rule_id, amount, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": amount})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,amount,reason",
    [
        ("bp-cef0e0722e03ec47", -2, "no treatment exchanges assigned to this reference"),
        ("bp-a3bd17e8d0663991", -2, "one recovered metal fraction"),
        ("bp-4d76c6b8332f53be", 2, "remove the recorded delivery"),
    ],
)
def test_reference_only_mismatches_stop_migration(rule_id, amount, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": amount})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,reason",
    [
        ("bp-4fd6d63ab0a5b89b", "polypropylene at 15.9% moisture"),
        ("bp-f362f41e4f67f24e", "net infiltration of about 280 mm"),
        ("bp-cc38299d60874cb7", "The recipe substitutes the same dependency pair"),
    ],
)
def test_municipal_waste_boundary_mismatches_stop_migration(rule_id, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,reason",
    [
        ("bp-b4272c873b3e664c", "direct injection point"),
        ("bp-e412f37bfaaae096", "differently scoped grid mix"),
        ("bp-201b1eeccd475b93", "only its reference exchange"),
        ("bp-c97575e1fd79ab7d", "change the destination of the import"),
        ("bp-588e502a14a9b0ef", "no traced geothermal supply"),
        ("bp-218fec3b25c62972", "uses Swiss electricity for pumping"),
        ("bp-b0f0bed99dc6c924", "substitutes a different site resource"),
        ("bp-d14b60f98b1a075f", "a conventional 100 MW power-plant model"),
        ("bp-31fbf11baeac8e6d", "cogenerates heat using biogas"),
        ("bp-13577362d907eb15", "country-wide generation and import mix"),
        ("bp-fbc36ec14564c6cc", "residual attribute basket is dominated by nuclear power"),
        ("bp-618aeba48b467834", "15 kW thermal unit"),
        ("bp-58aca1e7faf560b8", "separately accounted energy"),
    ],
)
def test_electricity_supply_and_delivery_mismatches_stop_migration(rule_id, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert reason in finding.message


def test_turkish_grid_alternative_covers_only_the_reviewed_exchange():
    rule_id = "bp-ccb34591ac4d062f"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (alternative,) = uvek_quality.reviewed_native_alternatives(decision)
    (owner,) = alternative["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    exchange = {**rule(rule_id)["source"], "type": "technosphere", **alternative["exchange_match"]}
    activity = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
    }
    document = InventoryDocument(data=[activity], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    result = execute_background_migration(document, TARGET, provider, MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    mapped = converted["exchanges"][1]
    assert mapped["name"] == "Electricity, low voltage, at grid" and mapped["location"] == "TR"
    assert (mapped["amount"], mapped["unit"]) == (exchange["amount"], exchange["unit"])

    outsider = document.replace(data=[{**activity, "code": "another-turkish-grid-user"}])
    blocked = execute_background_migration(outsider, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_reviewed_concrete_recycling_preserves_waste_demand_and_credit():
    supplier = rule("bp-ee23a489d49b64ab")["source"]
    original = foreground(
        {**supplier, "type": "technosphere", "amount": -3},
        {**supplier, "type": "technosphere", "amount": 2},
    )
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    demand, credit = result.value.data[0]["exchanges"][1:]
    assert demand["name"] == credit["name"] == "xx Disposal, building, concrete, not reinforced, to recycling"
    assert (demand["amount"], credit["amount"]) == (3, -2)
    assert [exchange["amount"] for exchange in original.data[0]["exchanges"][1:]] == [-3, 2]


@pytest.mark.parametrize(
    "rule_id",
    ["bp-589020f3e574cfff", "bp-616869dc2e042b00", "bp-21a2b3b92e5d07fd", "bp-07f9085bfc8dbc65", "bp-da992b1f068a16c9"],
)
def test_waste_graphs_with_licensed_releases_do_not_generate_helpers(rule_id):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -3})
    before = original.data
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and original.data == before and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert "direct releases from the licensed ecoinvent inventory" in finding.message


@pytest.mark.parametrize("rule_id", ["bp-ac80759fd73b6c6d", "bp-70c0f1e1bcc8e6a1"])
def test_retired_waste_graph_runs_only_the_independently_reviewed_native_alternative(rule_id):
    supplier = rule(rule_id)["source"]
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    alternative = decision["native_alternative"]
    owner = alternative["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    exchange = {**supplier, "type": "technosphere", "amount": -3}
    row = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
    }
    original = foreground(exchange).replace(data=[row])
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    converted = execute_background_migration(original, TARGET, provider, policy)
    assert converted.succeeded, converted.report.to_json()
    (converted_owner,) = converted.value.data
    linked = converted_owner["exchanges"][1]
    assert tuple(linked[key] for key in ("name", "reference product", "location")) == tuple(
        alternative["target_witness"]["identity"][:3]
    )
    assert linked["amount"] == 3
    unreviewed = original.replace(data=[{**row, "code": "unreviewed"}])
    denied = execute_background_migration(unreviewed, TARGET, provider, policy)
    assert not denied.succeeded and denied.value is unreviewed and not denied.report.changes
    (finding,) = [issue for issue in denied.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == uvek_quality.OUTSIDE_FOREGROUND_SCOPE
    assert "direct releases from the licensed ecoinvent inventory" in finding.message


def test_kept_waste_recipe_dependencies_cannot_reach_retired_source_graphs():
    resource = load_uvek_technosphere_resource()
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    candidates = uvek_quality.reviewed_candidates(resource, UVEK_IMPORT_SOURCE)
    primary = {
        candidate["id"]: candidate["target"]["recipe_ref"]
        for choices in candidates.values()
        for operation, candidate in choices
        if operation == "replace" and "recipe_ref" in candidate["target"]
    }
    retired = {
        primary[key]
        for key, decision in decisions.items()
        if key in primary
        and decision.get("family") in {
            "bottom-ash helper requires independently sourced release inventory",
            "waste helper requires independently sourced release inventory",
        }
    }
    assert retired

    @cache
    def reaches_retired(recipe):
        return recipe in retired or any(
            reaches_retired(exchange["recipe"])
            for exchange in resource["recipes"][recipe]["inputs"]
            if "recipe" in exchange
        )

    for key, decision in decisions.items():
        if decision["disposition"] != "keep":
            continue
        if key in primary and not decision.get("alternatives_only"):
            assert not reaches_retired(primary[key]), key
        for alternate in uvek_quality.reviewed_recipe_alternatives(decision):
            assert not reaches_retired(alternate["recipe_id"]), key


@pytest.mark.parametrize(
    "rule_id,reason",
    [
        ("bp-6adb5579c16abe3a", "delivery of the finished product"),
        ("bp-52230b55630ddb9c", "0.47 kg"),
        ("bp-017a8e8b5e14e548", "excludes the raw slag exchange"),
    ],
)
def test_construction_material_boundary_mismatches_stop_migration(rule_id, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert reason in finding.message


@pytest.mark.parametrize("source_version", ["3.11", "3.12"])
@pytest.mark.parametrize("release", ["2025", "2026"])
@pytest.mark.parametrize("rule_id", ["bp-4b5ffb9631a00fd6", "bp-3f2bdc14588c01de"])
def test_reviewed_battery_pack_helpers_are_blocked_outside_their_scope(rule_id, source_version, release):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    source = BackgroundContext(TechnosphereProfile("ecoinvent", source_version, "cutoff"), BIOSPHERE)
    original = InventoryDocument(data=original.data, context=InventoryContext(original.context.format, source))
    target = BackgroundContext(TechnosphereProfile("uvek", release, "cutoff"), BIOSPHERE)
    result = execute_background_migration(original, target, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "outside_foreground_scope")


def test_scrap_lead_battery_market_preserves_its_production_only_stock():
    rule_id = "bp-d34d680500083bd5"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (owner,) = [owner for owner in decision["foregrounds"] if owner["identity"][0].startswith("market for battery capacity")]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": -3}
    unreviewed = foreground(demand)
    original = unreviewed.replace(
        data=[
            {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, demand]}
        ]
    )
    catalog, policy = PackageCatalogProvider(), MigrationPolicy.permissive()
    result = execute_background_migration(original, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    parent, stock = result.value.data
    exchange = parent["exchanges"][1]
    assert (exchange["name"], exchange["amount"], exchange["input"][1]) == (stock["name"], -3, stock["code"])
    assert stock["brightpath_conversion"]["zero_burden"]
    assert [(edge["type"], edge["amount"]) for edge in stock["exchanges"]] == [("production", 1)]

    blocked = execute_background_migration(unreviewed, TARGET, catalog, policy)
    assert not blocked.succeeded and blocked.value is unreviewed
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_recovered_magnesium_chloride_market_and_stock_use_one_supplier():
    document = foreground(
        {**rule("bp-f295d1c41bd6881d")["source"], "type": "technosphere", "amount": 2},
        {**rule("bp-151ec6beddb1708c")["source"], "type": "technosphere", "amount": 3},
    )
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    parent, stock = result.value.data
    demands = [exchange for exchange in parent["exchanges"] if exchange["type"] == "technosphere"]
    assert sorted(exchange["amount"] for exchange in demands) == [2, 3]
    assert {exchange["input"][1] for exchange in demands} == {stock["code"]}
    assert stock["brightpath_conversion"]["zero_burden"]
    assert [(exchange["type"], exchange["amount"]) for exchange in stock["exchanges"]] == [("production", 1)]


def test_steel_recovery_handoffs_keep_stock_credits_without_adding_treatment():
    handoffs = {
        "bp-be4841ca7aea2cc2": "bp-507c61ffb6a45ba6",
        "bp-f30d412c1215c5b3": "bp-f623c9c4db0777e1",
        "bp-26d9a4e5919fbd2f": "bp-6a6398caff238605",
        "bp-5c217771c04f21c3": "bp-0490e886de501914",
        "bp-e3787b71e999dd66": "bp-0490e886de501914",
        "bp-6357875a5812fc1b": "bp-ae142c39fbffd038",
        "bp-f0326ff94722ab2f": "bp-ce5b1ca2e7af1028",
    }
    stocks = tuple(dict.fromkeys(handoffs.values()))
    doc = foreground(
        *({**rule(k)["source"], "type": "technosphere", "amount": -2.5, "formula": "-mass"} for k in handoffs),
        *({**rule(k)["source"], "type": "technosphere", "amount": 3.5, "formula": "stock"} for k in stocks),
    )
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, [(i.code, i.message) for i in result.report.issues]
    parent, *helpers = result.value.data
    by_recipe = {d["brightpath_conversion"]["recipe_id"]: d for d in helpers}
    assert len(by_recipe) == len(helpers) == 13

    for demand, (handoff_id, stock_id) in zip(parent["exchanges"][1 : 1 + len(handoffs)], handoffs.items(), strict=True):
        handoff = by_recipe["steel-312-recovery-handoff-" + handoff_id.removeprefix("bp-")]
        stock = by_recipe["steel-312-recovery-stock-" + stock_id.removeprefix("bp-")]
        assert (demand["input"][1], demand["unit"], demand["amount"], demand["formula"]) == (
            handoff["code"],
            "kilogram",
            2.5,
            "(-mass) * (-1.0)",
        )
        production, credit = handoff["exchanges"]
        assert (production["type"], production["amount"]) == ("production", 1)
        assert tuple(credit[key] for key in ("name", "reference product", "location", "unit")) == tuple(
            stock[key] for key in ("name", "reference product", "location", "unit")
        )
        assert (credit["type"], credit["unit"], credit["amount"]) == (
            "technosphere",
            "kilogram",
            -1,
        )
    for demand, stock_id in zip(parent["exchanges"][1 + len(handoffs) :], stocks, strict=True):
        stock = by_recipe["steel-312-recovery-stock-" + stock_id.removeprefix("bp-")]
        assert (demand["input"][1], demand["amount"], demand["formula"]) == (stock["code"], 3.5, "stock")
        assert stock["brightpath_conversion"]["zero_burden"] is True
        assert [(x["type"], x["amount"]) for x in stock["exchanges"]] == [("production", 1)]
    assert doc.data == before
    resource = load_uvek_technosphere_resource()
    other = TechnosphereProfile("ecoinvent", "3.11", "cutoff")
    other_rules = uvek_quality.reviewed_candidates(resource, other)
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    for key in (*handoffs, *stocks):
        decision = decisions[key]
        assert (decision["confidence"], decision["disposition"]) == ("high", "keep")
        identity = tuple(decision["witnesses"]["source"]["identity"])
        assert uvek_quality.supplier_review(resource, other_rules[identity], decisions, other, UVEK_IMPORT_TARGET)[0] == (
            "unresolved"
        )


def test_cutoff_compost_uses_one_stock_without_moving_the_waste_treatment_burden():
    keys = (
        "bp-e01a85ed707656f0",
        "bp-f0615fd3a629306c",
        "bp-e3270a5a31626b97",
        "bp-191b150320471adf",
        "bp-61a17c0b60c266a2",
        "bp-60a28575909e9afb",
    )
    doc = foreground(
        *({**rule(k)["source"], "type": "technosphere", "amount": n, "formula": str(n)} for n, k in enumerate(keys, 1))
    )
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, [(i.code, i.message) for i in result.report.issues]
    parent, stock = result.value.data
    demands = parent["exchanges"][1:]
    assert [(x["unit"], x["amount"], x["formula"]) for x in demands] == [
        ("kilogram", n, str(n)) for n in range(1, len(keys) + 1)
    ]
    assert {x["input"][1] for x in demands} == {stock["code"]}
    assert stock["brightpath_conversion"]["recipe_id"] == "cutoff-compost-handover-312"
    assert stock["brightpath_conversion"]["zero_burden"] is True
    assert [(x["type"], x["amount"]) for x in stock["exchanges"]] == [("production", 1)]
    assert doc.data == before

    resource = load_uvek_technosphere_resource()
    other = TechnosphereProfile("ecoinvent", "3.11", "cutoff")
    index = uvek_quality.reviewed_candidates(resource, other)
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    for key in keys:
        review = decisions[key]
        assert (review["confidence"], review["disposition"]) == ("high", "keep")
        identity = tuple(review["witnesses"]["source"]["identity"])
        (waste,) = review["dependency_witnesses"]
        assert waste["role"] == "source" and waste["reference_outputs"] == [[-1, True]]
        assert sum(waste["exchange_counts"].values()) > 1
        assert uvek_quality.supplier_review(resource, index[identity], decisions, other, UVEK_IMPORT_TARGET)[0] == (
            "unresolved"
        )


def test_cutoff_recovered_heat_uses_one_handover_and_leaves_waste_references_separate():
    resource = load_uvek_technosphere_resource()
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    reviewed = {
        key: row for key, row in decisions.items() if row.get("family") == "allocated recovered heat handover"
    }
    assert len(reviewed) == 154
    assert sum("sanitary landfill" in row["witnesses"]["source"]["identity"][0] for row in reviewed.values()) == 122
    amounts = tuple(i if i % 2 else -i for i in range(1, len(reviewed) + 1))
    fields = ("name", "reference product", "location", "unit")
    doc = foreground(
        *(
            {**dict(zip(fields, row["witnesses"]["source"]["identity"], strict=True)), "type": "technosphere", "amount": n}
            for row, n in zip(reviewed.values(), amounts, strict=True)
        )
    )
    before = deepcopy(doc.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, [(i.code, i.message) for i in result.report.issues]
    parent, stock = result.value.data
    demands = parent["exchanges"][1:]
    assert [x["amount"] for x in demands] == list(amounts)
    assert {x["unit"] for x in demands} == {"megajoule"}
    assert {x["input"][1] for x in demands} == {stock["code"]}
    recipe_id = "cutoff-waste-treatment-heat-handover-312"
    assert stock["brightpath_conversion"]["recipe_id"] == recipe_id
    assert stock["brightpath_conversion"]["zero_burden"] is True
    assert [(x["type"], x["amount"]) for x in stock["exchanges"]] == [("production", 1)]
    assert doc.data == before

    index = uvek_quality.reviewed_candidates(resource, UVEK_IMPORT_SOURCE)
    previous = TechnosphereProfile("ecoinvent", "3.11", "cutoff")
    previous_index = uvek_quality.reviewed_candidates(resource, previous)
    for row in reviewed.values():
        (waste,) = row["dependency_witnesses"]
        assert waste["role"] == "source" and waste["reference_outputs"] == [[-1, True]]
        assert sum(waste["exchange_counts"].values()) > 1
        assert all(r.get("target", {}).get("recipe_ref") != recipe_id for _, r in index[tuple(waste["identity"])])
        identity = tuple(row["witnesses"]["source"]["identity"])
        assert uvek_quality.supplier_review(resource, previous_index[identity], decisions, previous, UVEK_IMPORT_TARGET)[
            0
        ] != "keep"

    unsupported = (
        "bp-45cbaf6cbc39dba0",  # No positive production volume
        "bp-8249139a82d3a1a0",  # No documented useful heat for this waste
        "bp-9c5819a4b4858150",
        "bp-b59b75e4238d6a9d",
        "bp-d08e69b07b02ccaa",
        "bp-d3c905c5458caf1f",
        "bp-ea27c87716bf3a2f",
        "bp-f5ebedbce4f710d7",
    )
    blocked_input = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1} for key in unsupported))
    blocked = execute_background_migration(
        blocked_input, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive()
    )
    assert not blocked.succeeded and blocked.value is blocked_input and not blocked.report.changes
    findings = [i for i in blocked.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert {i.details["rule_id"] for i in findings} == set(unsupported)
    assert {i.details["disposition"] for i in findings} == {"reject"}


def test_hard_coal_ash_acceptance_flips_the_sign_once_without_approving_markets():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    keys = [key for key, row in decisions.items() if row.get("family") == "hard coal ash acceptance handover"]
    assert len(keys) == 41
    doc = foreground(*({**rule(k)["source"], "type": "technosphere", "amount": -n} for n, k in enumerate(keys, 1)))
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, [(i.code, i.message) for i in result.report.issues]
    parent, handover = result.value.data
    demands = parent["exchanges"][1:]
    assert [(x["amount"], x["unit"]) for x in demands] == [(n, "kilogram") for n in range(1, len(keys) + 1)]
    assert {x["input"][1] for x in demands} == {handover["code"]}
    assert handover["brightpath_conversion"]["recipe_id"] == "cutoff-hard-coal-ash-coprocessing-handover-312"
    assert handover["brightpath_conversion"]["zero_burden"] is True
    assert [(x["type"], x["amount"]) for x in handover["exchanges"]] == [("production", 1)]
    assert doc.data == before
    for key in keys:
        row = decisions[key]
        assert row["witnesses"]["source"]["reference_outputs"] == [[-1, True]]
        (main_product,) = row["dependency_witnesses"]
        assert main_product["role"] == "source" and main_product["reference_outputs"] == [[1, True]]
        assert sum(main_product["exchange_counts"].values()) > 1

    markets = ("bp-2553566a161cdbc3", "bp-daed85adc1fa3b47")
    market_input = foreground(*({**rule(k)["source"], "type": "technosphere", "amount": -1} for k in markets))
    blocked = execute_background_migration(market_input, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is market_input and not blocked.report.changes
    findings = [i for i in blocked.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert {i.details["rule_id"] for i in findings} == set(markets)
    assert {i.details["rule_id"]: i.details["disposition"] for i in findings} == {
        markets[0]: "reject",
        markets[1]: "reject",
    }


def test_mineral_residue_handovers_preserve_mass_and_keep_each_residue_distinct():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    keys = [key for key, row in decisions.items() if row.get("family") == "mineral residue acceptance handover"]
    assert len(keys) == 22
    doc = foreground(*({**rule(k)["source"], "type": "technosphere", "amount": -n} for n, k in enumerate(keys, 1)))
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, [(i.code, i.message) for i in result.report.issues]
    parent, *handover_datasets = result.value.data
    by_material = {item["reference product"]: item for item in handover_datasets}
    assert len(by_material) == len(handover_datasets) == 9
    for n, key in enumerate(keys, 1):
        decision = decisions[key]
        exchange = parent["exchanges"][n]
        material = decision["witnesses"]["source"]["identity"][1]
        assert (exchange["reference product"], exchange["amount"], exchange["unit"]) == (material, n, "kilogram")
        handover = by_material[material]
        assert exchange["input"][1] == handover["code"]
        assert handover["brightpath_conversion"]["zero_burden"] is True
        assert [(x["type"], x["amount"]) for x in handover["exchanges"]] == [("production", 1)]
        (main_product,) = decision["dependency_witnesses"]
        assert main_product["role"] == "source" and main_product["reference_outputs"] == [[1, True]]
        assert sum(main_product["exchange_counts"].values()) > 1
    assert doc.data == before

    other = foreground({**rule("bp-c5407f595d926a99")["source"], "type": "technosphere", "amount": -1})
    blocked = execute_background_migration(other, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is other


@pytest.mark.parametrize(
    "rule_id,reason",
    [
        ("bp-b89841aa54294775", "48 litres of irrigation per kilogram"),
        ("bp-28af6980ec78a427", "Swiss crop model that has no corresponding irrigation input"),
        ("bp-f106cc81f7ee6a85", "separate delivery freight"),
        ("bp-5b5f89db1f43247b", "separate grain or seed supplier"),
        ("bp-a43ce666be32a6a9", "refinery energy and water are apportioned differently"),
        ("bp-f5ed9eb5b608b705", "66 kg of diesel per hectare"),
        ("bp-ab27d8cfacf2cd1d", "Swiss overhead irrigation"),
        pytest.param("bp-10808e654dd40ff6", "omits the processing stage", id="organic-rye-feed-loses-milling"),
        pytest.param("bp-ceb73c0922f8fc04", "drying, pelleting", id="fresh-poultry-manure-gains-processing"),
        pytest.param("bp-ca9ec6d5738a0a99", "at the production site", id="production-site-compound-gains-delivery"),
        pytest.param("bp-a0f0006330794901", "no finished-product ocean leg", id="horn-meal-gains-overseas-import"),
    ],
)
def test_crop_and_processing_scope_mismatches_stop_migration(rule_id, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,disposition,reason",
    [
        ("bp-55316585800484bd", "reject", "active refrigeration"),
        ("bp-4f44fbe586487052", "reject", "active refrigeration"),
        ("bp-f7da9cbe7614e91b", "reject", "the native inventory uses a large car"),
        ("bp-379928c1f7622151", "reject", "2.8 million times less track construction"),
        ("bp-f5aeb58082baeff7", "reject", "omits whole-vehicle end-of-life treatment"),
        (
            "bp-bdf3ceb8feaee3b9",
            "outside_foreground_scope",
            "approval is limited to its reviewed foregrounds",
        ),
        ("bp-37a5209663c3878e", "reject", "recalculated for ecoinvent 3.12"),
        ("bp-7191a1700e0e4e8c", "reject", "as chromium(VI) in air, groundwater and soil"),
        pytest.param("bp-2aade32e2cd5a760", "reject", "whole-vehicle treatment", id="bus-manufacture-loses-disposal"),
        pytest.param("bp-2631c898e97e5afc", "reject", "240 micrometre grade", id="sawn-wafer-thickness"),
        pytest.param(
            "bp-69efb405ec2273f1", "reject", "270–300 micrometre input", id="mono-silicon-wafer-thickness"
        ),
    ],
)
def test_transport_service_mismatches_and_open_reviews_stop_migration(rule_id, disposition, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, disposition)
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,reason",
    [
        ("bp-031a4ebda8baefdd", "fleet-scale construction reference"),
        ("bp-fdadc1cad334e818", "fleet-scale construction reference"),
        ("bp-09cdb7919ac9ec72", "adds a ground heat exchanger"),
        ("bp-374bd5375eb4c10d", "leaves out floor distribution"),
        ("bp-98575c1a7de5a0b7", "a whole furnace of a different capacity"),
        ("bp-f74bab404252541d", "a 40-year chimney with fireclay and chromium steel"),
        ("bp-4773c8ddbc36e0a1", "lacks a route for the bulk iron"),
        pytest.param("bp-54b47cd1fa8583de", "metal-waste and board branches", id="compressor-waste-treatment"),
        pytest.param("bp-aeaea6548b9b83a3", "omits watergate energy", id="canal-loses-watergate-operation"),
        pytest.param("bp-b838b999011060d6", "seven-percent manufacturing loss", id="triple-glazing-waste-balance"),
        pytest.param("bp-81bc45745152714c", "native binder is blast-furnace cement", id="lean-concrete-binder"),
        pytest.param("bp-54211873bbf287b4", "mounting steel", id="solar-collector-loses-mounting-steel"),
        pytest.param("bp-66e36ddba3881fd9", "substantial fuel-oil share", id="solar-wood-mixed-backup-heat"),
        pytest.param("bp-91dce57642bbb44a", "delivery trip for the finished boiler", id="oil-boiler-gains-delivery"),
    ],
)
def test_building_service_and_hydropower_reference_mismatches_stop_migration(rule_id, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == "reject"
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,disposition,reason",
    [
        ("bp-0fc05584697fef77", "reject", "assumes the lint cotton is supplied separately"),
        ("bp-341d84c3642db0f9", "reject", "only the sanforizing step"),
        ("bp-d5621b218557d47e", "pending", "Verify the loom and fabric specification"),
    ],
)
def test_textile_stage_mismatches_stop_migration(rule_id, disposition, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == disposition
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,disposition,reason",
    [
        ("bp-fa3918444c810e51", "reject", "adds finished-fuel distribution"),
        ("bp-294e0aca709853b5", "reject", "does not include that added freight"),
        ("bp-f9854463c0a8e326", "reject", "would omit the raw gas supply"),
        ("bp-810353b6afdd19d2", "reject", "replacing the main fuel"),
    ],
)
def test_fuel_delivery_and_fermentation_reference_mass_block_migration(rule_id, disposition, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == disposition
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,amount,disposition,reason",
    [
        ("bp-b3ecf217e143d540", 2, "reject", "explicitly excludes the converted material"),
        ("bp-692c847ae507b0de", -2, "outside_foreground_scope", "limited to its reviewed foregrounds"),
    ],
)
def test_plastic_conversion_uses_the_same_material_boundary(rule_id, amount, disposition, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": amount})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == disposition
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,disposition,reason",
    [
        ("bp-0e46da927a5b2e42", "reject", "no direct mineral fertiliser"),
        ("bp-d2eed8d56fc802f9", "reject", "assigns 20% water by wet mass"),
        ("bp-c197bb54869c8cb4", "reject", "one coordinated carrier split for both nutrients"),
        ("bp-8efd79139149417d", "reject", "a paired nitrogen and phosphorus balance"),
        ("bp-3d5ec01310f44efd", "reject", "does not supply the named reagent"),
        ("bp-511888b7076dcccb", "reject", "trisodium orthophosphate"),
        ("bp-4313a47a17ab2080", "reject", "does not preserve the separate market delivery"),
        ("bp-1fbe2f8a366c90d7", "reject", "lacks the original mix, collection and final delivery"),
        ("bp-7b25ba9a5d7952c4", "reject", "remove the residue production burden"),
        ("bp-9de59575300b1c1f", "reject", "remove the residue production burden"),
        ("bp-dad862e4e32f7006", "reject", "remove the residue production burden"),
    ],
)
def test_unresolved_field_or_metal_models_and_missing_delivery_are_blocked(rule_id, disposition, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == disposition
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,disposition,reason",
    [
        ("bp-e34a0a81f4b9a854", "reject", "counts active NaOCl"),
        ("bp-d1a63bc971f930f2", "reject", "unit-process description says gaseous"),
        ("bp-a1a3d337aa03c0c5", "reject", "entirely wet oil-separator sludge"),
    ],
)
def test_unresolved_supplier_specification_blocks_conversion(rule_id, disposition, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, disposition)
    assert reason in finding.message


@pytest.mark.parametrize(
    "rule_id,amount,reason",
    [
        ("bp-9a66f0efd7e4d7a5", -2, "The native service begins at the landfill"),
        ("bp-501de0127fac40a5", -2, "freight for collection of the actual waste"),
        ("bp-e9c56cb0edc028f6", 2, "finished-fuel distribution"),
        ("bp-7d9db4b1dc5251f6", 2, "nested transport to the user"),
        ("bp-411468458f269c44", 2, "moves finished board from the factory to customers"),
        ("bp-f43f993bdae5621a", 2, "moves finished board from the factory to customers"),
        ("bp-ea1445ee65d6febc", -2, "freight brings in cement"),
        pytest.param("bp-d618f3f523794aaa", 2, "original product delivery", id="dn200-pipe-delivery"),
    ],
)
def test_delivered_markets_cannot_use_an_at_gate_supplier(rule_id, amount, reason):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": amount})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == "reject"
    assert reason in finding.message


def test_reviewed_ae7_market_keeps_three_producer_routes_and_three_delivery_modes():
    original = foreground({**rule("bp-92c5d186d8e2543e")["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    assert converted["exchanges"][1]["amount"] == 2
    links = {edge["name"]: edge for edge in helper["exchanges"] if edge["type"] == "technosphere"}
    assert {name for name, edge in links.items() if edge["unit"] == "kilogram"} == {
        "Ethoxylated alcohols (AE7), coconut oil, at plant",
        "Ethoxylated alcohols (AE7), palm kernel oil, at plant",
        "Ethoxylated alcohols (AE7), petrochemical, at plant",
    }
    freight = {name: edge["amount"] for name, edge in links.items() if edge["unit"] == "ton kilometer"}
    assert freight == {
        "Transport, barge": pytest.approx(0.0219),
        "Transport, freight, lorry, fleet average": pytest.approx(0.1713),
        "Transport, freight, rail": pytest.approx(0.0438),
    }


@pytest.mark.parametrize("rule_id", ["bp-492a6bd4d9afef90", "bp-78e79e422e9a0f0e", "bp-d7a94a46cfdb03b5"])
def test_bottom_ash_graphs_reusing_source_releases_block_before_creating_helpers(rule_id):
    supplier = rule(rule_id)["source"]
    original = foreground(
        {**supplier, "type": "technosphere", "amount": -3},
        {**supplier, "type": "technosphere", "amount": 2},
    )
    before = original.data
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and original.data == before and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert "direct releases from the licensed source inventory" in finding.message
    assert finding.details["matching_paths"] == ("datasets[0].exchanges[1]", "datasets[0].exchanges[2]")


def test_reviewed_ribbon_cable_market_keeps_plant_and_both_delivery_modes():
    rule_id = "bp-4f9f0bb31d6d8487"
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.5}
    original = foreground(demand)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    assert converted["exchanges"][1]["amount"] == 2.5
    assert converted["exchanges"][1]["name"] == helper["name"]
    assert {row["name"]: (row["location"], row["unit"], row["amount"]) for row in helper["exchanges"][1:]} == {
        "Cable, ribbon cable, 20-pin, with plugs, at plant": ("GLO", "kilogram", 1),
        "Transport, freight, lorry, fleet average": ("RER", "ton kilometer", pytest.approx(0.02)),
        "Transport, freight, rail": ("RER", "ton kilometer", pytest.approx(0.02)),
    }

    alternative = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["native_alternative"]
    assert len(alternative["foregrounds"]) == 8
    scope = next(
        owner
        for owner in alternative["foregrounds"]
        if owner["identity"][0] == "charging feeder cable production, 10 m"
    )
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, scope["identity"], strict=True))
    feeder = {
        **identity,
        "code": scope["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    strict = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    scoped = execute_background_migration(original.replace(data=[feeder]), TARGET, PackageCatalogProvider(), strict)
    assert scoped.succeeded
    (converted_feeder,) = scoped.value.data
    cable = converted_feeder["exchanges"][1]
    assert tuple(cable[field] for field in fields) == tuple(alternative["target_witness"]["identity"])
    assert cable["amount"] == 2.5


def test_capacitor_waste_helper_preserves_separate_collection_and_treatment():
    supplier = rule("bp-d8bc379817d28249")["source"]
    original = foreground({**supplier, "type": "technosphere", "amount": -3})
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert (parent["exchanges"][1]["name"], parent["exchanges"][1]["amount"]) == (helper["name"], 3)
    demand = [row for row in helper["exchanges"] if row["type"] == "technosphere"]
    treatment = [row for row in demand if row["unit"] == "kilogram"]
    assert {row["name"] for row in treatment} == {"Disposal, capacitors, 0% water, to hazardous waste incineration"}
    assert sum(row["amount"] for row in treatment) == pytest.approx(1)
    assert {row["name"]: row["amount"] for row in demand if row["unit"] == "ton kilometer"} == {
        "Transport, freight, lorry, fleet average": pytest.approx(0.01932),
        "Transport, freight, rail": pytest.approx(0.0112),
    }


def test_used_cable_market_preserves_separate_collection_and_treatment():
    supplier = rule("bp-52828067ef17bf01")["source"]
    original = foreground(
        {**supplier, "type": "technosphere", "amount": -3},
        {**supplier, "type": "technosphere", "amount": 2},
    )
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    parent, *helpers = result.value.data
    by_name = {dataset["name"]: dataset for dataset in helpers}
    market = by_name[parent["exchanges"][1]["name"]]
    assert [(row["name"], row["amount"]) for row in parent["exchanges"][1:]] == [
        (market["name"], 3),
        (market["name"], -2),
    ]
    assert {row["name"]: row["amount"] for row in market["exchanges"] if row["unit"] == "ton kilometer"} == {
        "Transport, freight, lorry, fleet average": pytest.approx(0.01932),
        "Transport, freight, rail": pytest.approx(0.0112),
    }
    (treatment_link,) = [
        row for row in market["exchanges"] if row["type"] == "technosphere" and row["unit"] == "kilogram"
    ]
    assert treatment_link["amount"] == 1
    treatment = by_name[treatment_link["name"]]
    inputs = {row["name"]: row["amount"] for row in treatment["exchanges"] if row["type"] == "technosphere"}
    assert inputs.pop("Electricity, medium voltage, at grid") == pytest.approx(0.18)
    assert inputs.pop("Manual treatment plant, WEEE scrap") == pytest.approx(4e-10, rel=1e-8, abs=0)
    assert len(inputs) == 2 and inputs.keys() <= by_name.keys()
    assert sum(inputs.values()) == pytest.approx(0.34)
    assert all(
        any(
            row["name"] == "Disposal, wire plastic, 3.55% water, to municipal incineration"
            for row in by_name[name]["exchanges"]
        )
        for name in inputs
    )


@pytest.mark.parametrize("rule_id", ["bp-b2b44e7d944e10ff", "bp-ecef9d0a16a1cedd", "bp-9202f6e4aa4e02bd"])
def test_decommissioning_helper_with_copper_sent_to_concrete_is_blocked(rule_id):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -1})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")
    assert "copper" in finding.message and "concrete" in finding.message


def test_glass_disposal_market_keeps_collection_and_uses_the_plant_gate():
    supplier = rule("bp-1472e083e5590d89")["source"]
    original = foreground({**supplier, "type": "technosphere", "amount": -3})
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    parent, *helpers = result.value.data
    demand = parent["exchanges"][1]
    assert demand["amount"] == 3
    market = next(helper for helper in helpers if helper["name"] == demand["name"])
    supply = [row for row in market["exchanges"] if row["type"] == "technosphere"]
    (collection,) = [row for row in supply if row["unit"] == "ton kilometer"]
    assert collection["name"] == "Transport, freight, lorry, fleet average"
    assert collection["amount"] == pytest.approx(0.077)
    (incineration,) = [row for row in supply if "municipal incineration" in row["name"]]
    assert incineration["name"] == "Disposal, glass, 0% water, to municipal incineration"
    assert incineration["amount"] == pytest.approx(0.126083373)


@pytest.mark.parametrize(
    "rule_id, target_name, location, recipe_id",
    [
        ("bp-9f6f2c29e3e84ba1", "Tetrahydrofuran, at plant", "RER", None),
        ("bp-52f666736ea47479", "Tetrachloroethylene, at plant", "WEU", None),
        (
            "bp-0258632fdcd150ed",
            "Hydrogen sulphide, at plant, with recovered refinery sulphur",
            "RER",
            "clic-hydrogen-sulphide-with-refinery-sulphur",
        ),
    ],
)
def test_clic_battery_solvents_and_sulphide_keep_reviewed_purchase_mass(rule_id, target_name, location, recipe_id):
    supplier = rule(rule_id)["source"]
    demand = {**supplier, "type": "technosphere", "amount": 3}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    unrelated = foreground(demand)
    blocked = execute_background_migration(unrelated, TARGET, provider, policy)
    assert not blocked.succeeded
    assert any(issue.code == "migration.uvek_supplier_quality_blocked" for issue in blocked.report.issues)
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["confidence"] == "medium"

    for owner in decision["foregrounds"]:
        identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
        original = unrelated.replace(
            data=[
                {
                    **identity,
                    "code": owner["code"],
                    "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
                }
            ]
        )
        result = execute_background_migration(original, TARGET, provider, policy)
        assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
        parent, *helpers = result.value.data
        exchange = parent["exchanges"][1]
        assert (exchange["location"], exchange["unit"], exchange["amount"]) == (location, "kilogram", 3)
        if recipe_id is None:
            assert not helpers
            assert exchange["name"] == target_name
        else:
            (helper,) = helpers
            assert helper["brightpath_conversion"]["recipe_id"] == recipe_id
            assert exchange["name"] == helper["name"]
            assert helper["name"].startswith(f"{target_name} [BrightPath UVEK conversion ")


def test_diammonium_phosphate_keeps_distinct_nutrient_amounts():
    nitrogen = rule("bp-4ca8c9beafdb242f")["source"]
    phosphorus = rule("bp-aa6a91c819873dbd")["source"]
    original = foreground(
        {**nitrogen, "type": "technosphere", "amount": 3},
        {**phosphorus, "type": "technosphere", "amount": -2},
    )
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (parent,) = result.value.data
    assert [(row["name"], row["unit"], row["amount"]) for row in parent["exchanges"][1:]] == [
        ("Diammonium phosphate, as N, at regional storehouse", "kilogram", 3),
        ("Diammonium phosphate, as P2O5, at regional storehouse", "kilogram", -2),
    ]


def test_cane_ethanol_keeps_the_amount_on_its_pure_ethanol_basis():
    supplier = rule("bp-a82ee2b295865ac4")["source"]
    original = foreground({**supplier, "type": "technosphere", "amount": 7})
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (parent,) = result.value.data
    output = parent["exchanges"][1]
    assert (output["name"], output["unit"], output["amount"]) == (
        "Ethanol, 95% in H2O, from sugar cane, at fermentation plant",
        "kilogram",
        7,
    )


def test_palm_kernel_ethoxylate_preserves_the_ae7_grade():
    supplier = rule("bp-8087940c77637d66")["source"]
    original = foreground({**supplier, "type": "technosphere", "amount": 2.5})
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (parent,) = result.value.data
    demand = parent["exchanges"][1]
    assert (demand["name"], demand["unit"], demand["amount"]) == (
        "Ethoxylated alcohols (AE7), palm kernel oil, at plant",
        "kilogram",
        2.5,
    )


def test_swiss_rail_freight_links_to_native_sbb_average_and_preserves_signed_quantities():
    supplier = rule("bp-d927cae0a698b9b7")["source"]
    original = foreground(
        {**supplier, "type": "technosphere", "amount": 5},
        {**supplier, "type": "technosphere", "amount": -2},
    )
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (parent,) = result.value.data
    assert [(row["name"], row["location"], row["unit"], row["amount"]) for row in parent["exchanges"][1:]] == [
        ("Transport, freight, rail, electricity with shunting", "CH", "ton kilometer", 5),
        ("Transport, freight, rail, electricity with shunting", "CH", "ton kilometer", -2),
    ]


def test_road_decommissioning_keeps_signed_demand_and_the_excavation_service():
    supplier = rule("bp-1d1861caf2f60e22")["source"]
    original = foreground({**supplier, "type": "technosphere", "amount": -2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert (parent["exchanges"][1]["name"], parent["exchanges"][1]["amount"]) == (helper["name"], 2)
    assert helper["unit"] == "meter-year"
    (excavation,) = [row for row in helper["exchanges"] if row["type"] == "technosphere"]
    assert (excavation["name"], excavation["unit"], excavation["amount"]) == (
        "Excavation, skid-steer loader",
        "cubic meter",
        pytest.approx(0.062),
    )


def test_sawnwood_producer_matches_sawmill_but_delivered_market_is_blocked():
    producer = rule("bp-3d48a441dbb368f1")
    market = rule("bp-4f6ad2f18d18cdbd")
    assert producer["target"] == market["target"]
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    original = foreground({**producer["source"], "type": "technosphere", "amount": 1.5})
    result = execute_background_migration(original, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    exchange = converted["exchanges"][1]
    assert (exchange["name"], exchange["unit"], exchange["amount"]) == (
        "Sawnwood, beam, hardwood, raw, air dried (u=20%), at sawmill",
        "cubic meter",
        1.5,
    )

    original = foreground({**market["source"], "type": "technosphere", "amount": 1.5})
    result = execute_background_migration(original, TARGET, catalog, policy)
    assert not result.succeeded and result.value is original
    assert not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == "reject"
    assert "product delivery" in finding.message


@pytest.mark.parametrize(
    "rule_id,product",
    [
        ("bp-ea293763498e53ec", "waste newspaper"),
        ("bp-ef4d672a2607e617", "waste packaging paper"),
    ],
)
def test_reviewed_swiss_paper_stock_market_preserves_both_delivery_modes(rule_id, product):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": 3})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    converted, *helpers = result.value.data
    demand = converted["exchanges"][1]
    assert demand["amount"] == 3
    by_code = {helper["code"]: helper for helper in helpers}
    market = by_code[demand["input"][1]]
    reference_fields = ("name", "reference product", "location", "unit")
    by_reference = {tuple(helper[field] for field in reference_fields): helper for helper in helpers}
    _, road, rail, stock = market["exchanges"]
    assert (road["name"], road["amount"]) == ("Transport, freight, lorry, fleet average", pytest.approx(0.02577))
    assert rail["amount"] == pytest.approx(0.00356)
    rail_helper = by_reference[tuple(rail[field] for field in reference_fields)]
    assert {row["name"] for row in rail_helper["exchanges"][1:]} == {
        "Transport, freight, rail, diesel, with particle filter",
        "Transport, freight, rail, electricity with shunting",
    }
    assert stock["amount"] == 1
    stock_helper = by_reference[tuple(stock[field] for field in reference_fields)]
    assert stock_helper["reference product"] == product
    assert [row["type"] for row in stock_helper["exchanges"]] == ["production"]


@pytest.mark.parametrize(
    "rule_id,amount,name,model_difference",
    [
        ("bp-247c70a55da93ad5", 2, "Lime, hydraulic, at plant", "about half the hard coal"),
        (
            "bp-3c693b16f61820c4",
            -2,
            "Disposal, sludge from steel rolling, 20% water, to residual material landfill",
            "documented extrapolation from steel slag",
        ),
        (
            "bp-8ba1a05d3947e096",
            -2,
            "Treatment, sewage, unpolluted, to wastewater treatment, class 3",
            "uses less electricity",
        ),
        ("bp-ee7a69e4b9a0582d", 2, "Irrigation, sprinkler", "figure 14, specifies about 0.61 kWh"),
        (
            "bp-a5db09238f9e8af5",
            -2,
            "Treatment, tube collector production effluent, to wastewater treatment, class 2",
            "higher silver and tin releases",
        ),
        ("bp-fc01ae2868871100", 2, "Water, deionised, at plant", "same incoming water quantity"),
        ("bp-ff037e95b53d5e33", 2, "Electricity, low voltage, at grid", "1.32 kWh of generation"),
        ("bp-470909ada6f5a422", 2, "Electricity, high voltage, at grid", "even split of reservoir and run-of-river"),
        ("bp-202b754502368791", 2, "Electricity, medium voltage, at grid", "omits the standalone Great Britain grid"),
        (
            "bp-f5b246b43a002a53",
            2,
            "xx Mercury, from fluorescent lamps treatment, at plant",
            "separate disposal processes carry the treatment inventory",
        ),
        (
            "bp-18ea3dd6f0f51e62",
            2,
            "Electricity, hydropower, at reservoir power plant, alpine region",
            "scaling the dam inventory to a kilowatt-hour",
        ),
        (
            "bp-62804459e120c54c",
            2,
            "Electricity, nuclear, at power plant boiling water reactor",
            "40% to reprocessing in UVEK and 19% in ecoinvent",
        ),
        (
            "bp-1df36b97c12e8adb",
            2,
            "Electricity, hard coal, at power plant",
            "allocates the cogeneration portion between heat and power by exergy",
        ),
        (
            "bp-84dcff7694e15d91",
            -2,
            "Disposal, polyethylene/polypropylene products, to municipal waste incineration",
            "0.0293 tonne-kilometres by road and rail",
        ),
        (
            "bp-c7850b09070f7b20",
            -2,
            "Disposal, municipal solid waste, 22.9% water, to municipal incineration",
            "outgoing residues and auxiliary supplies",
        ),
        (
            "bp-e667c164afe22993",
            2,
            "Wood pellet, measured as dry mass, at plant",
            "uses substantially less pellet heat",
        ),
        (
            "bp-3573d4d2ee6ead7b",
            2,
            "Heat, wood pellets, at furnace 15kW",
            "within the source operating class",
        ),
        ("bp-7f6e4e7d47b27ad1", 2, "Waste paper, sorted, for further treatment", "at the deinking mill gate"),
        ("bp-784eaa38818bbb13", 2, "Rhodium, at regional storage", "older European mix"),
        ("bp-5541747fd8380a81", 2, "Borax, anhydrous, powder, at plant", "omits final delivery"),
        (
            "bp-b842828621746864",
            2,
            "xx Production of carton board boxes, gravure printing, at plant",
            "separately purchased cartonboard",
        ),
        (
            "bp-1c3a7bf5c127863a",
            2,
            "Sodium hydroxide, 50% in H2O, mercury cell, at plant",
            "Preserve active kilograms",
        ),
        ("bp-c1e437fcf18c55fc", 2, "Waste paper, sorted, for further treatment", "at the deinking mill gate"),
        ("bp-5a5568dacad87386", 2, "Heat, hardwood chips from forest, at furnace 1000kW", "wet hardwood"),
        ("bp-f4846a4f0408d12a", 2, "Heat, softwood chips from forest, at furnace 1000kW", "wet softwood"),
        ("bp-475d00e1b376f5f1", 2, "Heat, hardwood chips from forest, at furnace 50kW", "wet hardwood"),
        ("bp-47e30fb276dff65f", 2, "Heat, softwood chips from forest, at furnace 50kW", "wet softwood"),
        ("bp-16b405474ea1f7cf", 2, "Heat, softwood chips from forest, at furnace 300kW", "wet softwood"),
        ("bp-779a70385b05fafa", 2, "Heat, hardwood chips from forest, at furnace 50kW", "different equipment vintage"),
        ("bp-8517beeb1b2a87e9", 2, "Heat, softwood chips from forest, at furnace 50kW", "different equipment vintage"),
        ("bp-e00166de71f1f5a7", 2, "Heat, wood pellets, at furnace 15kW", "household-scale wood pellets"),
        ("bp-5f51cc3133051207", 2, "Heat, wood pellets, at furnace 15kW", "household-scale wood pellets"),
        ("bp-6fae304d2a16b89d", 2, "Heat, wood pellets, at furnace 15kW", "household-scale wood pellets"),
        (
            "bp-f4a3b1ec004902b2",
            -2,
            "Disposal, air filter, central unit, 600 m3/h",
            "same design",
        ),
        (
            "bp-9be95cb50b7c60c0",
            2,
            "xx Milling, aluminium, average",
            "already allocated stock with no treatment exchanges",
        ),
        (
            "bp-731097c4a99f1e7a",
            2,
            "Foam glass, at plant",
            "same density and thermal conductivity",
        ),
        (
            "bp-f676b209902fecb0",
            -2,
            "Disposal, emulsion paint remains, 0% water, to hazardous waste incineration",
            "identical exchanges and one signed waste reference",
        ),
        (
            "bp-d64a02a252538aa0",
            2,
            "Adipic acid, at plant",
            "over four times the direct nitrous oxide",
        ),
        (
            "bp-7f7c886539fef393",
            2,
            "Copper collector foil production, for Li-ion battery",
            "copper input and copper rolling",
        ),
        (
            "bp-adaf74434ea8c156",
            -2,
            "Disposal, capacitors, 0% water, to hazardous waste incineration",
            "identical exchanges and one signed waste reference",
        ),
        (
            "bp-888a60515333083b",
            2,
            "Gravel, round, at mine",
            "different sand-to-gravel production share",
        ),
        (
            "bp-3c2c7f1dbcff4413",
            -2,
            "Disposal, spoil from coal mining, in surface landfill",
            "non-hazardous waste accounting indicator",
        ),
        (
            "bp-06a4f73da19b29bc",
            2,
            "Sawnwood, beam, hardwood, dried (u=10%), planed, at sawmill",
            "uses Swiss timber and utilities for the same European sawmill specification",
        ),
        (
            "bp-06184f52b95ab771",
            2,
            "Extrusion, plastic film",
            "matching equipment operation, finished yield per kilogram",
        ),
        (
            "bp-f90e582b59002b65",
            2,
            "Electricity, oil, at power plant",
            "accounts for useful heat by exergy",
        ),
        (
            "bp-bb0d2285a4ce46b5",
            2,
            "Transport, freight, lorry, diesel, 18t gross weight, 2010, EURO-V, long haul",
            "the 18-tonne rated long-haul member of the same class",
        ),
        (
            "bp-495f5d0604658b3c",
            2,
            "Ammonia, liquid, at regional storehouse",
            "medium-confidence proxy for the European market",
        ),
        (
            "bp-fe711136ab4271bf",
            2,
            "Tap water, at user",
            "different regional sourcing and network assumptions",
        ),
        (
            "bp-f757d6fac62c8228",
            2,
            "Electricity, low voltage, at grid",
            "retains the supply and voltage-conversion stages",
        ),
        ("bp-eb04730488ad462a", 2, "Copper, at regional storage", "secondary cathode copper and freight"),
        ("bp-18e8ed0207bbd5f8", 2, "Tap water, at user", "include pumping and distribution"),
        (
            "bp-ff69d56618594d0b",
            2,
            "Transport, freight, lorry, diesel, 26t gross weight, 2020, EURO-VI, long haul",
            "different load, fuel and driving assumptions",
        ),
        ("bp-5f15e57a25891a07", 2, "Transport, freight, lorry, fleet average", "duty cycles differ by model"),
        ("bp-7b0f21cdcfdbf2d9", 2, "Transport, freight, rail", "infrastructure allocation assumptions differ"),
        ("bp-49ee68bac97a1faf", 2, "Transport, freight, rail, diesel", "passes through diesel freight rail"),
        ("bp-7ca3587cbfe4ce9b", 2, "Reinforcing steel, at regional storage", "land freight to storage"),
        ("bp-72de3c98e6b45c2b", 2, "Electricity, medium voltage, at grid", "municipal waste combustion"),
        ("bp-c5da611e48004186", 2, "Electricity, low voltage, at grid", "includes photovoltaic generation"),
        ("bp-45c9f9c3254ce0de", 2, "Electricity, medium voltage, at grid", "geographic generation proxies"),
        (
            "bp-cf67164527222e3d",
            2,
            "Transport, freight, lorry, diesel, 40t gross weight, 2002, EURO-III, long haul",
            "payload and road and vehicle maintenance assumptions differ",
        ),
        ("bp-714b90acb435b476", 2, "Sand, market mix, at regional storage", "its own quarry allocation"),
        ("bp-94e99d669f988a94", 2, "Kerosene, at regional storage", "overland and inland water transport"),
        ("bp-246ded4942525493", 2, "Light fuel oil, at regional storage", "from the refinery to consumers"),
        ("bp-b80976e787fd9cd2", 2, "Injection moulding", "customer supplies the main resin separately"),
        (
            "bp-452d8a3ac0cdfae0",
            2,
            "Electricity, at cogen 1MWe lean burn, allocation exergy",
            "allocate joint operation by exergy",
        ),
        (
            "bp-0ca8243428726044",
            2,
            "Heat, at cogen 1MWe lean burn, allocation exergy",
            "allocate joint operation by exergy",
        ),
        ("bp-3957e7cc9358ee62", 2, "Lead, at regional storage", "includes road, rail and ocean transport"),
        ("bp-4844549cc0c07d18", 2, "Epoxy resin, liquid, at plant", "same precursor family"),
        ("bp-a125a65e1fdd4b75", 2, "Potato planting", "diesel demand"),
        ("bp-afef0500308944f6", 2, "Potato planting", "without added transport or losses"),
        ("bp-9879ba8386ed097e", 2, "Potato grading", "per kilogram of ungraded potatoes"),
        ("bp-779d80e9145d2457", 2, "Potato grading", "without adding transport or losses"),
        ("bp-8f02e7527e42cb4e", 2, "Packing, cement", "cement supplied separately by the caller"),
        ("bp-374bffd96cb63d38", 2, "Packing, cement", "adding no transport or losses"),
        *[
            (rule_id, 2, name, "Preserve the installation count")
            for name, rules in (
                ("Paper machine, at paper mill", ("bp-36d9aa85d7692d7e", "bp-d15276a1b290c727")),
                ("Paper mill, integrated", ("bp-140cc7e89a89adc1", "bp-015a1d1c07f3d148")),
                ("Paper mill, non-integrated", ("bp-4cea519fff525672", "bp-97d3a1b452c04e5d")),
                ("Pulp plant", ("bp-402d48c6a9d040ce", "bp-0bf4fc17891a8744")),
                ("Waste paper sorting plant", ("bp-7f92c1ae871b048c", "bp-ec27316a9d3ec43b")),
            )
            for rule_id in rules
        ],
        *[
            (rule_id, 2, name, "Preserve the reference quantity")
            for name, rules in (
                ("Sawnwood, hardwood, raw, at saw", ("bp-f30ad52c40e7efb6", "bp-25748cf9aa131bc4")),
                ("Sawnwood, softwood, raw, at saw", ("bp-d9f39c7fe0166907",)),
                ("Slab and siding, softwood, wet, measured as dry mass, at sawmill", ("bp-28d58048849d2b3d",)),
                (
                    "Saw dust, loose, hardwood, wet, measured as dry mass, at saw",
                    ("bp-add960ad67fd8fc2", "bp-5ae87a0f896370b3"),
                ),
                ("Saw dust, loose, softwood, wet, measured as dry mass, at saw", ("bp-9a594e119d9083ab",)),
            )
            for rule_id in rules
        ],
        *[
            (rule_id, 2, f"Sawnwood, production mix, {grade}, at sawmill", "Preserve the cubic metres")
            for rule_id, grade in (
                ("bp-5fb10501698cd437", "hardwood, raw, dried (u=10%)"),
                ("bp-9b981e18e112e6f9", "softwood, raw, dried (u=10%)"),
                ("bp-16a1b4bcf6042bae", "softwood, dried (u=10%), planed"),
            )
        ],
        *[
            (rule_id, 2, f"{kind} chips, {wood}, wet, measured as dry mass, at sawmill", "Preserve the dry kilograms")
            for kind, wood, rules in (
                ("Bark", "hardwood", ("bp-3c7f96c6052c23a0", "bp-3cc1eb06032375ee")),
                ("Bark", "softwood", ("bp-787cb6effae14088", "bp-05564cba946f478b")),
                ("Wood", "hardwood", ("bp-024162b533a76d9b", "bp-6e1b83cce0170ead")),
                ("Wood", "softwood", ("bp-1227aa667d19573d",)),
            )
            for rule_id in rules
        ],
        *[
            (rule_id, 2, name, "Preserve the kilograms of refinery output")
            for name, rule_ids in (
                ("Diesel, at refinery", ("bp-e6e80343a8900946", "bp-fc4fbff622e409cc")),
                ("Kerosene, at refinery", ("bp-49a97ddbc6706fdd",)),
                ("Petroleum coke, at refinery", ("bp-408454f7152540a8",)),
                ("Heavy fuel oil, at refinery", ("bp-ebec86b68ae4899d",)),
                ("Refinery gas, at refinery", ("bp-8cc643aae6b24d9b", "bp-ea6b2d15588f3d3b")),
                ("Naphtha, at refinery", ("bp-dcf7f779a5b2059f", "bp-f6ff964bc0711773")),
                ("Light fuel oil, at refinery", ("bp-0592a7db8704daf0", "bp-d4375d169e037065")),
            )
            for rule_id in rule_ids
        ],
        *[
            (rule_id, 2, name, "specified resin")
            for name, rule_ids in (
                (
                    "Polyethylene, HDPE, granulate, at plant",
                    ("bp-0eadbc5da608ebfd", "bp-3113a6f642765fa0", "bp-cdc3835f8a9bb426", "bp-1b0f60bf3f22a7bc"),
                ),
                (
                    "Polyethylene, LDPE, granulate, at plant",
                    ("bp-87a7139e51fb406d", "bp-d8e8cc1d82e16130", "bp-f0b983a37f0faea7", "bp-8616ccd1a6adf920"),
                ),
                (
                    "Polyethylene terephthalate, granulate, amorphous, at plant",
                    ("bp-588c12df0b079473", "bp-ce2407d0d5a06fca"),
                ),
                (
                    "Polyethylene terephthalate, granulate, bottle grade, at plant",
                    ("bp-2d97b69ccc20d0f0", "bp-48182053d8087198"),
                ),
                (
                    "Polypropylene, granulate, at plant",
                    (
                        "bp-7a575770a4b0eba4",
                        "bp-9c402e9299facdbe",
                        "bp-f53d37cd37936ab2",
                        "bp-8b72216eb49d5b4d",
                        "bp-9ac015ebe8dfc5e3",
                        "bp-448fb062f59d7876",
                    ),
                ),
                ("Polystyrene, general purpose, GPPS, at plant", ("bp-e2e3cc3d0b434ab0",)),
                ("Polystyrene, high impact, HIPS, at plant", ("bp-54fb1939365f600c",)),
            )
            for rule_id in rule_ids
        ],
        *[
            (rule_id, 2, f"Wood chips, {wood}, wet, measured as dry mass, at sawmill", "chipping electricity requirement")
            for rule_id, wood in (("bp-ee88cdf9774c4403", "hardwood"), ("bp-fdd2f7bdc0ccf929", "softwood"))
        ],
        *[
            (rule_id, 2, "Grass seed organic, at regional storehouse", "10% moisture")
            for rule_id in ("bp-3dd6450000ec9faf", "bp-f0f3c19217572806", "bp-32b13fbd363e320e")
        ],
        *[
            (rule_id, 2, name, "Preserve the fresh kilograms of prepared seed")
            for name, rule_ids in (
                ("Pea seed IP, at regional storehouse", ("bp-a0589709438a7672", "bp-d515b09b0a79ffa2")),
                ("Pea seed organic, at regional storehouse", ("bp-d480e4e20d93017e", "bp-ba5972f199158a47")),
                ("Wheat seed organic, at regional storehouse", ("bp-e5362c7ad7035b88", "bp-51b627c2c6b88495")),
                ("Wheat seed IP, at regional storehouse", ("bp-c3235caccf4d7ec8",)),
            )
            for rule_id in rule_ids
        ],
        *[
            (rule_id, 2, f"Furnace, wood chips, hardwood, {power}kW", "automatic fuel feed")
            for power, rule_ids in (
                (1000, ("bp-7a549f99e808ae8e", "bp-788806bfd861a599", "bp-51e77cb7e9856bf6")),
                (5000, ("bp-82133b468f88ea57", "bp-008bd049fc15eb9d", "bp-8a76e619ce9d39bf")),
            )
            for rule_id in rule_ids
        ],
        *[
            (rule_id, 2, "Average mineral fertiliser, as K2O, at regional storehouse", "Preserve the potassium dose")
            for rule_id in (
                "bp-690af2fdfec79a4b",
                "bp-bc0cce12614575ab",
                "bp-b4b5dd626f0cab2f",
                "bp-0224fc5986cb57f4",
                "bp-46c82fca9baa9494",
                "bp-805d1adcc96b32a3",
                "bp-b6a8e5771d7ed989",
            )
        ],
        (
            "bp-2d4ca917d5aa5740",
            2,
            "Transport, freight, lorry, diesel, 18t gross weight, 2006, EURO-IV, long haul",
            "same emissions class",
        ),
        (
            "bp-680d5747b3574082",
            2,
            "Transport, freight, rail, diesel, without particle filter",
            "Austrian traction consumption",
        ),
        (
            "bp-9416aed6d9c4fa3f",
            2,
            "xx Calcium chloride, from hypochlorination of allyl chloride, at plant",
            "active calcium chloride",
        ),
        *[
            (rule_id, 2, f"Electricity, nuclear, at power plant {technology} water reactor", f"native {loc} producer")
            for rule_id, technology, loc in (
                ("bp-8117384d902eaac5", "pressure", "FR"),
                ("bp-932a46769177b4c4", "pressure", "CH"),
                ("bp-7ee2b78246789b95", "boiling", "DE"),
            )
        ],
    ],
)
def test_documented_modelling_differences_allow_direct_conversion(rule_id, amount, name, model_difference):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": amount})
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    exchange = dataset["exchanges"][1]
    assert (exchange["name"], exchange["amount"]) == (name, 2)
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_approved"]
    assert finding.details["confidence"] == "medium"
    assert model_difference in finding.message


@pytest.mark.parametrize(
    "rule_id,location,name,unit",
    [
        ("bp-b1c848d10c671d4e", "BR", "Tap water, water balance according to MoeK 2013, at user", "kilogram"),
        ("bp-7d638cba68e295b2", "IN", "Tap water, water balance according to MoeK 2013, at user", "kilogram"),
        ("bp-5d81d9c06acf9a3c", "AU", "Electricity, high voltage, at grid", "kilowatt hour"),
        ("bp-44c7195a29158540", "RNA", "Electricity, high voltage, at grid", "kilowatt hour"),
        ("bp-b1c5bccd675656ac", "RU", "Hard coal, at regional storage", "kilogram"),
        ("bp-ddfc7a065a8c7309", "US", "Hard coal, at regional storage", "kilogram"),
        (
            "bp-61178cfdbac64a96",
            "RER",
            "Compressed air, average installation, >30kW, 6 bar gauge, at supply network",
            "cubic meter",
        ),
    ],
)
def test_312_native_delivered_utility_preserves_quantity(rule_id, location, name, unit):
    supplier = rule(rule_id)
    original = foreground({**supplier["source"], "type": "technosphere", "amount": 2})
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    exchange = dataset["exchanges"][1]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (name, location, unit, 2)
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_approved"]
    assert finding.details["confidence"] == "medium"
    assert {p["source_profile"]["version"] for p in supplier["reference_flow_sign_review"]["profiles"]} == {"3.12"}
    history = load_uvek_technosphere_history()
    archived = next(entry for entry in history["replace"] if entry["id"] == rule_id)
    historic = next(
        item
        for item in archived["reference_flow_sign_review"]["profiles"]
        if item["source_profile"]["version"] == "3.9"
    )
    assert historic["review"]["status"] == "verified"
    historic_target = historic.get("target", archived["target"])
    if location in {"BR", "IN"}:
        # The archived 3.9 water used a European proxy, not the current local utility.
        (historic_water,) = history["recipes"][historic_target["recipe_ref"]]["inputs"]
        assert (historic_water["name"], historic_water["location"], historic_water["amount"]) == (
            "Tap water, at user",
            "RER",
            1,
        )
    else:
        assert historic_target == supplier["target"]


def test_312_country_gas_markets_preserve_recorded_net_energy():
    from scripts.review_uvek_ferrosilicon_gas import COUNTRY_GAS_312

    rules = [entry for entry in load_uvek_technosphere_resource()["replace"] if entry["id"] in COUNTRY_GAS_312]
    assert len(rules) == 28
    original = foreground(*({**entry["source"], "type": "technosphere", "amount": 2} for entry in rules))
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    for exchange, entry in zip(dataset["exchanges"][1:], rules, strict=True):
        assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
            entry["target"]["name"],
            entry["source"]["location"],
            "megajoule",
            72,
        )
    approvals = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_approved"]
    assert {issue.details["rule_id"] for issue in approvals} == COUNTRY_GAS_312
    assert {issue.details["confidence"] for issue in approvals} == {"medium"}


@pytest.mark.parametrize(
    "rule_id,amount,supplier,unit,expected",
    [
        ("bp-4b1d84179efa58e8", -2, "Shredding, electrical and electronic scrap", "kilogram", 2),
        ("bp-ab9ef0df411ba0fe", 43, "Diesel, burned in agricultural machine", "kilogram", 1),
        ("bp-0011da9202e829d4", 2, "Steel, electric, un- and low-alloyed, at plant", "kilogram", 2),
        (
            "bp-41c3959ef9f65d3c",
            2,
            "Transport, freight, lorry, diesel, 40t gross weight, 2020, EURO-VI, long haul",
            "ton kilometer",
            2,
        ),
        ("bp-f7cc2346dd145561", 2, "Heat, natural gas, at boiler condensing modulating >100kW", "megajoule", 2),
        (
            "bp-745c517f85a78ba7",
            2,
            "Natural gas, from medium pressure network (0.1-1 bar), at service station",
            "kilogram",
            2,
        ),
        ("bp-f524afd2a04b330b", 2, "Gallium, semiconductor-grade, at regional storage", "kilogram", 2),
        ("bp-3dbe33dd04cf2be1", 2, "Methanol, at regional storage", "kilogram", 2),
        ("bp-841f2bab300d95cf", 2, "Heavy fuel oil, at regional storage", "kilogram", 2),
        ("bp-8c1b13cbbd14174e", 2, "Kerosene, at regional storage", "kilogram", 2),
        ("bp-7e6f4062c7e8b87c", 2, "Light fuel oil, at regional storage", "kilogram", 2),
        ("bp-e4e35c0ff2032249", 2, "Heat, from natural gas", "megajoule", 2),
        ("bp-f7dd94e542cba21d", 2, "Heat, from natural gas", "megajoule", 2),
        ("bp-4a7e42807ddffd8a", 2, "Heat, from natural gas", "megajoule", 2),
        ("bp-9ef9955adff89a69", 2, "Polyvinylchloride, at regional storage", "kilogram", 2),
        ("bp-ee0bc21b39a02d99", 2, "Electricity, medium voltage, at grid", "kilowatt hour", 2),
        (
            "bp-f97a0081ce812346",
            2,
            "Transport, freight, lorry, diesel, 7.5t gross weight, 2006, EURO-IV, regional delivery",
            "ton kilometer",
            2,
        ),
        (
            "bp-f241a5dace8f37bc",
            2,
            "Transport, freight, lorry, diesel, 26t gross weight, 2020, EURO-VI, long haul",
            "ton kilometer",
            2,
        ),
        ("bp-044d46746cc73c41", -2, "Disposal, inert waste, 5% water, to construction waste landfill", "kilogram", 2),
        (
            "bp-716cb871b297caa5",
            -2,
            "Disposal, plastics, mixture, 15.3% water, to municipal incineration",
            "kilogram",
            2,
        ),
        ("bp-3c4fc855bcc17210", 2, "Tin, at regional storage", "kilogram", 2),
        ("bp-95e12ca391bcfe93", 2, "Transport, freight, lorry, fleet average", "ton kilometer", 2),
        ("bp-0fd81f6dcf2471cd", 2, "Electricity, hydropower, at run-of-river power plant", "kilowatt hour", 2),
        ("bp-f1bc637c4fcf6060", 2, "Water, deionised, at plant", "kilogram", 2),
        ("bp-263c185cdbca7a8c", 2, "Chromium steel 18/8, at plant", "kilogram", 2),
        ("bp-975df496dad5c2a7", 2, "Polyurethane, rigid foam, at plant", "kilogram", 2),
    ],
)
def test_clic_direct_matches_preserve_quantity_basis(rule_id, amount, supplier, unit, expected):
    source = {**rule(rule_id)["source"], "type": "technosphere", "amount": amount}
    result = execute_background_migration(
        foreground(source), TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    exchange = dataset["exchanges"][1]
    assert (exchange["name"], exchange["unit"], exchange["amount"]) == (supplier, unit, pytest.approx(expected))


@pytest.mark.parametrize(
    "rule_id,amount,target,foregrounds",
    [
        ("bp-c4e4184b24112209", 2, "Aluminium alloy, AlMg3, at plant", 3),
        ("bp-bdf3ceb8feaee3b9", -2, "Disposal, internal combustion engine, for passenger car", 128),
        ("bp-8c81d7f44cf4e235", 2, "Battery, lithium-ion, NMC622, passenger car, delivered", 109),
        ("bp-ea388fef0102af73", 2, "Battery cell, NMC-622, at factory gate", 1),
        ("bp-cbe4882cc31a8fc2", 2, "Primary aluminium ingot with Other Asia smelter electricity, at plant", 2),
        ("bp-35c7a09fc71ff9db", -2, "Treatment, sewage, to wastewater treatment, class 2", 55),
        ("bp-1e5665194f1a7a40", 2, "Pesticide unspecified, at regional storehouse", 5),
        ("bp-017349b2cbda287c", -2, "Treatment, rainwater mineral oil storage, to wastewater treatment, class 2", 51),
        (
            "bp-bff3edbd14ec0e95",
            -2,
            "Disposal, separator sludge, 90% water, to hazardous waste incineration",
            51,
        ),
        ("bp-64d27d9b41870b7d", -2, "Disposal, municipal solid waste, 22.9% water, to sanitary landfill", 51),
        ("bp-bad5423fd503d150", -2, "Disposal, municipal solid waste, 22.9% water, to sanitary landfill", 51),
        ("bp-6501bd73396374f4", 2, "Heat, light fuel oil, at boiler 100kW, average", 51),
        ("bp-8c3b3ceb3e9c8bef", -2, "Disposal, hard coal ash, 0% water, to residual material landfill", 10),
        ("bp-4be6319700d5ef19", 2, "Hard coal power plant", 2),
        ("bp-8ec82825a525039d", 2, "Sulfur dioxide retained in hard-coal wet scrubbing, with gypsum disposal", 5),
        ("bp-098818708c169d71", -2, "Disposal, copper, 0% water, to municipal incineration", 2),
        ("bp-402742e712341b13", -2, "Disposal, lead in car shredder residue, 0% water, to municipal incineration", 2),
        ("bp-ce5588e5e21b5ad0", -2, "Disposal, zinc in car shredder residue, 0% water, to municipal incineration", 2),
        ("bp-c050583a8ee4b3d7", 2, "Ammonia, liquid, at regional storehouse", 44),
        ("bp-11eb77f35655db2a", -2, "Disposal, Li-ions batteries, mixed technology", 149),
        ("bp-1240bf1e5820731a", 2, "Copper, at regional storage", 22),
        ("bp-82cb48b8f46820d5", 2, "Synthetic rubber, at plant", 57),
        ("bp-c5d34e59260d6ab0", 2, "Metal values from electric waste, in blister-copper, at converter", 19),
        ("bp-90d9ae3ee389f465", 2, "Cast iron, delivered to a European factory", 7),
        ("bp-2be1399569d5de28", 2, "Flat glass, uncoated, at plant", 10),
        ("bp-32d329d5cd56c9d8", 2, "Chemical plant, organics", 5),
        ("bp-76d8e69be0f742aa", 2, "Air compressor, screw-type compressor, 300 kW, at plant", 1),
        ("bp-688374518770ccba", 2, "Ceramic tiles, at regional storage", 9),
        ("bp-1979ee200d36825e", 2, "Platinum, at regional storage", 9),
        ("bp-a50439c1a11df652", 2, "Monoethanolamine, delivered", 47),
        ("bp-3643250abdbf0263", 2, "Ferric chloride, active mass in 40% solution, delivered", 34),
        ("bp-fa07d813e79d8e37", 2, "Hydrated lime for semi-dry scrubbing, delivered", 34),
        ("bp-9c5fc38656c5bb31", 2, "Ground limestone for wet scrubbing, delivered", 32),
        ("bp-cfeec327787c45f3", 2, "Hydrogen fluoride, at plant", 3),
        ("bp-825c838ffc438e46", 2, "Water, ultrapure, at plant", 3),
        ("bp-9ff26f9cc56aec97", 2, "Zinc, primary, at regional storage", 58),
        ("bp-4f69327dbf9d3e42", 2, "Lubricating oil, at plant", 49),
        ("bp-4b160d7ecc5a6a8c", 2, "Ethylene glycol, at plant", 15),
        ("bp-99faa5629490252a", 2, "Printed wiring board, surface mounted, unspec., Pb free, at plant", 24),
        ("bp-3f0c7b40c4645ba2", 2, "Nylon 66, at plant", 9),
        ("bp-e6188c164a47bc97", 2, "Nylon 66, at plant", 10),
        ("bp-a2a9c9fc60f13bd7", 2, "Printed wiring board mounting plant", 4),
        ("bp-1a39c7b4c1f58b77", 2, "Polyphenylene sulfide, at plant", 22),
        ("bp-b3e1e50ff60cbdc2", 2, "Polyurethane, rigid foam, at plant", 6),
        ("bp-7b57882e271d26d2", -2, "Disposal, plastics, mixture, 15.3% water, to municipal incineration", 5),
        (
            "bp-b531fa282aec9f8f",
            2,
            "50 cc scooter manufacture and retirement, with sea freight modelled separately",
            18,
        ),
        ("bp-276764d654b95632", 2, "Conventional bicycle, with delivery modelled separately", 2),
        ("bp-1fb80e50b9bf1b78", 2, "Portland cement, strength class Z 52.5, at plant", 14),
        ("bp-bf25b1ee28b51441", 2, "Barite, at plant", 26),
        ("bp-5ceacf15388a9200", 2, "Bentonite, at processing", 14),
        ("bp-14bf816819fd5112", 2, "Propylene, at plant", 1),
        ("bp-476511d499d06401", 2, "Lignite, at mine", 8),
        ("bp-1d21220403ae07ee", 2, "Chemicals inorganic, at plant", 117),
        ("bp-4e56f4fe21cebede", 2, "Propane, butane, at refinery", 2),
        ("bp-cc620f28c2eab956", 2, "Chemicals organic, at plant", 108),
        ("bp-4e3df09f8766f52a", 2, "xx Fraction 8, from naphtha, at plant", 1),
        ("bp-07968f74bde91ad7", 2, "Diesel, burned in diesel-electric generating set", 2),
        ("bp-c6f0c708990e4109", 2, "Barite, at plant", 1),
        ("bp-9c3675cc3a3f003c", 2, "Portland cement, strength class Z 42.5, at plant", 1),
        ("bp-a0ab98820bad5589", -2, "Low active radioactive waste", 67),
        ("bp-385650baf6c0e83b", 2, "Diesel, at regional storage", 17),
        ("bp-f3139f93a99af195", 2, "Diesel, at regional storage", 3),
        ("bp-b4be927c8639b088", 2, "Polyvinylchloride, at regional storage", 20),
        ("bp-685b410786bd034a", 2, "Polyvinylchloride, at regional storage", 19),
        ("bp-2e95468160171f94", 2, "Polypropylene, granulate, at plant", 53),
        ("bp-28feeb139604cb8e", 2, "Polypropylene, granulate, at plant", 51),
        ("bp-441edc9ec2eb8247", 2, "Polypropylene, granulate, at plant", 43),
        ("bp-5cefe08656dc1f08", 2, "Polypropylene, granulate, at plant", 42),
        ("bp-c7a321dfc3d7235c", 2, "Polypropylene, granulate, at plant", 42),
        ("bp-509f9817c34db38d", 2, "Polypropylene, granulate, at plant", 42),
        ("bp-35a32a80b9b0f7f2", 2, "Polypropylene, granulate, at plant", 42),
        ("bp-49570b4c4014afaf", 2, "Flat glass, coated, at plant", 8),
        ("bp-4a1abc34c8e7476f", 2, "Magnesium, at plant", 1),
        ("bp-2f63c1e3aad0336e", 2, "Pellets, iron, at plant", 5),
        ("bp-7ef361e0dafa8736", 2, "Phosphoric acid, industrial grade, 85% in H2O, at plant", 11),
        ("bp-f538bbeedc48b671", 2, "Allocated cut-off stock, used vegetable cooking oil, GLO", 1),
        ("bp-4d3399f22574aeb4", 2, "Ammonium chloride, at plant", 9),
        ("bp-e82e3e6afef57143", 2, "Sodium chlorate, powder, at plant", 4),
        ("bp-a12ce1c2b439fdbf", 2, "Transformer, high voltage use, at plant", 3),
        ("bp-f0ea84b691223768", 2, "Re 460 locomotive, base vehicle and disposal", 3),
        ("bp-11b03a904a2b8cdd", 2, "Conventional railway track, construction, maintenance and disposal", 18),
        ("bp-6046387e041ea5c2", 2, "Sodium ethyl xanthate, liquid delivered, pure equivalent", 1),
        ("bp-7380dfd0ac332f4f", 2, "Oil boiler 10kW", 3),
        ("bp-07216020d01485c5", 2, "Oil storage 3000l", 3),
        ("bp-a1c34b995d6289b2", -2, "Treatment, condensate from light oil boiler, to wastewater treatment, class 2", 3),
        ("bp-c58e827fcace3923", 2, "Charcoal, at plant", 16),
        ("bp-e63089df7d6cc779", 2, "Battery cell, LFP", 1),
        ("bp-2164b416522ac0c4", 2, "Battery cell, NMC-622", 3),
        ("bp-6a0e80fdc427b9f6", 2, "Battery cell, LFP", 3),
        ("bp-dbd744f486420f56", 2, "Silica sand, at plant", 73),
        ("bp-35f006d9a418169d", 2, "Glass tube, borosilicate, at plant", 1),
        ("bp-27e0e016d220f97f", 2, "Polymethyl methacrylate, beads, at plant", 1),
        ("bp-5943576bea71c0de", 2, "Dolomite, at plant", 12),
        ("bp-7690fca0a61ae5f3", 2, "Explosives, tovex, at plant", 43),
        ("bp-381f641564b9d39c", 2, "Explosives, tovex, at plant", 1),
        ("bp-158077bc2cebae56", 2, "Industrial machine, heavy, unspecified, at plant", 8),
        ("bp-482cd181e255915e", 2, "Industrial machine, heavy, unspecified, at plant", 3),
        ("bp-1cec8621edcd6a08", 2, "Conveyor belt, at plant", 9),
        ("bp-7b1c0c0d29a465ee", 2, "Electricity, hydropower, at run-of-river power plant", 5),
        ("bp-2b131b030ca1d1a7", 2, "Electricity, hydropower, at run-of-river power plant", 4),
        ("bp-b5637b022f813882", 2, "Lubricating oil, at plant", 33),
        ("bp-4b1f3597c3df412d", 2, "Tube insulation, elastomere, at plant", 3),
        ("bp-46b87a43a45c92f8", 2, "Synthetic gas plant", 5),
        ("bp-521cdbc6ec8f1e0d", 2, "Industrial furnace, 1MW, natural gas", 5),
        ("bp-22fb05598c337210", 2, "Spruce wood, chipping and drying", 3),
        ("bp-d7d358d48a007a28", 2, "Sodium hydroxide, without water, in 50% solution state, delivered", 71),
        ("bp-c7663e128351eb8f", 2, "Sodium hydroxide, without water, in 50% solution state, delivered", 66),
        ("bp-f44ccb0394f2d921", 2, "Secondary sulphur, at refinery", 2),
        ("bp-12e7a5399b37ae6a", 2, "Secondary sulphur, at refinery", 24),
        ("bp-bfe333cadde4fa6d", 2, "Magnesium oxide, at plant", 17),
        ("bp-bedea13a2ea06f3b", 2, "Electricity, medium voltage, production from hydro power, at grid", 2),
        ("bp-cf2ed054ced71820", 2, "Packaging service for dry fertiliser, European polyethylene sack", 4),
        ("bp-6073dd107b7b9ea8", 2, "Packaging service for liquid pesticide, European HDPE jerrycan", 4),
        ("bp-15a5350bb1bcdb67", 2, "Tap water, at user", 42),
        ("bp-1bc04423b8a72d57", 2, "Oxygen, liquid, at plant", 20),
        ("bp-a9dfd768a446681a", 2, "Oxygen, liquid, at plant", 21),
        ("bp-0f47b6c80b3b4206", 2, "Oxygen, liquid, at plant", 21),
        ("bp-30ebfd2b87f3eb0f", 2, "Oxygen, liquid, at plant", 20),
        ("bp-11a3878d3904e747", 2, "Oxygen, liquid, at plant", 20),
        ("bp-5628eae0217325fa", 2, "xx Cold impact extrusion, steel, 1 stroke", 1),
        ("bp-8f861372e8eb370e", 2, "Tetrafluoroethylene film, on glass", 2),
        (
            "bp-31bf9327e3a0bc7b",
            2,
            "Compressed air, average installation, <30kW, 8 bar gauge, at supply network",
            1,
        ),
        ("bp-e25771265d4d36c5", 2, "Polyurethane, flexible foam, at plant", 2),
        ("bp-0704116935e37da8", 2, "Swiss normal-strength ready-mix concrete, delivered", 5),
        ("bp-f62dd92ab7b297c6", 2, "Swiss normal-strength ready-mix concrete, delivered", 2),
        ("bp-946c9502a894e8b3", 2, "Copper, primary, at refinery", 2),
        ("bp-4b0a37360c755ca6", 2, "Bitumen sealing, at plant", 4),
        ("bp-a04e605696e65e2c", 2, "Refractory, basic, packed, at plant", 17),
        ("bp-7546b19438a70c79", 2, "Graphite, at plant", 23),
        ("bp-5afb2df291009287", 2, "Cryolite, at plant", 1),
        ("bp-1f80296f3951d1fb", 2, "Aluminium fluoride, at plant", 9),
        ("bp-f23821c38567da88", 2, "Paraffin, at plant", 7),
        ("bp-da84316c5feab494", 2, "Sodium formate, reaction of formaldehyde with acetaldehyde, at plant", 6),
        ("bp-309772879dd39d26", 2, "Aluminium sulphate, powder, at plant", 2),
        ("bp-785d3ed7e6f39c4f", 2, "Boric oxide, at plant", 2),
        ("bp-b16c64b2ed0f8102", 2, "Aluminium oxide, at plant", 9),
        ("bp-86d40fed1e499150", -2, "Disposal, hazardous waste, 0% water, to underground deposit", 12),
        ("bp-d8074f637b4b54f4", 2, "Neodymium oxide, at plant", 9),
        ("bp-31f1107786ba7c47", 2, "xx Praseodymium oxide, at plant", 7),
        ("bp-3c10f9aaee8ffe42", -2, "Treatment, sewage, unpolluted, to wastewater treatment, class 3", 19),
        ("bp-50d00531fead75d6", -2, "Treatment, sewage, unpolluted, to wastewater treatment, class 3", 4),
        ("bp-56d89eddd1ac15a4", 2, "Cobalt, at plant", 13),
        ("bp-0f0a53931271cedf", 2, "Carbon monoxide, CO, at plant", 4),
        ("bp-07ddf8c234151cab", 2, "Carbon monoxide, CO, at plant", 2),
        ("bp-e380b6fdb2ffce26", 2, "Carbon monoxide, CO, at plant", 1),
        ("bp-df0913c9f6897c1d", 2, "Ethoxylated alcohols, unspecified, at plant", 1),
        ("bp-77c42f7980b13c0c", -2, "Treatment, inert nanotube-production residue, inert material landfill", 5),
        ("bp-b1ea2caff41bb098", 2, "Phosphorous chloride, at plant", 2),
        ("bp-32760fd693baefe6", 2, "Sulphuric acid, liquid, at plant", 2),
        ("bp-9f9636dda90d67be", 2, "Transport, freight, rail", 14),
        ("bp-5f04db1b54f11344", -2, "Disposal, sulfidic tailings, off-site", 5),
        ("bp-1a7bdb91f5c42bbc", -2, "Disposal, sulfidic tailings, off-site", 2),
        ("bp-023f7765de659691", 2, "Electricity, hydropower, at reservoir power plant", 4),
        ("bp-2d2b80140d7f768a", 2, "Ammonia, liquid, at regional storehouse", 14),
        ("bp-6266394c5017e628", 2, "Hydrogen fluoride, at plant", 17),
        ("bp-2c31977a8dd582df", 2, "Magnesium, at plant", 5),
        ("bp-a9d3eaa7a7b04898", 2, "Lithium carbonate, at plant", 6),
        ("bp-282e917963656877", 2, "Lanthanum oxide, at plant", 4),
        ("bp-e9ef5ee03d6520f5", 2, "Molybdenum, at regional storage", 10),
        ("bp-b71da2d46fa8d8de", 2, "Tantalum, powder, capacitor-grade, at regional storage", 9),
        ("bp-8ee398f404139d1f", 2, "Chromium steel 18/8, at plant", 2),
        ("bp-8dd9eafe3bba7d6f", 2, "Hydrogen, gaseous, 200 bar, delivered to a European customer", 22),
        ("bp-80f398e38b650c04", 2, "Hydrogen, gaseous, 200 bar, delivered to a European customer", 3),
        ("bp-c5ab702b5c32acc5", 2, "Sodium carbonate from ammonium chloride production, at plant", 2),
        ("bp-4e46ab1a3e23dc25", 2, "Polycarbonate, at plant", 18),
        ("bp-ff666595c742d8bf", 2, "Polycarbonate, at plant", 18),
        ("bp-e9b2b6b6312d6dd0", 2, "Polycarbonate, at plant", 18),
        ("bp-c5787d3324b33a1c", 2, "Electricity, low voltage, at grid", 24),
        ("bp-9ad9f4f342f15f12", 2, "Electricity, low voltage, at grid", 10),
        ("bp-21a8cdffff013d1f", 2, "Electricity, low voltage, at grid", 2),
        ("bp-b70ddddeca802ef5", 2, "Transoceanic freight ship", 15),
        ("bp-c21c3c6d433f3246", 2, "Maintenance, transoceanic freight ship", 6),
        ("bp-ec6cace9d071615c", 2, "Diesel, at refinery", 1),
        ("bp-dd3e07b2dd28af80", 2, "Powdered activated lignite, for waste flue-gas cleaning, at user", 67),
        ("bp-5190369e8ee0e087", 2, "Lifetime hull maintenance, container ship, UVEK 2025 proxy", 9),
        ("bp-c7c88174c5f11ce8", 2, "Sodium hypochlorite, 15% in H2O, at plant", 17),
        ("bp-523c71f13c41f304", 2, "Pipeline, natural gas, high pressure distribution network", 6),
        ("bp-6bc966c9e61a4705", 2, "Pipeline, natural gas, low pressure distribution network", 6),
        ("bp-8b0b137161accffe", 2, "Polyethylene, HDPE, granulate, at plant", 57),
        ("bp-43885bd65975b3ae", 2, "Polyethylene, HDPE, granulate, at plant", 48),
        ("bp-f5bb4fd2f8c87a5a", 2, "Wire drawing, copper", 18),
        ("bp-95f6d31801263014", 2, "Polyethylene, HDPE, granulate, at plant", 45),
        ("bp-79d5c94884fad96e", 2, "Polyethylene, HDPE, granulate, at plant", 43),
        ("bp-6cf0d4b822fe100a", 2, "Polyethylene, HDPE, granulate, at plant", 43),
        ("bp-5d694fe15cea6b20", 2, "Polyethylene, HDPE, granulate, at plant", 43),
        ("bp-15cba0ab8cf2223b", 2, "Polyester resin, unsaturated, at plant", 15),
        ("bp-e04dd26659a50b64", 2, "Electronic component, passive, unspecified, at plant", 9),
        (
            "bp-88052ac3bcf5d9fe",
            2,
            "xx Samarium europium gadolinium concentrate, 94% rare earth oxide, at plant",
            2,
        ),
        ("bp-1d3c1471e7cd537b", 2, "Expanded perlite, at plant", 1),
        ("bp-6ae0c9629bfaef7e", 2, "Light clay brick, at plant", 1),
        ("bp-6becaee601bddc34", 2, "Refractory, high aluminium oxide, packed, at plant", 15),
        ("bp-4b6ab4fd4330067f", 2, "Heavy fuel oil, at regional storage", 1),
        ("bp-b5f627281d517e19", 2, "Tap water, water balance according to MoeK 2013, at user", 1),
        ("bp-9411900911982127", 2, "Polymethyl methacrylate, beads, at plant", 4),
        ("bp-18eeff78cb669d0c", 2, "Epoxy resin insulator (SiO2), at plant", 11),
        ("bp-31d7335a1d0c9bda", 2, "Sulphur hexafluoride, liquid, at plant", 6),
        ("bp-898be691cfdfaa80", 2, "Structural timber, average glue mix, at plant", 8),
        ("bp-be14d433dc614a89", 2, "Sanitary ceramics, at regional storage", 5),
        ("bp-9ee5114f42cb94ba", 2, "xx Heat, natural gas, allocation exergy, at micro gas turbine 100kWe", 4),
        ("bp-4cb321111fbd1ccd", 2, "Limestone, milled, loose, at plant", 4),
        ("bp-abc1d07ff55a5bbe", -2, "Treatment, sewage, to wastewater treatment, class 3", 35),
        ("bp-1f0fa3bbee140c45", 2, "Silicon carbide, at plant", 3),
        ("bp-e9cdd018f5d75d22", 2, "Palladium, at regional storage", 25),
        ("bp-efce8280e8655065", 2, "Air compressor, screw-type compressor, 4 kW, at plant", 1),
        ("bp-106602aad5a13592", 2, "MG-silicon, at plant", 11),
        ("bp-c291034cfcb83f1c", 2, "Liquid storage tank, chemicals, organics", 35),
        ("bp-15b87e168609b72f", 2, "Methanol, from synthetic gas, at plant", 2),
        (
            "bp-cd3e825e5c745bfd",
            2,
            "Wood chips, German and Swedish forest mix, measured as dry mass, at forest road",
            14,
        ),
        ("bp-14c85826881a6371", -2, "Treatment, sewage, class 4 wastewater treatment, excluding sewer grid", 98),
        ("bp-beb7fbad32b18a5f", -2, "Treatment, pig iron production effluent, class 3, excluding sewer grid", 1),
        ("bp-9f742d14ef4d8ca9", 2, "Zinc oxide, at plant", 33),
        ("bp-22b1efe936b917b7", 2, "ITO powder, for target production, at plant", 3),
        ("bp-325c741dcd89c1fa", 2, "Silicon tetrachloride, at plant", 2),
        ("bp-7194283771fba104", 2, "Fluorine, liquid, at plant", 1),
        ("bp-7240a5a8b8be46e4", -2, "Treatment, wafer fabrication effluent, to wastewater treatment, class 2", 1),
        ("bp-3977d3526b1a0617", 2, "Copper oxide, at plant", 17),
        ("bp-1431b620acb330f7", 2, "Aluminium oxide, at plant", 20),
        ("bp-4e5a480b93f7b82c", 2, "xx Isohexane, at plant", 8),
        ("bp-7deb6e9c067dacdd", 2, "xx Nylon 6, glass-filled, at plant", 1),
        ("bp-eed639d4072e4e54", 2, "Polycarbonate, at plant", 3),
        ("bp-cc41565f947b6558", 2, "Chromium oxide, flakes, at plant", 9),
        ("bp-39c96c652df31373", 2, "Portafer, at plant", 8),
        ("bp-cbd05b3ad7592f70", 2, "xx Diethanolamine, at plant", 3),
        ("bp-54fa038eaae8ff64", 2, "Molybdenum trioxide, technical oxide from controlled roasting", 10),
        ("bp-0b4a136d437e9565", 2, "Hydrogen peroxide, 50% in H2O, at plant", 11),
        ("bp-5df95a4dc7805fe3", 2, "Hydrogen peroxide, 50% in H2O, at plant", 13),
        ("bp-8c6775e26e569761", 2, "Acetylene, at regional storehouse", 11),
        ("bp-7be54ee0a78ede98", 2, "Acetylene, at regional storehouse", 2),
        ("bp-13fe1162d0e820bf", 2, "Acetic acid, 98% in H2O, at plant", 12),
        ("bp-501714855d082f7e", -2, "Sodium sulphate, powder, production mix, at plant", 3),
        ("bp-6e3f61d03dd09ea6", -2, "Disposal, solvents mixture, 16.5% water, to hazardous waste incineration", 36),
        ("bp-d262805ddd8a5f1e", 2, "Ethanol, 99.7% in H2O, from biomass, at distillation", 1),
        ("bp-38ea0167e439b693", 2, "Vinyl acetate, at plant", 1),
        ("bp-bb8a79f93fdd449d", 2, "Methanol, at regional storage", 12),
        ("bp-42eca030d25cd5f6", 2, "Methanol, at plant", 2),
        ("bp-8612b088a00d9a30", 2, "Cement, unspecified, at plant", 1),
        ("bp-68f1b8fe5247cd09", 2, "Rape seed IP, at farm", 1),
        ("bp-7773de411c88568e", 2, "Concrete, sole plate and foundation, at plant", 3),
        (
            "bp-877cc4cbfc8868c8",
            2,
            "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
            6,
        ),
        ("bp-c98b9aab82eda827", 2, "Cobalt, at plant", 2),
        ("bp-919665db57ff4e83", 2, "Nickel, 99.5%, at plant", 5),
        ("bp-85c10e8456182e5a", 2, "Nickel, 99.5%, at plant", 5),
        ("bp-8524eaa651699c01", 2, "Transport, freight, lorry, diesel, 32t gross weight, 2006, EURO-IV, long haul", 1),
        ("bp-2fc8897696d10d94", -2, "Methyl acetate, at plant", 3),
        ("bp-0cdecef35c6741e6", 2, "Sodium chloride, powder, at plant", 31),
        ("bp-3373d44a210b5187", 2, "Pig iron, at plant", 16),
        ("bp-f0e4cb1e4047a1ca", 2, "Cable, data cable in infrastructure, at plant", 2),
        ("bp-51fc380f01708bab", 2, "Potassium hydroxide, at regional storage", 26),
        ("bp-9860f8d2b0136d04", 2, "Facilities, chemical production", 1),
        ("bp-9995a288c793dd83", 2, "Iodine", 1),
        ("bp-b7a1aa51acf41a9e", 2, "Limestone, crushed, for mill", 8),
        ("bp-eb7ad12f2fa498ed", -2, "Disposal, limestone residue, 5% water, to construction waste landfill", 8),
        ("bp-cdf8909801f26981", 2, "Rock wool, packed, at plant", 10),
        ("bp-2e7ddf81cc3b0901", 2, "Plywood, outdoor use, at plant", 3),
        ("bp-faac75627a6aa952", 1.2, "Alkyd paint, white, 60% in H2O, at plant", 3),
        ("bp-0a7001a49cb20a0f", 1.2, "Alkyd paint, white, 60% in solvent, at plant", 2),
        ("bp-f6f59e6dec650096", 2, "Aluminium, secondary, from old scrap, at plant", 9),
        ("bp-491823c78ac7cf2d", -2, "Disposal, concrete, 5% water, to construction waste landfill", 5),
        ("bp-af821ca7d28786a8", -2, "Disposal, mineral wool, 0% water, to construction waste landfill", 1),
        ("bp-d11cb973ed24a79a", -2, "Disposal, building, brick, to final disposal", 1),
        ("bp-744543ae6df95a42", -2, "Disposal, polypropylene, 15.9% water, to municipal incineration", 1),
        ("bp-eb56a1c215902bd7", -2, "Disposal, polyurethane, 0.2% water, to municipal incineration", 1),
        ("bp-3e3963da2137593c", 2, "Heat exchanger of cogen unit 160kWe", 16),
        ("bp-182cd513cb8969f1", 2, "Tap water, water balance according to MoeK 2013, at user", 31),
        ("bp-68cfdf5960bfc216", 2, "Diesel, fossil, at regional storage", 15),
        (
            "bp-30ea7348103baa01",
            2,
            "Transport, freight, lorry, diesel, 40t gross weight, 2010, EURO-V, regional delivery",
            11,
        ),
        ("bp-b1760645eb3dd03d", 2, "Transport, freight, rail", 35),
        ("bp-f0abe48d8c3176d4", 2, "Steel, converter, unalloyed, at plant", 19),
        ("bp-735e189847cfb1be", -2, "Disposal, plastics, mixture, 15.3% water, to municipal incineration", 3),
        ("bp-5e4bb7a43763f0eb", -2, "Disposal, polyvinylfluoride, 0.2% water, to municipal incineration", 1),
        ("bp-c4d523bcaba06d16", 2, "Allocated cut-off stock, iron scrap, unsorted, GLO", 3),
        ("bp-815270d3fcbfb53b", -2, "Disposal, treatment of cables", 4),
        ("bp-4d54ff618e5e5e23", 2, "Electricity, medium voltage, at grid", 10),
        (
            "bp-0e0e697c8c606fbf",
            2,
            "Compressed air, average installation, >30kW, 8 bar gauge, at supply network",
            35,
        ),
        ("bp-69265956e330a058", 2, "Hard coal briquettes, at plant", 12),
        ("bp-f6c12fce58c094e9", 2, "Heavy fuel oil, at regional storage", 17),
        ("bp-25dc5bf33df45b6a", 2, "Hard coal, at regional storage", 4),
        ("bp-0281677fb9d20241", -2, "Tar, at coke plant", 2),
        ("bp-b093a40f996187dc", 2, "Heat, natural gas, at industrial furnace 1MW", 2),
        ("bp-e111d67c50491e90", 2, "Heat, natural gas, at industrial furnace 1MW", 1),
        ("bp-a6429485fc43a215", -2, "Heat, from natural gas", 9),
        ("bp-ae076e1077dfff2c", 2, "Heat, from natural gas", 1),
        ("bp-30a2d390a7132058", 2, "Diethyl ether, at plant", 1),
        ("bp-e88033b0975f82e3", 2, "Concrete, sole plate and foundation, at plant", 1),
        ("bp-4d389c0e2269e7e9", -2, "Disposal, building, bulk iron (excluding reinforcement), to sorting plant", 5),
        ("bp-e4747a1d81615ef4", -2, "Disposal, building, reinforcement steel, to sorting plant", 3),
        ("bp-8bbb01130472bd02", 2, "Zeolite, powder, at plant", 22),
        ("bp-ed9567d915d3e1af", 2, "Petroleum coke, at refinery", 8),
        ("bp-e4d29736d626d202", 2, "Iron scrap, at plant", 9),
        ("bp-70c1f30a3a059289", 2, "Bentonite, at processing", 3),
        ("bp-a92eaaaf7a8ca28e", 2, "Iron ore, 46% Fe, at mine", 9),
        ("bp-0d8a6f1f99941aa5", 2, "Hard coal supply mix", 15),
        ("bp-bf11d565cb47b1ca", 2, "Lime, hydrated, loose, at plant", 4),
        ("bp-477cf0981fb637ab", 2, "Lime, hydrated, loose, at plant", 1),
        ("bp-7532c17fac15ff33", 2, "Sulfuric acid, delivered to a Liaoning borate plant", 34),
        ("bp-6e6dd9c98a58356d", 2, "Limestone, crushed, washed", 39),
        ("bp-e1e1fd1c04f327da", 2, "Sodium carbonate from ammonium chloride production, at plant", 38),
        ("bp-39082305d5dfda95", 2, "Electricity, high voltage, production CN, at grid", 3),
        ("bp-bdd23386b11f2233", 2, "Soda, powder, at plant", 18),
        ("bp-a38412fa92e914af", 2, "Heat, at cogen 1MWe lean burn, allocation exergy", 4),
        ("bp-5bef9c3cf56c07fd", 2, "Sodium hydroxide, 50% in H2O, membrane cell, at plant", 1),
        ("bp-4fdb7f9aa7160e11", 2, "Sodium hydroxide, 50% in H2O, membrane cell, at plant", 1),
        ("bp-2ff13efabe033fe6", 2, "Aluminium alloy, AlMg3, at plant", 35),
        ("bp-b043b36bd61e9dec", 2, "Electricity, medium voltage, certified electricity, at grid", 18),
        ("bp-9631689d95e48031", 2, "Capacitor, electrolyte type, > 2cm height, at plant", 4),
        ("bp-6a28470ccbdeb181", 2, "Printed wiring board, through-hole, lead-containing surface, at plant", 3),
        ("bp-20d1279c4fa891d8", 2, "Magnesium-alloy, AZ91, at plant", 9),
        ("bp-7694b6f0ead2001f", 2, "Iron-nickel-chromium alloy, at plant", 9),
        ("bp-c712c8a159d0bec5", 2, "Electronics for control units", 28),
        ("bp-400fc3a6fc4f408a", 2, "Chromium steel product manufacturing, average metal working", 3),
        ("bp-04610171c203b281", -2, "Waste concrete collection and construction waste landfill", 1),
        ("bp-8be404e7d5db36be", 2, "Inverter, 500kW, at plant", 3),
        ("bp-5d17aa0c0f8191a3", 2, "Sealing tape, aluminum/PE, 50 mm wide, at plant", 1),
        ("bp-bc9c3e5459c393c4", 2, "Glued laminated timber, average glue mix, at regional storage", 1),
        ("bp-35d5814b156beee8", 2, "LCD module, at plant", 1),
        ("bp-caa0d550d47e54ec", 2, "Inductor, ring core choke type, at plant", 14),
        ("bp-848f2edb14b80a03", 2, "Connector, PCI bus, at plant", 15),
        ("bp-14d8fca280d9c0bb", 2, "Capacitor, film, through-hole mounting, at plant", 14),
        ("bp-b1b0530d12f8b303", 2, "Inductor, miniature RF chip type, MRFI, at plant", 10),
        ("bp-57e578154669cfbc", 2, "Metal values from electric waste, in blister-copper, at converter", 1),
        ("bp-6616982eceb98971", 2, "Fan, at plant", 7),
        ("bp-6fd62020eca3508d", 2, "Switch, toggle type, at plant", 9),
        ("bp-306e342d86e38934", 2, "Power supply unit, at plant", 1),
        ("bp-3048233792ab5feb", 2, "Transport, freight, rail", 30),
        ("bp-c0d7c6c294f74d24", 2, "Polyethylene, LDPE, granulate, at plant", 8),
        ("bp-e6c0494c59f30a9a", 2, "Polyethylene, LDPE, granulate, at plant", 8),
        ("bp-dc15e7975dcb2364", 2, "Polyethylene, LDPE, granulate, at plant", 7),
        ("bp-a4bc31958488c3a2", 2, "Polyethylene, LDPE, granulate, at plant", 7),
        ("bp-34edf668d9203c6d", 2, "Polyethylene, LDPE, granulate, at plant", 8),
        ("bp-4d2d56eb915f5068", 2, "Carbon dioxide liquid, at plant", 2),
        ("bp-612859ed6ea4236c", 2, "Resistor, SMD type, surface mounting, at plant", 19),
        ("bp-56f1f68f931b8c2a", -2, "Disposal, building, reinforced concrete, to final disposal", 1),
        ("bp-e1fa2902468e8014", 2, "Heat, unspecific, in chemical plant", 4),
        ("bp-46a8f88f9ecae2d1", 2, "Heat, unspecific, in chemical plant", 8),
        ("bp-1104956dff1c701e", 2, "Nickel, 99.5%, at plant", 88),
        ("bp-1000a6cd16a9b940", 2, "Adhesive for metals, at plant", 2),
        ("bp-78e4020f050f2da6", 2, "Ethylene vinyl acetate copolymer, at plant", 1),
        ("bp-e3089caf388e94b1", 2, "Polysulphide, sealing compound, at plant", 1),
        ("bp-185a813eab779848", 2, "Solar glass, low-iron, at regional storage", 1),
        ("bp-ff83b71c804cabb4", 2, "Gold, at regional storage", 36),
        ("bp-7c580ffe9daa9693", 2, "Kraft paper, unbleached, at plant", 12),
        ("bp-1025bf562a45b1ee", 2, "Battery management system", 2),
        ("bp-17683008f289d944", 2, "Electricity, medium voltage, at grid", 6),
        ("bp-2616df26f7611a3a", 2, "Soap, at plant", 2),
        ("bp-8d83e6b7c6fd6e59", 2, "Sheet rolling, aluminium", 33),
        ("bp-50840fb5920cae64", 2, "Brass, at plant", 15),
        ("bp-38648d48f8a72d17", 2, "Transport, aircraft, freight, long-haul", 12),
        ("bp-26ab81ba3944d3c6", 2, "Brass, at plant", 10),
        ("bp-6ff0ed6b48374b39", 2, "Connector, clamp connection, at plant", 11),
        ("bp-8282cb27172d524b", 2, "Integrated circuit, IC, logic type, at plant", 12),
        ("bp-9e162973b5043f13", 2, "Transport, transoceanic tanker", 14),
        ("bp-f0ba995aa8a02a6e", 2, "Aluminium, primary, at plant", 8),
        ("bp-6db51cce596a9ea3", 2, "Plastics processing factory", 6),
        ("bp-7bb87cea8e133871", 2, "Aluminium, primary, at plant", 13),
        ("bp-6206d7098aaa1c8e", 2, "Aluminium scrap, new, at plant", 2),
        ("bp-d57552347b187336", 2, "Antimony, at refinery", 10),
        ("bp-548c151eafe8725b", 2, "Phosphorus, white, liquid, at plant", 20),
        ("bp-d48eb25095b39fa4", 2, "Chlorine, gaseous, membrane cell, at plant", 4),
        ("bp-1d02d57e06e24b45", 2, "Nylon 6, at plant", 25),
        ("bp-a933dbe7465e00cb", 2, "Nylon 6, at plant", 17),
        ("bp-82ca8cadae025cdb", 2, "Epoxy resin, liquid, at plant", 20),
        ("bp-ce5ecd1ea12e4d9a", 2, "Sodium carbonate from ammonium chloride production, at plant", 6),
        ("bp-3f469d7044efc437", 2, "Alkyd paint, white, 60% in H2O, at plant", 1),
        ("bp-3f812af11b538e63", 2, "Lithium hexafluorophosphate, at plant", 3),
        ("bp-ae4b2ffe636d8406", 2, "Lithium hexafluorophosphate, at plant", 5),
        ("bp-6e0d9f6bffa6184f", -2, "Disposal, rubber, unspecified, 0% water, to municipal incineration", 1),
        ("bp-0aad4bc42cf9b4c7", 2, "N-methyl-2-pyrrolidone, at plant, corrected methylamine supply", 15),
        ("bp-3d42ad5090eb09e4", 2, "Lithium titanate spinel, UVEK 2025 supply", 1),
        ("bp-6738809955ecd4d5", 2, "Graphite, battery grade, at plant", 3),
        ("bp-c63a1747fd444679", 2, "Carboxymethyl cellulose, powder, at plant", 10),
        ("bp-2149df101fadeeb2", -2, "Disposal, used mineral oil, 10% water, to hazardous waste incineration", 5),
        ("bp-ad43c87e102ce339", 2, "Compressed air, average installation, >30kW, 7 bar gauge, at supply network", 1),
        ("bp-ab9453aea35efe0a", 2, "Metal working machine, unspecified, at plant", 1),
        ("bp-916505768d6f8a96", -2, "Copper telluride cement, from copper production", 1),
        (
            "bp-c262dc4d9b1cac43",
            2,
            "Single cell, lithium-ion battery, lithium manganese oxide/graphite, at plant",
            1,
        ),
        ("bp-ca080a54d1c79f8d", 2, "Polyethylene terephthalate, granulate, amorphous, at plant", 22),
        ("bp-18d0fd79bfe6791b", 2, "Tetrafluoroethylene, at plant", 12),
        ("bp-b1f751c6264edb23", 2, "Water, ultrapure, at plant", 28),
        ("bp-a5b388c79ed5bcac", 2, "Water, ultrapure, at plant", 7),
        ("bp-e1c5c137f358792d", 2, "ABS granulate, delivered to a European factory", 8),
        ("bp-52d86cc45d442181", 2, "Electricity, low voltage, at grid", 18),
        (
            "bp-9e802861048fdfa7",
            2,
            "Compressed air, optimised installation, <30kW, 10 bar gauge, at supply network",
            4,
        ),
        (
            "bp-ac8f167084257737",
            2,
            "Compressed air, optimised installation, <30kW, 10 bar gauge, at supply network",
            3,
        ),
        ("bp-1b705d854d098ad0", 2, "Dimethyl sulfoxide, at plant", 2),
        ("bp-943f69ba68d96deb", 2, "Potassium permanganate, at plant", 1),
        ("bp-29a5a345f9b595ed", 2, "Silicone product, at plant", 18),
        ("bp-d6b6f6923f7b165f", 2, "Silicone product, at plant", 8),
        ("bp-25c33488414236c6", 2, "Glass fibre reinforced plastic, polyamide, injection moulding, at plant", 25),
        ("bp-25caf9ffefc8a1ab", 2, "Polyurethane, flexible foam, at plant", 7),
        ("bp-a0067903079f6814", 2, "Ammonium bicarbonate, at plant", 4),
        (
            "bp-35e8d84ba4ab0fe1",
            2,
            "Compressed air, average installation, >30kW, 8 bar gauge, at supply network",
            10,
        ),
        (
            "bp-e172491d6da0b115",
            -2,
            "Disposal, polyethylene/polypropylene products, to municipal waste incineration",
            2,
        ),
        ("bp-d7e693a511856ab5", 2, "Tin-plated 18/8 chromium steel sheet, 2 mm, delivered", 4),
        ("bp-cf83bb724223e5b7", 2, "Hydrogen, cracking, APME, at plant", 3),
        ("bp-667e1179d41e1bd5", -2, "Treatment, sewage, from residence, to wastewater treatment, class 2", 538),
        ("bp-cdc60d1e6f41ac5f", 2, "Concrete, exacting, with de-icing salt contact, at plant", 2),
        ("bp-23f3941f20bd917d", 2, "Pipeline, crude oil, onshore", 16),
        ("bp-f9dec7c786e7bec7", -2, "Treatment, lorry production effluent, to wastewater treatment, class 1", 2),
        ("bp-f3e2b8a4dc2df13f", 2, "Road construction, renewal and removal for passenger vehicles", 326),
        ("bp-34ba86add143613d", 2, "Road construction, renewal and removal for passenger vehicles", 29),
        ("bp-a5a942eb1f77463a", -2, "Tyre wear emissions, passenger car, chromium(III)", 128),
        ("bp-eeab173462697d8e", -2, "Tyre wear emissions, passenger car, chromium(III)", 115),
        ("bp-c80ed69558d40dae", -2, "Brake wear emissions, passenger car, EMEP composition", 128),
        ("bp-e4846f25fbe74153", -2, "Brake wear emissions, passenger car, EMEP composition", 115),
        ("bp-565489cccf0b67ff", 2, "Diesel, fossil, at regional storage", 192),
        ("bp-9dba49829fbe9454", 2, "Aluminium investment casting, Alucast operating inventory", 1),
        ("bp-bd607c2b482c81a5", 2, "Methanesulfonic acid, direct methane sulfonation", 1),
        ("bp-5b716ead2db17059", 2, "Steel dry intermodal shipping container, 40-foot", 1),
        ("bp-d79552cf92e20874", -2, "Disposal, sulfidic tailings, off-site", 2),
        ("bp-2636fda034da7300", 2, "CEM I cement, at plant", 1),
        ("bp-17a0829ff4fde55d", 2, "CEM III, B cement, GGBFS with burdens, at plant", 1),
        ("bp-ab4e383b592be518", 2, "Urea, as N, at regional storehouse", 1),
        ("bp-342b0acc67aa560e", 2, "Phosphate rock, as P2O5, beneficiated, dry, at plant", 1),
        ("bp-498d9c2e6fa6b060", 2, "Potassium chloride, as K2O, at regional storehouse", 1),
        ("bp-15948a5ae97a4177", 2, "Polyester fibre, resin and fibre forming", 1),
        ("bp-656e502f8a1766b9", 2, "Polyacrylamide flocculant, anionic dry powder", 1),
        ("bp-8fa6bb43a07f3b4e", 2, "Manganese sulfate, reductive oxide route, dry equivalent", 6),
        ("bp-c18af03acca016b9", 2, "Nickel sulfate from refined nickel, dry equivalent, at plant", 8),
        ("bp-7026eb5487656719", 2, "Bitumen, at refinery", 1),
        ("bp-d700fe3d29d48083", 2, "Bitumen, at refinery", 3),
        ("bp-08d2535dc9b4532d", 2, "Electricity, medium voltage, Zambia 2022, at grid", 2),
        ("bp-fc047c72b6020ab2", 2, "Vinylene carbonate, purified battery additive", 1),
        ("bp-4535df8ba0d2a220", 2, "Cobalt sulfate", 1),
        ("bp-effadcf67d6cad91", 2, "Barium carbonate from barite, capacitor grade", 1),
        ("bp-73b5b823540eb127", 2, "Vinylidene fluoride monomer, HFC-152a route", 1),
        ("bp-3e11dbba3332ecb2", 2, "Polyvinylidene fluoride resin, suspension polymerization", 1),
        ("bp-0c1026538ffb2de1", 2, "Oxalic acid, sugar oxidation, active equivalent", 11),
        ("bp-7c7f45b80cac8321", 2, "Oxalic acid, sugar oxidation, active equivalent", 1),
        ("bp-d7244bff43b030c4", -2, "Treatment of dried sewage sludge in a cement kiln", 1),
        ("bp-2aa95f1013b806b9", 2, "Stationary valve-regulated lead-acid battery", 1),
        ("bp-10799085709611fb", 2, "Glider, for electric scooter", 6),
        ("bp-de7bbb22092c2263", 2, "Manual dismantling of electric scooter, facility only", 6),
        ("bp-e235ec08e7729377", 2, "Maintenance, electric scooter, without battery", 6),
        ("bp-7a38e8a58e458e09", 2, "Sodium-nickel chloride battery pack manufacturing", 2),
        ("bp-ae632332ea38e930", 2, "xx Compost, at plant", 1),
        ("bp-afd07e4d1223d368", 2, "Irrigation, sprinkler", 1),
        ("bp-ec3106bc66684767", 2, "Petrol, fossil, at regional storage", 80),
        ("bp-35217cf5e68b84a0", -2, "Brake wear emissions, lorry, EMEP composition", 138),
        ("bp-ea86145d413de309", -2, "Tyre wear emissions, lorry, chromium(III)", 138),
        (
            "bp-c1a555a5e0f3b686",
            2,
            "xx Compressed air, average installation, <30kW, 12 bar gauge, at supply network",
            1,
        ),
        (
            "bp-7ca781b8d67f3232",
            2,
            "xx Compressed air, average installation, <30kW, 12 bar gauge, at supply network",
            2,
        ),
        ("bp-d8873da67e5c7974", -2, "Disposal, concrete, 5% water, to construction waste landfill", 3),
        ("bp-39c85a579d30850c", 2, "Quicklime, milled, packed, delivered to the Chilean lithium chemical plant", 3),
        ("bp-a008009b852d2901", 2, "Solvents, organic, unspecified, at plant", 1),
        ("bp-daa9398e0257c1a7", 2, "Heat, heavy fuel oil, at industrial furnace 1MW", 8),
        ("bp-b9b0c0c1d15a55d8", 2, "Heat, heavy fuel oil, at industrial furnace 1MW", 5),
        ("bp-6accb469572a8963", 2, "Formaldehyde, production mix, at plant", 1),
        ("bp-58981d0406fe685b", -2, "Disposal, solvents mixture, 16.5% water, to hazardous waste incineration", 14),
        ("bp-aa056a9baa1ba455", -2, "Disposal, hazardous waste, 0% water, to underground deposit", 7),
        ("bp-91dd24e733bdeb2c", 2, "Glass fibre, at plant", 1),
        ("bp-62c56bf9797d2742", 2, "Silicon, electronic grade, at plant", 2),
        ("bp-702ae5109b548b78", 2, "Acrylic varnish, 87.5% in H2O, at plant", 1),
        ("bp-5a3b5a4a13938317", 2, "Heat, from natural gas", 32),
        ("bp-eac7046535697511", -2, "Refined soybean oil, at refinery", 3),
        ("bp-ad7ab151d7c7bcdf", 2, "Liquid carbon dioxide, delivered to equipment filling", 6),
        ("bp-223d9568d3992201", 2, "Semiconductor-grade cadmium, delivered to camera semiconductor production", 2),
        ("bp-89484aa3a547e45c", 2, "Transport, transoceanic freight ship", 8),
        (
            "bp-7002e6264367bba3",
            2,
            "Transport, freight, lorry, diesel, 26t gross weight, 2006, EURO-IV, regional delivery",
            12,
        ),
        ("bp-79d515ca38792132", 2, "Transport, freight, lorry, 3.5t gross weight, fleet average", 7),
        ("bp-1386bf062baff22f", 2, "Packaging, corrugated board, mixed fibre, single wall, at plant", 33),
        ("bp-a565c3865fb33f66", 2, "EUR-flat pallet", 2),
        ("bp-533134d2fbe5ce77", 2, "Ethanol from ethylene, at plant", 8),
        ("bp-3061ee8db0089307", -2, "Disposal, expanded polystyrene, 5% water, to municipal incineration", 1),
        ("bp-f81d1bb7e5bd73d9", -2, "Disposal, packaging cardboard, 19.6% water, to municipal incineration", 11),
        ("bp-692c847ae507b0de", -2, "Disposal, building, polyethylene/polypropylene products, to final disposal", 8),
        ("bp-2a8273407fa573a2", -2, "Disposal, building, reinforced concrete, to final disposal", 1),
        ("bp-be182e9d014bc190", -2, "Disposal, polyethylene, 0.4% water, to municipal incineration", 15),
        ("bp-dc3ac2fe6b0e61bf", -2, "Disposal, used mineral oil, 10% water, to hazardous waste incineration", 18),
        ("bp-4a8d844635b7637e", -2, "Disposal, rubber, unspecified, 0% water, to municipal incineration", 5),
        ("bp-cccd7819bb6cea4b", -2, "Disposal, rubber, unspecified, 0% water, to municipal incineration", 1),
        ("bp-b47c8547ff19ec86", -2, "Treatment, unreinforced concrete, after removal", 3),
        (
            "bp-ccc007a13f79d195",
            -2,
            "Disposal, polyethylene/polypropylene products, to municipal waste incineration",
            3,
        ),
        ("bp-1d429dc5bcb36b3e", -2, "Disposal, zeolite, 5% water, to construction waste landfill", 1),
        ("bp-6464c3d11092748b", -2, "Disposal, building, reinforced concrete, to sorting plant", 1),
        ("bp-7d1cbd89fff74546", -2, "Disposal, steel, 0% water, to construction waste landfill", 3),
        ("bp-3e43100f56430f0c", -2, "Disposal, paper, 11.2% water, to municipal incineration", 1),
        ("bp-e3fed10e5cfb35ce", -2, "Treatment, sewage, unpolluted, to wastewater treatment, class 3", 13),
        ("bp-f0e5477f0ab1a422", 2, "Folding boxboard, FBB, at plant", 4),
        ("bp-10fe25549a9e81db", 2, "Tin, at regional storage", 22),
        ("bp-2a2c48b3e3925513", 2, "Transistor, SMD type, surface mounting, at plant", 13),
        ("bp-c9306b1b2db40dd6", 2, "Capacitor, electrolyte type, > 2cm height, at plant", 4),
        ("bp-f9e1a731d4292455", 2, "Polyurethane, flexible foam, at plant", 1),
        ("bp-7b1b827b1f323dc2", 2, "Polyurethane, flexible foam, at plant", 1),
        ("bp-ad645069e9f31caa", 2, "Polyurethane, flexible foam, at plant", 1),
        ("bp-1001fdf1a6a2bcf1", 2, "Acetic acid, 98% in H2O, at plant", 9),
        ("bp-389dc186ea4ec558", 2, "Acetic acid, 98% in H2O, at plant", 9),
        ("bp-a3cee31e768c9cf2", 2, "Solar glass, low-iron, at regional storage", 24),
        ("bp-7274189a0c647a23", 2, "Diode, unspecified, at plant", 17),
        ("bp-58ec471826046b03", -2, "Disposal, polyvinylfluoride, 0.2% water, to municipal incineration", 16),
        ("bp-011b0c14ef8a369d", 2, "Titanium dioxide, production mix, at plant", 11),
        ("bp-529dc0b438712e04", 2, "Hard coal coke, at plant", 19),
        ("bp-22b9b77eb907753e", 2, "Hard coal coke, at plant", 17),
        ("bp-9914e977f4d6e7d2", 2, "Graphite, at plant", 4),
        ("bp-8bd0de0ccb4876c7", 2, "Petroleum coke, at refinery", 4),
        ("bp-949eece289308a22", 2, "Electricity, at cogen 1MWe lean burn, allocation exergy", 1),
        ("bp-33cdedc674c8f78b", 2, "Helium, at plant", 6),
        ("bp-76e87e8f3896d4a9", 2, "Lubricating oil, at plant", 2),
        ("bp-4bcf22902e6261d9", -2, "Disposal, used mineral oil, 10% water, to hazardous waste incineration", 1),
        ("bp-1b31732bf2e51fb6", 2, "Sodium silicate, spray powder 80%, at plant", 1),
        ("bp-36919dbcb763358a", 2, "Sodium hydroxide, 50% in H2O, membrane cell, at plant", 1),
        ("bp-4b5463088eceb034", 2 / 0.54, "Acrylic binder, 34% in H2O, at plant", 9),
        ("bp-1bfce495104ca961", 2, "Chemicals organic, at plant", 13),
        ("bp-9b677cd2e307d255", 2, "Diphenylether-compounds, at regional storehouse", 1),
        ("bp-92c2120012f2e193", 2, "Acetone, liquid, at plant", 18),
        ("bp-ca3e3a0e72f84388", 2, "Gold, from combined gold-silver production, at refinery", 1),
        ("bp-9b6b68753c5e8cb5", 2, "Water, decarbonised, at plant", 30),
        ("bp-c5ad7d30b2b18c4c", 2, "Water, decarbonised, at plant", 16),
        ("bp-b2ae35d1623aa77f", 2, "Water, decarbonised, at plant", 12),
        ("bp-e1f8de5b5a35b0d1", 2, "Silver, at regional storage", 51),
        ("bp-aa6d5da9c1314113", 2, "Compressed air, average generation, >30kW, 7 bar gauge, at compressor", 3),
        ("bp-813e89e197b90e26", 2, "Water, deionised, at plant", 9),
        ("bp-603ffa52668e2ab6", 2, "Water, deionised, at plant", 70),
        ("bp-fb36b57c4751ac7d", 2, "Wafer, fabricated, for integrated circuit, logic type, at plant", 27),
        ("bp-a96c757b32d22d8a", 2, "Heat, at cogen 160kWe Jakobsberg, allocation exergy", 2),
        ("bp-4e6d79177301ae4d", -2, "Disposal, rubber, unspecified, 0% water, to municipal incineration", 2),
        ("bp-20eda04218234aad", 2, "Zeolite, slurry, 50% in H2O, at plant", 2),
        ("bp-bbcbc1adafb9d5eb", 2, "Brick, at plant", 1),
        ("bp-1824e49db175bc6e", -2, "Disposal, building, reinforcement steel, to sorting plant", 5),
        ("bp-b5c200b6f103cf8a", -2, "Disposal, emulsion paint, 0% water, to municipal incineration", 6),
        ("bp-1918f3d8c8e56c56", -2, "Disposal, textiles, soiled, 25% water, to municipal incineration", 6),
        ("bp-f7129a04e584ba78", -2, "Disposal, wood untreated, 20% water, to sanitary landfill", 6),
        ("bp-1e68765634c13d4d", 2, "Bitumen, at refinery", 1),
        ("bp-279a08b8bbb79729", -2, "Disposal, building, fibre board, to final disposal", 1),
        ("bp-4d3fa86a4483592f", -2, "Disposal, building, polyurethane foam, to final disposal", 1),
        ("bp-4166d6c9daa85d04", -2, "Disposal, building, polyvinylchloride products, to final disposal", 1),
        ("bp-1dcdeeb013b32a77", 2, "Chemicals inorganic, at plant", 6),
        ("bp-fe0deefded6d83bc", 2, "Hexane, at plant", 4),
        ("bp-ac0e66ba02739e93", 2, "Sodium sulphate, powder, production mix, at plant", 10),
        ("bp-5968433ef239f628", 2, "Polyols, at plant", 1),
        ("bp-e78d5af315b2c710", 2, "Funnel glass, CRT screen, at plant", 1),
        ("bp-87d313cd64319fa5", -2, "Shredding, electrical and electronic scrap", 4),
        ("bp-cbe67b9871248db6", -2, "Disposal, electronics for control units", 5),
        ("bp-39114f65226ce281", 2, "Recycling treatment, separated polyethylene scrap, 50% allocation to treatment", 3),
        ("bp-e714f5fed0be2b26", 2, "Aluminium, secondary, from new scrap, at plant", 5),
        ("bp-7cf4de178fe67a9c", 2, "Polyethylene, HDPE, granulate, at plant", 1),
        ("bp-cbd4501bc374b8c7", 2, "Copper, primary, at refinery", 1),
        ("bp-8f22016b04ff5ea3", 2, "Hot rolling, steel", 1),
        ("bp-c5650845ae949c62", 2, "Wire drawing, steel", 1),
        ("bp-6600e85513001ede", 2, "Wire drawing, copper", 1),
        ("bp-ebd7c279dbf36002", 2, "Cadmium sulphide, semiconductor-grade, at plant", 3),
        ("bp-3aedb5762ff23e68", -2, "Disposal, inert waste, 5% water, to construction waste landfill", 11),
        ("bp-bcce1e75e09e77c0", 2, "Pipeline, natural gas, high pressure distribution network", 1),
        ("bp-6d3c19294fda3c9d", 2, "Gravel, crushed, market mix, at regional storage", 5),
        ("bp-1a960033d07f1ebd", 2, "Building, multi-storey", 5),
        ("bp-8be1ae15c0ed8dc7", -2, "Disposal, construction waste, to final disposal type B", 18),
        ("bp-6afe4bb773072edc", 2, "Precast concrete, standard concrete, at plant", 5),
        ("bp-9b230ca5dd510978", 2, "Concrete, exacting, at plant", 5),
        ("bp-454d0d8023d948c5", 2, "Diesel, at regional storage", 17),
        ("bp-efc6be17bdeb9fc2", -2, "Disposal, sulfidic tailings, off-site", 1),
        ("bp-d954f07e666d8132", 2, "Transport, helicopter, single-engine, LTO cycle", 3),
        ("bp-b39070e2c2728597", -2, "Disposal, mineral wool, 0% water, to construction waste landfill", 1),
        ("bp-6c86005a2117819c", 2, "Dimethyl sulphate, at plant", 2),
        ("bp-4cfebace89e5bd1c", 2, "Triethylene glycol, at plant", 2),
        ("bp-7be22e73801f680c", 2, "Dipropylene glycol monomethyl ether, at plant", 8),
        ("bp-b20f9cb886e3b50b", 2, "Alkylbenzene sulfonate, linear, petrochemical, at plant", 2),
        ("bp-bcbdba04b76114f4", 2, "Wire drawing, steel", 3),
        pytest.param("bp-63feb1a58a3e75b7", 2, "Acrylic binder, 34% in H2O, at plant", 6, id="genesis-active-binder"),
        ("bp-a00a0e9b82ea35f4", 2, "Glass wool mat, at plant", 1),
        ("bp-c12ed74793eebfcf", 2, "Water, completely softened, at plant", 6),
        ("bp-a09df15b743513da", 2, "Water, completely softened, at plant", 5),
        ("bp-1c048210dbd718b0", 2, "Water, completely softened, at plant", 5),
        ("bp-aaf171f3551a358a", -2, "Disposal, waste, silicon wafer production, 0% water, to underground deposit", 1),
        ("bp-d31321e3d2e22424", -2, "Disposal, glass, 0% water, to municipal incineration", 1),
        ("bp-0ac55c2e2b94f03e", 2, "Diode, glass-, through-hole mounting, at plant", 2),
        ("bp-efc6fb577e7b61ae", 2, "Resistor, metal film type, through-hole mounting, at plant", 1),
        ("bp-8bd56d2892aa1834", 2, "Flux, wave soldering, at plant", 1),
        ("bp-6ba00777ba874b2d", 2, "Molybdenum, at regional storage", 1),
        ("bp-62e49214293d700c", 2, "Urea, as N, at regional storehouse", 1),
        ("bp-675a7c922da8d4bf", 2, "Hydrogen sulphide, at plant, with recovered refinery sulphur", 2),
        ("bp-473d497e4a30c161", 2, "Selenium, at plant, with copper anode slime supply", 1),
        ("bp-4b44c923668b502f", 2, "xx Heat, natural gas, at boiler modulating >100kW", 3),
        ("bp-493c019dada5efae", 2, "Wastewater treatment plant, class 3", 1),
        ("bp-6cde7a786204aaed", -2, "Disposal, paper, 11.2% water, to municipal incineration", 1),
        ("bp-514e743104a28b8f", 2, "Phosphoryl chloride, at plant", 8),
        ("bp-e3a420c9df6e4b09", 2, "Refrigerant R134a, at plant", 8),
        ("bp-6afde20af2d21a7d", -2, "Treatment, PV cell production effluent, to wastewater treatment, class 3", 15),
        ("bp-995a85c7009a9601", 2, "Calcium chloride, CaCl2, at regional storage", 12),
        ("bp-afbae319611f36db", 2, "Phosphoric acid, fertiliser grade, 70% in H2O, at plant", 7),
        ("bp-b735e6a7fd3c5bb9", 2, "Iron (III) chloride, 40% in H2O, at plant", 1),
        ("bp-806af3d6ae015bf5", 2, "Aluminium sulphate, powder, at plant", 3),
        ("bp-361861031be56877", 2, "Aluminium sulphate, powder, at plant", 7),
        ("bp-0aaf462b149fd2fc", 2, "Magnesium sulphate, at plant", 5),
        ("bp-bb9f553d2ada70cf", 2, "Polystyrene, high impact, HIPS, at plant", 3),
        ("bp-3ab7dcabccde8ffc", 2, "Polystyrene, high impact, HIPS, at plant", 3),
        ("bp-737435bee6abb0c8", 2, "Ammonium sulphate, as N, at regional storehouse", 4),
        (
            "bp-a8fd6844bc744f35",
            -2,
            "Disposal, waste, Si waferprod., inorg, 9.4% water, to residual material landfill",
            13,
        ),
        ("bp-dc7ba6c9f2564285", 2, "Ethylene oxide, at plant", 2),
        ("bp-ba6386674e23d513", 2, "Ethylene, average, at plant", 1),
        ("bp-953aa38e10c2ba69", 2, "Chlorine, liquid, at plant, European 2016 capacity mix", 2),
        ("bp-3080b1f0605165b9", 2, "Chlorine, liquid, at plant, European 2016 capacity mix", 18),
        ("bp-dfa75efead55c5e9", 2, "Chlorine, liquid, at plant, European 2016 capacity mix", 8),
        ("bp-bc0dfe3eb0c23828", 2, "Chlorine, liquid, at plant, European 2016 capacity mix", 4),
        ("bp-2a4d8986abf3b9c0", 2, "Chlorine, liquid, at plant, European 2016 capacity mix", 1),
        ("bp-0774c830cebfd0aa", 2, "Chlorine, liquid, at plant, European 2016 capacity mix", 1),
        ("bp-9f7197c47047750a", 2, "Heat, unspecific, in chemical plant", 35),
        ("bp-c72d44ff0bcd02b4", 2, "Ferrous sulphate, delivered with a Japanese road freight scenario", 1),
        ("bp-b5bf651194b1a5a3", -2, "Treatment, mixed residual municipal solid waste, European 2022 mix", 5),
        ("bp-168324086066bce9", -2, "Treatment, mixed residual municipal solid waste, European 2022 mix", 1),
        ("bp-08fa908acee56c09", 2, "Hydrogen, gaseous, 200 bar, delivered to a US customer", 1),
        ("bp-2b86a55ab1009223", 2, "Sodium silicate, furnace process, pieces, at plant", 5),
        ("bp-0c3d7f0bf03b5e44", 2, "Nitric acid, 50% in H2O, at plant", 19),
        ("bp-b7265ea6c7e2f583", 2, "Transport, freight, rail, electricity only", 2),
        ("bp-c67b624e8f0271ba", 2, "Lithium hydroxide, at plant", 5),
        ("bp-a66aa0d16a517cb0", 2, "Nitric acid, 50% in H2O, at plant", 5),
        ("bp-286f2b7fab755b62", 2, "Nitric acid, 50% in H2O, at plant", 1),
        ("bp-c48d784ebf2f5852", 2, "Acrylic acid, at plant", 1),
        ("bp-650d9e755cc074db", 2, "Isopropanol, at plant", 11),
        ("bp-6f73073a055e3259", 2, "Isopropanol, at plant", 2),
        ("bp-c536e3fc733a22e3", 2, "Nitrogen, liquid, delivered to a European customer", 26),
        ("bp-e592b4af2986b53f", 2, "Sulphur dioxide, liquid, at plant", 3),
        ("bp-dc071fc3d9a52df4", 2, "Sulphur dioxide, liquid, at plant", 5),
        ("bp-15fd1f39ad026cbc", 2, "Nitric acid, 50% in H2O, at plant", 5),
        ("bp-365d5afb2cddee67", 2, "Ethylene carbonate, at plant", 8),
        ("bp-374adbf07a0ef554", 2, "Polycarbonate, at plant", 5),
        ("bp-1ab26622b3d27a56", 2, "Polycarbonate, at plant", 1),
        ("bp-80731b3f645aa9b2", -2, "Treatment, polycarbonate waste, municipal incineration proxy", 1),
        ("bp-eb59311c4e14f314", 2, "Transport, freight, rail, diesel", 1),
        ("bp-f86b39e701278bc4", 2, "Transport, freight, lorry, diesel, 26t gross weight, 2010, EURO-V, long haul", 1),
        (
            "bp-f017f86d53ae4242",
            2,
            "Transport, freight, lorry, diesel, 7.5t gross weight, 2020, EURO-VI, regional delivery",
            3,
        ),
        ("bp-5b8c937d3fb21468", 2, "Chemical plant, organics", 75),
        ("bp-7488fb680726fd1c", 2, "Electricity, low voltage, at grid", 10),
        ("bp-8508a5fb9c6b0818", 2, "Electricity, at 100MW wind farm, onshore, 2.3MW turbines", 1),
        ("bp-808b2ad4fb7fd8be", 2, "Stibnite ore, 70% stibnite, at mine", 2),
        ("bp-638ccd91797ca3d4", 2, "Lithium, at plant", 2),
        ("bp-b34986b27d859725", 2, "xx Ethylene glycol dimethyl ether, at plant", 2),
        ("bp-a25414f665167027", 2, "Lithium, at plant", 5),
        ("bp-a0e1fb8e9d6f6146", 2, "Tetraethylorthosilicat", 2),
        ("bp-345cb199eea27b3e", 2, "Lithium chloride, at plant", 2),
        ("bp-775f06316be9f220", 2, "Sodium perchlorate, at plant", 2),
        ("bp-8fa566fae67d3289", 2, "xxx Electricity, high voltage, production UCTE, at grid", 1),
        ("bp-72fb38e6bd3897dc", 2, "Hexafluorethane, at plant", 3),
        ("bp-846abb13f3a26fe7", -2, "Disposal, residues, shredder fraction from manual dismantling, in MSWI", 1),
        ("bp-3d4f6646db9a7399", 2, "Acetone, liquid, at plant", 2),
        ("bp-14552642b34ae381", 2, "Fleece, polyethylene, at plant", 1),
        ("bp-500df45ef781bb58", 2, "Phthalic anhydride, at plant", 3),
        ("bp-d1fcee46665a3300", 2, "Phthalic anhydride, at plant", 2),
        ("bp-5f8fe5605f8594db", -2, "Disposal, residues, shredder fraction from manual dismantling, in MSWI", 1),
        ("bp-adec20c1bc413276", 2, "Cellulose fibres (injected), at regional storage", 22),
        ("bp-bd7ba1d16a722d39", 2, "Average mineral fertiliser, as N, at regional storehouse", 10),
        ("bp-0cb5cbfb2134d167", 2, "Triple superphosphate, as P2O5, at regional storehouse", 10),
        ("bp-41b83536c4b66e37", 2, "Average mineral fertiliser, as K2O, at regional storehouse", 9),
        ("bp-1c1655bacef211d9", 2, "Limestone, milled, loose, at plant", 5),
        ("bp-be2447c1b72f5c3a", 2, "Feldspar, at plant", 4),
        ("bp-aa26b987c1edf1e9", 2, "Adipic acid, at plant", 8),
        ("bp-f24a44372cadfa5c", 2, "xx Butyl acetate, at plant", 1),
        ("bp-d60752dc04604fa3", 2, "Solder, paste, Sn95.5Ag3.9Cu0.6, for electronics industry, at plant", 8),
        ("bp-2b2d5846d5da5566", 2, "Dipropylene glycol monomethyl ether, at plant", 4),
        ("bp-b83fcaeea2cb0de2", 2, "xx Nylon 6, glass-filled, at plant", 6),
        ("bp-001fdbbe5ec8ff23", 2, "Polyethylene terephthalate, granulate, bottle grade, at plant", 8),
        ("bp-aec6fefe2f583c2d", 2, "Butene, mixed, at plant", 2),
        ("bp-b62c29b09bdcccc5", 2, "Aniline, at plant", 4),
        ("bp-2ff421b49160c6d8", 2, "Trimethyl borate, at plant", 1),
        ("bp-1ce3ff079381332d", 2, "Cadmium, primary, at plant", 3),
        ("bp-f1e0f62720d0e814", 2, "Electricity, medium voltage, at grid", 2),
        ("bp-c87d2c64f3d8d973", 2, "Electricity, medium voltage, at grid", 2),
        ("bp-3cec06f29a64bf3f", 2, "Fatty alcohol, petrochemical, at plant", 1),
        ("bp-f17f75ca2fed078c", 2, "Tallow, at plant", 1),
        ("bp-f17d13262a71b19b", 2, "Fatty acids, from vegetarian oil, at plant", 4),
        ("bp-d198d1811133f304", 2, "Fluosilicic acid, 22% in H2O, at plant", 5),
        ("bp-75e7c824212b9716", 2, "Yeast paste, from whey, at fermentation", 28),
        ("bp-29434b446a3eff84", 2, "Heat from waste, at municipal waste incineration plant", 2),
        ("bp-a73848b70d94bf8a", 2, "Chimney", 9),
        ("bp-e69da1d0d93a9f73", 2, "Liquefied petroleum gas, at service station", 14),
        ("bp-d77606c55c3a6f4a", 2, "xx Hot impact extrusion, steel, 1 stroke", 1),
        ("bp-3c23a0e236bb18e9", 2, "Hard coal mix, at regional storage", 8),
        ("bp-40a0b1f25780b41f", 2, "Bitumen, at refinery", 3),
        ("bp-4a9201c03bc0716c", -2, "Radioactive waste, in interim storage conditioning", 3),
        ("bp-d635005c2db60716", -2, "Nuclear spent fuel, in reprocessing, at plant", 2),
        ("bp-31c4d0e38d943670", -2, "Nuclear spent fuel, in conditioning, at plant", 1),
        ("bp-82479bd5f6b8b893", 2, "Graphite, battery grade, at plant", 4),
        ("bp-e1534916663b141b", 2, "Latex, at plant", 4),
        ("bp-6f3df80c57491efd", 2, "Styrene butadiene rubber, emulsion polymerised, battery binder, at plant", 2),
        ("bp-ea15dec65fc353b2", 2, "Electricity, medium voltage, South American aluminium industry, at grid", 5),
        ("bp-a819b95a8342323b", 2, "Electricity, medium voltage, at grid", 4),
        pytest.param("bp-4387cc32c40a194a", 2, "Heat, from natural gas", 2, id="reviewed-useful-natural-gas-heat"),
        pytest.param("bp-3b6503b1ba445892", 2, "Iron (III) chloride, 40% in H2O, at plant", 2, id="nickel-active-ferric"),
        pytest.param("bp-374a18dc9a5b6fbe", 2, "Nickel, 99.5%, at plant", 6, id="genesis-plating-nickel"),
        pytest.param("bp-04f01cf145c75ffc", 2, "Extrusion, plastic film", 6, id="genesis-bus-bar-film-extrusion"),
        pytest.param("bp-9c83f1bbc3cbd31c", 2, "xx Glycerine, from epichlorohydrin, at plant", 6, id="genesis-glycerine"),
        pytest.param("bp-9de0ca70214f2aa1", 2, "Chlorine, gaseous, membrane cell, at plant", 10, id="mountain-pass-chlorine-row"),
        pytest.param("bp-2bb63f4b67e587b4", 2, "Chlorine, gaseous, membrane cell, at plant", 10, id="mountain-pass-chlorine-us"),
        pytest.param("bp-029d8a00425bda84", 2, "Dichloromethane, at plant", 4, id="european-dichloromethane"),
        pytest.param("bp-ce1c94b4a3defb29", 2, "Dichloromethane, at plant", 1, id="wickerts-dichloromethane"),
        pytest.param("bp-30313fa6434fa001", 2, "Aniline, at plant", 1, id="jiangxi-flotation-aniline"),
        pytest.param("bp-a3e5858392a79708", 2, "Potato starch, at plant", 2, id="jiangxi-flotation-potato-starch"),
        pytest.param("bp-439a18b149445111", 2, "Aniline, at plant", 1, id="jiangxi-zinc-phenylamine"),
        pytest.param(
            "bp-a767fd67cfa20893",
            2,
            "Battery, Li-ion, NMC111, rechargeable, prismatic",
            1,
            id="container-ship-buffer-pack",
        ),
        (
            "bp-fdb0fcdc76e53e4f",
            -2,
            "Disposal, redmud from bauxite digestion, 0% water, to residual material landfill",
            2,
        ),
    ],
)
def test_clic_approvals_apply_only_to_reviewed_foreground_activities(rule_id, amount, target, foregrounds):
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    scope = decision["foregrounds"]
    assert len(scope) == foregrounds
    latest_reviewed = {
        "bp-9631689d95e48031",
        "bp-f81d1bb7e5bd73d9",
        "bp-d79552cf92e20874",
        "bp-a50439c1a11df652",
        "bp-995a85c7009a9601",
        "bp-1824e49db175bc6e",
        "bp-6e3f61d03dd09ea6",
        "bp-0d8a6f1f99941aa5",
        "bp-a3e5858392a79708",
        "bp-58981d0406fe685b",
        "bp-11eb77f35655db2a",
        "bp-ed9567d915d3e1af",
        "bp-e4d29736d626d202",
        "bp-1d21220403ae07ee",
        "bp-13fe1162d0e820bf",
        "bp-0cdecef35c6741e6",
        "bp-bdd23386b11f2233",
        "bp-7c580ffe9daa9693",
        "bp-0b4a136d437e9565",
        "bp-17683008f289d944",
        "bp-1025bf562a45b1ee",
        "bp-6266394c5017e628",
        "bp-2c31977a8dd582df",
        "bp-fdb0fcdc76e53e4f",
        "bp-82cb48b8f46820d5",
        "bp-c5d34e59260d6ab0",
        "bp-be182e9d014bc190",
        "bp-d7e693a511856ab5",
        "bp-90d9ae3ee389f465",
        "bp-c5787d3324b33a1c",
        "bp-abc1d07ff55a5bbe",
        "bp-14c85826881a6371",
        "bp-10799085709611fb",
        "bp-de7bbb22092c2263",
        "bp-e235ec08e7729377",
        "bp-d7d358d48a007a28",
        "bp-c7663e128351eb8f",
        "bp-4d2d56eb915f5068",
        "bp-8fa6bb43a07f3b4e",
        "bp-c18af03acca016b9",
        "bp-d700fe3d29d48083",
        "bp-0c1026538ffb2de1",
    }
    owner = scope[-1] if rule_id in latest_reviewed else scope[0]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    reviewed = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": amount},
        ],
    }
    document = InventoryDocument(data=[reviewed], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    parent, *helpers = result.value.data
    demand = parent["exchanges"][1]
    source_reference_amount, _ = decision["witnesses"]["source"]["reference_outputs"][0]
    expected_amount = -2 if amount < 0 < source_reference_amount else 2
    assert (demand["amount"], demand["unit"]) == (expected_amount, rule(rule_id)["source"]["unit"])
    if helpers:
        (helper,) = (item for item in helpers if item["name"] == demand["name"])
        assert helper["name"].startswith(f"{target} [BrightPath UVEK conversion ")
    else:
        assert demand["name"] == target
    if basis := decision.get("foreground_quantity_basis"):
        (finding,) = (
            issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_approved"
        )
        assert finding.details["foreground_quantity_basis"] == {**basis, "evidence": tuple(basis["evidence"])}

    different_code = {**reviewed, "code": "a-different-activity"}
    different_identity = {
        **reviewed,
        "name": "A different use of the same supplier",
        "exchanges": [
            {**reviewed["exchanges"][0], "name": "A different use of the same supplier"},
            reviewed["exchanges"][1],
        ],
    }
    for outside_scope in (different_code, different_identity):
        # The same supplier can be approved and blocked within one transaction.
        batch = document.replace(data=[reviewed, outside_scope])
        blocked = execute_background_migration(batch, TARGET, provider, MigrationPolicy.permissive())
        assert not blocked.succeeded and blocked.value is batch and not blocked.report.changes
        scope_issues = [issue for issue in blocked.report.issues if issue.details.get("rule_id") == rule_id]
        assert {(issue.details["disposition"], issue.details["matching_paths"]) for issue in scope_issues} == {
            ("keep", ("datasets[0].exchanges[1]",)),
            ("outside_foreground_scope", ("datasets[1].exchanges[1]",)),
        }
        assert all(
            "foreground_quantity_basis" not in issue.details
            for issue in scope_issues
            if issue.details["disposition"] == "outside_foreground_scope"
        )


@pytest.mark.parametrize(
    "rule_id, amount, expected",
    [
        (
            "bp-e1e1fd1c04f327da",
            25.01458433120079,
            ("Limestone, milled, loose, at plant", "CH", "kilogram"),
        ),
        (
            "bp-92df809e4d10f3a5",
            5.160306205508157,
            ("Propane,butane, burned in boiler condensing modulating 50kW", "CH", "megajoule"),
        ),
    ],
)
@pytest.mark.parametrize("case", ["archived", "other_amount", "other_owner"])
def test_colombian_alluvial_gold_corrects_only_the_archived_exchanges(rule_id, amount, expected, case):
    """Preserve the archived casting reagent and process-heating purchases only."""
    owner = {
        "name": "mining, concentration, production and refining of gold, alluvial",
        "reference product": "gold, refined",
        "location": "CO",
        "unit": "kilogram",
    }
    row = {
        **owner,
        "code": "unreviewed-gold-casting" if case == "other_owner" else "rawclic-reviewed-0213",
        "exchanges": [
            {**owner, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": 1 if case == "other_amount" else amount},
        ],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[row], context=InventoryContext(FormatProfile("brightway_excel"), source))
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    if case == "archived":
        assert result.succeeded, [issue.code for issue in result.report.issues]
        (converted,) = result.value.data
        supply = converted["exchanges"][1]
        assert (supply["name"], supply["location"], supply["unit"]) == expected
        assert supply["amount"] == amount
        assert document.data == [row]
        return
    assert not result.succeeded and result.value is document and not result.report.changes
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in result.report.issues
    )


def test_clic_mdea_uses_public_solvent_recipe_only_for_reviewed_capture():
    rule_id = "bp-05e536a8f677ffd7"
    (owner,) = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    solvent = {**rule(rule_id)["source"], "type": "technosphere", "amount": 0.000034}
    row = {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, solvent]}
    document = InventoryDocument(data=[row], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    catalog, policy = PackageCatalogProvider(), MigrationPolicy.permissive()
    migrated = execute_background_migration(document, TARGET, catalog, policy)
    assert migrated.succeeded, migrated.report.to_json()
    capture, helper = migrated.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-mdea-european-solvent-supply"
    assert (helper["reference product"], helper["unit"]) == ("methyldiethanolamine", "kilogram")
    assert capture["exchanges"][1]["amount"] == solvent["amount"]
    assert capture["exchanges"][1]["input"][1] == helper["code"]
    feeds = {e["name"]: e["amount"] for e in helper["exchanges"] if e["type"] == "technosphere"}
    assert feeds["Methylamine, at plant"] == 0.266
    assert feeds["Ethylene oxide, at plant"] == 0.755
    assert "xx Diethanolamine, at plant" not in feeds
    assert sorted(e["amount"] for e in helper["exchanges"] if e["name"] == "Transport, freight, rail") == [
        0.2,
        0.963 * 1.021 / 1.64276,
    ]
    assert document.data == [row] and solvent["amount"] == 0.000034

    other = document.replace(data=[{**row, "code": "unreviewed-mdea-user"}])
    rejected = execute_background_migration(other, TARGET, catalog, policy)
    assert not rejected.succeeded and rejected.value is other and not rejected.report.changes
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in rejected.report.issues
    )


def test_alluvial_vegetation_handoff_preserves_mass_without_offsite_treatment():
    rule_id = "bp-d350370c737fa2ab"
    (owner,) = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    row = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": -2},
        ],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[row], context=InventoryContext(FormatProfile("brightway_excel"), source))
    catalog, policy = PackageCatalogProvider(), MigrationPolicy.permissive()
    result = execute_background_migration(document, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    parent, stock = result.value.data
    assert stock["brightpath_conversion"]["recipe_id"] == "clic-alluvial-vegetation-restoration-stock"
    assert stock["brightpath_conversion"]["zero_burden"]
    assert [(edge["type"], edge["amount"]) for edge in stock["exchanges"]] == [("production", 1)]
    supply = parent["exchanges"][1]
    assert (supply["amount"], supply["unit"], supply["input"][1]) == (2, "kilogram", stock["code"])
    assert document.data == [row] and row["exchanges"][1]["amount"] == -2

    other = document.replace(data=[{**row, "code": "unreviewed-vegetation"}])
    rejected = execute_background_migration(other, TARGET, catalog, policy)
    assert not rejected.succeeded and rejected.value is other and not rejected.report.changes
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in rejected.report.issues
    )


def test_volkart_hard_coal_storage_keeps_the_national_supply_for_other_owners():
    rule_id = "bp-64dd0ce5e42a50ef"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    alternative = decision["native_alternative"]
    assert len(alternative["foregrounds"]) == 4
    reviewed = alternative["foregrounds"][0]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, reviewed["identity"], strict=True))
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
    reviewed_dataset = {
        **identity,
        "code": reviewed["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    other_identity = {**identity, "name": "Other hard coal buyer"}
    other_dataset = {
        **other_identity,
        "code": "other-hard-coal-buyer",
        "exchanges": [{**other_identity, "type": "production", "amount": 1}, demand],
    }
    document = InventoryDocument(
        data=[reviewed_dataset, other_dataset], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE)
    )
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert len(result.value.data) == 2
    expected = [("Hard coal mix, at regional storage", "UCTE"), ("Hard coal supply mix", "AT")]
    for dataset, (name, location) in zip(result.value.data, expected, strict=True):
        exchange = dataset["exchanges"][1]
        assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
            name,
            location,
            "kilogram",
            2,
        )


@pytest.mark.parametrize("rule_id", ["bp-67e4b56aa18d513b", "bp-a0ab98820bad5589", "bp-d647996f3228c491"])
def test_recorded_positive_waste_demand_requires_scope_and_waste_category(rule_id):
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    alternative = next(
        item for item in uvek_quality.reviewed_native_alternatives(decision) if item.get("recorded_waste_demand")
    )
    owner = alternative["foregrounds"][0]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    demand = {
        **rule(rule_id)["source"],
        "type": "technosphere",
        "amount": 2.5,
        "categories": ["Waste to treatment"],
    }
    if match := alternative.get("exchange_match"):
        demand.update(match)
    production = {**identity, "type": "production", "amount": 1}
    dataset = {**identity, "code": owner["code"], "exchanges": [production, demand]}
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    provider = PackageCatalogProvider()
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    migrated = converted["exchanges"][1]
    assert [migrated[key] for key in fields] == alternative["target_witness"]["identity"]
    assert migrated["amount"] == demand["amount"]
    (change,) = (change for change in result.report.changes if change.code == "migration.uvek_native_alternative")
    assert change.details["recorded_waste_demand"] is True
    unreviewed_datasets = [
        {**dataset, "code": "unreviewed-waste-generator"},
        {**dataset, "exchanges": [production, {**demand, "categories": ["Materials/fuels"]}]},
        {**dataset, "exchanges": [production, {**demand, "amount": -demand["amount"]}]},
    ]
    if match:
        unreviewed_datasets.extend(
            [
                {**dataset, "exchanges": [production, {**demand, "amount": 2 * demand["amount"]}]},
                {**dataset, "exchanges": [production, {**demand, "comment": "unreviewed origin"}]},
                {**dataset, "exchanges": [production, demand, demand.copy()]},
            ]
        )
    for unreviewed in unreviewed_datasets:
        probe = document.replace(data=[unreviewed])
        blocked = execute_background_migration(probe, TARGET, provider, policy)
        assert not blocked.succeeded and blocked.value is probe
        assert all(change.code != "migration.uvek_native_alternative" for change in blocked.report.changes)


def test_swiss_smr_reuses_native_reactor_operating_links_on_original_mass_basis():
    suppliers = {
        "bp-8c6775e26e569761": "Acetylene, at regional storehouse",
        "bp-7c111e39dcbb9e0d": "Anionic resin, at plant",
        "bp-0796f98112cdcbb6": "Boric acid, anhydrous, powder, at plant",
        "bp-881ae008b85dd540": "Carbon dioxide liquid, at plant",
        "bp-87b6d29e36b3fb39": "Cationic resin, at plant",
        "bp-d8817f735332be46": "Paper, woodfree, coated, at integrated mill",
        "bp-1d21220403ae07ee": "Chemicals inorganic, at plant",
        "bp-cc620f28c2eab956": "Chemicals organic, at plant",
        "bp-62002dd49882716c": "Disposal, hazardous waste, 25% water, to hazardous waste incineration",
        "bp-8dd9eafe3bba7d6f": "Hydrogen, liquid, at plant",
    }
    identity = {
        "name": "electricity production, nuclear, small modular reactor (SMR)",
        "reference product": "electricity, high voltage",
        "location": "CH",
        "unit": "kilowatt hour",
    }
    exchanges = [{**identity, "type": "production", "amount": 1}]
    for index, key in enumerate(suppliers, start=1):
        sign = -1 if key == "bp-62002dd49882716c" else 1
        exchanges.append({**rule(key)["source"], "type": "technosphere", "amount": sign * index * 1e-7})
    provider = PackageCatalogProvider()

    def run(code):
        doc = InventoryDocument(
            data=[{**identity, "code": code, "exchanges": exchanges}],
            context=InventoryContext(FormatProfile("brightway_excel"), SOURCE),
        )
        return execute_background_migration(doc, TARGET, provider, MigrationPolicy.permissive())

    for code in ("c89e7f8a766d1fec87a635bd8cdcd7af", "clic-367ec7625ad940059c0d9952fee9b14c"):
        result = run(code)
        assert result.succeeded, result.report.to_json()
        purchases = result.value.data[0]["exchanges"][1:]
        assert [e["name"] for e in purchases] == list(suppliers.values())
        assert [e["amount"] for e in purchases] == [abs(e["amount"]) for e in exchanges[1:]]

    unreviewed = run("unreviewed-reactor-owner")
    assert not unreviewed.succeeded and not unreviewed.report.changes
    assert any(issue.code == "migration.uvek_supplier_quality_blocked" for issue in unreviewed.report.issues)


def test_sodium_hypochlorite_preserves_each_foreground_mass_basis():
    rule_id = "bp-c7c88174c5f11ce8"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    active_scopes = [
        scope
        for alternative in uvek_quality.reviewed_native_alternatives(decision)
        for scope in alternative["foregrounds"]
    ]
    assert active_scopes
    (swiss_scope,) = [
        scope
        for scope in decision["foregrounds"]
        if scope["code"] == "b78f720b6d8222955814e636b57e5c3a"
    ]
    (smr_scope,) = [scope for scope in decision["foregrounds"] if scope["code"] == "c89e7f8a766d1fec87a635bd8cdcd7af"]
    (smr_runtime_scope,) = [
        scope for scope in decision["foregrounds"] if scope["code"] == "clic-367ec7625ad940059c0d9952fee9b14c"
    ]
    assert smr_scope["identity"] == smr_runtime_scope["identity"]
    smr_amount = 1.36 * 1.73e-5
    cases = (
        (decision["foregrounds"][0], 0.15),
        (swiss_scope, 1.78e-5),
        (smr_scope, smr_amount),
        (smr_runtime_scope, smr_amount),
        *((scope, 0.15) for scope in active_scopes),
    )
    source = rule(rule_id)["source"]
    demands = []
    for scope, amount in cases:
        identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
        demands.append(
            {
                **identity,
                "code": scope["code"],
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {**source, "type": "technosphere", "amount": amount},
                ],
            }
        )
    document = InventoryDocument(data=demands, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    links = [dataset["exchanges"][1] for dataset in result.value.data]
    solution, swiss_solution, smr_solution, smr_runtime_solution, *active = links
    assert all(link["name"] == "Sodium hypochlorite, 15% in H2O, at plant" for link in links)
    assert solution["amount"] == 0.15 and all(link["amount"] == pytest.approx(1) for link in active)
    assert swiss_solution["amount"] == 1.78e-5
    assert smr_solution["amount"] == smr_runtime_solution["amount"] == smr_amount
    approved = {
        path: issue.details
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_approved"
        for path in issue.details["matching_paths"]
    }
    assert approved["datasets[0].exchanges[1]"]["foreground_quantity_basis"]["recorded"] == (
        decision["foreground_quantity_basis"]["recorded"]
    )
    swiss_basis = approved["datasets[1].exchanges[1]"]["foreground_quantity_basis"]
    assert swiss_basis["recorded"] == decision["foreground_quantity_basis"]["recorded"]
    assert any("Swiss EPR (CLIC 2156, exchange 34)" in entry for entry in swiss_basis["evidence"])
    assert approved["datasets[2].exchanges[1]"]["foreground_quantity_basis"] == swiss_basis
    assert approved["datasets[3].exchanges[1]"]["foreground_quantity_basis"] == swiss_basis
    for index in range(4, len(demands)):
        assert "foreground_quantity_basis" not in approved[f"datasets[{index}].exchanges[1]"]
    changes = [item for item in result.report.changes if item.code == "migration.uvek_native_alternative"]
    assert len(changes) == len(active_scopes)
    assert all(change.details["mass_basis"]["target_mass_fraction"] == 0.15 for change in changes)
    assert document.data == demands


def test_clic_supplier_approval_respects_the_reviewed_exchange():
    rule_id = "bp-1240bf1e5820731a"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (alternative,) = uvek_quality.reviewed_native_alternatives(decision)
    (scope,) = alternative["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    demand = {**rule(rule_id)["source"], "type": "technosphere", **alternative["exchange_match"]}
    production = {**identity, "type": "production", "amount": 1}
    owner = {**identity, "code": scope["code"]}
    context = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    provider = PackageCatalogProvider()

    def document(*exchanges):
        return InventoryDocument(
            data=[{**owner, "exchanges": [production, *exchanges]}],
            context=InventoryContext(FormatProfile("brightway_excel"), context),
        )

    approved = document(demand)
    policy = replace(MigrationPolicy.strict(), on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(approved, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    mapped = converted["exchanges"][1]
    assert mapped["name"] == "Copper, blister-copper, at primary smelter"
    assert mapped["amount"] == demand["amount"] and mapped["unit"] == "kilogram"
    assert approved.data[0]["exchanges"][1] == demand

    unreviewed = {**demand, "comment": "A separate copper input."}
    ambiguous = (demand, dict(demand))
    for exchanges, paths in (
        ((unreviewed, demand), {"datasets[0].exchanges[1]"}),
        (ambiguous, {"datasets[0].exchanges[1]", "datasets[0].exchanges[2]"}),
        (({**demand, "amount": demand["amount"] * 2},), {"datasets[0].exchanges[1]"}),
    ):
        doc = document(*exchanges)
        blocked = execute_background_migration(doc, TARGET, provider, MigrationPolicy.permissive())
        assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
        assert {
            path
            for issue in blocked.report.issues
            if issue.details.get("rule_id") == rule_id
            and issue.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE
            for path in issue.details["matching_paths"]
        } == paths


@pytest.mark.parametrize("scope_index", [0, -1], ids=["home-storage", "stationary-battery-rack"])
def test_stationary_battery_cable_preserves_mass_on_the_native_length_basis(scope_index):
    rule_id = "bp-9a89a1def5ba6bba"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (prior_approval,) = uvek_quality.reviewed_native_alternatives(decision)
    assert len(prior_approval["foregrounds"]) == 19
    owner = prior_approval["foregrounds"][scope_index]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.08}
    reviewed = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[reviewed], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    result = execute_background_migration(document, TARGET, provider, MigrationPolicy.permissive())

    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    linked = converted["exchanges"][1]
    assert (linked["name"], linked["unit"]) == ("Cable, three-conductor cable, at plant", "meter")
    assert linked["amount"] == pytest.approx(2)
    assert document.data == [reviewed]

    outside = document.replace(data=[{**reviewed, "code": "unreviewed-cable-use"}])
    blocked = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outside and not blocked.report.changes
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


@pytest.mark.parametrize("scope_index", (0, 1, 2, 3, 4))
def test_battery_pack_carbon_composite_keeps_mass_and_scopes_the_helper(scope_index):
    rule_id = "bp-03942baa1554f280"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    assert len(decision["foregrounds"]) == 5
    owner = decision["foregrounds"][scope_index]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)

    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    purchase = parent["exchanges"][1]
    assert purchase["amount"] == 2 and purchase["name"] == helper["name"]
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-battery-pack-moulded-carbon-fibre-composite"
    ingredients = {e["name"]: e["amount"] for e in helper["exchanges"] if e["type"] == "technosphere"}
    assert ingredients == pytest.approx(
        {
            "Carbon fiber production, fiber drying and sizing": 0.30 / 0.994,
            "Nylon 66, at plant": 0.70 / 0.994,
            "Electricity, medium voltage, production ENTSO-E, at grid": 0.820 / 0.994,
            "Injection moulding": 1 / 0.994,
        }
    )
    assert document.data == [dataset]

    outside = foreground(demand)
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_francini_chiller_copper_recycling_keeps_treatment_mass_and_allocation():
    rule_id = "bp-ffbfcc161cf4fac8"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (owner,) = decision["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.8}
    outside = foreground(demand)
    document = outside.replace(
        data=[
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
            }
        ]
    )
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)

    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    treatment = parent["exchanges"][1]
    assert (treatment["input"][1], treatment["amount"], treatment["unit"]) == (helper["code"], 2.8, "kilogram")
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-francini-copper-electrorefining-treatment"
    utilities = {row["name"]: row["amount"] for row in helper["exchanges"] if row["type"] == "technosphere"}
    assert len(utilities) == 5
    assert utilities["Electricity, production mix"] == pytest.approx(0.20667 / 2)
    assert "Metal values from electric waste, in blister-copper, at converter" not in utilities
    releases = [row for row in helper["exchanges"] if row["type"] == "biosphere"]
    assert len(releases) == 15
    assert {tuple(row["categories"]) for row in releases} == {
        ("air", "non-urban air or from high stacks"),
        ("water", "surface water"),
    }

    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


@pytest.mark.parametrize("rule_id", ["bp-0704116935e37da8", "bp-b0b9e570e34f4884"])
def test_concrete_helper_reports_the_exact_supplier_approval(rule_id):
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    owner = decision["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    original_comment = "Ready-mix demand at the construction site."
    concrete = {**rule(rule_id)["source"], "type": "technosphere", "amount": 3, "comment": original_comment}
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, concrete],
    }
    document = InventoryDocument(
        data=[dataset],
        context=InventoryContext(FormatProfile("brightway_excel"), SOURCE),
    )

    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)

    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    parent, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-swiss-ready-mix-concrete-delivery"
    converted = parent["exchanges"][1]
    (issue,) = [issue for issue in result.report.issues if issue.code == "migration.foreground_recipe"]
    assert issue.details["review"]["rationale"] == decision["reason"]
    assert converted["comment"] == f"{original_comment}\n{issue.message}"
    assert converted["amount"] == concrete["amount"]


def test_sorghum_ethanol_feed_credit_keeps_crude_protein_and_negative_sign():
    rule_id = "bp-b740cb9f662ab94f"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (owner,) = (entry for entry in decision["foregrounds"] if "grain sorghum" in entry["identity"][0])
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    credit = {**rule(rule_id)["source"], "type": "technosphere", "amount": -0.44}
    document = InventoryDocument(
        data=[
            {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, credit]}
        ],
        context=InventoryContext(FormatProfile("brightway_excel"), SOURCE),
    )
    before = deepcopy(document.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    assert document.data == before
    (converted,) = result.value.data
    meal = converted["exchanges"][1]
    assert (meal["name"], meal["location"], meal["unit"]) == ("Soybean meal, at oil mill", "US", "kilogram")
    assert meal["type"] == "technosphere"
    assert meal["amount"] == pytest.approx(-1)


def test_nf3_wastewater_preserves_recovered_energy_signs_and_separate_infrastructure():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (scope,) = decisions["bp-d3545e95bee1e57e"]["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, scope["identity"], strict=True))
    suppliers = (
        ("bp-d3545e95bee1e57e", -2, "Electricity from waste, at municipal waste incineration plant"),
        ("bp-aea1107403f82694", -3, "Heat from waste, at municipal waste incineration plant"),
        ("bp-493c019dada5efae", 4, "Wastewater treatment plant, class 3"),
        ("bp-39e3b5f11c74f945", 6, "Slag compartment"),
        ("bp-c9505a8c97b2f4bc", 7, "Process-specific burdens, slag compartment"),
    )
    dataset = {
        **identity,
        "code": scope["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            *(
                {**rule(rule_id)["source"], "type": "technosphere", "amount": amount}
                for rule_id, amount, _ in suppliers
            ),
        ],
    }
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert {e["name"]: (e["amount"], e["unit"]) for e in converted["exchanges"] if e["type"] == "technosphere"} == {
        name: (amount, rule(rule_id)["source"]["unit"]) for rule_id, amount, name in suppliers
    }
    outside_scope = document.replace(data=[{**dataset, "code": "independent-treatment-project"}])
    blocked = execute_background_migration(outside_scope, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside_scope
    assert any(i.details.get("disposition") == "outside_foreground_scope" for i in blocked.report.issues)
    assert document.data == [dataset]

    sewer_id = "bp-540ff97390e0c7e0"
    sewer = {**rule(sewer_id)["source"], "type": "technosphere", "amount": 2.1782e-7}
    with_sewer = document.replace(data=[{**dataset, "exchanges": [*dataset["exchanges"], sewer]}])
    result = execute_background_migration(with_sewer, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-nf3-class-3-sewer-with-swiss-concrete-recovery"
    assert converted["exchanges"][-1]["input"][1] == helper["code"]
    assert converted["exchanges"][-1]["amount"] == sewer["amount"]
    assert {
        exchange["name"]: (exchange["amount"], exchange["unit"])
        for exchange in helper["exchanges"]
        if exchange["type"] == "technosphere"
    } == {
        "Sewer grid, class 3": (1, "kilometer"),
        "Disposal, building, concrete, not reinforced, to final disposal": (-1_920_000, "kilogram"),
        "Disposal, concrete, as building waste": (1_920_000, "kilogram"),
    }
    assert with_sewer.data[0]["exchanges"][-1] == sewer

    outside = with_sewer.replace(data=[{**with_sewer.data[0], "code": "independent-treatment-project"}])
    blocked = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outside
    assert any(
        issue.details.get("rule_id") == sewer_id
        and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_pv_polycarbonate_mass_is_preserved_through_cutoff_disaggregation_and_uvek_migration():
    rule_ids = {"bp-4e46ab1a3e23dc25", "bp-ff666595c742d8bf", "bp-e9b2b6b6312d6dd0"}
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (site,) = (
        entry
        for entry in decisions["bp-4e46ab1a3e23dc25"]["foregrounds"]
        if entry["identity"][0] == "electric installation, 156 kWp photovoltaic plant, at plant"
    )
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, site["identity"], strict=True))
    installation = {
        **identity,
        "code": site["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {
                "name": "polycarbonate production",
                "reference product": "polycarbonate",
                "location": "RER",
                "unit": "kilogram",
                "type": "technosphere",
                "amount": 2.5,
            },
        ],
    }
    source = BackgroundContext(replace(SOURCE.technosphere, version="3.7"), BiosphereProfile("ecoinvent", "3.7"))
    context = InventoryContext(FormatProfile("brightway_excel"), source)
    document = InventoryDocument(data=[installation], context=context)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded
    (converted,) = result.value.data
    supplies = [exchange for exchange in converted["exchanges"] if exchange["type"] == "technosphere"]
    assert {tuple(exchange[field] for field in fields) for exchange in supplies} == {
        ("Polycarbonate, at plant", "Polycarbonate, at plant", "RER", "kilogram")
    }
    assert sum(exchange["amount"] for exchange in supplies) == pytest.approx(2.5)
    assert {
        issue.details["rule_id"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_approved"
    } == rule_ids
    assert document.data == [installation]


def test_pv_polyvinyl_alcohol_keeps_reagent_masses_and_original_supply_stages():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (scope,) = (
        owner
        for owner in decisions["bp-bb8a79f93fdd449d"]["foregrounds"]
        if owner["identity"][0] == "polyvinylalcohol, at plant"
    )
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, scope["identity"], strict=True))
    reagents = (
        ("methanol", 2.5, "Methanol, at regional storage", "CH"),
        ("methyl acetate", 3, "Methyl acetate, at plant", "RER"),
        (
            "sodium hydroxide, without water, in 50% solution state",
            4,
            "Sodium hydroxide, 50% in H2O, production mix, at plant",
            "RER",
        ),
    )
    dataset = {
        **identity,
        "code": scope["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            *(
                {
                    "name": f"market for {product}",
                    "reference product": product,
                    "location": "GLO",
                    "unit": "kilogram",
                    "type": "technosphere",
                    "amount": amount,
                }
                for product, amount, _, _ in reagents
            ),
        ],
    }
    source = BackgroundContext(replace(SOURCE.technosphere, version="3.7"), BiosphereProfile("ecoinvent", "3.7"))
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    supplies = [exchange for exchange in converted["exchanges"] if exchange["type"] == "technosphere"]
    assert {tuple(exchange[field] for field in fields) for exchange in supplies} == {
        (name, name, region, "kilogram") for _, _, name, region in reagents
    }
    for _, amount, name, _ in reagents:
        assert sum(exchange["amount"] for exchange in supplies if exchange["name"] == name) == pytest.approx(amount)
    assert document.data == [dataset]


def test_reviewed_offshore_oil_platform_uses_its_published_material_and_disposal_suppliers():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    fields = ("name", "reference product", "location", "unit")
    (scope,) = (
        row
        for alternative in uvek_quality.reviewed_native_alternatives(decisions["bp-90d9ae3ee389f465"])
        for row in alternative["foregrounds"]
        if row["identity"][0] == "platform, crude oil, offshore"
    )
    identity = dict(zip(fields, scope["identity"], strict=True))
    material_suppliers = {
        "bp-90d9ae3ee389f465": ("Cast iron, at plant", "Cast iron, at plant", "RER", "kilogram"),
        "bp-cdc60d1e6f41ac5f": (
            "Concrete, exacting, with de-icing salt contact, at plant",
            "Concrete, exacting, with de-icing salt contact, at plant",
            "CH",
            "cubic meter",
        ),
        "bp-106602aad5a13592": ("MG-silicon, at plant", "MG-silicon, at plant", "NO", "kilogram"),
        "bp-9ff26f9cc56aec97": (
            "Zinc, primary, at regional storage",
            "Zinc, primary, at regional storage",
            "RER",
            "kilogram",
        ),
    }
    waste_rule = "bp-fd5d40ffb213b293"
    native_disposal = "Disposal, concrete, 5% water, to construction waste landfill"
    platform = {
        **identity,
        "code": scope["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            *[{**rule(rule_id)["source"], "type": "technosphere", "amount": 2} for rule_id in material_suppliers],
            {**rule(waste_rule)["source"], "type": "technosphere", "amount": -2},
        ],
    }
    document = InventoryDocument(data=[platform], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    migrated = execute_background_migration(document, TARGET, provider, MigrationPolicy.permissive())
    assert migrated.succeeded
    (converted,) = migrated.value.data
    suppliers = (*material_suppliers.values(), (native_disposal, native_disposal, "CH", "kilogram"))
    for exchange, supplier in zip(converted["exchanges"][1:], suppliers, strict=True):
        assert tuple(exchange[field] for field in fields) == supplier
        assert exchange["amount"] == 2
    assert any(
        change.code == "migration.uvek_native_alternative" and change.details["factor"] == -1
        for change in migrated.report.changes
    )

    unreviewed = document.replace(data=[{**platform, "code": "different-offshore-platform"}])
    blocked = execute_background_migration(unreviewed, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is unreviewed
    assert {
        issue.details["rule_id"]
        for issue in blocked.report.issues
        if issue.details.get("disposition") == "outside_foreground_scope"
    } == material_suppliers.keys()


def test_clic_cdte_recycling_keeps_the_plant_gate_alkali_and_archived_grid():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (scope,) = (
        owner
        for owner in decisions["bp-6afde20af2d21a7d"]["foregrounds"]
        if owner["identity"][0] == "treatment, CdTe PV module"
    )
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, scope["identity"], strict=True))
    alkali = "sodium hydroxide, without water, in 50% solution state"
    dataset = {
        **identity,
        "code": scope["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {
                "name": f"market for {alkali}",
                "reference product": alkali,
                "location": "GLO",
                "unit": "kilogram",
                "type": "technosphere",
                "amount": 2,
            },
            {**rule("bp-f2c4a422aaf5377a")["source"], "type": "technosphere", "amount": 3},
        ],
    }
    source = BackgroundContext(replace(SOURCE.technosphere, version="3.7"), BiosphereProfile("ecoinvent", "3.7"))
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    suppliers = Counter()
    for exchange in converted["exchanges"][1:]:
        suppliers[exchange["name"], exchange["location"], exchange["unit"]] += exchange["amount"]
    assert suppliers == pytest.approx(
        {
            ("Sodium hydroxide, 50% in H2O, production mix, at plant", "RER", "kilogram"): 2,
            ("Electricity, medium voltage, at grid", "RS", "kilowatt hour"): 3,
        }
    )
    assert document.data == [dataset]


def test_clic_pipeline_keeps_helicopter_flight_hours_and_separate_cycles():
    decision = uvek_quality.load_uvek_quality_review()["decisions"]["bp-3cecf2e64b5b1f44"]
    (scope,) = (
        owner for owner in decision["foregrounds"] if owner["identity"][0] == "pipeline, supercritical carbon dioxide"
    )
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, scope["identity"], strict=True))
    inventory = {
        **identity,
        "code": scope["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {
                "name": "transport, helicopter",
                "reference product": "transport, helicopter",
                "location": "GLO",
                "unit": "hour",
                "type": "technosphere",
                "amount": 2,
            },
            {
                "name": "transport, helicopter, LTO cycle",
                "reference product": "transport, helicopter, LTO cycle",
                "location": "GLO",
                "unit": "unit",
                "type": "technosphere",
                "amount": 3,
            },
        ],
    }
    source = BackgroundContext(replace(SOURCE.technosphere, version="3.6"), BiosphereProfile("ecoinvent", "3.6"))
    document = InventoryDocument(data=[inventory], context=InventoryContext(FormatProfile("brightway_excel"), source))
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    _, cruise, cycle = converted["exchanges"]
    assert (cruise["name"], cruise["unit"], cruise["amount"]) == (helper["name"], "hour", 2)
    assert (cycle["name"], cycle["unit"], cycle["amount"]) == (
        "Transport, helicopter, single-engine, LTO cycle",
        "unit",
        3,
    )
    _, native = helper["exchanges"]
    assert (native["name"], native["unit"], native["amount"]) == (
        "Transport, passenger, helicopter, single-engine, without LTO",
        "year",
        1,
    )


def test_clic_borehole_preserves_the_original_diesel_fuel_amount_through_version_migration():
    rule_id = "bp-07968f74bde91ad7"
    scope = next(
        entry
        for entry in uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
        if entry["identity"][0] == "drilling, deep borehole"
    )
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    activity = {
        **identity,
        "code": scope["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.5},
        ],
    }
    source = BackgroundContext(replace(SOURCE.technosphere, version="3.6"), BiosphereProfile("ecoinvent", "3.6"))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    document = InventoryDocument(data=[activity], context=InventoryContext(FormatProfile("brightway_excel"), source))
    migrated = execute_background_migration(document, TARGET, provider, policy)
    assert migrated.succeeded, migrated.report.to_json()
    (converted,) = migrated.value.data
    supplier = converted["exchanges"][1]
    assert (supplier["name"], supplier["unit"], supplier["amount"]) == (
        "Diesel, burned in diesel-electric generating set",
        "megajoule",
        2.5,
    )
    outside_scope = document.replace(data=[{**activity, "code": "another-diesel-user"}])
    blocked = execute_background_migration(outside_scope, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outside_scope
    assert any(
        finding.details.get("rule_id") == rule_id and finding.details.get("disposition") == "outside_foreground_scope"
        for finding in blocked.report.issues
    )


def test_clic_trolleybus_restores_fuel_energy_only_for_the_reviewed_exchanges():
    rule_id = "bp-07968f74bde91ad7"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    alternatives = uvek_quality.reviewed_native_alternatives(decision)
    assert len(alternatives) == 2
    fields = ("name", "reference product", "location", "unit")
    datasets = []
    for alternative in alternatives:
        (owner,) = alternative["foregrounds"]
        identity = dict(zip(fields, owner["identity"], strict=True))
        generator = {**rule(rule_id)["source"], **alternative["exchange_match"], "type": "technosphere"}
        assert uvek_quality.native_alternative_factor(alternative, rule(rule_id), -1) is None
        assert uvek_quality.native_alternative_factor({**alternative, "conversion_factor": 2}, rule(rule_id), 1) is None
        datasets.append(
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, generator],
            }
        )
    source = BackgroundContext(replace(SOURCE.technosphere, version="3.8"), BiosphereProfile("ecoinvent", "3.8"))
    document = InventoryDocument(data=datasets, context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    original = deepcopy(document.data)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded and document.data == original
    for converted, before in zip(result.value.data, original, strict=True):
        exchange = converted["exchanges"][1]
        assert [exchange[field] for field in fields] == decision["witnesses"]["target"]["identity"]
        assert exchange["amount"] == pytest.approx(before["exchanges"][1]["amount"] * 3.6)
    correction = next(change for change in result.report.changes if change.code == "migration.uvek_native_alternative")
    assert correction.details["recorded_energy_unit"] == "kilowatt hour" and correction.details["factor"] == 3.6

    changed = deepcopy(original)
    changed[0]["exchanges"][1]["amount"] *= 3.6
    altered = document.replace(data=changed)
    blocked = execute_background_migration(altered, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is altered
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_clic_cell_sorting_keeps_the_signed_aluminium_stock_handover():
    rule_id = "bp-c729f88c8602eb96"
    scope = next(
        entry
        for entry in uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
        if entry["identity"][0] == "shredding and sorting, cell, for LiS battery"
    )
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    activity = {
        **identity,
        "code": scope["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": -1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": -0.5},
        ],
    }
    source = BackgroundContext(replace(SOURCE.technosphere, version="3.9"), BiosphereProfile("ecoinvent", "3.9"))
    document = InventoryDocument(data=[activity], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    result = execute_background_migration(
        document, TARGET, provider, MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    converted, stock = result.value.data
    production, handover = converted["exchanges"]
    assert production["amount"] == -1
    assert (handover["name"], handover["amount"], handover["unit"]) == (stock["name"], -0.5, "kilogram")
    (reference,) = stock["exchanges"]
    assert (reference["type"], reference["amount"]) == ("production", 1)
    assert stock["brightpath_conversion"]["recipe_id"] == "cutoff-stock-d51d28a616ca138e3db9"


@pytest.mark.parametrize(
    "component", ["other components, for electric lorry", "other components, for hybrid electric lorry"]
)
def test_clic_lorry_coolant_keeps_mass_across_the_glycol_market_split(component):
    alternative = uvek_quality.load_uvek_quality_review()["decisions"]["bp-94f9ffb79fa50fa3"]["native_alternative"]
    scope = next(entry for entry in alternative["foregrounds"] if entry["identity"][0] == component)
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    glycol = {**rule("bp-4b160d7ecc5a6a8c")["source"], "location": "GLO", "type": "technosphere", "amount": 2}
    activity = {
        **identity,
        "code": scope["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, glycol],
    }
    source = replace(SOURCE, technosphere=replace(SOURCE.technosphere, version="3.8"))
    document = InventoryDocument(data=[activity], context=InventoryContext(FormatProfile("brightway_excel"), source))
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    demands = converted["exchanges"][1:]
    assert len(demands) == 2
    assert all(
        (exchange["name"], exchange["location"], exchange["unit"]) == ("Ethylene glycol, at plant", "RER", "kilogram")
        for exchange in demands
    )
    assert sum(exchange["amount"] for exchange in demands) == pytest.approx(2)


def test_clic_electrical_steel_uses_one_delivered_ferrosilicon_recipe():
    rule_id = "bp-ab66d17baa663f1c"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (scope,) = [owner for owner in decision["foregrounds"] if owner["identity"][0].startswith("electrical steel")]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    activity = {
        **identity,
        "code": scope["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": 0.25},
        ],
    }
    document = InventoryDocument(data=[activity], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, provider, policy)
    assert migrated.succeeded, migrated.report.to_json()
    foreground, helper = migrated.value.data
    mapped = foreground["exchanges"][1]
    assert (mapped["reference product"], mapped["unit"], mapped["amount"]) == ("ferrosilicon", "kilogram", 0.25)
    assert mapped["input"][1] == helper["code"]
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-ferrosilicon-75-chinese-procurement"
    production, *inputs = helper["exchanges"]
    assert (production["type"], production["unit"], production["amount"]) == ("production", "kilogram", 1)
    quantities = {
        exchange["name"]: (exchange["location"], exchange["amount"]) for exchange in inputs if "location" in exchange
    }
    assert quantities["Electricity, medium voltage, at grid"] == ("CN", 8.5)
    assert quantities["Iron scrap, at plant"] == ("RER", 0.24)
    assert quantities["Transport, freight, lorry, 16t-32t gross weight, fleet average"] == ("RER", 0.2)
    assert document.data == [activity]

    outsider = document.replace(data=[{**activity, "code": "another-ferrosilicon-user"}])
    blocked = execute_background_migration(outsider, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outsider
    assert any(
        finding.details.get("rule_id") == rule_id and finding.details.get("disposition") == "outside_foreground_scope"
        for finding in blocked.report.issues
    )


def test_clic_flow_battery_pump_uses_separate_native_pvc_grades_and_disposal():
    emulsion, suspension, disposal = "bp-29d55aa1af445f74", "bp-ccb4c597048fe936", "bp-7677d034cd2ee677"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (owner,) = decisions[disposal]["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    inputs = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount}
        for key, amount in ((emulsion, 2), (suspension, 3), (disposal, -5))
    ]
    activity = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, *inputs],
    }
    document = InventoryDocument(data=[activity], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)

    migrated = execute_background_migration(document, TARGET, provider, policy)

    assert migrated.succeeded, migrated.report.to_json()
    (pump,) = migrated.value.data
    assert [(e["name"], e["amount"], e["unit"]) for e in pump["exchanges"][1:]] == [
        ("Polyvinylchloride, emulsion polymerised, at plant", 2, "kilogram"),
        ("Polyvinylchloride, suspension polymerised, at plant", 3, "kilogram"),
        ("Disposal, building, polyvinylchloride products, to final disposal", 5, "kilogram"),
    ]
    assert document.data == [activity]

    outsider = document.replace(data=[{**activity, "code": "outside-reviewed-flow-battery-pump"}])
    blocked = execute_background_migration(outsider, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outsider
    assert {
        issue.details.get("rule_id")
        for issue in blocked.report.issues
        if issue.details.get("disposition") == "outside_foreground_scope"
    } >= {emulsion, disposal}


def test_clic_lithium_salt_variants_share_the_delivered_packed_lime_recipe():
    rule_id = "bp-1f54d92b26da6fa2"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    purchase = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
    activities = []
    for owner in decision["foregrounds"]:
        identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
        activities.append(
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, purchase.copy()],
            }
        )
    assert {activity["location"] for activity in activities} == {"CL", "CN"}
    document = InventoryDocument(data=activities, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    chile, china, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-delivered-packed-hydrated-lime-for-lithium-salt"
    for activity in (chile, china):
        exchange = activity["exchanges"][1]
        assert (exchange["unit"], exchange["amount"], exchange["input"][1]) == ("kilogram", 2, helper["code"])
    production, *inputs = helper["exchanges"]
    assert (production["type"], production["amount"], production["unit"]) == ("production", 1, "kilogram")
    assert {edge["name"]: (edge["location"], edge["unit"], edge["amount"]) for edge in inputs} == {
        "Lime, hydrated, packed, at plant": ("CH", "kilogram", 1),
        "Transport, freight, lorry, fleet average": ("RER", "ton kilometer", 0.1),
        "Transport, freight, rail": ("RER", "ton kilometer", 0.6),
    }
    assert document.data == activities

    unrelated = document.replace(data=[{**activities[0], "code": "unreviewed-packed-lime-user"}])
    blocked = execute_background_migration(unrelated, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is unrelated and not blocked.report.changes
    assert any(
        issue.details.get("rule_id") == rule_id
        and issue.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE
        for issue in blocked.report.issues
    )


@pytest.mark.parametrize("record,mining_amount", [(4721, 0.1267702110157606), (4722, 0.09664951617181979)])
def test_gansu_matte_quicklime_approval_does_not_cover_mining_lime(record, mining_amount):
    rule_id = "bp-aaad45c466e08242"
    legacy = {"name": "market for lime, packed", "reference product": "lime, packed", "location": "RoW"}
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (approval,) = (
        row
        for row in uvek_quality.reviewed_native_alternatives(decision)
        if f"CLIC {record}, exchange 27" in " ".join(row["evidence"])
    )
    (owner,) = approval["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    exchange = {**legacy, **approval["exchange_match"], "type": "technosphere", "unit": "kilogram"}
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
    }
    context = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    doc = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), context))
    before = deepcopy(doc.data)
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(doc, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    actual = result.value.data[0]["exchanges"][1]
    assert actual["name"] == "Quicklime, milled, packed, at plant"
    assert actual["amount"] == exchange["amount"] and actual["comment"] == exchange["comment"]
    assert doc.data == before

    mining = {**exchange, "amount": mining_amount}
    unreviewed = doc.replace(data=[{**dataset, "exchanges": [dataset["exchanges"][0], mining]}])
    blocked = execute_background_migration(unreviewed, TARGET, catalog, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is unreviewed
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_a100_uses_distinct_wafer_proxies_without_approving_euv():
    rule_id = "bp-fb36b57c4751ac7d"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    approvals = {
        row["exchange_match"]["comment"].split(";", 1)[0]: row
        for row in uvek_quality.reviewed_native_alternatives(decision)
        if "exchange_match" in row
    }
    assert len(approvals) == 32
    memory, logic = (approvals[f"Source UPR row {source_row}"] for source_row in (475, 480))
    (owner,) = memory["foregrounds"]
    assert logic["foregrounds"] == [owner]
    identity_keys = ("name", "reference product", "location", "unit")
    identity = dict(zip(identity_keys, owner["identity"], strict=True))
    source = dict(zip(identity_keys, decision["witnesses"]["source"]["identity"], strict=True))
    purchases = [{**source, **row["exchange_match"], "type": "technosphere"} for row in (memory, logic)]
    production = {**identity, "type": "production", "amount": 1}
    dataset = {**identity, "code": owner["code"], "exchanges": [production, *purchases]}
    doc = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    before = deepcopy(doc.data)
    catalog = PackageCatalogProvider()
    result = execute_background_migration(doc, TARGET, catalog, MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN))
    assert result.succeeded, [(issue.code, issue.details.get("disposition")) for issue in result.report.issues]
    for actual, purchase, row in zip(result.value.data[0]["exchanges"][1:], purchases, (memory, logic), strict=True):
        assert [actual[key] for key in identity_keys] == row["target_witness"]["identity"]
        assert (actual["amount"], actual["comment"]) == (purchase["amount"], purchase["comment"])
    assert doc.data == before

    euv = {
        **purchases[1],
        "amount": 0.000826,
        "comment": (
            "Source UPR row 469; source type MC; source module 'Wafer; silicon substrate, 75 masks, 7 nm EUV "
            "lithography; Taiwan, TW'; cached amount 0.000826 mm2. Generic fabricated IC wafer; source 7 nm "
            "area retained because ecoinvent has no node-specific provider."
        ),
    }
    unreviewed = doc.replace(data=[{**dataset, "exchanges": [production, *purchases, euv]}])
    blocked = execute_background_migration(unreviewed, TARGET, catalog, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is unreviewed
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_ferromolybdenum_uses_documented_pellets_and_quicklime():
    ore, lime = "bp-432926f797c65cd6", "bp-aaad45c466e08242"
    reviews = uvek_quality.load_uvek_quality_review()["decisions"]
    scope = reviews[ore]["foregrounds"][0]
    assert scope in reviews[lime]["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    inputs = [
        {**rule(ore)["source"], "type": "technosphere", "amount": 2},
        {**rule(lime)["source"], "type": "technosphere", "amount": 3},
    ]
    outside = foreground(*inputs)
    document = outside.replace(
        data=[
            {**identity, "code": scope["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, *inputs]}
        ]
    )
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, catalog, policy)
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    assert [(e["name"], e["unit"], e["amount"]) for e in dataset["exchanges"][1:]] == [
        ("Pellets, iron, at plant", "kilogram", 2),
        ("Quicklime, milled, packed, at plant", "kilogram", 3),
    ]
    assert document.data[0]["exchanges"][1:] == inputs
    blocked = execute_background_migration(outside, TARGET, catalog, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert {
        i.details.get("rule_id")
        for i in blocked.report.issues
        if i.details.get("disposition") == "outside_foreground_scope"
    } == {ore, lime}


def test_mapochs_ore_restores_beneficiated_grade_only_for_the_archived_quantity():
    rule_id = "bp-a92eaaaf7a8ca28e"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (approval,) = (
        row for row in uvek_quality.reviewed_native_alternatives(decision) if "CLIC 5017" in " ".join(row["evidence"])
    )
    (owner,) = approval["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    exchange = {**rule(rule_id)["source"], **approval["exchange_match"], "type": "technosphere"}
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    restored = converted["exchanges"][1]
    assert restored["name"] == "Iron ore, 65% Fe, at beneficiation"
    assert (restored["unit"], restored["amount"]) == ("kilogram", 0.004801492367890935)
    assert document.data == [dataset]

    for outside in (
        {**dataset, "code": "another-ore-user"},
        {**dataset, "exchanges": [dataset["exchanges"][0], {**exchange, "amount": exchange["amount"] * 2}]},
    ):
        changed = document.replace(data=[outside])
        blocked = execute_background_migration(changed, TARGET, provider, MigrationPolicy.permissive())
        assert not blocked.succeeded and blocked.value is changed and not blocked.report.changes
        assert any(
            issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
            for issue in blocked.report.issues
        )


def test_antimony_refinery_uses_beneficiated_ore_and_dry_slag_disposal():
    ore, slag = "bp-432926f797c65cd6", "bp-ac5bc38712aa35c5"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (scope,) = decisions[slag]["foregrounds"]
    assert scope in uvek_quality.reviewed_native_alternatives(decisions[ore])[0]["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    purchases = [
        {**rule(ore)["source"], "type": "technosphere", "amount": 2},
        {**rule(slag)["source"], "type": "technosphere", "amount": -3},
    ]
    dataset = {
        **identity,
        "code": scope["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, *purchases],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)

    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert {(e["name"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]} == {
        ("Iron ore, 65% Fe, at beneficiation", "kilogram", 2),
        ("Disposal, lead smelter slag, 0% water, to residual material landfill", "kilogram", 3),
    }
    assert document.data == [dataset]

    unrelated = document.replace(data=[{**dataset, "code": "unreviewed-slag-and-ore-use"}])
    blocked = execute_background_migration(unrelated, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is unrelated
    assert {
        issue.details.get("rule_id")
        for issue in blocked.report.issues
        if issue.details.get("disposition") == "outside_foreground_scope"
    } == {ore, slag}


@pytest.mark.parametrize(
    "rule_id,base_recipe",
    [
        ("bp-9c5fc38656c5bb31", "clic-delivered-limestone-for-wet-incineration-scrubbing"),
        ("bp-dd3e07b2dd28af80", "clic-powdered-activated-lignite-for-waste-flue-gas"),
    ],
)
def test_clic_recipes_follow_the_exact_foreground(monkeypatch, rule_id, base_recipe):
    ledger = uvek_quality.load_uvek_quality_review()
    decision = ledger["decisions"][rule_id]
    alternatives = uvek_quality.reviewed_recipe_alternatives(decision)
    fields = ("name", "reference product", "location", "unit")
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.5}

    def activity(scope):
        identity = dict(zip(fields, scope["identity"], strict=True))
        return {
            **identity,
            "code": scope["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, demand.copy()],
        }

    cases = [
        (activity(scope), alternative["recipe_id"])
        for alternative in alternatives
        for scope in alternative["foregrounds"]
    ]
    cases.append((activity(decision["foregrounds"][0]), base_recipe))
    owners, required = zip(*cases, strict=True)
    context = InventoryContext(FormatProfile("brightway_excel"), SOURCE)
    document = InventoryDocument(data=list(owners), context=context)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    converted = result.value.data[: len(owners)]
    helpers = result.value.data[len(owners) :]
    assert len(helpers) == len(set(required))
    by_recipe = {helper["brightpath_conversion"]["recipe_id"]: helper for helper in helpers}
    for owner, recipe_id in zip(converted, required, strict=True):
        exchange = owner["exchanges"][1]
        assert exchange["input"][1] == by_recipe[recipe_id]["code"]
        assert (exchange["unit"], exchange["amount"]) == ("kilogram", 2.5)
    assert document.data == list(owners)
    repeated = execute_background_migration(result.value, TARGET, provider, policy)
    assert repeated.succeeded and repeated.value.data == result.value.data

    stale_alternatives = [{**alternatives[0], "fingerprint": "0" * 64}, *alternatives[1:]]
    stale_review = {**decision, "recipe_alternative": stale_alternatives}
    stale_ledger = {**ledger, "decisions": {**ledger["decisions"], rule_id: stale_review}}
    monkeypatch.setattr(uvek_quality, "load_uvek_quality_review", lambda: stale_ledger)
    blocked = execute_background_migration(document, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is document
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "stale"
        for issue in blocked.report.issues
    )


def test_araxa_split_fuels_use_fossil_machinery_and_keep_the_general_diesel_link(monkeypatch):
    diesel_rule = "bp-155787c4bf1ee018"
    biodiesel_rule = "bp-eac7046535697511"
    ledger = uvek_quality.load_uvek_quality_review()
    decision = ledger["decisions"][diesel_rule]
    (alternative,) = uvek_quality.reviewed_recipe_alternatives(decision)
    reviewed = alternative["foregrounds"][0]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, reviewed["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    diesel = {**rule(diesel_rule)["source"], "type": "technosphere", "amount": 4.8}
    biodiesel = {**rule(biodiesel_rule)["source"], "type": "technosphere", "amount": 0.0056}
    araxa = {**identity, "code": reviewed["code"], "exchanges": [production, diesel, biodiesel]}
    other = {
        **identity,
        "name": "other machinery consumer",
        "code": "other-machinery-consumer",
        "exchanges": [{**production, "name": "other machinery consumer"}, diesel.copy()],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[araxa, other], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    converted, general, helper = result.value.data
    matched_diesel, matched_biodiesel = converted["exchanges"][1:]
    assert (matched_diesel["input"][1], matched_diesel["amount"]) == (helper["code"], diesel["amount"])
    assert (matched_biodiesel["name"], matched_biodiesel["location"], matched_biodiesel["amount"]) == (
        "Soybean methyl ester, at esterification plant",
        "BR",
        biodiesel["amount"],
    )
    assert general["exchanges"][1]["name"] == "Diesel, burned in building machine, average"
    assert general["exchanges"][1]["amount"] == diesel["amount"]
    assert helper["brightpath_conversion"]["recipe_id"] == alternative["recipe_id"]
    assert sum(row["type"] == "biosphere" for row in helper["exchanges"]) == 35
    inputs = {row["name"] for row in helper["exchanges"] if row["type"] == "technosphere"}
    assert "xxx Diesel, at regional storage" in inputs and "Diesel, at regional storage" not in inputs
    assert document.data == [araxa, other]

    stale = {**decision, "recipe_alternative": {**alternative, "fingerprint": "0" * 64}}
    stale_ledger = {**ledger, "decisions": {**ledger["decisions"], diesel_rule: stale}}
    monkeypatch.setattr(uvek_quality, "load_uvek_quality_review", lambda: stale_ledger)
    blocked = execute_background_migration(document, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is document
    assert any(
        issue.details.get("rule_id") == diesel_rule and issue.details.get("disposition") == "stale"
        for issue in blocked.report.issues
    )
    base = execute_background_migration(document.replace(data=[other]), TARGET, provider, policy)
    assert base.succeeded


@pytest.mark.parametrize(
    "rule_id,recipe_id",
    [
        ("bp-cd3e825e5c745bfd", "clic-german-swedish-forest-wood-chips"),
        ("bp-39c85a579d30850c", "clic-delivered-packed-quicklime-salar-del-carmen"),
        ("bp-a50439c1a11df652", "clic-delivered-european-monoethanolamine"),
    ],
)
def test_one_material_source_uses_the_reviewed_target_for_each_foreground(rule_id, recipe_id):
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    alternative = uvek_quality.reviewed_native_alternatives(decision)[0]
    fields = ("name", "reference product", "location", "unit")
    demand = {
        **rule(rule_id)["source"],
        "type": "technosphere",
        "amount": 2.5,
        "uncertainty type": 3,
        "loc": 2.5,
        "scale": 0.1,
        "comment": "Reviewed material demand",
    }

    def owner(scope):
        identity = dict(zip(fields, scope["identity"], strict=True))
        return {
            **identity,
            "code": scope["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, demand.copy()],
        }

    plant_gate = owner(alternative["foregrounds"][0])
    delivered = owner(decision["foregrounds"][0])
    context = InventoryContext(FormatProfile("brightway_excel"), SOURCE)
    document = InventoryDocument(data=[plant_gate, delivered], context=context)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, provider, policy)
    assert migrated.succeeded
    converted_plant_gate, converted_delivery, helper = migrated.value.data
    plant_gate_exchange = converted_plant_gate["exchanges"][1]
    delivery_exchange = converted_delivery["exchanges"][1]
    assert [plant_gate_exchange[key] for key in fields] == alternative["target_witness"]["identity"]
    assert delivery_exchange["input"][1] == helper["code"]
    assert helper["brightpath_conversion"]["recipe_id"] == recipe_id
    for exchange in (plant_gate_exchange, delivery_exchange):
        assert (exchange["amount"], exchange["loc"], exchange["scale"]) == (2.5, 2.5, 0.1)
    assert document.data == [plant_gate, delivered]
    assert execute_background_migration(migrated.value, TARGET, provider, policy).value.data == migrated.value.data

    mixed = document.replace(data=[plant_gate, delivered, {**plant_gate, "code": "unreviewed-consumer"}])
    blocked = execute_background_migration(mixed, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is mixed and not blocked.report.changes
    assert any(
        issue.details.get("disposition") == "outside_foreground_scope" and issue.path == "datasets[2].exchanges[1]"
        for issue in blocked.report.issues
    )


def test_control_board_offcuts_share_one_recipe_and_preserve_the_signed_mass():
    rule_id = "bp-7b57882e271d26d2"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    alternate = decision["recipe_alternative"]
    fields = ("name", "reference product", "location", "unit")
    waste = {**rule(rule_id)["source"], "type": "technosphere", "amount": -2.5}
    owners = []
    for scope in (*alternate["foregrounds"], decision["foregrounds"][0]):
        identity = dict(zip(fields, scope["identity"], strict=True))
        owners.append(
            {
                **identity,
                "code": scope["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, waste.copy()],
            }
        )

    document = InventoryDocument(data=owners, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    first, second, generic, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-control-board-laminate-offcut-treatment"
    assert [(e["name"], e["amount"]) for e in helper["exchanges"] if e["type"] == "technosphere"] == [
        ("Disposal, glass, 0% water, to municipal incineration", 0.6),
        ("Disposal, plastics, mixture, 15.3% water, to municipal incineration", 0.4),
    ]
    for board in (first, second):
        assert board["exchanges"][1]["input"][1] == helper["code"]
    assert generic["exchanges"][1]["name"] == "Disposal, plastics, mixture, 15.3% water, to municipal incineration"
    assert [row["exchanges"][1]["amount"] for row in (first, second, generic)] == [2.5, 2.5, 2.5]
    assert [row["exchanges"][1]["amount"] for row in document.data] == [-2.5, -2.5, -2.5]


def test_anode_paste_uses_one_calcined_coke_recipe_and_keeps_green_coke_separate():
    rule_id = "bp-ed9567d915d3e1af"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    alternate = decision["recipe_alternative"]
    assert len(alternate["foregrounds"]) == 8
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.5}
    fields = ("name", "reference product", "location", "unit")
    owners = []
    for scope in (*alternate["foregrounds"], decision["foregrounds"][0]):
        identity = dict(zip(fields, scope["identity"], strict=True))
        owners.append(
            {
                **identity,
                "code": scope["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, demand.copy()],
            }
        )
    document = InventoryDocument(data=owners, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    *paste, green_coke, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-anode-grade-calcined-petroleum-coke"
    assert len(paste) == 8
    assert all(row["exchanges"][1]["input"][1] == helper["code"] for row in paste)
    assert all(row["exchanges"][1]["amount"] == 2.5 for row in [*paste, green_coke])
    assert green_coke["exchanges"][1]["name"] == "Petroleum coke, at refinery"
    inputs = {
        exchange["name"]: exchange["amount"] for exchange in helper["exchanges"] if exchange["type"] != "production"
    }
    assert inputs["Petroleum coke, at refinery"] == pytest.approx(1.1810, rel=1e-3)
    assert inputs["Carbon dioxide, fossil"] == pytest.approx(0.6381, rel=1e-3)
    assert all(amount > 0 for amount in inputs.values())
    assert not any("Electricity" in name for name in inputs)
    assert document.data == owners

    unreviewed = document.replace(data=[{**owners[0], "code": "unreviewed-coke-use"}])
    blocked = execute_background_migration(unreviewed, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is unreviewed


def test_cauchari_lime_delivery_uses_disjoint_foreground_approvals():
    rule_id = "bp-39c85a579d30850c"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    delivery = decision["recipe_alternative"]
    native = uvek_quality.reviewed_native_alternatives(decision)[0]
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.5}

    def owner(scope):
        identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
        return {
            **identity,
            "code": scope["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, demand.copy()],
        }

    original = [
        owner(scope) for scope in (*delivery["foregrounds"], native["foregrounds"][0], decision["foregrounds"][0])
    ]
    document = InventoryDocument(
        data=deepcopy(original), context=InventoryContext(FormatProfile("brightway_excel"), SOURCE)
    )
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, provider, policy)
    assert migrated.succeeded, migrated.report.to_json()
    converted_owners = migrated.value.data[: len(original)]
    helpers = migrated.value.data[len(original) :]
    *delivered, plant_gate, salar_del_carmen = converted_owners
    by_recipe = {helper["brightpath_conversion"]["recipe_id"]: helper for helper in helpers}
    assert set(by_recipe) == {delivery["recipe_id"], "clic-delivered-packed-quicklime-salar-del-carmen"}
    bulk_lime = by_recipe[delivery["recipe_id"]]
    assert bulk_lime["location"] == "AR"
    assert [
        (exchange["name"], exchange["amount"])
        for exchange in bulk_lime["exchanges"]
        if exchange["type"] == "technosphere"
    ] == [
        ("Quicklime, milled, loose, at plant", 1),
        ("Transport, freight, lorry, diesel, 40t gross weight, fleet average, regional delivery", 0.15),
    ]
    assert len(delivered) == len(delivery["foregrounds"])
    assert all(row["exchanges"][1]["input"][1] == bulk_lime["code"] for row in delivered)
    assert plant_gate["exchanges"][1]["name"] == "Quicklime, milled, loose, at plant"
    assert (
        salar_del_carmen["exchanges"][1]["input"][1]
        == by_recipe["clic-delivered-packed-quicklime-salar-del-carmen"]["code"]
    )
    assert all(row["exchanges"][1]["amount"] == demand["amount"] for row in converted_owners)
    assert document.data == original
    assert execute_background_migration(migrated.value, TARGET, provider, policy).value.data == migrated.value.data

    conflicting = {**decision, "recipe_alternative": {**delivery, "foregrounds": native["foregrounds"]}}
    assert not uvek_quality._valid_recipe_alternative(conflicting)


def test_wet_lignite_scrubber_adds_gypsum_disposal_only_in_reviewed_foregrounds():
    rule_id = "bp-7b9f2134fcb65b6d"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    alternate = decision["recipe_alternative"]
    fields = ("name", "reference product", "location", "unit")
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.5}
    owners = []
    for scope in (*alternate["foregrounds"], *decision["foregrounds"]):
        identity = dict(zip(fields, scope["identity"], strict=True))
        owners.append(
            {
                **identity,
                "code": scope["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, demand.copy()],
            }
        )

    document = InventoryDocument(data=owners, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    first, second, third, *native, helper = result.value.data
    assert len(native) == 2
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-wet-lignite-scrubbing-with-gypsum-disposal"
    assert [(e["name"], e["amount"]) for e in helper["exchanges"] if e["type"] == "technosphere"] == [
        ("SOx retained, in lignite flue gas desulphurisation", 1),
        ("Disposal, gypsum, 19.4% water, to construction waste landfill", 172.17 / 64.064),
    ]
    assert all(row["exchanges"][1]["input"][1] == helper["code"] for row in (first, second, third))
    for owner in native:
        assert [owner["exchanges"][1][field] for field in fields] == decision["witnesses"]["target"]["identity"]
    assert all(row["exchanges"][1]["amount"] == demand["amount"] for row in result.value.data[:-1])
    assert document.data == owners

    out_of_scope = document.replace(data=[{**owners[0], "code": "unreviewed-scrubber-user"}])
    blocked = execute_background_migration(out_of_scope, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is out_of_scope
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_shift_epoxy_preserves_the_two_sourcing_mixes():
    rule_id = "bp-82ca8cadae025cdb"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (shift_epoxy,) = (
        alternative
        for alternative in uvek_quality.reviewed_recipe_alternatives(decision)
        if alternative["recipe_id"] == "clic-shift-asian-liquid-epoxy"
    )
    scopes = shift_epoxy["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    demand = {**rule(rule_id)["source"], "type": "technosphere"}
    owners = []
    for scope, secondary_region in zip(scopes, ("RER", "RoW"), strict=True):
        identity = dict(zip(fields, scope["identity"], strict=True))
        owners.append(
            {
                **identity,
                "code": scope["code"],
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {**demand, "amount": 0.002065},
                    {**demand, "location": secondary_region, "amount": 0.000435},
                ],
            }
        )
    document = InventoryDocument(data=owners, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    result = execute_background_migration(
        document, TARGET, provider, MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    taiwan, malaysia, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-shift-asian-liquid-epoxy"
    assert taiwan["exchanges"][1]["input"][1] == helper["code"]
    assert taiwan["exchanges"][2]["name"] == "Epoxy resin, liquid, at plant"
    assert all(e["input"][1] == helper["code"] for e in malaysia["exchanges"][1:])
    for owner in (taiwan, malaysia):
        assert [e["amount"] for e in owner["exchanges"][1:]] == [0.002065, 0.000435]
    assert document.data == owners


@pytest.mark.parametrize(
    "rule_id,recipe_id,expected_inputs",
    [
        (
            "bp-7d1cbd89fff74546",
            "clic-collected-steel-landfill",
            {
                "Disposal, steel, 0% water, to construction waste landfill": 1,
                "Transport, freight, lorry, diesel, 40t gross weight, fleet average, regional delivery": 0.1,
            },
        ),
        (
            "bp-e172491d6da0b115",
            "clic-collected-elastomeric-insulation-incineration",
            {
                "Disposal, rubber, unspecified, 0% water, to municipal incineration": 1,
                "Transport, freight, lorry, diesel, 40t gross weight, fleet average, regional delivery": 0.1,
            },
        ),
        (
            "bp-11eb77f35655db2a",
            "clic-cell-free-module-hardware-treatment",
            {
                "Shredding, electrical and electronic scrap": 1,
                "Disposal, polyethylene, 0.4% water, to municipal incineration": 2.75 / (24.971 - 18.768),
            },
        ),
    ],
)
def test_collected_waste_recipe_uses_the_reviewed_negative_reference(rule_id, recipe_id, expected_inputs):
    resource = load_uvek_technosphere_resource()
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    (alternative,) = [r for r in uvek_quality.reviewed_recipe_alternatives(decision) if r["recipe_id"] == recipe_id]
    fields = ("name", "reference product", "location", "unit")
    demand = {
        **rule(rule_id)["source"],
        "type": "technosphere",
        "amount": -2,
        "uncertainty type": 3,
        "loc": -2,
        "scale": 0.1,
    }

    def inventory(owner):
        identity = dict(zip(fields, owner["identity"], strict=True))
        return {
            **identity,
            "code": owner["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, demand.copy()],
        }

    legacy = inventory(decision["foregrounds"][0])
    collected = inventory(alternative["foregrounds"][0])
    context = InventoryContext(FormatProfile("brightway_excel"), SOURCE)
    document = InventoryDocument(data=[legacy, collected], context=context)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    native, delivered, helper = result.value.data
    assert [native["exchanges"][1][key] for key in fields] == decision["witnesses"]["target"]["identity"]
    assert helper["brightpath_conversion"]["recipe_id"] == alternative["recipe_id"]
    assert delivered["exchanges"][1]["input"][1] == helper["code"]
    assert (delivered["exchanges"][1]["amount"], delivered["exchanges"][1]["loc"]) == (2, 2)
    assert delivered["exchanges"][1]["scale"] == 0.1
    recipe = resource["recipes"][alternative["recipe_id"]]
    inputs = {
        exchange["name"]: exchange["amount"] for exchange in helper["exchanges"] if exchange["type"] == "technosphere"
    }
    assert inputs == expected_inputs
    assert all(exchange["type"] == "technosphere" for exchange in recipe["inputs"])
    assert document.data == [legacy, collected]

    mismatched = deepcopy(decision)
    mismatched["witnesses"]["source"]["reference_outputs"] = [[1, True]]
    candidates = uvek_quality.reviewed_candidates(resource, SOURCE.technosphere)
    assert (
        uvek_quality.supplier_review(
            resource,
            candidates[tuple(demand[key] for key in fields)],
            {**decisions, rule_id: mismatched},
            SOURCE.technosphere,
            TARGET.technosphere,
            foreground=collected,
        )[0]
        == "stale"
    )


def test_clic_five_kw_inverter_restores_published_manufacturing_suppliers():
    cases = {
        "bp-4458360e03e22566": (0.361, "Light fuel oil, burned in industrial furnace 1MW, non-modulating", "CH"),
        "bp-f7dd94e542cba21d": (5.72, "Natural gas, burned in power plant or heat plant", "DE"),
        "bp-9631689d95e48031": (0.412, "Capacitor, electrolyte type, > 2cm height, at plant", "GLO"),
        "bp-1b65914b2f33ba7b": (0.0184, "Packaging film, LDPE, at plant", "RER"),
    }
    old_background = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BIOSPHERE)
    context = InventoryContext(FormatProfile("brightway_excel"), old_background)
    suppliers = [
        {**rule(rule_id)["source"], "type": "technosphere", "amount": amount}
        for rule_id, (amount, _, _) in cases.items()
    ]
    identity = {
        "name": "inverter production, 5kw",
        "reference product": "inverter, 5kW",
        "location": "RER",
        "unit": "unit",
    }
    data = [
        {
            **identity,
            "code": "clic-d16950406f414f11a5c78bc7109c8ddc",
            "exchanges": [{**identity, "amount": 1, "type": "production"}, *suppliers],
        }
    ]
    original = deepcopy(data)
    source = InventoryDocument(data=data, context=context)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(source, TARGET, provider, policy)
    assert result.succeeded, [(i.code, i.message) for i in result.report.issues]
    assert {(e["amount"], e["name"], e["location"]) for e in result.value.data[0]["exchanges"][1:]} == set(cases.values())
    assert source.data == original


def test_clic_five_kw_inverter_restores_paperboard_grades_and_incineration():
    purchase = {**rule("bp-1386bf062baff22f")["source"], "type": "technosphere", "amount": 2.91}
    waste = {**rule("bp-f38d5482c341bbf5")["source"], "type": "technosphere", "amount": -2.91}
    identity = {
        "name": "inverter production, 5kw",
        "reference product": "inverter, 5kW",
        "location": "RER",
        "unit": "unit",
    }
    background = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BIOSPHERE)
    source = InventoryDocument(
        data=[
            {
                **identity,
                "code": "clic-d16950406f414f11a5c78bc7109c8ddc",
                "exchanges": [{**identity, "type": "production", "amount": 1}, purchase, waste],
            }
        ],
        context=InventoryContext(FormatProfile("brightway_excel"), background),
    )
    original = deepcopy(source.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(source, TARGET, provider, policy)
    assert result.succeeded, [(i.code, i.message) for i in result.report.issues]
    owner, helper = result.value.data
    assert helper["name"].startswith("Paperboard packaging, for 5 kW inverter, at plant")
    packaging, disposal = owner["exchanges"][1:]
    assert (packaging["name"], packaging["amount"]) == (helper["name"], 2.91)
    assert disposal["name"] == "Disposal, packaging cardboard, 19.6% water, to municipal incineration"
    assert disposal["amount"] == 2.91
    board = {e["name"]: e["amount"] * packaging["amount"] for e in helper["exchanges"] if e["type"] == "technosphere"}
    assert board == pytest.approx(
        {"Corrugated board, mixed fibre, single wall, at plant": 1.06, "Folding boxboard, FBB, at plant": 1.85}
    )
    assert source.data == original
    unrelated = source.replace(data=[{**original[0], "code": "unreviewed"}])
    blocked = execute_background_migration(unrelated, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is unrelated


@pytest.mark.parametrize(
    "rule_id,version,alternative_index",
    [
        ("bp-5a066f5db7e68d53", "3.12", 0),
        ("bp-1b65914b2f33ba7b", "3.8", 0),
        ("bp-1b65914b2f33ba7b", "3.8", 1),
        ("bp-1b65914b2f33ba7b", "3.12", 2),
        ("bp-1b65914b2f33ba7b", "3.8", 3),
        ("bp-1b65914b2f33ba7b", "3.9", 3),
        ("bp-1b65914b2f33ba7b", "3.12", 5),
        ("bp-1b65914b2f33ba7b", "3.9", 6),
        pytest.param("bp-1b65914b2f33ba7b", "3.10", 8, id="rawclic-aluminium-casting-film"),
        pytest.param("bp-8c6d4dad8974f59a", "3.10", 0, id="rawclic-nickel-coal-heat"),
        ("bp-1c1655bacef211d9", "3.12", 0),
        ("bp-38a8afc636bbea5a", "3.9", 2),
        ("bp-5c29c14c8825b76f", "3.12", 0),
        ("bp-3e43100f56430f0c", "3.12", 0),
        ("bp-4a8d844635b7637e", "3.9", 0),
        ("bp-38b0e6fc668d17e9", "3.12", 1),
        ("bp-2ffd6d9d96e8af3c", "3.12", 0),
        ("bp-fb36b57c4751ac7d", "3.12", 0),
        ("bp-17557527b93c3bc6", "3.12", 0),
        ("bp-17557527b93c3bc6", "3.12", 3),
        ("bp-fa07d813e79d8e37", "3.12", 0),
        ("bp-38648d48f8a72d17", "3.12", 0),
        ("bp-4e46772cc2d342f1", "3.12", 0),
        ("bp-0f343c72966aeb90", "3.12", 0),
        ("bp-0f343c72966aeb90", "3.12", 1),
        ("bp-1c1655bacef211d9", "3.12", 1),
        ("bp-e1c5c137f358792d", "3.12", 1),
        ("bp-b093a40f996187dc", "3.12", 0),
        ("bp-05200779ee64a17f", "3.12", 1),
        ("bp-05200779ee64a17f", "3.12", 2),
        ("bp-e172491d6da0b115", "3.9", 0),
        ("bp-7d1cbd89fff74546", "3.12", 0),
        ("bp-11eb77f35655db2a", "3.12", 0),
        ("bp-17557527b93c3bc6", "3.12", 4),
        ("bp-c7663e128351eb8f", "3.12", 4),
        ("bp-d7d358d48a007a28", "3.12", 4),
        ("bp-c7663e128351eb8f", "3.12", 7),
        ("bp-d7d358d48a007a28", "3.12", 7),
        ("bp-c7663e128351eb8f", "3.12", 8),
        ("bp-d7d358d48a007a28", "3.12", 8),
        ("bp-c7663e128351eb8f", "3.12", 11),
        ("bp-d7d358d48a007a28", "3.12", 11),
        ("bp-c7663e128351eb8f", "3.12", 12),
        ("bp-d7d358d48a007a28", "3.12", 12),
        ("bp-fdb0fcdc76e53e4f", "3.10", 0),
        ("bp-b00edbc7661ba4ab", "3.10", 0),
        ("bp-53c0adf7200922ad", "3.10", 0),
        ("bp-53c0adf7200922ad", "3.10", 1),
        ("bp-53c0adf7200922ad", "3.10", 2),
        ("bp-53c0adf7200922ad", "3.10", 3),
        ("bp-1d21220403ae07ee", "3.10", 0),
        pytest.param("bp-a008009b852d2901", "3.12", 0, id="genesis-generic-photoresist"),
        ("bp-4458360e03e22566", "3.12", 0),
        ("bp-8185695a8558088a", "3.10", 1),
        ("bp-46961b2d2543df96", "3.12", 0),
        ("bp-46961b2d2543df96", "3.9", 1),
        ("bp-46961b2d2543df96", "3.9", 2),
        ("bp-abc1d07ff55a5bbe", "3.9", 0),
        ("bp-a50439c1a11df652", "3.9", 0),
        pytest.param("bp-a50439c1a11df652", "3.12", 2, id="genesis-monoethanolamine"),
        ("bp-7532c17fac15ff33", "3.10", 3),
        ("bp-7532c17fac15ff33", "3.10", 6),
        ("bp-7532c17fac15ff33", "3.8", 8),
        ("bp-182cd513cb8969f1", "3.10", 4),
        ("bp-70f5ef67585d19b9", "3.10", 0),
        ("bp-0cbbd373574b3465", "3.10", 0),
        pytest.param("bp-0cbbd373574b3465", "3.10", 1, id="yang-aluminium-calcium-fluoride"),
        pytest.param("bp-0cbbd373574b3465", "3.10", 2, id="sichuan-calcium-chloride-purchase"),
        ("bp-7274189a0c647a23", "3.12", 0),
        ("bp-82cb48b8f46820d5", "3.12", 0),
        ("bp-6e3f61d03dd09ea6", "3.12", 0),
        ("bp-3c10f9aaee8ffe42", "3.10", 1),
        ("bp-3c10f9aaee8ffe42", "3.9", 2),
        ("bp-3c10f9aaee8ffe42", "3.9", 3),
        ("bp-3c10f9aaee8ffe42", "3.9", 4),
        pytest.param("bp-3c10f9aaee8ffe42", "3.12", 12, id="crenna-precursor-wastewater-row"),
        pytest.param("bp-50d00531fead75d6", "3.12", 0, id="crenna-precursor-wastewater-quebec"),
        ("bp-fd5d40ffb213b293", "3.12", 2),
        ("bp-64d27d9b41870b7d", "3.10", 0),
        ("bp-8b0b137161accffe", "3.12", 0),
        ("bp-746b4e34afee8858", "3.9", 0),
        ("bp-746b4e34afee8858", "3.9", 1),
        pytest.param("bp-746b4e34afee8858", "3.12", 3, id="shift-camera-zirconia"),
        pytest.param("bp-746b4e34afee8858", "3.9", 4, id="soec-stack-zirconia-precursor"),
        pytest.param("bp-746b4e34afee8858", "3.12", 5, id="genesis-sofc-zirconia-precursor"),
        ("bp-0d8a6f1f99941aa5", "3.10", 1),
        ("bp-0d8a6f1f99941aa5", "3.10", 3),
        ("bp-0d8a6f1f99941aa5", "3.10", 4),
        ("bp-555e0c3ac464c43f", "3.12", 0),
        ("bp-8fa566fae67d3289", "3.9", 0),
        ("bp-14c85826881a6371", "3.12", 1),
        ("bp-168324086066bce9", "3.12", 0),
        ("bp-6fb26c0289134e9b", "3.12", 0),
        pytest.param("bp-d7d358d48a007a28", "3.12", 16, id="bat4ever-caustic-solution-to-active-mass"),
        pytest.param("bp-15cba0ab8cf2223b", "3.10", 0, id="taranto-blast-furnace-coal"),
        pytest.param("bp-dfd19ab20aef043f", "3.12", 0, id="kerosene-corrected-station-sludge"),
        pytest.param("bp-1f54d92b26da6fa2", "3.12", 2, id="rawclic-and-bat4ever-packed-hydrated-lime"),
        pytest.param("bp-ca080a54d1c79f8d", "3.12", 0, id="glans-polyethylene-terephthalate-exchange"),
        pytest.param("bp-eed639d4072e4e54", "3.12", 0, id="glans-polycarbonate-exchange"),
        pytest.param("bp-ca080a54d1c79f8d", "3.12", 5, id="glans-pbt-resin-proxy"),
        pytest.param("bp-eed639d4072e4e54", "3.12", 4, id="glans-pei-resin-proxy"),
        pytest.param("bp-450a89c8e7098bef", "3.12", 0, id="genesis-active-acrylic-dispersion"),
        pytest.param("bp-63feb1a58a3e75b7", "3.10", 0, id="wafer-wet-acrylic-binder"),
        pytest.param("bp-c729f88c8602eb96", "3.10", 0, id="araxa-secondary-aluminium"),
        pytest.param("bp-a0ab98820bad5589", "3.8", 1, id="epr-service-low-level-waste"),
        pytest.param("bp-50ad9f1c16878086", "3.8", 0, id="epr-service-conversion-purchase"),
        pytest.param("bp-64d27d9b41870b7d", "3.10", 1, id="chinese-ferronickel-landfill"),
        pytest.param("bp-aa2e22f8b719163b", "3.10", 2, id="rawclic-chromium-lpg"),
        pytest.param("bp-3c10f9aaee8ffe42", "3.10", 13, id="rawclic-chromium-reaction-water"),
        pytest.param("bp-3c10f9aaee8ffe42", "3.10", 15, id="jiangxi-zinc-domestic-wastewater"),
        pytest.param("bp-737435bee6abb0c8", "3.12", 0, id="francini-ammonium-sulfate-compound-mass"),
        pytest.param("bp-77c42f7980b13c0c", "3.12", 0, id="carma-inert-waste-sanitary-landfill"),
        pytest.param("bp-4458360e03e22566", "3.12", 1, id="shift6m-cardboard-non-gas-heat"),
        pytest.param("bp-d31321e3d2e22424", "3.12", 0, id="carma-flat-glass-incineration"),
        pytest.param("bp-744543ae6df95a42", "3.12", 0, id="carma-polypropylene-incineration"),
        pytest.param("bp-3061ee8db0089307", "3.12", 0, id="carma-solid-polystyrene-incineration"),
    ],
)
def test_scoped_native_alternative_requires_the_reviewed_foreground(rule_id, version, alternative_index):
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    alternative = uvek_quality.reviewed_native_alternatives(decision)[alternative_index]
    owner = alternative["foregrounds"][0]
    if expected_scopes := {
        ("bp-555e0c3ac464c43f", 0): 7,
        ("bp-fd5d40ffb213b293", 2): 3,
        ("bp-1f54d92b26da6fa2", 2): 5,
        ("bp-450a89c8e7098bef", 0): 6,
        ("bp-a008009b852d2901", 0): 20,
        ("bp-a50439c1a11df652", 2): 7,
        ("bp-746b4e34afee8858", 3): 2,
    }.get((rule_id, alternative_index)):
        assert len(alternative["foregrounds"]) == expected_scopes
        owner = alternative["foregrounds"][-1]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    source_output = decision["witnesses"]["source"]["reference_outputs"][0][0]
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.5 * source_output}
    match = alternative.get("exchange_match", {})
    demand.update(match)
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", version, "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, provider, policy)

    assert migrated.succeeded
    (converted,) = migrated.value.data
    exchange = converted["exchanges"][1]
    assert [exchange[field] for field in fields] == alternative["target_witness"]["identity"]
    if rule_id == "bp-15cba0ab8cf2223b":
        assert (exchange["name"], exchange["location"], exchange["unit"]) == ("Hard coal supply mix", "IT", "kilogram")
    expected_mass_fraction = {
        ("bp-7532c17fac15ff33", 6): 0.96,
        ("bp-d7d358d48a007a28", 16): 0.32,
        ("bp-63feb1a58a3e75b7", 0): 0.54,
        ("bp-737435bee6abb0c8", 0): 0.212,
    }.get((rule_id, alternative_index))
    if expected_mass_fraction is not None:
        assert exchange["amount"] == pytest.approx(2.5 * expected_mass_fraction)
    else:
        assert exchange["amount"] == abs(match.get("amount", 2.5))
    assert document.data == [dataset]

    outside = document.replace(data=[{**dataset, "code": "unreviewed-consumer"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert any(issue.details.get("rule_id") == rule_id for issue in blocked.report.issues)

    if (rule_id, alternative_index) in (
        ("bp-0cbbd373574b3465", 2),
        ("bp-dfd19ab20aef043f", 0),
        ("bp-a0ab98820bad5589", 1),
        ("bp-50ad9f1c16878086", 0),
    ):
        credit = {**demand, "amount": -demand["amount"]}
        same_owner = document.replace(data=[{**dataset, "exchanges": [dataset["exchanges"][0], demand, credit]}])
        blocked_credit = execute_background_migration(same_owner, TARGET, provider, policy)
        assert not blocked_credit.succeeded and blocked_credit.value is same_owner
        assert any(
            issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked_credit.report.issues
        )

    if rule_id in {
        "bp-8b0b137161accffe",
        "bp-53c0adf7200922ad",
        "bp-aa2e22f8b719163b",
        "bp-1d21220403ae07ee",
        "bp-0d8a6f1f99941aa5",
        "bp-ca080a54d1c79f8d",
        "bp-eed639d4072e4e54",
    } or (rule_id == "bp-3c10f9aaee8ffe42" and "comment" in match) or (rule_id, alternative_index) == (
        "bp-4458360e03e22566",
        1,
    ):
        other_exchange = {**demand, "comment": "Different use of the same supplier"}
        other_demand = document.replace(data=[{**dataset, "exchanges": [dataset["exchanges"][0], other_exchange]}])
        blocked = execute_background_migration(other_demand, TARGET, provider, policy)
        assert not blocked.succeeded and blocked.value is other_demand
        assert any(issue.details.get("rule_id") == rule_id for issue in blocked.report.issues)


def test_ahss_rolling_coal_uses_native_fuel_without_approving_upstream_rows():
    rule_id = "bp-0d8a6f1f99941aa5"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    scopes = [
        scope
        for scope in uvek_quality.reviewed_native_alternatives(decision)
        if scope["foregrounds"][0]["code"] == "rawclic-reviewed-0255"
    ]
    assert len(scopes) == 2
    (owner,) = scopes[0]["foregrounds"]
    assert all(scope["foregrounds"] == [owner] for scope in scopes)
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    fuel = {**rule(rule_id)["source"], "type": "technosphere", "database": "ecoinvent-3.10-cutoff"}
    purchases = [{**fuel, **scope["exchange_match"]} for scope in scopes]
    assert sorted(e["amount"] for e in purchases) == pytest.approx([1.0 / 714.3, 26.5 / 714.3])
    exchanges = [{**identity, "type": "production", "amount": 1}, *purchases]
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    dataset = {**identity, "code": owner["code"], "exchanges": exchanges}
    original = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    before = deepcopy(original.data)
    catalog = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    mapped = execute_background_migration(original, TARGET, catalog, policy)
    assert mapped.succeeded and original.data == before
    for converted, purchase in zip(mapped.value.data[0]["exchanges"][1:], purchases, strict=True):
        assert [converted[key] for key in fields] == decision["witnesses"]["target"]["identity"]
        assert (converted["amount"], converted["comment"]) == (purchase["amount"], purchase["comment"])

    sintering = {**fuel, "amount": 0.04308333333333333}
    unreviewed = original.replace(data=[{**dataset, "exchanges": [*exchanges, sintering]}])
    result = execute_background_migration(unreviewed, TARGET, catalog, policy)
    assert not result.succeeded and result.value is unreviewed and not result.report.changes
    assert any(issue.code == "migration.clic_supplier_intent_unresolved" for issue in result.report.issues)


def test_yangtze_zinc_preserves_standard_coal_electrical_energy_basis():
    rule_id = "bp-0d8a6f1f99941aa5"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (electricity,) = (
        alternative
        for alternative in uvek_quality.reviewed_native_alternatives(decision)
        if alternative["target_witness"]["identity"][3] == "kilowatt hour"
    )
    owner = electricity["foregrounds"][0]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 0.1229}
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    context = InventoryContext(FormatProfile("brightway_excel"), source)
    original = InventoryDocument(data=[dataset], context=context)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, provider, policy)

    assert result.succeeded and result.value.context.background == TARGET
    (converted,) = result.value.data
    exchange = converted["exchanges"][1]
    assert tuple(exchange[field] for field in fields) == (
        "Electricity, medium voltage, at grid",
        "Electricity, medium voltage, at grid",
        "CN",
        "kilowatt hour",
    )
    assert exchange["amount"] == pytest.approx(1)
    assert original.data == [dataset]

    unreviewed = original.replace(data=[{**dataset, "code": "unreviewed-yangtze-supplier"}])
    blocked = execute_background_migration(unreviewed, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is unreviewed
    assert any(issue.details.get("rule_id") == rule_id for issue in blocked.report.issues)


def test_clic_container_ships_link_to_the_native_port_with_original_uncertainty():
    rule_id = "bp-ea131e9abe8941ab"
    alternative = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["native_alternative"]
    fields = ("name", "reference product", "location", "unit")
    demand = {
        **rule(rule_id)["source"],
        "type": "technosphere",
        "amount": 0.05,
        "uncertainty type": 3,
        "loc": 0.05,
        "scale": 0.01,
    }
    datasets = []
    for owner in alternative["foregrounds"]:
        identity = dict(zip(fields, owner["identity"], strict=True))
        datasets.append(
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, demand.copy()],
            }
        )
    assert len(datasets) == 9
    context = InventoryContext(FormatProfile("brightway_excel"), SOURCE)
    document = InventoryDocument(data=datasets, context=context)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, provider, policy)
    assert migrated.succeeded and len(migrated.value.data) == len(datasets)
    for dataset in migrated.value.data:
        exchange = dataset["exchanges"][1]
        assert tuple(exchange[field] for field in fields) == ("Port facilities", "Port facilities", "RER", "unit")
        assert tuple(exchange[field] for field in ("amount", "loc", "scale")) == (0.05, 0.05, 0.01)
    assert document.data == datasets

    outside = document.replace(data=[{**datasets[0], "code": "unreviewed-port-user"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert any(issue.code == "migration.technosphere_information_loss" for issue in blocked.report.issues)


@pytest.mark.parametrize(
    "name,version",
    [
        ("internal combustion engine, for lorry", "3.8"),
        ("internal combustion engine, for lorry, adapted to locomotives", "3.9"),
    ],
)
def test_wolff_engines_use_native_cast_iron_and_rubber(name, version):
    cast_iron_rule = "bp-90d9ae3ee389f465"
    rubber_rule = "bp-82cb48b8f46820d5"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    ((alternative, owner),) = [
        (entry, row)
        for entry in uvek_quality.reviewed_native_alternatives(decisions[cast_iron_rule])
        for row in entry["foregrounds"]
        if row["identity"][0] == name
    ]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(cast_iron_rule)["source"], "type": "technosphere", "amount": 0.3},
            {**rule(rubber_rule)["source"], "type": "technosphere", "amount": 0.1},
        ],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", version, "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, provider, policy)

    assert migrated.succeeded
    (converted,) = migrated.value.data
    cast_iron, rubber = converted["exchanges"][1:]
    assert [cast_iron[field] for field in fields] == alternative["target_witness"]["identity"]
    assert [rubber[field] for field in fields] == decisions[rubber_rule]["witnesses"]["target"]["identity"]
    assert (cast_iron["amount"], rubber["amount"]) == (0.3, 0.1)
    assert document.data == [dataset]


def test_wolff_tyres_preserve_separate_material_gas_and_wastewater_demands():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    wastewater_rule = "bp-f9dec7c786e7bec7"
    wastewater = decisions[wastewater_rule]["native_alternative"]
    (owner,) = [row for row in wastewater["foregrounds"] if row["identity"][0] == "tires and wheels, for lorry"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    material_rules = ["bp-82cb48b8f46820d5", "bp-8c6775e26e569761", "bp-881ae008b85dd540", "bp-508c267844c98459"]
    gas = "bp-6cada1fa986bcf8b"
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            *[{**rule(key)["source"], "type": "technosphere", "amount": 0.2} for key in material_rules],
            {**rule(gas)["source"], "type": "technosphere", "amount": 2},
            {
                **rule(wastewater_rule)["source"],
                "name": "treatment of wastewater from lorry production, capacity 4.7E10l/year",
                "type": "technosphere",
                "amount": -0.05,
            },
        ],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.8", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )

    assert result.succeeded
    (converted,) = result.value.data
    suppliers = [
        *[decisions[key]["witnesses"]["target"]["identity"] for key in (*material_rules, gas)],
        wastewater["target_witness"]["identity"],
    ]
    amounts = [0.2, 0.2, 0.2, 0.2, 72, 0.05]
    for exchange, supplier, amount in zip(converted["exchanges"][1:], suppliers, amounts, strict=True):
        assert [exchange[field] for field in fields] == supplier
        assert exchange["amount"] == pytest.approx(amount)
    assert document.data == [dataset]


@pytest.mark.parametrize(
    "rule_id,version,reference_amount,mapped_amount",
    [
        ("bp-d62a66b0595079d7", "3.10", -1, 2.5),
        ("bp-b1f751c6264edb23", "3.10", -1, 2.5),
        ("bp-eb3de75033492a9e", "3.10", -1, 90),
        ("bp-08f2432b62895931", "3.12", 1, 2.5),
        ("bp-eb614e352957b6e3", "3.8", 1, 2.5),
        ("bp-25caf9ffefc8a1ab", "3.8", 1, 2.5),
        ("bp-ca080a54d1c79f8d", "3.12", 1, 2.5),
        ("bp-1000a6cd16a9b940", "3.12", 1, 2.5),
        ("bp-c8d707ac24ebb7e4", "3.10", 1, 2.5),
        ("bp-112e275f32033672", "3.10", 1, 1.5),
        ("bp-1a8ff64b231266fb", "3.12", 1, 6.875),
        ("bp-fe0deefded6d83bc", "3.8", 1, 2.5),
        ("bp-c1de7d85c9c3190c", "3.10", 1, 2.5),
        ("bp-b7910586a5387b5d", "3.10", 1, 2.5),
        ("bp-c45728cd757db83f", "3.12", 1, 2.5),
    ],
)
def test_scoped_supplies_use_native_links_and_preserve_reference_sign(
    rule_id, version, reference_amount, mapped_amount
):
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    owner = decision["foregrounds"][0]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.5}
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": reference_amount}, demand],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", version, "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, provider, policy)

    assert migrated.succeeded
    (converted,) = migrated.value.data
    reference, exchange = converted["exchanges"]
    assert reference["amount"] == reference_amount
    assert [exchange[field] for field in fields] == decision["witnesses"]["target"]["identity"]
    assert exchange["amount"] == mapped_amount

    outside = document.replace(data=[{**dataset, "code": "unreviewed-consumer"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_wastewater_alternatives_scale_the_original_treatment_demand():
    rule_id = "bp-667e1179d41e1bd5"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    fields = ("name", "reference product", "location", "unit")
    alternatives = uvek_quality.reviewed_native_alternatives(decision)
    assert len(alternatives) == 3
    demand = {
        **rule(rule_id)["source"],
        "type": "technosphere",
        "amount": -2.5,
        "uncertainty type": 3,
        "loc": -2.5,
        "scale": 0.1,
    }

    def owner(scope):
        identity = dict(zip(fields, scope["identity"], strict=True))
        return {
            **identity,
            "code": scope["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, demand.copy()],
        }

    foregrounds = [owner(alternative["foregrounds"][0]) for alternative in alternatives]
    foregrounds.append(owner(decision["foregrounds"][0]))
    context = InventoryContext(FormatProfile("brightway_excel"), SOURCE)
    document = InventoryDocument(data=foregrounds, context=context)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)

    assert result.succeeded
    witnesses = [alternative["target_witness"] for alternative in alternatives]
    witnesses.append(decision["witnesses"]["target"])
    for converted, witness in zip(result.value.data, witnesses, strict=True):
        exchange = converted["exchanges"][1]
        assert [exchange[key] for key in fields] == witness["identity"]
        assert (exchange["amount"], exchange["loc"], exchange["scale"]) == (2.5, 2.5, 0.1)
    assert document.data == foregrounds
    assert any(
        change.code == "migration.uvek_native_alternative" and change.details["factor"] == -1
        for change in result.report.changes
    )


@pytest.mark.parametrize("name", ["disodium disulphite", "trimethylchlorosilane production, for LiS battery"])
def test_clic_preserves_each_regional_wastewater_volume(name):
    swiss = "bp-1338a8724acf99de"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][swiss]
    (scope,) = [owner for owner in decision["foregrounds"] if owner["identity"][0] == name]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, scope["identity"], strict=True))
    markets = (swiss, "bp-abc1d07ff55a5bbe", "bp-3c10f9aaee8ffe42")
    volumes = (0.01, 0.02, 0.03)
    activity = {
        **identity,
        "code": scope["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            *[
                {**rule(key)["source"], "type": "technosphere", "amount": -volume}
                for key, volume in zip(markets, volumes, strict=True)
            ],
        ],
    }
    source = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BIOSPHERE)
    document = InventoryDocument(data=[activity], context=InventoryContext(FormatProfile("brightway_excel"), source))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    migrated = execute_background_migration(document, TARGET, provider, policy)

    assert migrated.succeeded, migrated.report.to_json()
    (converted,) = migrated.value.data
    exchanges = converted["exchanges"][1:]
    assert [exchange["amount"] for exchange in exchanges] == list(volumes)
    for exchange in exchanges:
        assert [exchange[key] for key in fields] == decision["witnesses"]["target"]["identity"]

    outside = document.replace(data=[{**activity, "code": "unreviewed-consumer"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_clic_tyre_wear_uses_trivalent_chromium_in_the_original_compartments():
    rule_id = "bp-a5a942eb1f77463a"
    approved = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), approved["identity"], strict=True))
    activity = {
        **identity,
        "code": approved["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": -2},
        ],
    }
    document = InventoryDocument(data=[activity], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    _, helper = result.value.data
    chromium = [e for e in helper["exchanges"] if e["name"].startswith("Chromium")]
    assert {(e["name"], tuple(e["categories"])) for e in chromium} == {
        ("Chromium III", ("air", "urban air close to ground")),
        ("Chromium III", ("soil",)),
        ("Chromium III", ("water", "ground-")),
    }
    assert all(e["amount"] > 0 for e in chromium)
    native_biosphere = provider.load_biosphere(BiosphereProfile("uvek", "2025")).identities
    assert all((e["name"], tuple(e["categories"]), e["unit"]) in native_biosphere for e in chromium)


def test_clic_brake_wear_divides_one_kilogram_between_disjoint_airborne_particle_bins():
    resource = load_uvek_technosphere_resource()
    inputs = resource["recipes"]["clic-passenger-car-brake-wear-emep"]["inputs"]
    particles = {e["name"]: e["amount"] for e in inputs if e["name"].startswith("Particulate Matter")}
    assert particles == {
        "Particulate Matter, < 2.5 um": 0.39,
        "Particulate Matter, > 2.5 um and < 10um": 0.59,
        "Particulate Matter, > 10 um": 0.02,
    }
    assert sum(particles.values()) == pytest.approx(1)
    assert all(
        (e["type"], e["categories"], e["unit"]) == ("biosphere", ["air", "urban air close to ground"], "kilogram")
        for e in inputs
    )
    assert next(e["amount"] for e in inputs if e["name"] == "Antimony ion") == pytest.approx(10000 / 1_000_000)


def test_clic_farm_gasoline_uses_fuel_energy_and_shares_the_verified_combustion_dataset():
    rule_id = "bp-f5c20db2989094da"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    assert len(decision["foregrounds"]) == 5
    fields = ("name", "reference product", "location", "unit")
    owners = []
    for row in decision["foregrounds"][:2]:
        identity = dict(zip(fields, row["identity"], strict=True))
        owners.append(
            {
                **identity,
                "code": row["code"],
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {**rule(rule_id)["source"], "type": "technosphere", "amount": 2},
                ],
            }
        )
    document = InventoryDocument(data=owners, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    converted = execute_background_migration(document, TARGET, provider, policy)

    assert converted.succeeded, converted.report.to_json()
    first, second, helper = converted.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-us-farm-gasoline-combustion"
    for owner in (first, second):
        demand = owner["exchanges"][1]
        assert all(demand[field] == helper[field] for field in fields)
        assert demand["amount"] == 2
    (fuel,) = [e for e in helper["exchanges"] if e["type"] == "technosphere"]
    assert (fuel["name"], fuel["location"], fuel["unit"]) == ("Petrol, fossil, at regional storage", "CH", "kilogram")
    assert fuel["amount"] * 44.3 == pytest.approx(1)
    emissions = {e["name"]: e for e in helper["exchanges"] if e["type"] == "biosphere"}
    assert all(e["amount"] > 0 and e["categories"] == ["air"] for e in emissions.values())
    catalog = provider.load_biosphere(BiosphereProfile("uvek", "2025")).identities
    assert all((e["name"], tuple(e["categories"]), e["unit"]) in catalog for e in emissions.values())
    assert 0 < emissions["Carbon dioxide, fossil"]["amount"] < 0.0189 * 44 / 12
    assert document.data == owners

    outside = document.replace(data=[{**owners[0], "code": "unreviewed-fuel-buyer"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert any(issue.details.get("rule_id") == rule_id for issue in blocked.report.issues)


def test_clic_r134a_reuses_recovered_stock_with_one_kilogram_of_finished_delivery():
    recipes = load_uvek_technosphere_resource()["recipes"]
    inputs = recipes["clic-delivered-european-refrigerant-r134a"]["inputs"]
    virgin = next(e for e in inputs if e.get("name") == "Refrigerant R134a, at plant")
    reclaimed = next(e for e in inputs if "recipe" in e)
    assert (reclaimed["recipe"], reclaimed["amount"]) == ("recovered-r134a-cutoff", 0.01)
    assert reclaimed["zero_burden_supplier"]["rule_id"] == "bp-124e980f40fa1d5f"
    assert recipes[reclaimed["recipe"]]["zero_burden"] and not recipes[reclaimed["recipe"]]["inputs"]
    assert virgin["unit"] == "kilogram" and virgin["amount"] + reclaimed["amount"] == pytest.approx(1)
    assert sorted(e["amount"] for e in inputs if e.get("unit") == "ton kilometer") == [0.13, 0.24, 0.27]


def test_clic_zinc_oxide_replaces_the_native_iron_scrap_demand_with_verified_cutoff_stock():
    recipes = load_uvek_technosphere_resource()["recipes"]
    plant, removed_scrap, reclaimed = recipes["clic-zinc-oxide-with-post-consumer-zinc"]["inputs"]
    assert (plant["name"], plant["amount"]) == ("Zinc oxide, at plant", 1)
    assert removed_scrap["name"] == "Iron scrap, at plant"
    assert removed_scrap["amount"] < 0 and reclaimed["amount"] == -removed_scrap["amount"]
    assert reclaimed["zero_burden_supplier"]["rule_id"] == "bp-cea75c05c210848a"
    stock = recipes[reclaimed["recipe"]]
    assert stock["reference product"] == "zinc scrap, post-consumer"
    assert stock["zero_burden"] and not stock["inputs"]


@pytest.mark.parametrize(
    "rule_id, pressure, location, energy_per_volume, reviewed_foregrounds",
    [
        ("bp-4e6019819b258601", "high", "RoW", 36 * 273.15 / 288.15, 23),
        ("bp-782c14f0ae16e98d", "high", "CN", 36 * 273.15 / 288.15, 26),
        ("bp-17606fa239810bd8", "high", "BR", 36 * 273.15 / 288.15, 2),
        ("bp-ffaef0670fe0ba5c", "high", "RoE", 36 * 273.15 / 288.15, 4),
        ("bp-7fe8308839f735bb", "high", "Europe without Switzerland", 36 * 273.15 / 288.15, 22),
        ("bp-c05bcd27383a0d1d", "high", "US", 36 * 273.15 / 288.15, 5),
        ("bp-e5c0f91e3ad85dad", "high", "GLO", 38.3, 27),
        ("bp-76fe8c58029110f6", "low", "RoW", 36, 2),
    ],
)
def test_clic_gas_uses_the_reviewed_volume_to_energy_basis(
    rule_id, pressure, location, energy_per_volume, reviewed_foregrounds
):
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    context = SOURCE
    scopes = decision["foregrounds"]
    if location in {"CN", "RoE"}:
        (alternative,) = (
            candidate
            for candidate in uvek_quality.reviewed_native_alternatives(decision)
            if candidate["conversion_factor"] == pytest.approx(energy_per_volume)
        )
        scopes = alternative["foregrounds"]
        context = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    assert len(scopes) == reviewed_foregrounds
    scope = scopes[0]
    if location == "BR":
        scope = next(s for s in scopes if s["identity"][0] == "magnesium production and refining")
        context = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    if location == "Europe without Switzerland":
        scope = next(
            s
            for s in scopes
            if s["identity"][0] == "electricity production, at natural gas-fired combined cycle power plant"
        )
        context = BackgroundContext(
            TechnosphereProfile("ecoinvent", "3.6", "cutoff"), BiosphereProfile("ecoinvent", "3.6")
        )
    if location == "US":
        scope = next(s for s in scopes if s["identity"][0] == "ammonia production, steam reforming")
        context = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), BIOSPHERE)
    if location == "GLO":
        scope = next(
            s
            for s in scopes
            if s["identity"][0]
            == "powerplant production, for regional aircraft, gas turbine and battery hybrid, 2040 technology"
        )
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    original = {
        **identity,
        "code": scope["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": 2},
        ],
    }
    document = InventoryDocument(data=[original], context=InventoryContext(FormatProfile("brightway_excel"), context))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)

    converted = execute_background_migration(document, TARGET, provider, policy)

    assert converted.succeeded, converted.report.to_json()
    exchange = converted.value.data[0]["exchanges"][1]
    assert (exchange["name"], exchange["location"], exchange["unit"]) == (
        f"Natural gas, {pressure} pressure, at consumer",
        location,
        "megajoule",
    )
    assert exchange["amount"] == pytest.approx(2 * energy_per_volume)
    assert original["exchanges"][1]["unit"] == "cubic meter" and original["exchanges"][1]["amount"] == 2

    other = document.replace(data=[{**original, "code": "another-gas-consumer"}])
    blocked = execute_background_migration(other, TARGET, provider, policy)
    assert not blocked.succeeded
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


@pytest.mark.parametrize(
    "rule_id,expected_factor,expected_scopes",
    [
        ("bp-b99d1f0a44a8371c", 0.30, 19),
        ("bp-6d8c7d57ece321e7", 0.212, 1),
        ("bp-08cf7f1f05743189", 0.985, 2),
        ("bp-ffcd093245457004", 1 / 0.94, 11),
        ("bp-212e20c3ed446444", 1, 7),
        ("bp-369d57f3c4e633f1", 1, 6),
        ("bp-6dc688e961ea71df", 1, 3),
        ("bp-89125291fb94d47e", 1, 4),
        ("bp-571ade4459ecb5b2", 1, 2),
        ("bp-d0e6ca1d19a58c1d", 1, 5),
        ("bp-c0dbb27c3e0f6dce", 1, 6),
        ("bp-d1a5414553397565", 1, 9),
        ("bp-3e5f6625beee2bab", 1, 2),
        ("bp-33120325c5f49bb0", 1, 1),
        ("bp-562e18e3a3a7fd55", 1 / 43, 1),
        ("bp-1f834d1b8505de21", 1, 1),
        ("bp-756beb60d3355e3a", 1, 1),
        ("bp-0c0c57a5117c7033", 1, 1),
        ("bp-c081f99a3da3bda4", 1, 2),
        ("bp-ae74e3ab506f10e2", 1, 1),
        ("bp-185cd7e8965b8f82", 1, 1),
        ("bp-bffc6eba947895c6", 1, 1),
        ("bp-df858386f29b0d49", 1, 4),
        ("bp-02a7b829ce8d862e", 1, 8),
        ("bp-89b0ace02c127879", 1, 8),
        ("bp-55f74a52cc0c5217", 1, 8),
        ("bp-f017f86d53ae4242", 1, 3),
        ("bp-9a0020b7d77b76ad", 1, 1),
        ("bp-2a5cc877211c099f", 1, 1),
        ("bp-19866c68fbf1dd65", 1, 1),
        pytest.param("bp-ee07b2f5044c48d4", 179.45 / 161.44, 2, id="jiangxi-zinc-sulfate-monohydrate"),
    ],
)
def test_scoped_clic_inputs_keep_the_reviewed_quantity_basis(rule_id, expected_factor, expected_scopes):
    approved = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    assert len(approved["foregrounds"]) == expected_scopes
    owner = approved["foregrounds"][0]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    source = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": 2},
        ],
    }
    document = InventoryDocument(data=[source], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    demand = converted["exchanges"][1]
    assert [demand[field] for field in fields] == approved["witnesses"]["target"]["identity"]
    assert demand["amount"] == pytest.approx(2 * expected_factor)
    assert document.data == [source]

    outside = document.replace(data=[{**source, "code": "unreviewed-customer"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert any(issue.details.get("rule_id") == rule_id for issue in blocked.report.issues)


def test_clic_wood_power_keeps_generator_kilowatt_hours_without_heat_allocation():
    rule_id = "bp-ce0240bac22349ec"
    owner = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    foreground = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": 2},
        ],
    }
    document = InventoryDocument(data=[foreground], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    demand = converted["exchanges"][1]
    assert (demand["name"], demand["unit"], demand["amount"]) == (helper["name"], "kilowatt hour", 2)
    (fuel,) = [exchange for exchange in helper["exchanges"] if exchange["type"] == "technosphere"]
    assert (fuel["name"], fuel["unit"], fuel["amount"]) == (
        "xxx Wood chips, burned in cogen 6400kWth, emission control",
        "megajoule",
        pytest.approx(15),
    )
    assert [(exchange["type"], exchange["amount"]) for exchange in helper["exchanges"] if exchange is not fuel] == [
        ("production", 1)
    ]
    outside = document.replace(data=[{**foreground, "code": "unreviewed-wood-power-user"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside


@pytest.mark.parametrize("owner_index", [0, 1])
def test_clic_deep_geothermal_keeps_generator_kwh_and_refrigerant_loss(owner_index):
    rule_id = "bp-e82b5d31f366f2ab"
    owner = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"][owner_index]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    foreground = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": 2},
        ],
    }
    document = InventoryDocument(data=[foreground], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    demand = converted["exchanges"][1]
    assert (demand["name"], demand["location"], demand["unit"], demand["amount"]) == (
        helper["name"],
        "DE",
        "kilowatt hour",
        2,
    )
    exchanges = {exchange["name"]: exchange for exchange in helper["exchanges"]}
    net_kwh = 27_645_000 * 30
    assert exchanges["Electricity, medium voltage, at grid"]["amount"] == pytest.approx(2630 * 8664 / 3.6 / net_kwh)
    assert exchanges["Diesel, burned in diesel-electric generating set"]["amount"] == pytest.approx(
        (181.3 * 8664 + 2 * 3_000_000) / net_kwh
    )
    assert exchanges["Refrigerant R134a, at plant"]["amount"] == pytest.approx(91_000 / net_kwh)
    assert exchanges["1,1,1,2-Tetrafluoroethane"]["amount"] == pytest.approx(21_000 / net_kwh)
    assert exchanges["Energy, geothermal, converted"]["amount"] == pytest.approx(46.05854)
    biosphere_identities = {
        (flow["name"], tuple(flow["categories"]), flow["unit"])
        for flow in exchanges.values()
        if flow["type"] == "biosphere"
    }
    assert len(biosphere_identities) == 2
    assert biosphere_identities <= provider.load_biosphere(TARGET.biosphere).identities

    outside = document.replace(data=[{**foreground, "code": "unreviewed-geothermal-user"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside


def test_clic_nmc622_battery_delivers_one_kilogram_of_cells_and_pack_hardware():
    rule_id = "bp-8c81d7f44cf4e235"
    approved = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), approved["identity"], strict=True))
    source = {
        **identity,
        "code": approved["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": 2},
        ],
    }
    document = InventoryDocument(data=[source], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    demand = parent["exchanges"][1]
    assert (demand["name"], demand["location"], demand["amount"]) == (helper["name"], "RER", 2)
    assert {
        (exchange["name"], exchange["unit"]): exchange["amount"]
        for exchange in helper["exchanges"]
        if exchange["type"] == "technosphere"
    } == {
        ("Battery cell, NMC-622", "kilogram"): 0.6,
        ("Battery BoP", "kilogram"): 0.4,
        ("Transport, freight, lorry, 16t-32t gross weight, fleet average", "ton kilometer"): pytest.approx(0.84),
        ("Transport, transoceanic container ship", "ton kilometer"): pytest.approx(11),
    }


def test_clic_merchant_hydrogen_includes_compression_and_regional_delivery():
    recipe = load_uvek_technosphere_resource()["recipes"]["clic-delivered-european-merchant-hydrogen"]
    assert (recipe["unit"], recipe["reference product"]) == (
        "kilogram",
        "hydrogen, gaseous, medium pressure, merchant",
    )
    assert [(item["name"], item["location"], item["unit"], item["amount"]) for item in recipe["inputs"]] == [
        ("Hydrogen production, steam methane reforming of natural gas, 25 bar", "CH", "kilogram", 1),
        ("Electricity, medium voltage, at grid", "RER", "kilowatt hour", 1.27),
        (
            "Transport, freight, lorry, diesel, 40t gross weight, 2020, EURO-VI, regional delivery",
            "RER",
            "ton kilometer",
            pytest.approx(5.886666666666667),
        ),
    ]


def test_clic_swiss_ready_mix_concrete_adds_only_outbound_delivery():
    source = {**rule("bp-67e316270a112622")["source"], "type": "technosphere", "amount": 2}
    result = execute_background_migration(
        foreground(source), TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert parent["exchanges"][1]["name"] == helper["name"]
    assert parent["exchanges"][1]["amount"] == 2
    assert helper["unit"] == "cubic meter"
    assert {
        exchange["name"]: (exchange["location"], exchange["unit"], exchange["amount"])
        for exchange in helper["exchanges"]
        if exchange["type"] == "technosphere"
    } == {
        "Concrete, normal, at plant": ("CH", "cubic meter", 1),
        "Transport, freight, lorry, 32t-40t gross weight, fleet average": ("CH", "ton kilometer", pytest.approx(47.6)),
    }


@pytest.mark.parametrize(
    "rule_id,voltage",
    [
        ("bp-f5891204a3feaf32", "low"),
        ("bp-49b843b95c0c6223", "medium"),
        ("bp-4389bb6ee9ab35e9", "medium"),
        ("bp-aa17e516d5f814ea", "high"),
    ],
)
def test_clic_european_electricity_preserves_the_delivery_voltage(rule_id, voltage):
    source = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
    result = execute_background_migration(
        foreground(source, source),
        TARGET,
        PackageCatalogProvider(),
        MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN),
    )
    assert result.succeeded, result.report.to_json()
    dataset, helper = result.value.data
    assert all(exchange["name"] == helper["name"] and exchange["amount"] == 2 for exchange in dataset["exchanges"][1:])
    native = [exchange for exchange in helper["exchanges"] if exchange["type"] == "technosphere"]
    assert {(exchange["location"], exchange["name"], exchange["unit"]) for exchange in native} == {
        (location, f"Electricity, {voltage} voltage, at grid", "kilowatt hour") for location in ("ENTSO-E", "GB")
    }
    assert sum(exchange["amount"] for exchange in native) == pytest.approx(1)


def test_clic_regional_medium_voltage_links_share_one_helper():
    first = {**rule("bp-49b843b95c0c6223")["source"], "type": "technosphere", "amount": 2}
    second = {**rule("bp-4389bb6ee9ab35e9")["source"], "type": "technosphere", "amount": 3}
    result = execute_background_migration(
        foreground(first, second),
        TARGET,
        PackageCatalogProvider(),
        MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN),
    )
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert [exchange["name"] for exchange in parent["exchanges"][1:]] == [helper["name"], helper["name"]]
    assert [exchange["amount"] for exchange in parent["exchanges"][1:]] == [2, 3]


@pytest.mark.parametrize(
    "rule_id,producer,road_tkm,sea_tkm",
    [
        ("bp-2bab3a3e3d0b3ad7", "Aluminium, production mix, wrought alloy, at plant", 0.511, 0.519),
        ("bp-875a13c9939e13a7", "Aluminium, primary, at plant", 0.273, 2.294),
        ("bp-edf1518533a281df", "Aluminium, production mix, cast alloy, at plant", 0.650, 1.396),
    ],
)
def test_clic_delivered_aluminium_uses_native_ingot_and_public_freight(rule_id, producer, road_tkm, sea_tkm):
    source = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
    result = execute_background_migration(
        foreground(source), TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert parent["exchanges"][1]["name"] == helper["name"]
    assert parent["exchanges"][1]["amount"] == 2
    assert helper["unit"] == "kilogram"
    native = [row for row in helper["exchanges"] if row["type"] == "technosphere"]
    assert len(native) == 3
    (material,) = (row for row in native if row["unit"] == "kilogram")
    assert (material["name"], material["location"], material["amount"]) == (producer, "RER", 1)
    (truck,) = (row for row in native if row["name"].startswith("Transport, freight, lorry"))
    assert (truck["unit"], truck["amount"]) == ("ton kilometer", pytest.approx(road_tkm))
    (ship,) = (row for row in native if row["name"] == "Transport, transoceanic freight ship")
    assert (ship["unit"], ship["amount"]) == ("ton kilometer", pytest.approx(sea_tkm))


def test_collector_pretreatment_wastes_cannot_use_the_solvent_approvals():
    rule_ids = ("bp-6e3f61d03dd09ea6", "bp-bce58f1fed0f56b1", "bp-58981d0406fe685b")
    owners = (
        ("copper collector foil, for Li-ion battery", "833a5adc620142afbacfb60e9b478396"),
        ("aluminium collector foil, for Li-ion battery", "8bfb4c21da1b227c7216d3d25222ce7e"),
    )
    amounts = (0.15072396, 0.00353123, 0.38574481)
    datasets = []
    for name, code in owners:
        identity = {"name": name, "reference product": name, "location": "GLO", "unit": "kilogram"}
        datasets.append(
            {
                **identity,
                "code": code,
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    *(
                        {**rule(rule_id)["source"], "type": "technosphere", "amount": -amount}
                        for rule_id, amount in zip(rule_ids, amounts, strict=True)
                    ),
                ],
            }
        )
    document = InventoryDocument(data=datasets, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    saved = deepcopy(document.data)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is document and not result.report.changes
    assert document.data == saved
    assert {
        issue.details["rule_id"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
        and issue.details["disposition"] == "outside_foreground_scope"
    } == set(rule_ids)
    assert "clic-collector-foil-pretreatment-neutralisation" not in load_uvek_technosphere_resource()["recipes"]


def test_clic_nmc811_modules_and_packs_purchase_cells_without_pack_hardware():
    rule_id = "bp-1083a30344f2d1f3"
    owners = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
    amounts = (0.63, 78.34821428571428, 4.1311986, 4.4536364)
    fields = ("name", "reference product", "location", "unit")
    datasets = []
    for owner, amount in zip(owners, amounts, strict=True):
        identity = dict(zip(fields, owner["identity"], strict=True))
        datasets.append(
            {
                **identity,
                "code": owner["code"],
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {**rule(rule_id)["source"], "type": "technosphere", "amount": amount},
                ],
            }
        )
    doc = foreground().replace(data=datasets)
    provider = PackageCatalogProvider()
    result = execute_background_migration(doc, TARGET, provider, MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    parents = result.value.data[: len(datasets)]
    helpers = {d["brightpath_conversion"]["recipe_id"]: d for d in result.value.data[len(datasets) :]}
    helper = helpers["clic-nmc811-cell-at-chinese-factory"]
    solvent = helpers["uvek-nmp-methylamine-supplier-correction"]
    assert tuple(parent["exchanges"][1]["amount"] for parent in parents) == amounts
    assert {parent["exchanges"][1]["input"][1] for parent in parents} == {helper["code"]}
    purchases = {row["name"]: row["amount"] for row in helper["exchanges"] if row["type"] == "technosphere"}
    assert "Battery BoP" not in purchases
    assert all(not name.startswith("Transport, freight,") for name in purchases)
    assert purchases["Graphite, battery grade, at plant"] == pytest.approx(64.60 / 226.50)
    assert purchases[solvent["name"]] == pytest.approx(0.019825607064017658)
    assert purchases["Sodium hydroxide, 50% in H2O, membrane cell, at plant"] == pytest.approx(
        0.890 / 0.50 * 0.949 * 89.81 / 226.50
    )
    assert doc.data == datasets

    outside = doc.replace(data=[{**datasets[0], "code": "unreviewed-nmc811-cell-user"}])
    rejected = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
    assert not rejected.succeeded and rejected.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in rejected.report.issues)


@pytest.mark.parametrize(
    "recipe_id,precursor_mass",
    [
        ("clic-delivered-nmc532-static-capacity-pack", 0.945 * 1.80375 * 0.146),
        ("clic-delivered-nmc811-static-capacity-pack", 0.949 * 89.81 / 70.6 * 0.1988),
        ("clic-nmc532-cell-at-chinese-factory", 0.945 * 1.80375 / 4.895665),
    ],
)
def test_reviewed_nmc_recipes_preserve_the_active_caustic_mass(recipe_id, precursor_mass):
    recipe = load_uvek_technosphere_resource()["recipes"][recipe_id]
    (caustic,) = [row for row in recipe["inputs"] if row.get("name", "").startswith("Sodium hydroxide, 50%")]
    assert caustic["amount"] * 0.50 == pytest.approx(0.89 * precursor_mass)


def test_nca_precursor_uses_dry_sulfates_and_positive_cooling_water_treatment():
    rule_id = "bp-8627d598dbaca7c9"
    (owner,) = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 1}
    activity = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    doc = foreground().replace(data=[activity])
    provider = PackageCatalogProvider()
    result = execute_background_migration(doc, TARGET, provider, MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    parent, *helpers = result.value.data
    by_recipe = {helper["brightpath_conversion"]["recipe_id"]: helper for helper in helpers}
    nickel = by_recipe["clic-nickel-sulfate-dry-equivalent"]
    precursor = by_recipe["clic-delivered-nca-hydroxide-precursor"]
    assert parent["exchanges"][1]["amount"] == 1
    assert parent["exchanges"][1]["input"][1] == precursor["code"]
    purchases = {row["name"]: row for row in precursor["exchanges"] if row["type"] == "technosphere"}
    assert purchases[nickel["name"]]["amount"] == 1.36
    assert tuple(purchases[nickel["name"]][field] for field in fields) == tuple(nickel[field] for field in fields)
    assert purchases["Aluminium sulphate, powder, at plant"]["amount"] == pytest.approx(0.09 / 0.57)
    assert purchases["Sodium hydroxide, 50% in H2O, membrane cell, at plant"]["amount"] == 1.78
    assert purchases["Treatment, sewage, unpolluted, to wastewater treatment, class 3"]["amount"] == 0.000638
    assert doc.data[0]["exchanges"][1] == demand

    outside = doc.replace(data=[{**activity, "code": "unreviewed-nca-user"}])
    rejected = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
    assert not rejected.succeeded and rejected.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in rejected.report.issues)


def test_araxa_electrode_is_available_for_both_reviewed_foregrounds():
    rule_id = "bp-e31533cdb6e20f29"
    owners = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
    amount = 0.01006141492173206
    fields = ("name", "reference product", "location", "unit")
    datasets = []
    for owner in owners:
        identity = dict(zip(fields, owner["identity"], strict=True))
        datasets.append(
            {
                **identity,
                "code": owner["code"],
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {**rule(rule_id)["source"], "type": "technosphere", "amount": amount},
                ],
            }
        )
    doc = InventoryDocument(data=datasets, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    result = execute_background_migration(doc, TARGET, provider, MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    first, second, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-araxa-furnace-graphite-electrode"
    for parent in (first, second):
        assert parent["exchanges"][1]["amount"] == amount
        assert parent["exchanges"][1]["input"][1] == helper["code"]
    assert {row["name"] for row in helper["exchanges"] if row["type"] == "biosphere"} == {
        "Carbon dioxide, fossil",
        "Sulfur dioxide",
    }
    assert doc.data == datasets

    outside = doc.replace(data=[{**datasets[0], "code": "unreviewed-electrode-consumer"}])
    rejected = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
    assert not rejected.succeeded and rejected.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in rejected.report.issues)


def test_aircraft_furnishing_foam_preserves_quantity_and_retardant_fraction():
    rule_id = "bp-e6ada59b622034d7"
    owners = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
    inputs = (667.2462528, 742.72442, 726.9475)
    fields = ("name", "reference product", "location", "unit")
    datasets = []
    for owner, amount in zip(owners, inputs, strict=True):
        identity = dict(zip(fields, owner["identity"], strict=True))
        datasets.append(
            {
                **identity,
                "code": owner["code"],
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {**rule(rule_id)["source"], "type": "technosphere", "amount": amount},
                ],
            }
        )
    doc = InventoryDocument(data=datasets, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    result = execute_background_migration(doc, TARGET, provider, MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    *parents, recipe = result.value.data
    assert recipe["brightpath_conversion"]["recipe_id"] == "clic-aircraft-furnishing-flame-retardant-foam"
    assert {row["name"]: row["amount"] for row in recipe["exchanges"] if row["type"] == "technosphere"} == {
        "Polyurethane, flexible foam, at plant": 0.92,
        "Melamine, at plant": 0.08,
    }
    assert tuple(parent["exchanges"][1]["amount"] for parent in parents) == inputs
    assert {parent["exchanges"][1]["input"][1] for parent in parents} == {recipe["code"]}
    assert doc.data == datasets

    outside = doc.replace(data=[{**datasets[0], "code": "unreviewed-foam-consumer"}])
    result = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
    assert not result.succeeded and result.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in result.report.issues)


def test_straw_ethanol_reagents_preserve_active_mass_in_the_reviewed_scope():
    rule_ids = ("bp-869d0408b6bc7981", "bp-0f73fabc45e8cffe")
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    owners = decisions[rule_ids[0]]["foregrounds"]
    assert owners == decisions[rule_ids[1]]["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    doses = ((0.00021829385903348185, 0.0014992422238419535), (0.0002549869423286181, 0.0017512503199129492))
    datasets = []
    for owner, amounts in zip(owners, doses, strict=True):
        identity = dict(zip(fields, owner["identity"], strict=True))
        datasets.append(
            {
                **identity,
                "code": owner["code"],
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    *(
                        {**rule(rule_id)["source"], "type": "technosphere", "amount": amount, "loc": amount}
                        for rule_id, amount in zip(rule_ids, amounts, strict=True)
                    ),
                ],
            }
        )
    doc = InventoryDocument(data=datasets, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    result = execute_background_migration(doc, TARGET, provider, MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    for parent, (zeolite, acid) in zip(result.value.data, doses, strict=True):
        zeolite_input, acid_input = parent["exchanges"][1:]
        assert zeolite_input["name"] == "Zeolite, slurry, 50% in H2O, at plant"
        assert zeolite_input["amount"] == zeolite_input["loc"] == 2 * zeolite
        assert acid_input["name"] == "Phosphoric acid, fertiliser grade, 70% in H2O, at plant"
        assert acid_input["amount"] == acid_input["loc"] == acid
    assert doc.data == datasets

    unreviewed = doc.replace(data=[{**datasets[0], "code": "unreviewed-reagent-buyer"}])
    blocked = execute_background_migration(unreviewed, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is unreviewed
    findings = [
        issue for issue in blocked.report.issues if issue.details.get("disposition") == "outside_foreground_scope"
    ]
    assert len(findings) == 2


def test_cellulase_uses_reviewed_regional_utilities_and_retains_purchase_amount():
    rule_id = "bp-55a841faae9fa9c8"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (us_owner,) = (owner for owner in decision["foregrounds"] if owner["identity"][1] == "ethanol, from poplar")
    (alternative,) = uvek_quality.reviewed_recipe_alternatives(decision)
    brazilian_owners = sorted(alternative["foregrounds"], key=lambda owner: owner["identity"][0])
    fields = ("name", "reference product", "location", "unit")
    amounts = (0.035739100880167025, 0.018554978017845954, 0.021673890097932535, 0.02278)
    datasets = []
    for owner, amount in zip((us_owner, *brazilian_owners), amounts, strict=True):
        identity = dict(zip(fields, owner["identity"], strict=True))
        datasets.append(
            {
                **identity,
                "code": owner["code"],
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {**rule(rule_id)["source"], "type": "technosphere", "amount": amount},
                ],
            }
        )
    document = InventoryDocument(data=datasets, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    parents, helpers = result.value.data[: len(datasets)], result.value.data[len(datasets) :]
    by_code = {helper["code"]: helper for helper in helpers}
    for parent, region, amount in zip(parents, ("US", "BR", "BR", "BR"), amounts, strict=True):
        purchase = parent["exchanges"][1]
        assert purchase["amount"] == amount
        helper = by_code[purchase["input"][1]]
        (power,) = (row for row in helper["exchanges"] if row["unit"] == "kilowatt hour")
        (water,) = (row for row in helper["exchanges"] if row["name"].startswith("Tap water,"))
        assert (helper["location"], power["location"], power["amount"]) == (region, region, 0.271)
        assert (water["location"], water["amount"]) == (("BR" if region == "BR" else "RER"), 0.825)

    unreviewed = document.replace(data=[{**datasets[1], "code": "another-straw-ethanol-inventory"}])
    blocked = execute_background_migration(unreviewed, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is unreviewed
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_shift_primary_aluminium_uses_chinese_power_only_in_reviewed_scope():
    rule_id = "bp-4a50212522570988"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (alternative,) = uvek_quality.reviewed_recipe_alternatives(decision)
    (owner,) = alternative["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    parent = dict(zip(fields, owner["identity"], strict=True))
    input_exchange = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2.0}
    dataset = {
        **parent,
        "code": owner["code"],
        "exchanges": [{**parent, "type": "production", "amount": 1}, input_exchange],
    }
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)

    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-chinese-primary-aluminium-ingot"
    assert (helper["location"], helper["unit"]) == ("CN", "kilogram")
    assert converted["exchanges"][1]["name"] == helper["name"]
    assert converted["exchanges"][1]["amount"] == 2.0
    electricity = [row for row in helper["exchanges"] if row["unit"] == "kilowatt hour"]
    assert {row["location"] for row in electricity} == {"CN"}
    (coal,) = [row["amount"] for row in electricity if row["name"] == "Electricity, hard coal, at power plant"]
    grid = [row["amount"] for row in electricity if row["name"] == "Electricity, medium voltage, production CN, at grid"]
    assert len(electricity) == 3
    assert coal == pytest.approx(1.019 * 13.244 * 0.65)
    assert sorted(grid) == pytest.approx([0.098, 1.019 * 13.244 * 0.35])
    assert all(not row["name"].startswith("Transmission network, electricity,") for row in helper["exchanges"])

    outside = document.replace(data=[{**dataset, "code": "unreviewed-consumer"}])
    blocked = execute_background_migration(outside, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)

    original_owner = decision["foregrounds"][0]
    original_identity = dict(zip(fields, original_owner["identity"], strict=True))
    original_scope = document.replace(
        data=[
            {
                **original_identity,
                "code": original_owner["code"],
                "exchanges": [{**original_identity, "type": "production", "amount": 1}, input_exchange],
            }
        ]
    )
    original_result = execute_background_migration(original_scope, TARGET, provider, policy)
    assert original_result.succeeded, original_result.report.to_json()
    (original_converted,) = original_result.value.data
    original_supply = original_converted["exchanges"][1]
    assert (original_supply["name"], original_supply["location"], original_supply["amount"]) == (
        "Aluminium, primary, at plant",
        "RER",
        2.0,
    )


@pytest.mark.parametrize(
    "rule_id,producer,active_fraction",
    [
        ("bp-7740a48a01851669", "Sulphuric acid, liquid, at plant", 0.98),
        ("bp-298d4a1db293e750", "Sodium hydroxide, 50% in H2O, membrane cell, at plant", 0.5),
    ],
)
def test_clic_delivered_chemicals_apply_freight_to_the_solution_mass(rule_id, producer, active_fraction):
    source = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
    result = execute_background_migration(
        foreground(source), TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert (parent["exchanges"][1]["name"], parent["exchanges"][1]["amount"]) == (helper["name"], 2)
    inputs = {row["name"]: row for row in helper["exchanges"] if row["type"] == "technosphere"}
    (truck,) = (row for name, row in inputs.items() if name.startswith("Transport, freight, lorry"))
    assert len(inputs) == 3
    assert (inputs[producer]["unit"], inputs[producer]["amount"]) == ("kilogram", 1)
    assert (truck["unit"], truck["amount"]) == ("ton kilometer", pytest.approx(0.1 / active_fraction))
    rail = inputs["Transport, freight, rail"]
    assert (rail["unit"], rail["amount"]) == ("ton kilometer", pytest.approx(0.6 / active_fraction))


def test_clic_liaoning_sulfuric_acid_freight_carries_the_full_solution_mass():
    recipe = load_uvek_technosphere_resource()["recipes"]["clic-sulfuric-acid-delivery-liaoning-borates"]
    acid, freight = recipe["inputs"]
    assert (acid["name"], acid["location"], acid["unit"], acid["amount"]) == (
        "Sulphuric acid, liquid, at plant",
        "RER",
        "kilogram",
        1,
    )
    assert freight["name"].startswith("Transport, freight, lorry")
    assert (freight["unit"], freight["amount"]) == ("ton kilometer", pytest.approx(0.2 / 0.925))


def test_ronnskar_dry_carbonate_scope_does_not_cover_green_liquor():
    rule_id = "bp-e1e1fd1c04f327da"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    scopes = [
        scope
        for scope in uvek_quality.reviewed_native_alternatives(decision)
        if (scope.get("exchange_match", {}).get("comment") or "").endswith("/ row 71.")
    ]
    assert len(scopes) == 6
    fields = ("name", "reference product", "location", "unit")
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    for scope in scopes:
        (owner,) = scope["foregrounds"]
        identity = dict(zip(fields, owner["identity"], strict=True))
        carbonate = {**rule(rule_id)["source"], "type": "technosphere", **scope["exchange_match"]}
        dataset = {
            **identity,
            "code": owner["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, carbonate],
        }
        original = foreground().replace(data=[dataset])
        valid = execute_background_migration(original, TARGET, provider, policy)
        assert valid.succeeded, valid.report.to_json()
        (_, reagent) = valid.value.data[0]["exchanges"]
        assert [reagent[field] for field in fields] == decision["witnesses"]["target"]["identity"]
        assert reagent["amount"] == carbonate["amount"]

        # Even submitting an identical amount cannot lend the row-specific approval to another line.
        liquor = {**carbonate, "comment": "Green liquor"}
        with_liquor = original.replace(data=[{**dataset, "exchanges": [*dataset["exchanges"], liquor]}])
        blocked = execute_background_migration(with_liquor, TARGET, provider, policy)
        assert not blocked.succeeded and blocked.value is with_liquor and not blocked.report.changes
        assert any(
            issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues
        )


@pytest.mark.parametrize(
    "rule_id,amount,comment,target_name,target_location",
    [
        (
            "bp-1d21220403ae07ee",
            0.0276,
            "Source 0.Cu!A44; published amount 0.0276 kilogram. "
            "Mapping disposition: exact. Exact ecoinvent 3.12 metadata match.",
            "Chemicals inorganic, at plant",
            "GLO",
        ),
        (
            "bp-e9ef5ee03d6520f5",
            -0.00411,
            "Source 0.Cu!A52; published amount -0.00411 kilogram. Source comment: [G4090] "
            "Mapping disposition: exact. Exact ecoinvent 3.12 metadata match.",
            "Molybdenum, at regional storage",
            "RER",
        ),
    ],
)
def test_bat4ever_copper_beneficiation_maps_only_the_published_exchange(
    rule_id, amount, comment, target_name, target_location
):
    owner = {
        "name": "sulfide ore beneficiation",
        "reference product": "copper concentrate from sulfide copper ore (pyrometallurgy)",
        "location": "CL",
        "unit": "kilogram",
    }
    purchase = {
        **rule(rule_id)["source"],
        "type": "technosphere",
        "amount": amount,
        "comment": comment,
    }
    dataset = {
        **owner,
        "code": "b75c68f56d28513588b9a6ff88d2ae51",
        "exchanges": [{**owner, "type": "production", "amount": 1}, purchase],
    }
    doc = foreground().replace(data=[dataset])
    policy = MigrationPolicy.permissive()
    provider = PackageCatalogProvider()
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    _, reagent = converted["exchanges"]
    assert reagent["name"] == reagent["reference product"] == target_name
    assert (reagent["location"], reagent["unit"], reagent["amount"]) == (target_location, "kilogram", amount)
    assert doc.data[0]["exchanges"][1] == purchase

    for wrong in (
        {**dataset, "code": "another-copper-process"},
        {**dataset, "exchanges": [dataset["exchanges"][0], {**purchase, "comment": "Different supplier use"}]},
        {**dataset, "exchanges": [dataset["exchanges"][0], {**purchase, "amount": -amount}]},
        {**dataset, "exchanges": [*dataset["exchanges"], dict(purchase)]},
    ):
        invalid = doc.replace(data=[wrong])
        blocked = execute_background_migration(invalid, TARGET, provider, policy)
        assert not blocked.succeeded and blocked.value is invalid and not blocked.report.changes
        assert any(
            issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
            for issue in blocked.report.issues
        )


def test_bat4ever_copper_beneficiation_restores_the_original_organic_chemical_market():
    rule_id = "bp-cc620f28c2eab956"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (scope,) = [
        alternative
        for alternative in uvek_quality.reviewed_native_alternatives(decision)
        if any(owner["code"] == "b75c68f56d28513588b9a6ff88d2ae51" for owner in alternative["foregrounds"])
    ]
    (owner,) = scope["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, owner["identity"], strict=True))
    purchase = {
        "name": "market for chemical, organic, unspecified",
        "reference product": "chemical, organic, unspecified",
        "location": "GLO",
        "unit": "kilogram",
        "type": "technosphere",
        "database": "ecoinvent-3.12-cutoff",
        "amount": 0.00811,
        "comment": scope["exchange_match"]["comment"],
    }
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, purchase],
    }
    source = foreground().replace(data=[dataset])
    original = deepcopy(source.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(source, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    _, auxiliary = converted["exchanges"]
    assert [auxiliary[field] for field in fields] == ["Chemicals organic, at plant"] * 2 + ["GLO", "kilogram"]
    assert auxiliary["amount"] == purchase["amount"]
    assert source.data == original
    for code, reagent in (
        ("unreviewed-use", purchase),
        (owner["code"], {**purchase, "amount": 0.00812}),
        (owner["code"], {**purchase, "comment": "Specific electrolyte additives"}),
    ):
        unreviewed = source.replace(
            data=[{**dataset, "code": code, "exchanges": [dataset["exchanges"][0], reagent]}]
        )
        blocked = execute_background_migration(unreviewed, TARGET, provider, policy)
        assert not blocked.succeeded and blocked.value is unreviewed and not blocked.report.changes


def test_ronnskar_coagulant_uses_one_wet_recipe_for_six_exact_purchases():
    rule_id = "bp-1d21220403ae07ee"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    approvals = uvek_quality.reviewed_recipe_alternatives(decision)
    assert len(approvals) == 6
    (recipe_id,) = {approval["recipe_id"] for approval in approvals}
    recipe = load_uvek_technosphere_resource()["recipes"][recipe_id]
    fields = ("name", "reference product", "location", "unit")
    acid = next(item for item in recipe["inputs"] if item["name"].startswith("Hydrochloric acid"))
    assert acid["amount"] == pytest.approx(0.224)
    hydroxide = next(item for item in recipe["inputs"] if item["name"].startswith("Aluminium hydroxide"))
    makeup = next(item for item in recipe["inputs"] if item["name"].startswith("Water, deionised"))
    assert makeup["amount"] > 0.700 * 0.68
    assert hydroxide["amount"] + acid["amount"] + makeup["amount"] == pytest.approx(1)
    water = {item["name"]: item["amount"] for item in recipe["inputs"] if item["type"] == "biosphere"}
    assert water == {"Water, cooling, unspecified natural origin": 0.015, "Water": 0.015}

    def purchase(scope):
        (owner,) = scope["foregrounds"]
        identity = dict(zip(fields, owner["identity"], strict=True))
        demand = {**rule(rule_id)["source"], "type": "technosphere", **scope["exchange_match"]}
        return {
            **identity,
            "code": owner["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
        }

    context = BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
    doc = InventoryDocument(
        data=[purchase(scope) for scope in approvals],
        context=InventoryContext(FormatProfile("brightway_excel"), context),
    )
    before = deepcopy(doc.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(doc, TARGET, provider, policy)
    assert result.succeeded, [(i.code, i.details.get("disposition")) for i in result.report.issues]
    assert len(result.value.data) == 7 and doc.data == before
    helper = next(
        activity for activity in result.value.data if activity["reference product"] == recipe["reference product"]
    )
    by_code = {activity["code"]: activity for activity in result.value.data}
    for original in before:
        demand = by_code[original["code"]]["exchanges"][1]
        assert demand["input"][1] == helper["code"]
        assert demand["amount"] == original["exchanges"][1]["amount"]
    unreviewed = deepcopy(before[0])
    unreviewed["exchanges"].append({**unreviewed["exchanges"][1], "comment": "A different generic-labelled purchase"})
    mixed = doc.replace(data=[unreviewed])
    blocked = execute_background_migration(mixed, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is mixed and not blocked.report.changes
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_ronnskar_peroxide_uses_solution_mass_and_other_approved_uses_keep_active_mass():
    rule_id = "bp-0b4a136d437e9565"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    (solution,) = uvek_quality.reviewed_native_alternatives(decision)
    assert len(solution["foregrounds"]) == 6
    fields = ("name", "reference product", "location", "unit")
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    for owner, expected in ((solution["foregrounds"][0], 1), (decision["foregrounds"][0], 2)):
        identity = dict(zip(fields, owner["identity"], strict=True))
        demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
        source = foreground().replace(
            data=[
                {
                    **identity,
                    "code": owner["code"],
                    "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
                }
            ]
        )
        migrated = execute_background_migration(source, TARGET, provider, policy)
        assert migrated.succeeded, migrated.report.to_json()
        (converted,) = migrated.value.data
        _, reagent = converted["exchanges"]
        assert [reagent[field] for field in fields] == decision["witnesses"]["target"]["identity"]
        assert reagent["amount"] == expected
        assert source.data[0]["exchanges"][1] == demand


def test_clic_passenger_engine_keeps_assembly_and_factory_waste_at_the_gate():
    source = {**rule("bp-2ed6cc51f1fdfc80")["source"], "type": "technosphere", "amount": 2}
    result = execute_background_migration(
        foreground(source), TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert (parent["exchanges"][1]["name"], parent["exchanges"][1]["amount"]) == (helper["name"], 2)
    inputs = {row["name"]: row for row in helper["exchanges"] if row["type"] == "technosphere"}
    assert "Disposal, internal combustion engine, for passenger car" not in inputs
    assert "Hot rolling, steel" not in inputs
    assert "Disposal, plastics, mixture, 15.3% water, to municipal incineration" in inputs
    power = inputs["Electricity, low voltage, production ENTSO-E, at grid"]
    assert (power["unit"], power["amount"]) == ("kilowatt hour", pytest.approx(0.645))
    assert sum(", burned in " in name for name in inputs) == 3
    assert sum(row["type"] == "biosphere" for row in helper["exchanges"]) == 7


def test_clic_indium_at_factory_gate_keeps_native_recovery_and_refining():
    source = {**rule("bp-6ac6d9e46e4add00")["source"], "type": "technosphere", "amount": 2}
    result = execute_background_migration(
        foreground(source), TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert (parent["exchanges"][1]["name"], parent["exchanges"][1]["amount"]) == (helper["name"], 2)
    assert (helper["reference product"], helper["unit"]) == ("indium", "kilogram")
    inputs = {row["name"] for row in helper["exchanges"] if row["type"] == "technosphere"}
    assert "Leaching residues, indium rich, from zinc circuit, at smelter" in inputs
    assert "Sulphuric acid, liquid, at plant" in inputs
    assert "Electricity, medium voltage, production ENTSO-E, at grid" in inputs
    assert all(not name.startswith("Transport,") for name in inputs)
    assert sum(row["type"] == "biosphere" for row in helper["exchanges"]) == 3


@pytest.mark.parametrize(
    "rule_id,treatment,road_tkm",
    [
        ("bp-0930282b4ba7e381", "Disposal, inert waste, 5% water, to construction waste landfill", 0.04),
        ("bp-e0c46eb6a6d0891b", "Disposal, hazardous waste, 25% water, to hazardous waste incineration", 0.1),
    ],
)
def test_clic_waste_market_retains_gate_treatment_and_adds_collection(rule_id, treatment, road_tkm):
    source = {**rule(rule_id)["source"], "type": "technosphere", "amount": -2}
    result = execute_background_migration(
        foreground(source), TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert (parent["exchanges"][1]["name"], parent["exchanges"][1]["amount"]) == (helper["name"], 2)
    assert helper["unit"] == "kilogram"
    assert [
        (row["name"], row["unit"], row["amount"]) for row in helper["exchanges"] if row["type"] == "technosphere"
    ] == [
        (treatment, "kilogram", 1),
        (
            "Transport, freight, lorry, diesel, 26t gross weight, 2020, EURO-VI, regional delivery",
            "ton kilometer",
            pytest.approx(road_tkm),
        ),
    ]


def test_electronics_plastic_markets_share_the_collected_incineration_recipe():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    owners = []
    for rule_id in ("bp-ab1d27770658d83e", "bp-00d0820dc5481d5d"):
        scope = decisions[rule_id]["foregrounds"][0]
        identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
        owners.append(
            {
                **identity,
                "code": scope["code"],
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {**rule(rule_id)["source"], "type": "technosphere", "amount": -2},
                ],
            }
        )
    document = InventoryDocument(data=owners, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    swiss, rest_of_world, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-delivered-electronics-plastic-incineration"
    assert helper["unit"] == "kilogram"
    for converted in (swiss, rest_of_world):
        link = converted["exchanges"][1]
        assert (link["input"][1], link["amount"]) == (helper["code"], 2)
    assert [
        (row["name"], row["unit"], row["amount"]) for row in helper["exchanges"] if row["type"] == "technosphere"
    ] == [
        ("Disposal, plastic, industr. electronics, 15.3% water, to municipal incineration", "kilogram", 1),
        ("Transport, freight, lorry, 16t-32t gross weight, fleet average", "ton kilometer", pytest.approx(0.04)),
        ("Transport, freight, rail, electricity with shunting", "ton kilometer", pytest.approx(0.01)),
    ]


def test_clic_calcination_heat_uses_one_boiler_helper_for_all_regional_links():
    rule_ids = (
        "bp-207b8e01fe8215d9",
        "bp-6090afc7cd04780d",
        "bp-bf37a92c9bddc951",
        "bp-8d97c1ff3a07888a",
        "bp-f3dbd40614da11b9",
        "bp-b2ed5697620a295b",
        "bp-c9ba296ec8070b04",
    )
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    (scope,) = decisions[rule_ids[0]]["foregrounds"]
    fields = ("name", "reference product", "location", "unit")
    identity = dict(zip(fields, scope["identity"], strict=True))
    demands = [
        {**rule(rule_id)["source"], "type": "technosphere", "amount": amount}
        for amount, rule_id in enumerate(rule_ids, start=1)
    ]
    owner = {
        **identity,
        "code": scope["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, *demands],
    }
    document = foreground().replace(data=[owner])
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)

    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-blast-furnace-gas-useful-heat"
    assert [(e["input"][1], e["amount"]) for e in parent["exchanges"][1:]] == [
        (helper["code"], e["amount"]) for e in demands
    ]
    production, combustion = helper["exchanges"]
    assert (production["amount"], production["unit"]) == (1, "megajoule")
    assert (combustion["name"], combustion["location"], combustion["unit"]) == (
        "Blast furnace gas, burned in power plant",
        "RER",
        "megajoule",
    )
    assert combustion["amount"] == pytest.approx(1 / 0.9093)
    assert document.data == [owner]

    outside = document.replace(data=[{**owner, "code": "unreviewed-heat-consumer"}])
    denied = execute_background_migration(outside, TARGET, provider, policy)
    assert not denied.succeeded and denied.value is outside
    assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in denied.report.issues)


def test_clic_delivered_polycarbonate_uses_public_european_freight():
    source = {**rule("bp-138223cb80deb0c1")["source"], "type": "technosphere", "amount": 2}
    result = execute_background_migration(
        foreground(source), TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    dataset, helper = result.value.data
    assert dataset["exchanges"][1]["amount"] == 2
    production, resin, road, rail, barge = helper["exchanges"]
    assert (production["amount"], production["unit"]) == (1, "kilogram")
    assert (resin["name"], resin["amount"], resin["unit"]) == ("Polycarbonate, at plant", 1, "kilogram")
    assert [(edge["location"], edge["unit"]) for edge in (road, rail, barge)] == [("RER", "ton kilometer")] * 3
    assert "40t" in road["name"] and "EURO-IV" in road["name"]
    assert (rail["name"], barge["name"]) == ("Transport, freight, rail", "Transport, barge")
    assert [edge["amount"] for edge in (road, rail, barge)] == pytest.approx([0.13, 0.24, 0.27])


@pytest.mark.parametrize(
    "rule_id,provider,provider_region,freight",
    [
        ("bp-2db59faccae4349c", "Oxygen, liquid, at plant", "RER", [("lorry", "RER", 0.0844)]),
        ("bp-412f090ea47af121", "Nitrogen, liquid, at plant", "RER", [("lorry", "RER", 0.0844)]),
        (
            "bp-4c36ad8aa71acca8",
            "Ammonium carbonate, at plant",
            "RER",
            [("lorry", "RER", 0.13), ("rail", "RER", 0.24), ("barge", "RER", 0.27)],
        ),
        (
            "bp-91b9cff76b3562bb",
            "Hydrochloric acid, 30% in H2O, at plant",
            "RER",
            [("lorry", "RER", 0.13 / 0.30), ("rail", "RER", 0.24 / 0.30), ("barge", "RER", 0.27 / 0.30)],
        ),
        (
            "bp-3e953694d9531d69",
            "Phenolic resin, at plant",
            "RER",
            [("lorry", "RER", 0.13), ("rail", "RER", 0.24), ("barge", "RER", 0.27)],
        ),
        (
            "bp-94f9ffb79fa50fa3",
            "Ethylene glycol, at plant",
            "RER",
            [("lorry", "RER", 0.13), ("rail", "RER", 0.24), ("barge", "RER", 0.27)],
        ),
        ("bp-bb4f40528bc8819a", "Quicklime, milled, packed, at plant", "CH", [("lorry", "RER", 0.2)]),
        (
            "bp-0028acc612584b3f",
            "Glass fibre, at plant",
            "RER",
            [("lorry", "RER", 1.823), ("ship", "OCE", 0.155)],
        ),
    ],
)
def test_clic_delivered_materials_add_only_published_freight(rule_id, provider, provider_region, freight):
    source = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
    result = execute_background_migration(
        foreground(source), TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert parent["exchanges"][1]["name"] == helper["name"]
    assert (parent["exchanges"][1]["amount"], parent["exchanges"][1]["unit"]) == (2, "kilogram")
    production, material, *legs = helper["exchanges"]
    assert (production["type"], production["unit"], production["amount"]) == ("production", "kilogram", 1)
    assert (material["name"], material["location"], material["unit"], material["amount"]) == (
        provider,
        provider_region,
        "kilogram",
        1,
    )
    assert len(legs) == len(freight)
    for exchange, (mode, region, tonne_kilometres) in zip(legs, freight):
        assert mode in exchange["name"]
        assert (exchange["location"], exchange["unit"], exchange["amount"]) == (
            region,
            "ton kilometer",
            pytest.approx(tonne_kilometres),
        )


@pytest.mark.parametrize(
    "rule_id,product,producer_mix,ocean_distance",
    [
        (
            "bp-9caeb1b3bd66b612",
            "steel, low-alloyed",
            {
                "Steel, converter, low-alloyed, at plant": 69.4 / 99.7,
                "Steel, electric, un- and low-alloyed, at plant": 30.3 / 99.7,
            },
            12206,
        ),
        (
            "bp-4529f104ab14ba19",
            "steel, chromium steel 18/8",
            {"Steel, electric, chromium steel 18/8, at plant": 1},
            18550,
        ),
    ],
)
def test_clic_delivered_cast_steel_preserves_the_pre_rolling_product(rule_id, product, producer_mix, ocean_distance):
    source = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
    result = execute_background_migration(
        foreground(source), TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    dataset, helper = result.value.data
    assert (dataset["exchanges"][1]["reference product"], dataset["exchanges"][1]["amount"]) == (product, 2)
    inputs = [edge for edge in helper["exchanges"] if edge["type"] == "technosphere"]
    assert {edge["name"]: edge["amount"] for edge in inputs if edge["unit"] == "kilogram"} == pytest.approx(
        producer_mix
    )
    assert {edge["name"]: edge["amount"] for edge in inputs if edge["unit"] == "ton kilometer"} == pytest.approx(
        {
            "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul": 0.13,
            "Transport, freight, rail": 0.24,
            "Transport, barge": 0.27,
            "Transport, transoceanic freight ship": (71.2 / 1848.9) * ocean_distance / 1000,
        }
    )
    assert not any("rolling" in edge["name"].lower() for edge in inputs)


def test_clic_hot_rolling_keeps_existing_steel_and_uses_the_global_grid():
    supplier = {**rule("bp-994b29a3344cd4b0")["source"], "type": "technosphere"}
    original = foreground({**supplier, "amount": 2}, {**supplier, "amount": -1})
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    dataset, helper = result.value.data
    assert [edge["amount"] for edge in dataset["exchanges"][1:]] == [2, -1]
    assert all(edge["name"] == helper["name"] for edge in dataset["exchanges"][1:])
    inputs = [edge for edge in helper["exchanges"] if edge["type"] == "technosphere"]
    (electricity,) = [edge for edge in inputs if edge["unit"] == "kilowatt hour"]
    assert (electricity["name"], electricity["location"], electricity["amount"]) == (
        "Electricity, medium voltage, at grid",
        "GLO",
        pytest.approx(0.14),
    )
    (steel,) = [edge for edge in inputs if edge["name"].startswith("Steel,")]
    assert steel["amount"] == pytest.approx(0.05)
    assert len([edge for edge in helper["exchanges"] if edge["type"] == "biosphere"]) == 33
    assert any("basic oxygen furnace wastes" in edge["name"].lower() for edge in inputs)
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_approved"]
    assert "unexplained row" in finding.message


def test_clic_plant_gate_shredding_removes_native_incoming_freight():
    source = {**rule("bp-f743734fc76a50a2")["source"], "type": "technosphere", "amount": -2}
    result = execute_background_migration(
        foreground(source), TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    dataset, helper = result.value.data
    assert dataset["exchanges"][1]["amount"] == 2
    assert {exchange["name"] for exchange in helper["exchanges"] if exchange["type"] == "technosphere"} == {
        "Electricity, medium voltage, at grid",
        "Mechanical treatment plant, WEEE scrap",
    }
    emissions = [exchange for exchange in helper["exchanges"] if exchange["type"] == "biosphere"]
    assert len(emissions) == 16 and any(exchange["uncertainty type"] == 2 for exchange in emissions)


def test_us_silicon_conversion_uses_the_foregrounds_own_silica_sand():
    rule_id = "bp-e0eefd00fba9a900"
    scope = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    sand = {"name": "Prepared silica sand", "reference product": "silica sand", "location": "US", "unit": "kilogram"}
    conversion = {**rule(rule_id)["source"], "type": "technosphere", "amount": 1}
    separate_sand = {**sand, "type": "technosphere", "amount": 2.87}
    datasets = [
        {
            **identity,
            "code": scope["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, conversion, separate_sand],
        },
        {**sand, "code": "prepared-sand", "exchanges": [{**sand, "type": "production", "amount": 1}]},
    ]
    document = InventoryDocument(data=datasets, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN),
    )
    assert result.succeeded, result.report.to_json()
    parent, _, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-us-metallurgical-silicon-conversion"
    assert parent["exchanges"][1]["amount"] == 1 and parent["exchanges"][1]["name"] == helper["name"]
    assert parent["exchanges"][2]["amount"] == 2.87 and parent["exchanges"][2]["name"] == sand["name"]
    demands = [exchange for exchange in helper["exchanges"] if exchange["type"] == "technosphere"]
    assert not any("silica sand" in exchange["name"].lower() for exchange in demands)
    (power,) = [exchange for exchange in demands if exchange["unit"] == "kilowatt hour"]
    assert power["location"] == "US"
    assert document.data == datasets


@pytest.mark.parametrize("loss_policy,severity", [(PolicyAction.ERROR, "error"), (PolicyAction.WARN, "warning")])
def test_indian_low_voltage_grid_review_preserves_the_information_loss_policy(loss_policy, severity):
    selected = rule("bp-e4dd09ea226f26b8")["source"]
    original = foreground({**selected, "type": "technosphere", "amount": 2})
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=loss_policy)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    (quality,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_approved"]
    assert quality.details["confidence"] == "medium"
    assert "1.26 and 1.14 kWh of generation" in quality.message
    (loss,) = [issue for issue in result.report.issues if issue.code == "migration.technosphere_information_loss"]
    assert loss.severity.value == severity
    if loss_policy == PolicyAction.ERROR:
        assert not result.succeeded and result.value is original and not result.report.changes
    else:
        assert result.succeeded, result.report.to_json()
        exchange = result.value.data[0]["exchanges"][1]
        assert (exchange["name"], exchange["location"], exchange["amount"]) == (
            "Electricity, low voltage, at grid",
            "IN",
            2,
        )


def test_specific_power_and_small_heat_matches_do_not_authorize_unmatched_chp_or_regional_boilers():
    rows = {
        "bp-5eeae2b55c031bc0": ("Electricity, oil, at power plant", "HR", "kilowatt hour", 2),
        "bp-1db69b37cfd27b8f": ("Heat, natural gas, at boiler condensing modulating 15kW", "CH", "megajoule", 3),
    }
    exchanges = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount} for key, (_, _, _, amount) in rows.items()
    ]
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    valid = foreground(*exchanges)
    result = execute_background_migration(valid, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == list(
        rows.values()
    )

    rejected = ("bp-4492683215bab7b8", "bp-1e508258af6e002c", "bp-d3b9df1ba0c7891d")
    mixed = foreground(*exchanges, *({**rule(key)["source"], "type": "technosphere", "amount": 4} for key in rejected))
    before = deepcopy(mixed.data)
    result = execute_background_migration(mixed, TARGET, provider, policy)
    assert not result.succeeded and result.value is mixed and not result.report.changes
    assert mixed.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_collected_wastewater_approval_does_not_extend_to_a_plant_gate_input():
    selected = rule("bp-6e699f471d6610bd")["source"]
    original = foreground({**selected, "type": "technosphere", "amount": -2})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == "reject"
    assert "add collection infrastructure to a plant-only service" in finding.message


def test_cell_casing_wastewater_preserves_volume_at_the_treatment_plant_inlet():
    rule_id = "bp-92c3a22d2bbc21c1"
    (scope,) = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    release = {**rule(rule_id)["source"], "type": "technosphere", "amount": -0.25}
    document = foreground(release).replace(
        data=[
            {
                **identity,
                "code": scope["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, release],
            }
        ]
    )
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)

    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    parent, helper = result.value.data
    assert parent["exchanges"][1]["name"] == helper["name"]
    assert parent["exchanges"][1]["amount"] == 0.25
    assert document.data[0]["exchanges"][1]["amount"] == -0.25
    assert {row["name"]: row["amount"] for row in helper["exchanges"] if row["type"] == "technosphere"} == {
        "Treatment, sewage, to wastewater treatment, class 1": 1,
        "Sewer grid, class 1": -1.2376e-7,
    }
    outside_scope = execute_background_migration(foreground(release), TARGET, provider, policy)
    assert not outside_scope.succeeded


@pytest.mark.parametrize(
    "rule_id,amount,target_name",
    [
        ("bp-a8996f03a32e19f9", -2, "Treatment, PV cell production effluent, to wastewater treatment, class 3"),
        ("bp-d392348c14cc7702", -2, "Disposal, raw sewage sludge, to municipal incineration"),
        ("bp-f1047c6df79b088d", -2, "Disposal, air filter, in exhaust air valve"),
        ("bp-711e58d0ee480768", -2, "Disposal, air filter, decentralized unit, 180-250 m3/h"),
        ("bp-ac85c3f7672a1782", -2, "Disposal, air filter, central unit, 600 m3/h"),
        *[
            (rule_id, -2, "Disposal, polyethylene/polypropylene products, to municipal waste incineration")
            for rule_id in ("bp-03cd21c7d2be2251", "bp-1493d8d1ad27d758", "bp-9a762d7528ffbe77")
        ],
    ],
)
def test_reviewed_swiss_waste_links_keep_the_native_service(rule_id, amount, target_name):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": amount})
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    exchange = dataset["exchanges"][1]
    assert (exchange["name"], exchange["location"], exchange["amount"]) == (target_name, "CH", 2)


@pytest.mark.parametrize("amount", [-2.25, 2.25])
def test_polyethylene_plant_gate_does_not_add_collection(amount):
    original = foreground(
        {**rule("bp-1ba0dd702446ea85")["source"], "type": "technosphere", "amount": amount, "formula": "waste"}
    )
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    exchange = dataset["exchanges"][1]
    target = "Disposal, polyethylene, 0.4% water, to municipal incineration"
    assert (exchange["name"], exchange["reference product"], exchange["location"], exchange["unit"]) == (
        target,
        target,
        "CH",
        "kilogram",
    )
    assert exchange["amount"] == -amount
    assert exchange["formula"] == "(waste) * (-1.0)"
    assert original.data == before


@pytest.mark.parametrize(
    "rule_id",
    ["bp-0038b5d066fb4f32", "bp-198b12de22060b5d", "bp-74d4a6c4e9caca9a", "bp-7bb7ed8c78c01590", "bp-c43ee7a32eeb8779"],
)
def test_polyethylene_collection_market_rejects_the_all_incineration_proxy(rule_id):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -2.25})
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is original and original.data == before
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "reject"
        for issue in result.report.issues
    )


def test_regional_plastic_waste_rejects_old_unmanaged_treatment_helpers():
    rejected = (
        "bp-20df5c0541132169",
        "bp-5d6e731d676c98e3",
        "bp-5c0fcf7e0090f21a",
        "bp-01b5e3ad5dc11b83",
        "bp-d8bca8057339039b",
        "bp-4c5bb65d71dbbba8",
        "bp-eb39ba92cbbf2b8c",
        "bp-66536370bbd63054",
        "bp-3c8a7c64f2d53850",
        "bp-136f863d5593674a",
        "bp-d093e99633f0e56d",
        "bp-722c7189186ba89f",
        "bp-d73471e2bf8511ba",
    )
    document = foreground(*({**rule(k)["source"], "type": "technosphere", "amount": -2.25} for k in rejected))
    before = deepcopy(document.data)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is document and document.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_legacy_glass_and_ready_mix_markets_do_not_reuse_old_regional_recipes():
    glass = (
        "bp-31ac9406c0c4a96b",
        "bp-783b6a217b6be465",
        "bp-83f75651eb0ac89d",
        "bp-0bc0bfd91c107b89",
        "bp-02e192048b8bcd1a",
        "bp-d10bb437e67418c5",
    )
    concrete = (
        "bp-a578aa9b9a8e4a7b",
        "bp-75e4960f6918d019",
        "bp-bdee08670ea583a0",
        "bp-0b6d5ab1f2786ae4",
        "bp-c8b7333fe3c890eb",
        "bp-453f35f6f692ebf8",
    )
    document = foreground(
        *({**rule(k)["source"], "type": "technosphere", "amount": -2.25} for k in glass),
        *({**rule(k)["source"], "type": "technosphere", "amount": 2.25} for k in concrete),
    )
    before = deepcopy(document.data)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is document and document.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys((*glass, *concrete), "reject")


def test_glass_supply_waste_markets_do_not_fall_back_to_swiss_incineration():
    rejected = ("bp-5b15ccb16041770d", "bp-2c2bc6ea684a72c4")
    document = foreground(*({**rule(k)["source"], "type": "technosphere", "amount": -2.25} for k in rejected))
    before = deepcopy(document.data)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is document and document.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


@pytest.mark.parametrize(
    "rule_id,target",
    [
        ("bp-19ac4a42313c92b9", "Disposal, glass, 0% water, to municipal incineration"),
        ("bp-032568045f46593e", "Disposal, polystyrene, 0.2% water, to municipal incineration"),
    ],
)
def test_glass_and_polystyrene_plant_gate_replacements_do_not_add_collection(rule_id, target):
    document = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -2.25})
    before = deepcopy(document.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)

    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    (dataset,) = result.value.data
    x = dataset["exchanges"][1]
    assert (x["name"], x["reference product"], x["location"], x["unit"], x["amount"]) == (
        target,
        target,
        "CH",
        "kilogram",
        2.25,
    )
    assert document.data == before


def test_unresolved_recipe_rejection_is_bound_to_the_reviewed_graph():
    rule_id = "bp-20df5c0541132169"
    resource = load_uvek_technosphere_resource()
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    identity = tuple(decision["witnesses"]["source"]["identity"])
    candidates = uvek_quality.reviewed_candidates(resource, UVEK_IMPORT_SOURCE)[identity]
    ((_, candidate),) = candidates
    assert candidate["reference_flow_sign_review"]["status"] == "unresolved"
    recipe_id = candidate["target"]["recipe_ref"]
    recipe = resource["recipes"][recipe_id]
    dependency_id = next(x["recipe"] for x in recipe["inputs"] if "recipe" in x)
    dependency = resource["recipes"][dependency_id]

    def disposition(crosswalk, review):
        return uvek_quality.supplier_review(
            crosswalk, candidates, {rule_id: review}, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
        )[0]

    assert disposition(resource, decision) == "reject"
    assert disposition(resource, {**decision, "disposition": "keep"}) == "unresolved"
    changed = {**resource, "recipes": {**resource["recipes"], dependency_id: {**dependency, "rationale": "changed"}}}
    assert disposition(changed, decision) == "unresolved"


def test_paint_waste_rejects_incomplete_treatment_or_collection():
    rejected = (
        "bp-0c264e6bd189224c",  # Market, paint on wood, RoW
        "bp-2a177799111a2f67",  # Sorting, emulsion paint on wall
        "bp-7e7d5ea6fd81cb27",  # Sorting, paint on wall
        "bp-9a02ab84f7254326",  # Collection, paint on wood
        "bp-a6140346a8679b58",  # Market, emulsion paint on wood, GLO
        "bp-ae200cbd8e02092c",  # Collection, emulsion paint on wood
        "bp-ae9c36a093a28426",  # Collection, emulsion paint on wall
        "bp-b85f1fa9e26bb841",  # Collection, paint on metal
        "bp-e2b5d53345c1d06c",  # Collection, paint on wall
        "bp-f6a9c031cbf437d5",  # Delivered Swiss paint-on-wood market
        "bp-237ca28caf78bdd8",  # Global separated emulsion paint market
        "bp-d99294ec3a9982d6",  # Swiss waste paint market
        "bp-5c44ff7c10e3c5ad",  # European waste paint market
        "bp-609380b7421120ca",  # Rest-of-world waste paint market
        "bp-a479d4db4a109948",  # Swiss paint-on-metal market
        "bp-f89c94deef675ba1",  # Rest-of-world paint-on-metal market
        "bp-e5ba10684d03b234",  # Municipal incineration with fly ash extraction
        "bp-fffb200dd8fab669",  # Swiss emulsion paint market
        "bp-1683956bbe9d0e23",  # European emulsion paint market
        "bp-293cd29e8fdc5173",  # Rest-of-world emulsion paint market
    )
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -2.25} for key in rejected))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is original and original.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_paint_waste_preserves_reviewed_collection_and_plant_services():
    approved = {
        "bp-ef3571da4bfdef11": "Disposal, building, paint on wood, to final disposal",
        "bp-c47ed71e5b86aa18": "Disposal, paint, 0% water, to municipal incineration",
        "bp-2f0f864f1e8c4135": "Disposal, building, paint on metal, to sorting plant",
        "bp-cc3516074957a931": "Disposal, building, paint on metal, to final disposal",
        "bp-3dc68a9f75e39b44": "Disposal, paint remains, 0% water, to hazardous waste incineration",
    }
    document = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -2.25} for key in approved))
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    assert [(row["name"], row["location"], row["amount"]) for row in dataset["exchanges"][1:]] == [
        (name, "CH", 2.25) for name in approved.values()
    ]


@pytest.mark.parametrize(
    "rule_id",
    [
        "bp-140ec11a2249df32",
        "bp-51adc5c6e5d5b0e1",
        "bp-6f79ff8bef49a0d2",
        "bp-b4d73203212ff378",
        "bp-cd57bbd32a0407b9",
        "bp-ced701233b64696a",
    ],
)
def test_legacy_generic_municipal_incineration_preserves_wet_mass(rule_id):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -2.25})
    before = deepcopy(original.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)

    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    exchange = dataset["exchanges"][1]
    target = "Disposal, municipal solid waste, 22.9% water, to municipal incineration"
    assert (exchange["name"], exchange["reference product"], exchange["location"], exchange["unit"]) == (
        target,
        target,
        "CH",
        "kilogram",
    )
    assert exchange["amount"] == 2.25 and original.data == before


def test_municipal_incineration_proxy_does_not_apply_to_a_country_specific_waste_mix():
    rule_id = "bp-0cffc82bfb1bb536"
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -2.25})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is original
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "reject"
        for issue in result.report.issues
    )


@pytest.mark.parametrize(
    "rule_id,target",
    [
        ("bp-0db6aa410cffeb5e", "xx Disposal, ventilation equipment, GE 250 RH"),
        ("bp-1832000bf1ffd0cc", "Disposal, ventilation equipment, KWLC 1200"),
        ("bp-784d586f7bf1f49b", "Disposal, ventilation equipment, KWL 250"),
        ("bp-91a2c6a00d8c591b", "xx Disposal, ventilation equipment, Twl-700"),
        ("bp-a5610f50694bf488", "xx Disposal, ventilation equipment, Avent E 97"),
    ],
)
def test_swiss_ventilation_disposal_uses_the_complete_native_unit_without_a_helper(rule_id, target):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -2.25})
    before = deepcopy(original.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)

    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    (dataset,) = result.value.data
    exchange = dataset["exchanges"][1]
    assert (exchange["name"], exchange["reference product"], exchange["location"], exchange["unit"]) == (
        target,
        target,
        "CH",
        "unit",
    )
    assert exchange["amount"] == 2.25 and original.data == before


@pytest.mark.parametrize("rule_id", ["bp-cd06a28b237b68b3", "bp-d156a5640ea1e214"])
def test_swiss_ventilation_disposal_does_not_authorize_other_recycling_or_market_routes(rule_id):
    original = foreground({**rule(rule_id)["source"], "type": "technosphere", "amount": -2.25})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is original
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "reject"
        for issue in result.report.issues
    )


def test_electronics_waste_does_not_add_or_omit_collection_and_residue_handling():
    rejected = {
        "bp-16f9910ae1967f6d": -1.5,  # Whole LCD market, not an already separated module
        "bp-65f7d966b559c9de": -2.0,  # Laser printer dismantling after collection
        "bp-3fb6e65d23f53d00": -1.0,  # Central ventilation control and wiring market
        "bp-c77c27d0d2b113d2": -1.0,  # Decentralized ventilation control and wiring market
    }
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, amount in rejected.items())
    )
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is original and original.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_electronics_waste_keeps_reviewed_separate_treatment_services():
    approved = {
        "bp-7189d06f1ba75fe7": "Disposal, control and wiring, central unit",
        "bp-18fb0bf13ca866e3": "Disposal, control and wiring, decentralized unit",
        "bp-7b484c8113457ef2": "Disposal, LCD module,  to municipal waste incineration",
    }
    document = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -1.5} for key in approved))
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    (dataset,) = result.value.data
    assert [(row["name"], row["amount"]) for row in dataset["exchanges"][1:]] == [
        (name, 1.5) for name in approved.values()
    ]


def test_refrigerant_service_helpers_cannot_drop_delivery_to_hazardous_incineration():
    rejected = (
        "bp-22e9c0902bc32f0c",  # R134a market
        "bp-37185dbc0fcf06e6",  # Perfluoropentane market
        "bp-3a0f6aff26a8062e",  # R600a destruction
        "bp-47b08362e72fc41d",  # R134a destruction
        "bp-570cdf43acf42ace",  # R12 destruction
        "bp-758d27a4d2c59b28",  # R600a market
        "bp-be911e9790050612",  # R12 market
        "bp-d48643116cb3d554",  # Spent perfluoropentane treatment
        "bp-f37e6fa2b3a8da1d",  # R134a reclamation service with residue
    )
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -1.5} for key in rejected))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is original and original.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_refrigerant_waste_review_keeps_venting_and_hazardous_incinerator_gate():
    venting = {**rule("bp-bab8ba15060ba0b0")["source"], "type": "technosphere", "amount": -1.5}
    incineration = {**rule("bp-18fbb2d55499483e")["source"], "type": "technosphere", "amount": -2.0}
    original = foreground(venting, incineration)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    parent, helper = result.value.data
    first, second = parent["exchanges"][1:]
    assert (first["name"], first["amount"]) == (helper["name"], 1.5)
    assert (second["name"], second["amount"]) == (
        "Disposal, hazardous waste, 25% water, to hazardous waste incineration",
        2.0,
    )
    assert not any(row["type"] == "technosphere" for row in helper["exchanges"])


@pytest.mark.parametrize(
    "rule_id,target_name,location,unit",
    [
        ("bp-cd714cd64a0028f4", "Textile, woven cotton, at plant", "GLO", "kilogram"),
        ("bp-3020d60243d1ef3b", "Yarn, kenaf, at plant", "IN", "kilogram"),
        ("bp-a35c60e98ef348cd", "xx Heat, air-water heat pump 10kW, at heat radiator", "CH", "megajoule"),
        ("bp-91ca45f92d0ee970", "Ventilation system, central, 1 x 720 m3/h, PE ducts, with GHE", "CH", "unit"),
        ("bp-f06b84c4a5b9ff28", "xx Window frame, plastic (PVC), U=1.6 W/m2K, at plant", "RER", "square meter"),
        ("bp-7e935c2b6f6851d6", "Limestone, milled, packed, at plant", "CH", "kilogram"),
        ("bp-64dd0ce5e42a50ef", "Hard coal supply mix", "AT", "kilogram"),
        ("bp-1affbed95eb7886f", "Solar collector factory", "RER", "unit"),
        ("bp-6e623cba8664f23c", "Transport, passenger coach, fleet average", "CH", "person-kilometer"),
        (
            "bp-8efcde73f22f12c7",
            "Transport, passenger bus, battery electric - battery-equipped trolleybus, fleet average",
            "CH",
            "person-kilometer",
        ),
        (
            "bp-e67dca709feb42e8",
            "Selective coating, aluminium sheet, nickel pigmented aluminium oxide",
            "SK",
            "square meter",
        ),
        ("bp-23f747f6dfa803a1", "Heat, natural gas, at CHP power plant", "AT", "megajoule"),
        ("bp-fe52bc754d9a2207", "Transport, passenger car, diesel, Large, 2003, EURO-3", "RER", "kilometer"),
        ("bp-bd0391ab903e644f", "Electricity from waste, at municipal waste incineration plant", "CH", "kilowatt hour"),
        ("bp-d18055967858900a", "Heat from waste, at municipal waste incineration plant", "CH", "megajoule"),
        ("bp-4460a6ac3f5e4c5c", "Polypropylene, granulate, at plant", "RER", "kilogram"),
        ("bp-e7d2c2cbd99a3a86", "Polyethylene terephthalate, granulate, bottle grade, at plant", "RER", "kilogram"),
        ("bp-48a75853414a7d9f", "Aluminium oxide, at plant", "RER", "kilogram"),
        ("bp-abec815d7f125535", "Water supply network", "CH", "kilometer"),
        ("bp-b74fcabe43dda1b4", "Electricity, low voltage, at grid", "CA", "kilowatt hour"),
        ("bp-3f45fa073edba76d", "CEM II, A cement, at plant", "CH", "kilogram"),
        ("bp-1f3253a7a5bd8588", "Aluminium collector foil production, for Li-ion battery", "GLO", "kilogram"),
        ("bp-1935aaa0eb4f538a", "Potato planting", "CH", "hectare"),
        ("bp-20609438e2f4ccc3", "Warming, hot impact extrusion, steel", "RER", "kilogram"),
        ("bp-01b145c2a209553b", "Deformation stroke, hot impact extrusion, steel", "RER", "kilogram"),
        ("bp-fd67a295d2e5cb8e", "Surface treatment, cold impact extrusion, aluminium", "RER", "kilogram"),
        ("bp-934c7eda94252969", "Ethylene carbonate, at plant", "CN", "kilogram"),
        ("bp-c91d55c954ef320c", "Vinyl chloride, at plant", "RER", "kilogram"),
        ("bp-6dc68dfb4f3d7f01", "Diesel, at refinery", "CH", "kilogram"),
        ("bp-c9d4f8f6b7496ffb", "Liquefied petroleum gas, at service station", "CH", "kilogram"),
        ("bp-3cddb6b1e932b69e", "Ethylene, average, at plant", "RER", "kilogram"),
        ("bp-d5e65ec9a5abca4e", "Ethylene oxide, at plant", "RER", "kilogram"),
        ("bp-af24bec618befedb", "Ethylene glycol, at plant", "RER", "kilogram"),
        ("bp-34f7b4af26714213", "Injection moulding", "RER", "kilogram"),
        ("bp-7e5fcabe5aabe23c", "Extrusion, plastic film", "RER", "kilogram"),
        ("bp-af19fe0c64df082a", "Fleece production, polyethylene terephthalate", "RER", "kilogram"),
        ("bp-b617e6dc15a74399", "Polyethylene terephthalate, granulate, amorphous, at plant", "RER", "kilogram"),
        ("bp-6011be64f76c4c32", "Ammonium chloride, at plant", "GLO", "kilogram"),
        ("bp-0bfec4917b0b2ddd", "Sulphuric acid from viscose production, at plant", "GLO", "kilogram"),
        (
            "bp-ccad2da3dc456b0c",
            "Diesel, burned in diesel-electric generating set, at extraction site",
            "GLO",
            "megajoule",
        ),
        (
            "bp-5e7fba41b10421ab",
            "Transport, freight, lorry, diesel, 3.5t gross weight, 2010, EURO-V, long haul",
            "RER",
            "ton kilometer",
        ),
        (
            "bp-2a96e0a6cafa7c9c",
            "Transport, freight, lorry, diesel, 32t gross weight, 2010, EURO-V, long haul",
            "RER",
            "ton kilometer",
        ),
        (
            "bp-ff69d56618594d0b",
            "Transport, freight, lorry, diesel, 26t gross weight, 2020, EURO-VI, long haul",
            "RER",
            "ton kilometer",
        ),
        (
            "bp-f791c203d23b27e6",
            "Cleft timber, pine, sustainable forest management, measured as dry mass, at forest road",
            "DE",
            "kilogram",
        ),
        (
            "bp-50b43092d85ca34c",
            "Sawlog and veneer log, softwood, sustainable forest management, "
            "measured as solid wood under bark, at forest road",
            "CH",
            "cubic meter",
        ),
        ("bp-90ff3c07ff094a7e", "Wood chips, hardwood, wet, measured as dry mass, at sawmill", "CH", "kilogram"),
        ("bp-fad7aa0000514541", "Wood chips, softwood, wet, measured as dry mass, at sawmill", "CH", "kilogram"),
        ("bp-1da723c966aa6ec3", "Cleft timber, cork, measured as dry mass, at forest road", "PT", "kilogram"),
        ("bp-6ce1c706e559b2ce", "Cleft timber, cork, measured as dry mass, at forest road", "PT", "kilogram"),
        ("bp-88ccf42911fcb2b9", "xx Production of carton board boxes, gravure printing, at plant", "CH", "kilogram"),
        ("bp-8a44ccd206cf840b", "Paper, melamine impregnated, at plant", "RER", "kilogram"),
        ("bp-0acf2f0f474a210b", "Glued laminated timber, MUF adhesive, at plant", "CH", "cubic meter"),
        ("bp-3b80db5fdcfd93ab", "Nitric acid, 50% in H2O, at plant", "RER", "kilogram"),
        ("bp-d2870068e3b700cf", "Iron (III) chloride, 40% in H2O, at plant", "CH", "kilogram"),
        ("bp-0eefbf7bab2ed1dc", "Phosphoric acid, industrial grade, 85% in H2O, at plant", "RER", "kilogram"),
        ("bp-2ff70d462d91cd02", "Sodium hydroxide, 50% in H2O, membrane cell, at plant", "RER", "kilogram"),
        ("bp-786f4636915b638d", "Steam, for chemical processes, at plant", "RER", "kilogram"),
        ("bp-49c12a2d7c2735eb", "Heat, hard coal, at cogen, allocation exergy", "AT", "megajoule"),
        ("bp-ca1a6d8fa82f34fb", "Pea seed IP, at regional storehouse", "CH", "kilogram"),
        ("bp-ddf0508e7cbae779", "Rice, at farm", "US", "kilogram"),
        ("bp-11deac7301f78ec0", "xx Grass silage IP, at farm", "CH", "kilogram"),
        ("bp-d8c5fcee101bea77", "Planting", "CH", "hectare"),
        ("bp-6d8d1b53d4f1c630", "Agricultural machinery, tillage, production", "CH", "kilogram"),
        ("bp-c59bfbd96837264b", "Transport, aircraft, passenger, short-haul", "RER", "person-kilometer"),
        ("bp-3ac68658994a816b", "Transport, aircraft, freight, long-haul", "RER", "ton kilometer"),
        ("bp-d0c5cb9133b05937", "Cogen unit 160kWe, components for heat only", "RER", "unit"),
        (
            "bp-8b2189adc42645e8",
            "xx Cooling energy, natural gas, at cogen unit with absorption chiller 100 kW",
            "CH",
            "megajoule",
        ),
        (
            "bp-1c1fbf1e3b69004f",
            "Electricity, natural gas, at combined cycle plant, best technology",
            "RER",
            "kilowatt hour",
        ),
        ("bp-7ae968567bf836d4", "Methane, 96 vol.-%, from synthetic gas, wood, at plant", "CH", "cubic meter"),
        ("bp-232784cbb3751d27", "Natural gas, vented", "GLO", "cubic meter"),
        ("bp-af20f5d8cebb87e7", "Transport, natural gas, pipeline, long distance", "RER", "ton kilometer"),
        ("bp-ee0d15fa026418c2", "Refinery gas, burned in furnace", "CH", "megajoule"),
        ("bp-7881a1c501dadd9f", "Light fuel oil, at regional storage", "RER", "kilogram"),
        ("bp-3aa8d95fe2a59b6f", "Refinery", "RER", "unit"),
        (
            "bp-cfb19d8a48e3b922",
            "Hydrogen production, steam methane reforming of natural gas, 25 bar",
            "CH",
            "kilogram",
        ),
        ("bp-995678359050a18b", "Gold, at refinery", "AU", "kilogram"),
        ("bp-0929e55b740f4922", "Mischmetal, primary, at plant", "GLO", "kilogram"),
        ("bp-dd1b57ef796f2e09", "Silver, from combined metal production, at refinery", "SE", "kilogram"),
        ("bp-4b222656486755aa", "Silver, secondary, at precious metal refinery", "SE", "kilogram"),
        ("bp-d286db57d7e11ae7", "Uranium enrichment centrifuge plant", "CN", "unit"),
        ("bp-e9e5a78730389cbb", "Sawnwood, softwood, raw, at saw", "CH", "cubic meter"),
        ("bp-7729fce0e403e30b", "Methyl acetate, at plant", "RER", "kilogram"),
        ("bp-c6af650d652ce842", "Methanol, from biomass, at regional storage", "CH", "kilogram"),
        ("bp-6f76d1e21c4740da", "xx DDGS, from corn, at distillery", "US", "kilogram"),
        ("bp-2b48c67db8f27300", "xx Petrol, 5% vol. ethanol, from biomass, at service station", "CH", "kilogram"),
        ("bp-a36e3b95dccd3fc3", "Deep drawing, steel, 10000 kN press, automode operation", "RER", "kilogram"),
        (
            "bp-8393b999defc4ac9",
            "xx Methane, 96 vol-%, from biogas, from medium pressure network, at service station",
            "CH",
            "kilogram",
        ),
        ("bp-f6f155c08278042b", "SOFC fuel cell 125kWe, future", "CH", "unit"),
        ("bp-17ff3602011a4b01", "Polyvinylchloride, suspension polymerised, at plant", "RER", "kilogram"),
        ("bp-c6602ac6ac9ec6fc", "Lightweight concrete block, pumice, at plant", "DE", "kilogram"),
        ("bp-0133c85cdbde03f7", "Saw dust, production mix, wet, measured as dry mass, at sawmill", "CH", "kilogram"),
        ("bp-445489b905f62185", "Irrigation, sprinkler", "CH", "cubic meter"),
        ("bp-8523938761db41fa", "xx Green manure organic, until February", "CH", "hectare"),
        ("bp-1782a9d38ff7a876", "Assembly, generator and motor, cogen unit 160kWe", "RER", "unit"),
        ("bp-ffbf71e62e4d8a5e", "Photovoltaic panel, ribbon-Si, at plant", "RER", "square meter"),
        ("bp-6c594679860e5c25", "xxx Petrol, unleaded, at refinery", "CH", "kilogram"),
        ("bp-2ad4de174fe64611", "Sodium chlorate, powder, at plant", "RER", "kilogram"),
        ("bp-a63d71d2f1edf074", "Manual treatment plant, WEEE scrap", "GLO", "unit"),
        (
            "bp-28c153ae0b803b04",
            "Pipeline, natural gas, long distance, high capacity, offshore",
            "GLO",
            "kilometer",
        ),
        ("bp-fd137df844b7ee89", "Transmission network, electricity, high voltage", "CH", "kilometer"),
        ("bp-43950d543b8b5327", "Planting", "CH", "hectare"),
        ("bp-855e96a730ffa1dd", "Planting", "CH", "hectare"),
        ("bp-bf30e6595bc708a7", "Sowing", "CH", "hectare"),
        ("bp-c8934fe42eafc4e7", "Sowing", "CH", "hectare"),
        ("bp-4451693922cc2958", "Wheat organic, at feed mill", "CH", "kilogram"),
        ("bp-6324928fd2679a2c", "Wheat IP, at feed mill", "CH", "kilogram"),
        ("bp-99f290a7611e96b6", "Wheat IP, at feed mill", "CH", "kilogram"),
        ("bp-87e3e397c1d22f6a", "Grain maize IP, at feed mill", "CH", "kilogram"),
        ("bp-dad51f1ed98b584d", "Grain maize IP, at feed mill", "CH", "kilogram"),
        ("bp-8dc8e546e43f3c83", "Grain maize IP, at feed mill", "CH", "kilogram"),
        ("bp-7bc77a2367a75001", "Heat, mixed logs, at furnace 50kW", "CH", "megajoule"),
        ("bp-550eaa558abe7884", "Heat, mixed logs, at furnace 50kW", "CH", "megajoule"),
        ("bp-2655e3483021fa36", "Photovoltaic panel, single-Si, at plant", "RER", "square meter"),
        ("bp-576f7e2395394ee3", "Photovoltaic panel, single-Si, at plant", "RER", "square meter"),
        ("bp-5b8a8577d4201a28", "Photovoltaic panel, single-Si, at plant", "RER", "square meter"),
        ("bp-99d15e6c8c774cfb", "Photovoltaic panel, multi-Si, at plant", "RER", "square meter"),
        ("bp-8821fe6788881041", "Photovoltaic panel, multi-Si, at plant", "RER", "square meter"),
        ("bp-3d53a5543a357664", "Photovoltaic panel, multi-Si, at plant", "RER", "square meter"),
        ("bp-2528ceec9ef5882a", "Photovoltaic panel, a-Si, at plant", "US", "square meter"),
        ("bp-36325a7433195878", "Photovoltaic panel, a-Si, at plant", "US", "square meter"),
        *[
            (key, "Solar system, 12 m2 Cu flat plate collector, one-family house, combined system", "CH", "unit")
            for key in ("bp-9e6ccec59b497082", "bp-e70ca520a0fbc9d2", "bp-ef80180c0aba30a2")
        ],
        *[
            (rule_id, f"Electricity, nuclear, at power plant {technology} water reactor", loc, "kilowatt hour")
            for rule_id, technology, loc in (
                ("bp-8117384d902eaac5", "pressure", "FR"),
                ("bp-932a46769177b4c4", "pressure", "CH"),
                ("bp-7ee2b78246789b95", "boiling", "DE"),
            )
        ],
        ("bp-4591e06aab54c64b", "Maintenance, passenger car", "RER", "unit"),
        (
            "bp-9256dc1991c9a4a7",
            "Shavings, loose, hardwood, from planing, beam, u=10%, measured as dry mass, at planing machine",
            "CH",
            "kilogram",
        ),
    ],
)
def test_reviewed_supplier_keeps_location_and_quantity(rule_id, target_name, location, unit):
    supplier = rule(rule_id)["source"]
    original = foreground({**supplier, "type": "technosphere", "amount": 3.5})
    result = execute_background_migration(
        original,
        TARGET,
        PackageCatalogProvider(),
        MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=PolicyAction.WARN),
    )
    assert result.succeeded, result.report.to_json()
    exchange = result.value.data[0]["exchanges"][1]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        target_name,
        location,
        unit,
        3.5,
    )


def test_exact_ferrochromium_approval_survives_workbook_precision(tmp_path):
    rule_id = "bp-20d6cc6fceb46d84"
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    approval = next(row for row in decision["recipe_alternative"] if row["exchange_match"]["comment"] is None)
    (owner,) = approval["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    demand = {**rule(rule_id)["source"], **approval["exchange_match"], "type": "technosphere"}
    dataset = {
        **identity,
        "code": owner["code"],
        "comment": "Grade-430 steel workbook precision probe.",
        "exchanges": [production, demand],
    }
    context = InventoryContext(FormatProfile("brightway_excel"), SOURCE)
    path = BrightwayInventory.from_data([dataset], context=context).write_excel(tmp_path / "steel.xlsx")
    original = path.read_bytes()
    provider = PackageCatalogProvider()
    imported = BrightwayInventory.from_excel(path)
    rounded = imported.data[0]["exchanges"][1]["amount"]
    assert rounded != demand["amount"]

    migrated = imported.migrate_background(TARGET, catalog_provider=provider, policy=MigrationPolicy.permissive())
    parent, helper = migrated.data
    assert parent["exchanges"][1]["amount"] == rounded
    assert helper["brightpath_conversion"]["recipe_id"] == approval["recipe_id"]
    assert path.read_bytes() == original

    for demands in (
        [{**demand, "amount": rounded * 1.0001}],
        [{**demand, "amount": -rounded}],
        [{**demand, "amount": rounded, "comment": "different exchange"}],
        [demand, {**demand, "amount": rounded}],
    ):
        unreviewed = InventoryDocument(data=[{**dataset, "exchanges": [production, *demands]}], context=context)
        blocked = execute_background_migration(unreviewed, TARGET, provider, MigrationPolicy.permissive())
        assert not blocked.succeeded and blocked.value is unreviewed
        assert any(
            issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
            for issue in blocked.report.issues
        )


def test_swiss_silage_foreground_round_trips_through_excel(tmp_path):
    operations = {
        "bp-a24f8d50d87027d0": 0.8,  # mowing
        "bp-cd0f8d04a2d8f82f": 0.8,  # windrowing
        "bp-80ddd84dffbc647e": 14,  # baling and wrapping
    }
    original = foreground(
        *(
            {**rule(rule_id)["source"], "amount": amount, "type": "technosphere"}
            for rule_id, amount in operations.items()
        )
    )
    data = original.data
    data[0]["name"] = data[0]["exchanges"][0]["name"] = "Growing and baling silage, foreground"
    data[0]["comment"] = "Representative foreground for mowing, windrowing, and baling."
    original_path = tmp_path / "ecoinvent-silage.xlsx"
    converted_path = tmp_path / "uvek-silage.xlsx"
    BrightwayInventory.from_data(data, context=original.context).write_excel(original_path)
    source_bytes = original_path.read_bytes()
    converted = BrightwayInventory.from_excel(original_path).migrate_background(
        TARGET,
        catalog_provider=PackageCatalogProvider(),
        policy=MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN),
    )
    converted.write_excel(converted_path)
    reopened = BrightwayInventory.from_excel(converted_path)
    assert original_path.read_bytes() == source_bytes
    assert reopened.context.background == TARGET
    assert [(row["name"], row["unit"], row["amount"]) for row in reopened.data[0]["exchanges"][1:]] == [
        (rule(rule_id)["target"]["name"], rule(rule_id)["target"]["unit"], amount)
        for rule_id, amount in operations.items()
    ]


def test_foreground_with_cutoff_stock_and_freight_keeps_the_complete_helper_graph(tmp_path):
    rule_id = "bp-cd8dc6a127ecae94"
    scope = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    supplier = rule(rule_id)["source"]
    data = [
        {
            **identity,
            "code": scope["code"],
            "comment": "Reviewed delivered copper scrap, with its separate cut-off stock.",
            "exchanges": [
                {**identity, "amount": 1, "type": "production"},
                {**supplier, "amount": 4, "type": "technosphere"},
                {**supplier, "amount": 2, "type": "technosphere"},
            ],
        }
    ]
    inventory = BrightwayInventory.from_data(data, context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    converted = inventory.migrate_background(
        TARGET,
        catalog_provider=PackageCatalogProvider(),
        policy=MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN, on_information_loss=PolicyAction.ERROR),
    )
    assert inventory.data == data
    assert all(issue.code != "migration.technosphere_information_loss" for issue in converted.last_migration_report.issues)
    parent, *helpers = converted.data
    (stock,) = (row for row in helpers if row["brightpath_conversion"].get("zero_burden"))
    (market,) = (
        row for row in helpers if row["brightpath_conversion"]["recipe_id"] == "clic-delivered-sorted-copper-scrap"
    )
    assert [row["name"] for row in parent["exchanges"][1:]] == [market["name"], market["name"]]
    assert [(row["type"], row["amount"]) for row in parent["exchanges"][1:]] == [
        ("technosphere", 4),
        ("technosphere", 2),
    ]
    assert stock["brightpath_conversion"]["zero_burden"]
    assert [(row["type"], row["amount"]) for row in stock["exchanges"]] == [("production", 1)]
    _, market_stock, freight = market["exchanges"]
    assert (market_stock["name"], market_stock["amount"]) == (stock["name"], 1)
    assert (freight["name"], freight["unit"], freight["amount"]) == (
        "Transport, freight, lorry, diesel, 40t gross weight, fleet average, regional delivery",
        "ton kilometer",
        pytest.approx(0.043),
    )
    destination = tmp_path / "uvek-copper-scrap.xlsx"
    converted.write_excel(destination)
    reopened = BrightwayInventory.from_excel(destination)
    assert reopened.context.background == TARGET
    assert {row["name"]: [(e["name"], e["type"], e["amount"]) for e in row["exchanges"]] for row in reopened.data} == {
        row["name"]: [(e["name"], e["type"], e["amount"]) for e in row["exchanges"]] for row in converted.data
    }


def test_cobalt_carbonate_cannot_borrow_the_cobalt_sulfate_approval():
    carbonate = {"bp-fe74f2ee5244ca8a", "bp-1e8f0b768997b614"}
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    probe = foreground(
        *({**rule(rid)["source"], "type": "technosphere", "amount": 1} for rid in sorted(carbonate))
    )
    before = deepcopy(probe.data)
    blocked = execute_background_migration(probe, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is probe
    assert probe.data == before and not blocked.report.changes
    findings = [i for i in blocked.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert {i.details["rule_id"] for i in findings} == carbonate
    assert all(i.details["disposition"] == "reject" and "primary carbonate finishing" in i.message for i in findings)

    sulfate = "bp-4535df8ba0d2a220"
    owner = uvek_quality.load_uvek_quality_review()["decisions"][sulfate]["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    demand = {**rule(sulfate)["source"], "type": "technosphere", "amount": 0.08374931229860999}
    reviewed = probe.replace(
        data=[{**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, demand]}]
    )
    result = execute_background_migration(reviewed, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    exchange = result.value.data[0]["exchanges"][1]
    assert exchange["name"] == "Cobalt sulfate" and exchange["amount"] == demand["amount"]


def test_regional_factory_copies_reuse_reviewed_native_suppliers():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    cases = []
    for rid, decision in decisions.items():
        if decision.get("family") != "verified reuse of regional production model":
            continue
        parent_id = decision["reason"].split("Previously reviewed equivalent: ")[1].rstrip(".")
        source, parent = rule(rid), rule(parent_id)
        assert decision["confidence"] == "medium"
        assert source["source"]["location"] != parent["source"]["location"]
        assert source["target"] == parent["target"]
        cases.append(source)
    assert len(cases) == 40
    original = foreground(*({**case["source"], "type": "technosphere", "amount": 2.5} for case in cases))
    before = deepcopy(original.data)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    result = execute_background_migration(original, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    for link, case in zip(converted["exchanges"][1:], cases, strict=True):
        assert {key: link[key] for key in case["target"]} == case["target"]
        assert link["amount"] == 2.5
    assert original.data == before
    market = foreground({**rule("bp-dd5589b74aa72521")["source"], "type": "technosphere", "amount": 2.5})
    blocked = execute_background_migration(market, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is market
    assert any(
        issue.code == "migration.uvek_supplier_quality_blocked"
        and issue.details["disposition"] == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_extrapolated_forest_products_use_the_documented_species_and_region():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    regions = {"beech": "DE", "oak": "DE", "birch": "SE", "pine": "SE", "spruce": "SE"}
    forms = {"Cleft timber", "Pulpwood", "Sawlog and veneer log", "Wood chips"}
    cases = {}
    for rid, reviewed in decisions.items():
        if reviewed.get("family") != "documented forestry model extrapolation":
            continue
        case = rule(rid)
        species = case["source"]["name"].split(", ")[1]
        assert case["source"]["location"] == "RoW"
        assert reviewed["confidence"] == "medium" and "confidence" not in case
        dst = case["target"]
        form, dst_species, *_ = dst["name"].split(", ")
        assert dst_species == species
        assert dst["location"] == regions[species]
        assert dst["unit"] == case["source"]["unit"]
        cases[species, form] = case
    assert set(cases) == {(species, form) for species in regions for form in forms}

    original = foreground(
        *(
            {**case["source"], "type": "technosphere", "amount": quantity}
            for case in cases.values()
            for quantity in (2.5, -0.5)
        )
    )
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    expected = [(case["target"], quantity) for case in cases.values() for quantity in (2.5, -0.5)]
    for link, (target, quantity) in zip(converted["exchanges"][1:], expected, strict=True):
        assert {key: link[key] for key in target} == target
        assert link["amount"] == quantity
    assert original.data == before


def test_recovered_chemical_steam_cannot_use_the_generic_boiler_approval():
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    rejected = {
        rid
        for rid, decision in decisions.items()
        if decision.get("family") == "recovered chemical-process steam versus dedicated fossil boiler"
    }
    assert len(rejected) == 32
    assert sum(rule(rid)["source"]["unit"] == "megajoule" for rid in rejected) == 12
    original = foreground(
        *({**rule(rid)["source"], "type": "technosphere", "amount": 3} for rid in sorted(rejected))
    )
    before = deepcopy(original.data)
    policy = MigrationPolicy.permissive()
    provider = PackageCatalogProvider()
    blocked = execute_background_migration(original, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is original
    assert not blocked.report.changes and original.data == before
    findings = [issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"] for issue in findings} == rejected
    assert all(issue.details["disposition"] == "reject" for issue in findings)

    cases = {
        "bp-786f4636915b638d": "Steam, for chemical processes, at plant",
        "bp-16971e58fe2af20f": "Steam from the production of formaldehyde",
    }
    known = foreground(*({**rule(rid)["source"], "type": "technosphere", "amount": 3} for rid in cases))
    result = execute_background_migration(known, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    assert [(link["name"], link["amount"]) for link in result.value.data[0]["exchanges"][1:]] == [
        (name, 3) for name in cases.values()
    ]


def test_average_blown_film_cannot_use_the_legacy_extrusion_approval():
    rejected = {
        "bp-63e8e9560953bd8f",
        "bp-3b64a01dd563e841",
        "bp-9181169536652660",
        "bp-0cdda292ebcb8d80",
        "bp-d61248081325d089",
    }
    policy = MigrationPolicy.permissive()
    legacy = {**rule("bp-a55ec6500f17f92f")["source"], "type": "technosphere", "amount": 2}
    original = foreground(
        legacy,
        *({**rule(rid)["source"], "type": "technosphere", "amount": 2} for rid in sorted(rejected)),
    )
    before = deepcopy(original.data)
    blocked = execute_background_migration(original, TARGET, PackageCatalogProvider(), policy)
    assert not blocked.succeeded and blocked.value is original
    assert not blocked.report.changes and original.data == before
    findings = [issue for issue in blocked.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert {issue.details["rule_id"] for issue in findings} == rejected
    assert all(
        issue.details["disposition"] == "reject" and "change the implied finished output" in issue.message
        for issue in findings
    )

    allowed = execute_background_migration(foreground(legacy), TARGET, PackageCatalogProvider(), policy)
    assert allowed.succeeded
    assert (allowed.value.data[0]["exchanges"][1]["name"], allowed.value.data[0]["exchanges"][1]["amount"]) == (
        "Extrusion, plastic film",
        2,
    )


def test_retired_slag_market_graph_blocks_signed_links_even_in_permissive_mode():
    ids = {
        "bp-454fe7a83cbaa613",
        "bp-e91e1e6e4a37df11",
        "bp-160c0c4fe97c7249",
        "bp-40b5d785fdf3c757",
        "bp-cf154e473ee1d2b5",
        "bp-1e5a7606bdeddda8",
        "bp-ad8494c5d56f2543",
    }
    original = foreground(
        *(
            {**rule(rule_id)["source"], "type": "technosphere", "amount": amount}
            for rule_id in sorted(ids)
            for amount in (-2, 4)
        )
    )
    before = deepcopy(original.data)
    blocked = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is original and not blocked.report.changes
    assert original.data == before
    findings = [i for i in blocked.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert {i.details["rule_id"] for i in findings} == ids
    assert all(i.details["disposition"] == "reject" and len(i.details["matching_paths"]) == 2 for i in findings)
    recipe_ids = load_uvek_technosphere_resource()["recipes"].keys()
    assert not {
        "whole-freight-market-composition-32e6c57fd2bd36674edd",
        "regional-freight-market-composition-f19690a9c0cd5c8b0740",
        "additional-cutoff-waste-market-a6ab96b57f3286d92f3e",
    } & recipe_ids


def test_eaf_slag_handoff_keeps_the_reviewed_recovered_stock_without_freight():
    rule_id = "bp-042db40199e12b57"
    scope = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    exchange = {**rule(rule_id)["source"], "type": "technosphere", "amount": -0.1}
    original = foreground().replace(
        data=[
            {
                **identity,
                "code": scope["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
            }
        ]
    )
    migrated = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert migrated.succeeded, migrated.report.to_json()
    parent, handoff = migrated.value.data
    assert handoff["brightpath_conversion"]["recipe_id"] == "premise-eaf-secondary-slag-recovery-handoff"
    assert [(e["type"], e["amount"]) for e in handoff["exchanges"]] == [("production", 1)]
    assert parent["exchanges"][1]["input"][1] == handoff["code"]
    assert parent["exchanges"][1]["amount"] == -0.1
    assert original.data[0]["exchanges"][1] == exchange


@pytest.mark.parametrize("index", range(5))
def test_clic_copper_scrap_preserves_allocated_stock_and_road_delivery(index):
    rule_id = "bp-cd8dc6a127ecae94"
    scopes = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"]
    assert len(scopes) == 5
    scope = scopes[index]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    demand = {**rule(rule_id)["source"], "type": "technosphere", "amount": 2}
    dataset = {
        **identity,
        "code": scope["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    parent, *helpers = result.value.data
    (market,) = (d for d in helpers if d["brightpath_conversion"]["recipe_id"] == "clic-delivered-sorted-copper-scrap")
    (stock,) = (d for d in helpers if d["brightpath_conversion"].get("zero_burden"))
    assert (parent["exchanges"][1]["name"], parent["exchanges"][1]["amount"]) == (market["name"], 2)
    assert [(e["type"], e["amount"]) for e in stock["exchanges"]] == [("production", 1)]
    _, stock_link, delivery = market["exchanges"]
    assert (stock_link["name"], stock_link["unit"], stock_link["amount"]) == (stock["name"], "kilogram", 1)
    assert (delivery["name"], delivery["unit"], delivery["amount"]) == (
        "Transport, freight, lorry, diesel, 40t gross weight, fleet average, regional delivery",
        "ton kilometer",
        pytest.approx(0.043),
    )
    outside = document.replace(data=[{**dataset, "code": "unreviewed-scrap-owner"}])
    blocked = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outside
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_legacy_omission_cannot_discard_an_environmental_contribution():
    rule_id = "bp-794f864d3bfee5ca"
    resource = load_uvek_technosphere_resource()
    omission = next(row for row in resource["delete"] if row["id"] == rule_id)
    original = foreground({**omission["source"], "amount": -1, "type": "technosphere"})
    approval = compatibility_rule_fingerprint(resource, "delete", omission, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET)
    result = execute_background_migration(
        original,
        TARGET,
        PackageCatalogProvider(),
        replace(MigrationPolicy.permissive(), approved_compatibility_rules=(approval,)),
    )
    assert not result.succeeded and result.value is original
    assert not result.report.changes
    (finding,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (rule_id, "reject")


@pytest.mark.parametrize(
    ("rule_id", "owner_name", "amount", "product"),
    [
        ("bp-55a841faae9fa9c8", "miscanthus, energy allocation", 0.03331966492550165, "cellulase preparation"),
        ("bp-55a841faae9fa9c8", "switchgrass, energy allocation", 0.03331966492550165, "cellulase preparation"),
        ("bp-4a404acf0533fc8b", "curing agent", 0.04, "m-xylylenediamine"),
        ("bp-e0d99723a54a3a56", "curing agent", 0.02, "2,4,6-tris(dimethylaminomethyl)phenol"),
        ("bp-89484aa3a547e45c", "wave energy converter", 5625, "Transport, transoceanic freight ship"),
        ("bp-89484aa3a547e45c", "wave energy converter", 257171610, "Transport, transoceanic freight ship"),
        ("bp-6486e8e7fd39dc3e", "co-firing wood and coal power plant, 50-50", 2, "Hard coal mix, at regional storage"),
        ("bp-7431264e8037a627", "co-firing wood and coal power plant, 80-20", 3, "Water, decarbonised, at plant"),
        (
            "bp-55a841faae9fa9c8",
            "switchgrass, with carbon capture and storage, system expansion",
            0.035739100880167025,
            "cellulase preparation",
        ),
        ("bp-55a841faae9fa9c8", "miscanthus, economic allocation", 0.030838907290352022, "cellulase preparation"),
        ("bp-d069775c07322866", "sugarcane straw, system expansion", 0.002144, "Sugar, from sugarcane, at sugar refinery"),
    ],
)
def test_reviewed_foreground_purchases_preserve_quantity(rule_id, owner_name, amount, product):
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["confidence"] == "medium"
    (owner,) = [row for row in decision["foregrounds"] if owner_name in row["identity"][0].lower()]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": amount},
        ],
    }
    context = InventoryContext(FormatProfile("brightway_excel"), SOURCE)
    provider = PackageCatalogProvider()
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    document = InventoryDocument(data=[dataset], context=context)
    result = execute_background_migration(document, TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    purchase = result.value.data[0]["exchanges"][1]
    assert (purchase["reference product"], purchase["amount"]) == (product, amount)
    outside = document.replace(data=[{**dataset, "code": "unreviewed-scenario-use"}])
    blocked = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
    assert not blocked.succeeded


def test_tiam_drilling_waste_reuses_treatment_recipe_with_service_sign():
    rule_id = "bp-0e06c5c52d7be464"
    owner = uvek_quality.load_uvek_quality_review()["decisions"][rule_id]["foregrounds"][0]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    dataset = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**rule(rule_id)["source"], "type": "technosphere", "amount": -2},
        ],
    }
    document = InventoryDocument(data=[dataset], context=InventoryContext(FormatProfile("brightway_excel"), SOURCE))
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    exchange = parent["exchanges"][1]
    assert (exchange["reference product"], exchange["amount"]) == (helper["reference product"], 2)
    assert helper["brightpath_conversion"]["recipe_id"] == "geothermal-36-drilling-waste"
    for dependency in helper["exchanges"][1:]:
        assert dependency["product"] == dependency["reference product"]


def test_colombian_tap_water_uses_native_delivery_with_only_the_grid_exchanged():
    exchange = {**rule("bp-b7f9e34d30f50859")["source"], "type": "technosphere", "amount": 2.25}
    document = foreground(exchange)
    before = deepcopy(document.data)
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )

    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "colombia-312-tap-water-grid-correction"
    assert parent["exchanges"][1]["amount"] == 2.25
    assert parent["exchanges"][1]["input"][1] == helper["code"]
    production, water, peruvian_power, colombian_power = helper["exchanges"]
    assert (production["type"], production["amount"], production["unit"]) == ("production", 1, "kilogram")
    assert (water["name"], water["location"], water["amount"]) == (
        "Tap water, water balance according to MoeK 2013, at user",
        "CO",
        1,
    )
    assert all(
        (power["name"], power["unit"]) == ("Electricity, medium voltage, at grid", "kilowatt hour")
        for power in (peruvian_power, colombian_power)
    )
    assert (peruvian_power["location"], colombian_power["location"]) == ("PE", "CO")
    assert -peruvian_power["amount"] == colombian_power["amount"] == pytest.approx(0.00039)
    assert document.data == before


def test_regional_water_candidates_do_not_fall_back_to_generic_european_supply():
    rejected = ("bp-0b74355701cc3d04", "bp-db195c1b804e5a53", "bp-f367e882041a6d50")
    document = foreground(*({**rule(k)["source"], "type": "technosphere", "amount": 2.25} for k in rejected))
    before = deepcopy(document.data)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is document and document.data == before
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_whole_wastewater_markets_without_a_reviewed_water_return_block_conversion():
    rejected = (
        "bp-370d86f95a1eb95a",
        "bp-0b346b8f3969e16b",
        "bp-860ea25df27708da",
        "bp-5a34e7f57f991925",
        "bp-0cce465233a4ad4b",
        "bp-707008dfc2a344cc",
        "bp-d087f017cea247c2",
        "bp-09fd4f8400354613",
    )
    doc = foreground(*({**rule(k)["source"], "type": "technosphere", "amount": -0.625} for k in rejected))
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is doc and doc.data == before
    assert not result.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


def test_lithium_air_pack_uses_reviewed_suppliers_without_widening_the_market_scope():
    suppliers = {
        "bp-02ad72c78509d9d0": "Ethanol from ethylene, at plant",
        "bp-ec88710374651f3c": "Ethoxylated alcohols (AE7), petrochemical, at plant",
        "bp-325c741dcd89c1fa": "Silicon tetrachloride, at plant",
        "bp-3c10f9aaee8ffe42": "Treatment, sewage, to wastewater treatment, class 2",
        "bp-3b97f3203fd133fc": "Ethoxylated alcohols (AE3), petrochemical, at plant",
        "bp-10933fd2fb8219d9": "Sheet rolling, aluminium",
    }
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    owner = decisions["bp-02ad72c78509d9d0"]["foregrounds"][0]
    assert decisions["bp-ec88710374651f3c"]["foregrounds"] == [owner]
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    exchanges = [
        {**rule(k)["source"], "type": "technosphere", "amount": amount}
        for k, amount in zip(suppliers, (1.25, 2.5, 3.25, -0.375, 4.5, 5.25), strict=True)
    ]
    original = foreground().replace(
        data=[
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, *exchanges],
            }
        ]
    )
    before = deepcopy(original.data)
    catalog = PackageCatalogProvider()
    result = execute_background_migration(
        original, TARGET, catalog, MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )

    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    (pack,) = result.value.data
    assert {x["name"]: (x["location"], x["unit"], x["amount"]) for x in pack["exchanges"][1:]} == {
        "Ethanol from ethylene, at plant": ("RER", "kilogram", 1.25),
        "Ethoxylated alcohols (AE7), petrochemical, at plant": ("RER", "kilogram", 2.5),
        "Silicon tetrachloride, at plant": ("DE", "kilogram", 3.25),
        "Treatment, sewage, to wastewater treatment, class 2": ("CH", "cubic meter", 0.375),
        "Ethoxylated alcohols (AE3), petrochemical, at plant": ("RER", "kilogram", 4.5),
        "Sheet rolling, aluminium": ("RER", "kilogram", 5.25),
    }
    assert original.data == before

    outside = original.replace(data=[{**before[0], "code": "unreviewed-solvent-buyer"}])
    blocked = execute_background_migration(outside, TARGET, catalog, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outside and not blocked.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(suppliers, "outside_foreground_scope")

    grade = "bp-d9aed37a6d25789d"
    pack_with_long_chain = original.replace(
        data=[
            {
                **before[0],
                "exchanges": [*before[0]["exchanges"], {**rule(grade)["source"], "type": "technosphere", "amount": 1}],
            }
        ]
    )
    blocked = execute_background_migration(pack_with_long_chain, TARGET, catalog, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is pack_with_long_chain
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == {grade: "reject"}


def test_hydraulic_sand_cannot_fall_back_to_the_swiss_joint_quarry():
    rejected = (
        "bp-56a42eaa19babe2c",
        "bp-73fbd17cc5f2988e",
        "bp-d9a82f7d7db92faf",
        "bp-bf3c2382cef8dd4b",
        "bp-7c1a7985c9812410",
    )
    original = foreground(*({**rule(k)["source"], "type": "technosphere", "amount": 2.25} for k in rejected))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is original and original.data == before
    assert not result.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(rejected, "reject")


@pytest.mark.parametrize("version, scope_index, doses", [("3.10", 0, (0.0001, 0.0002, 0.0003)), ("3.12", 1, (0.65,))])
def test_scoped_global_ethyl_acetate_purchases_keep_each_solvent_dose(version, scope_index, doses):
    key = "bp-0d337819eb8b4ccb"
    scope = uvek_quality.load_uvek_quality_review()["decisions"][key]["foregrounds"][scope_index]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    source = BackgroundContext(TechnosphereProfile("ecoinvent", version, "cutoff"), BIOSPHERE)
    original = foreground().replace(
        context=InventoryContext(FormatProfile("brightway_excel"), source),
        data=[
            {
                **identity,
                "code": scope["code"],
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    *({**rule(key)["source"], "type": "technosphere", "amount": dose} for dose in doses),
                ],
            }
        ],
    )
    before = deepcopy(original.data)
    catalog = PackageCatalogProvider()
    result = execute_background_migration(
        original, TARGET, catalog, MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )

    assert result.succeeded, [(issue.code, issue.message) for issue in result.report.issues]
    (converted,) = result.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == [
        ("Ethyl acetate, at plant", "RER", "kilogram", dose) for dose in doses
    ]
    assert original.data == before

    outside = original.replace(data=[{**before[0], "code": "unreviewed-ethyl-acetate-buyer"}])
    blocked = execute_background_migration(outside, TARGET, catalog, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outside and not blocked.report.changes
    assert any(
        issue.details.get("rule_id") == key and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_shandong_manganese_oxide_uses_native_mn2o3_without_changing_the_dose():
    key = "bp-853511a523eb9ea1"
    (scope,) = uvek_quality.load_uvek_quality_review()["decisions"][key]["foregrounds"]
    identity = dict(zip(("name", "reference product", "location", "unit"), scope["identity"], strict=True))
    original = foreground().replace(
        context=InventoryContext(
            FormatProfile("brightway_excel"), BackgroundContext(TechnosphereProfile("ecoinvent", "3.10", "cutoff"), BIOSPHERE)
        ),
        data=[
            {
                **identity,
                "code": scope["code"],
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {**rule(key)["source"], "type": "technosphere", "amount": 0.0069},
                ],
            }
        ],
    )
    catalog = PackageCatalogProvider()
    before = deepcopy(original.data)
    converted = execute_background_migration(
        original, TARGET, catalog, MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert converted.succeeded, [(issue.code, issue.message) for issue in converted.report.issues]
    _, purchase = converted.value.data[0]["exchanges"]
    assert purchase["name"] == purchase["reference product"] == "Manganese oxide (Mn2O3), at plant"
    assert (purchase["location"], purchase["unit"], purchase["amount"]) == ("CN", "kilogram", 0.0069)
    assert original.data == before

    other_buyer = original.replace(data=[{**before[0], "code": "different-manganese-oxide-purchase"}])
    blocked = execute_background_migration(other_buyer, TARGET, catalog, MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is other_buyer and not blocked.report.changes
    assert any(
        issue.details.get("rule_id") == key and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_passenger_car_glider_producer_and_market_share_one_water_unit_correction():
    from scripts.audit_clic_uvek_2025 import reviewed_helper_provenance

    keys = ("bp-ce8dd2fb1e3e8b21", "bp-5c972a6c76ece968")
    exchanges = [
        {**rule(key)["source"], "type": "technosphere", "amount": amount}
        for key, amount in zip(keys, (2.25, 4.5), strict=True)
    ]
    document = foreground(*exchanges)
    before = deepcopy(document.data)
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )

    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    recipe_id = helper["brightpath_conversion"]["recipe_id"]
    assert recipe_id == "uvek-passenger-car-glider-water-unit"
    assert reviewed_helper_provenance(load_uvek_technosphere_resource())[recipe_id] == "uvek_or_public"
    assert [(edge["input"][1], edge["amount"]) for edge in parent["exchanges"][1:]] == [
        (helper["code"], 2.25),
        (helper["code"], 4.5),
    ]
    production, *inputs = helper["exchanges"]
    assert (production["type"], production["amount"], production["unit"]) == ("production", 1, "kilogram")
    assert sum(edge["type"] == "technosphere" for edge in inputs) == 37
    assert sum(edge["type"] == "biosphere" for edge in inputs) == 7
    (tap_water,) = (edge for edge in inputs if edge["name"] == "Tap water, at user")
    (evaporation,) = (edge for edge in inputs if edge["type"] == "biosphere" and edge["name"] == "Water")
    assert tap_water["unit"] == "kilogram"
    assert tuple(evaporation["categories"]) == ("air",)
    assert evaporation["unit"] == "cubic meter"
    assert evaporation["amount"] == pytest.approx(tap_water["amount"] * 0.15 / 1000)
    assert evaporation["uncertainty type"] == 2
    assert evaporation["loc"] == pytest.approx(-7.693346749933362)
    assert evaporation["scale"] == pytest.approx(0.3033587262807789)
    assert document.data == before


def test_german_block_lineage_does_not_approve_the_other_regional_recipes():
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    german = foreground({**rule("bp-0a72e4dd5c6ce80d")["source"], "type": "technosphere", "amount": 3})
    accepted = execute_background_migration(german, TARGET, provider, policy)
    assert accepted.succeeded, accepted.report.to_json()
    _, exchange = accepted.value.data[0]["exchanges"]
    assert (exchange["name"], exchange["unit"], exchange["amount"]) == ("xx Concrete block, at plant", "kilogram", 3)

    keys = ("bp-4dee6e8e8bc151f2", "bp-5e0fd659dd511974", "bp-c307ac841e0697df")
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 3} for key in keys))
    before = deepcopy(original.data)
    refused = execute_background_migration(original, TARGET, provider, policy)
    assert not refused.succeeded and refused.value is original and refused.value.data == before
    assert {
        (issue.details["rule_id"], issue.details["disposition"])
        for issue in refused.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == {(key, "reject") for key in keys}


@pytest.mark.parametrize(
    "target",
    [TARGET, BackgroundContext(TechnosphereProfile("uvek", "2026", "cutoff"), BiosphereProfile("uvek", "2026"))],
)
def test_tomato_quality_rejections_block_the_route_without_injecting_the_archived_helper(target):
    from scripts.audit_clic_uvek_2025 import reviewed_helper_provenance

    keys = (
        "bp-0a2682ef650b2b26",  # Global tomato seedling market
        "bp-511c85ec6337b19f",  # Rest-of-world unheated crop and irrigation
        "bp-8041245621683ed0",  # Rest-of-world heated crop
        "bp-9b3a9fa82c2d7fc2",  # Unheated Almeria crop and historical land helper
        "bp-e403bdd501d7da0c",  # Dutch heated crop
        "bp-e7fa9c7cfb0d90fb",  # Mixed greenhouse-frame market
    )
    (sign_review,) = rule("bp-9b3a9fa82c2d7fc2")["reference_flow_sign_review"]["profiles"]
    recipe_id = sign_review["target"]["recipe_ref"]
    assert recipe_id == "uvek-almeria-tomato-greenhouse-land"
    assert reviewed_helper_provenance(load_uvek_technosphere_resource())[recipe_id] == "uvek_or_public"

    document = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in keys))
    before = deepcopy(document.data)
    result = execute_background_migration(document, target, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is document and result.value.data == before
    assert not result.report.changes
    assert {
        (issue.details["rule_id"], issue.details["disposition"])
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == {(key, "reject") for key in keys}


@pytest.mark.parametrize("key", ("bp-53e5f2f8133a07fe", "bp-617c1ae9743d547f"))
def test_mixed_market_rejection_does_not_block_the_individual_metal_greenhouse_designs(key):
    document = foreground({**rule(key)["source"], "type": "technosphere", "amount": 2.5})
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert result.succeeded, result.report.to_json()
    _, exchange = result.value.data[0]["exchanges"]
    assert exchange["name"] == "Greenhouse, glass walls and roof, metal tubes"
    assert exchange["amount"] == 2.5


@pytest.mark.parametrize(
    ("key", "native"),
    [
        ("bp-9754d184f5a9bf80", "Wood preservative, inorganic salt, containing Cr, at plant"),
        ("bp-19af914612fc95fa", "Wood preservative, organic salt, Cr-free, at plant"),
    ],
)
def test_preservative_formulation_keeps_the_signed_plant_gate_kilogram(key, native):
    document = foreground({**rule(key)["source"], "type": "technosphere", "amount": 2.5})
    before = deepcopy(document.data)
    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), policy)

    assert result.succeeded, result.report.to_json()
    assert len(result.value.data) == 1
    _, exchange = result.value.data[0]["exchanges"]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        native,
        "RER",
        "kilogram",
        2.5,
    )
    assert document.data == before


def test_preservative_approvals_do_not_cover_other_formulations_or_delivered_markets():
    keys = (
        "bp-61e61ba9fee43629",
        "bp-69edee1696d7c73b",
        "bp-72c4cdf95f613d41",
        "bp-3152a28c31556906",
        "bp-a7388d5d6668a3cc",
        "bp-b8fb799327300ea7",
        "bp-b7be2898c94dff87",
    )
    document = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in keys))
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is document and not result.report.changes
    assert {
        (issue.details["rule_id"], issue.details["disposition"])
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == {(key, "reject") for key in keys}


def test_seed_potato_approval_preserves_graded_farm_output_and_does_not_substitute_for_setting():
    key = "bp-fece3d729498b822"
    document = foreground({**rule(key)["source"], "type": "technosphere", "amount": 2.5})
    before = deepcopy(document.data)
    result = execute_background_migration(
        document, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )

    assert result.succeeded, result.report.to_json()
    assert document.data == before and len(result.value.data) == 1
    _, exchange = result.value.data[0]["exchanges"]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        "Potato seed IP, at farm",
        "CH",
        "kilogram",
        2.5,
    )

    setting_key = "bp-3a8ad6a942fbc54b"
    setting = foreground({**rule(setting_key)["source"], "type": "technosphere", "amount": 2.5})
    blocked = execute_background_migration(setting, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is setting and not blocked.report.changes
    (finding,) = [i for i in blocked.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert (finding.details["rule_id"], finding.details["disposition"]) == (setting_key, "reject")


def test_regional_seed_and_reagent_approvals_do_not_cover_whole_irrigated_crop_chains():
    keys = ("bp-1363ac72a0e32ad5", "bp-d507a39992b3b5f1", "bp-2ecaf16b06034757")
    document = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in keys))
    result = execute_background_migration(document, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is document and not result.report.changes
    assert {
        (issue.details["rule_id"], issue.details["disposition"])
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == {(key, "reject") for key in keys}


@pytest.mark.parametrize("year", ("2040", "2050"))
def test_genesis_pem_load_cable_and_polyamide_preserve_reviewed_components(year):
    cable = "bp-9a89a1def5ba6bba"
    nylon = "bp-e6188c164a47bc97"
    compressor = "bp-efce8280e8655065"
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    owners = [owner for owner in decisions[cable]["foregrounds"] if f"{year} technology" in owner["identity"][0]]
    assert owners
    provider = PackageCatalogProvider()
    for owner in owners:
        keys = (cable, nylon, compressor) if year == "2050" else (cable, nylon)
        identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
        exchanges = [{**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in keys]
        if year == "2050":
            exchanges[-1].update(amount=0.1428571428571428, comment="Input to air system manufacture.")
        production = {**identity, "type": "production", "amount": 1}
        document = foreground(*exchanges).replace(
            data=[{**identity, "code": owner["code"], "exchanges": [production, *exchanges]}]
        )
        before = deepcopy(document.data)
        result = execute_background_migration(document, TARGET, provider, MigrationPolicy.permissive())
        assert result.succeeded, result.report.to_json()
        act, helper = result.value.data
        assert helper["brightpath_conversion"]["recipe_id"] == "clic-genesis-pem-load-cable"
        assert act["exchanges"][1]["input"][1] == helper["code"]
        assert act["exchanges"][1]["amount"] == 2.5
        components = {e["name"]: e["amount"] for e in helper["exchanges"] if e["type"] == "technosphere"}
        assert components["Copper, primary, at refinery"] == pytest.approx(0.75)
        assert components["Polyethylene, HDPE, granulate, at plant"] == pytest.approx(0.25)
        assert components["Wire drawing, copper"] == pytest.approx(0.75)
        assert components["Extrusion, plastic pipes"] == pytest.approx(0.25)
        assert act["exchanges"][2]["name"] == "Nylon 66, at plant"
        assert act["exchanges"][2]["amount"] == 2.5
        if year == "2050":
            assert act["exchanges"][3]["name"] == "Air compressor, screw-type compressor, 4 kW, at plant"
            assert act["exchanges"][3]["amount"] == pytest.approx(20 / 140)
        extra = {
            **rule(compressor)["source"],
            "type": "technosphere",
            "amount": 2.5,
            "comment": "Input to air system manufacture.",
        }
        outside = document.replace(data=[{**before[0], "exchanges": [production, *exchanges[:2], extra]}])
        rejected = execute_background_migration(outside, TARGET, provider, MigrationPolicy.permissive())
        assert not rejected.succeeded and rejected.value is outside
        assert any(
            issue.details.get("rule_id") == compressor
            and issue.details.get("disposition") == uvek_quality.OUTSIDE_FOREGROUND_SCOPE
            for issue in rejected.report.issues
        )
        assert document.data == before


def test_regional_pressure_water_plants_cannot_use_the_german_inventory():
    # Separate continental and national coverage, including candidates with
    # different freshwater scores. The German producer itself is retained.
    rejected = (
        "bp-629c50cca475988f",
        "bp-b95a43b65945b1cd",
        "bp-19e60b8e678510fd",
        "bp-3b8e539e0b81adba",
        "bp-fdc3b079716fa61c",
    )
    provider = PackageCatalogProvider()
    policy = MigrationPolicy.permissive()
    denied = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in rejected))
    before = deepcopy(denied.data)
    blocked = execute_background_migration(denied, TARGET, provider, policy)
    assert not blocked.succeeded and blocked.value is denied and denied.data == before
    assert not blocked.report.changes
    assert {
        (issue.details["rule_id"], issue.details["disposition"])
        for issue in blocked.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == {(key, "reject") for key in rejected}

    local = foreground({**rule("bp-704ff4f092173df8")["source"], "type": "technosphere", "amount": 2.5})
    approved = execute_background_migration(local, TARGET, provider, policy)
    assert approved.succeeded, approved.report.to_json()
    _, exchange = approved.value.data[0]["exchanges"]
    assert (exchange["location"], exchange["unit"], exchange["amount"]) == ("DE", "kilowatt hour", 2.5)


@pytest.mark.parametrize(
    "target",
    [TARGET, BackgroundContext(TechnosphereProfile("uvek", "2026", "cutoff"), BiosphereProfile("uvek", "2026"))],
)
def test_reactor_construction_preserves_plant_units_and_chooses_the_native_site_model(target):
    pairs = {
        "bp-643da2aa418ac51e": ("Nuclear power plant, boiling water reactor 1000MW", "UCTE"),
        "bp-638ea2eabf4317aa": ("Nuclear power plant, boiling water reactor 1000MW", "UCTE"),
        "bp-6f9cc53751d86acb": ("xx Nuclear power plant, boiling water reactor 1000MW", "US"),
        "bp-0a0e73f7d21ab754": ("xx Nuclear power plant, pressure water reactor 1000MW", "US"),
        "bp-6a5cccc8ea96db18": ("Nuclear power plant, boiling water reactor 1000MW", "CH"),
    }
    document = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in pairs))
    before = deepcopy(document.data)
    result = execute_background_migration(
        document, target, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )

    assert result.succeeded, result.report.to_json()
    assert document.data == before
    (converted,) = result.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == [
        (*pair, "unit", 2.5) for pair in pairs.values()
    ]


@pytest.mark.parametrize(
    ("key", "wood"),
    [("bp-dfde0eb28a43580f", "mixed"), ("bp-34f0af9fd87c263c", "softwood")],
)
def test_stove_market_reuses_reviewed_equipment_without_a_delivery_helper(key, wood):
    original = foreground({**rule(key)["source"], "type": "technosphere", "amount": 2.5})
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (converted,) = result.value.data
    exchange = converted["exchanges"][1]
    assert (exchange["name"], exchange["unit"], exchange["amount"]) == (f"Furnace, logs, {wood}, 6kW", "unit", 2.5)


def test_hardwood_stove_market_does_not_silently_drop_the_separate_steel_disposal():
    key = "bp-3b55c42412a5d36b"
    original = foreground({**rule(key)["source"], "type": "technosphere", "amount": 2.5})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (blocked,) = [i for i in result.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert (blocked.details["rule_id"], blocked.details["disposition"]) == (key, "reject")


@pytest.mark.parametrize(
    "target",
    [TARGET, BackgroundContext(TechnosphereProfile("uvek", "2026", "cutoff"), BiosphereProfile("uvek", "2026"))],
)
def test_cdte_series_six_keeps_factory_country_and_area(target):
    routes = {"bp-0847c4faa3ede9ba": "US", "bp-9a3094a3cc0085e1": "MY"}
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.5} for key in routes))
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, target, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (converted,) = result.value.data
    name = "Photovoltaic laminate, CdTe, First Solar Series 6, at plant"
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == [
        (name, loc, "square meter", 2.5) for loc in routes.values()
    ]


@pytest.mark.parametrize("key", ["bp-b2dd37f91db152ec", "bp-4cfc85c3538b571b", "bp-b6455edfddacf497"])
def test_cdte_series_six_unmatched_supply_blocks_legacy_laminate(key):
    original = foreground({**rule(key)["source"], "type": "technosphere", "amount": 2.5})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (blocked,) = [i for i in result.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert (blocked.details["rule_id"], blocked.details["disposition"]) == (key, "reject")


def test_ribbon_silicon_cells_preserve_the_factory_gate_area():
    keys = ["bp-c55311b88f9995d3", "bp-6f6b125b6eed65e7"]
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.25} for key in keys))
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (converted,) = result.value.data
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in converted["exchanges"][1:]] == [
        ("Photovoltaic cell, ribbon-Si, at plant", "RER", "square meter", 1.25)
    ] * 2


@pytest.mark.parametrize(
    "key",
    [
        "bp-69efb405ec2273f1",
        "bp-f1a7a1e2ce182dc7",
        "bp-65e01152104a7451",
        "bp-2631c898e97e5afc",
        "bp-fc7dd28521c639d9",
        "bp-786fd1e49048608b",
        "bp-dae8ad96083170db",
    ],
)
def test_silicon_wafer_grade_and_delivered_ribbon_cell_cannot_use_factory_gate_proxies(key):
    original = foreground({**rule(key)["source"], "type": "technosphere", "amount": 1.25})
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    (blocked,) = [i for i in result.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert (blocked.details["rule_id"], blocked.details["disposition"]) == (key, "reject")


@pytest.mark.parametrize(
    "target",
    [TARGET, BackgroundContext(TechnosphereProfile("uvek", "2026", "cutoff"), BiosphereProfile("uvek", "2026"))],
)
def test_spent_wafer_slurry_preserves_the_litre_and_treatment_direction(target):
    routes = {
        "bp-68068126e3f36342": -2.5,
        "bp-6b9aa58a331a98fc": -3.25,
        "bp-09b2965ac20c25f3": 0.5,
    }
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, amount in routes.items())
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, target, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    parent, helper = result.value.data
    assert [(e["input"][1], e["unit"], e["amount"]) for e in parent["exchanges"][1:]] == [
        (helper["code"], "litre", -amount) for amount in routes.values()
    ]
    metadata = helper["brightpath_conversion"]
    assert metadata["recipe_id"] == "spent-wafer-sawing-slurry-recycling-at-facility"
    (production,) = [e for e in helper["exchanges"] if e["type"] == "production"]
    assert (production["unit"], production["amount"]) == ("litre", 1)
    assert sorted(e["amount"] for e in helper["exchanges"] if e["type"] == "technosphere") == pytest.approx(
        [1.4e-11, 0.06, 0.1, 0.19, 1.1]
    )
    (release,) = [e for e in helper["exchanges"] if e["type"] == "biosphere"]
    assert (release["name"], release["unit"], release["amount"]) == ("Heat, waste", "megajoule", 3.96)
    assert not any("freight" in e["name"].lower() or "recycling, at plant" in e["name"] for e in helper["exchanges"])


@pytest.mark.parametrize(
    "target",
    [TARGET, BackgroundContext(TechnosphereProfile("uvek", "2026", "cutoff"), BiosphereProfile("uvek", "2026"))],
)
def test_recovered_wafer_sawing_products_keep_only_the_cutoff_handover(target):
    routes = {
        "bp-2d31e6e8ba74f213": ("silicon carbide", 1.25),
        "bp-4f6b0a23ac8247f9": ("silicon carbide", 2.5),
        "bp-52289684219e9b0f": ("triethylene glycol", 3.75),
        "bp-1485eda7f2c4bf3f": ("triethylene glycol", 5.0),
    }
    treatment = {**rule("bp-68068126e3f36342")["source"], "type": "technosphere", "amount": -1.0}
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, (_, amount) in routes.items()),
        treatment,
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, target, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    parent, *helpers = result.value.data
    by_code = {h["code"]: h for h in helpers}
    assert len(by_code) == 3
    for exchange, (material, amount) in zip(parent["exchanges"][1:-1], routes.values(), strict=True):
        assert (exchange["reference product"], exchange["unit"], exchange["amount"]) == (material, "kilogram", amount)
        stock = by_code[exchange["input"][1]]
        (production,) = stock["exchanges"]
        assert (production["type"], production["amount"]) == ("production", 1)
    service = by_code[parent["exchanges"][-1]["input"][1]]
    assert any(e["unit"] == "kilowatt hour" and e["amount"] == 1.1 for e in service["exchanges"])


def test_recovered_glycol_stock_does_not_approve_the_delivered_market():
    key = "bp-4cfebace89e5bd1c"
    original = foreground({**rule(key)["source"], "type": "technosphere", "amount": 1.0})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original
    (blocked,) = [i for i in result.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert (blocked.details["rule_id"], blocked.details["disposition"]) == (key, "outside_foreground_scope")


@pytest.mark.parametrize(
    "target",
    [TARGET, BackgroundContext(TechnosphereProfile("uvek", "2026", "cutoff"), BiosphereProfile("uvek", "2026"))],
)
def test_mineral_wool_collection_keeps_recycling_and_landfill_endpoints_separate(target):
    routes = {
        "bp-d79c1bee6a4fab03": ("swiss-mineral-wool-collection-to-recycling", ", to recycling", 0.03),
        "bp-a02fb5e48d17b633": ("mineral-wool-collected-for-inert-landfill", "construction waste landfill", 0.08),
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -2.0} for key in routes))
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, target, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    parent, *helpers = result.value.data
    by_code = {h["code"]: h for h in helpers}
    assert len(by_code) == 2
    for exchange, (recipe, fate, freight) in zip(parent["exchanges"][1:], routes.values(), strict=True):
        assert (exchange["unit"], exchange["amount"]) == ("kilogram", 2.0)
        helper = by_code[exchange["input"][1]]
        assert helper["brightpath_conversion"]["recipe_id"] == recipe
        disposal, transport = [e for e in helper["exchanges"] if e["type"] == "technosphere"]
        assert fate in disposal["name"] and (disposal["unit"], disposal["amount"]) == ("kilogram", 1.0)
        assert "lorry" in transport["name"] and (transport["unit"], transport["amount"]) == ("ton kilometer", freight)


@pytest.mark.parametrize("key", ["bp-c9b874c8b5ebebe0", "bp-6707e1ae398f54df"])
def test_mineral_wool_mixed_markets_cannot_inherit_the_old_collection_recipe(key):
    original = foreground({**rule(key)["source"], "type": "technosphere", "amount": -2.0})
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    (blocked,) = [i for i in result.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert (blocked.details["rule_id"], blocked.details["disposition"]) == (key, "reject")
    assert "separate road journey" in blocked.message


def test_material_waste_markets_refuse_wrong_routes_without_mutating_input():
    expected = {
        "bp-27cf83b0f4734423": "lower-moisture concrete fraction",
        "bp-c276cc8b782b2c02": "different regional weights",
        "bp-32fc216e24665d6f": "superseded regional routing",
        "bp-99e45ec387fc3981": "Routing every country to Swiss incineration",
        "bp-d3e52d5ba3e843bb": "adds a deconstruction stage",
        "bp-72a8ad74c81bdc51": "paper-mill lime-mud composition",
        "bp-a617a8579b052845": "solidifies mill scale with cement",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -2.0} for key in expected))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())

    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == expected.keys()
    for key, fragment in expected.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


@pytest.mark.parametrize(
    "target",
    [TARGET, BackgroundContext(TechnosphereProfile("uvek", "2026", "cutoff"), BiosphereProfile("uvek", "2026"))],
)
def test_pulp_sludge_allocated_products_keep_distinct_nutrient_and_liming_units(target):
    routes = {
        "nitrogen": ["bp-dd50ad6e3d9c5c68", "bp-aaba5c5c2e62b0ac", "bp-a4b8f6021cd5058f"],
        "phosphorus": ["bp-4004af3109279cab", "bp-9a2ec0e49f5d785c", "bp-baede45f2edf18cb"],
        "potassium": ["bp-8706c2c5a23bc215", "bp-b8a36454d7e23905", "bp-1a11fc53690ac810"],
        "liming": ["bp-cda709081179619d", "bp-ee914ea824006535", "bp-11c7557d8ba1026e"],
    }
    demands = [
        (role, key, amount)
        for role, keys in routes.items()
        for key, amount in zip(keys, (0.75, -1.5, 2.25), strict=True)
    ]
    original = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": amount, "formula": "dose"}
            for role, key, amount in demands
        )
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, target, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    parent, *helpers = result.value.data
    by_code = {h["code"]: h for h in helpers}
    assert len(by_code) == 4
    for exchange, (role, key, amount) in zip(parent["exchanges"][1:], demands, strict=True):
        assert (exchange["amount"], exchange["unit"], exchange["formula"]) == (amount, "kilogram", "dose")
        assert exchange["reference product"] == rule(key)["source"]["reference product"]
        helper = by_code[exchange["input"][1]]
        assert helper["brightpath_conversion"]["recipe_id"] == f"pulp-sludge-{role}-cutoff-stock-312"
        (production,) = helper["exchanges"]
        assert (production["type"], production["amount"]) == ("production", 1)


def test_pulp_sludge_stock_approval_does_not_clear_land_application_as_landfill():
    keys = ["bp-017cb0ce7f30473f", "bp-53116b4413bd1363", "bp-163393b1cc050faf"]
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -2.0} for key in keys))
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(keys, "reject")


@pytest.mark.parametrize(
    "target",
    [TARGET, BackgroundContext(TechnosphereProfile("uvek", "2026", "cutoff"), BiosphereProfile("uvek", "2026"))],
)
def test_isolated_cutoff_handover_preserves_waste_and_product_signs(target):
    expected = {
        "bp-782aa0fe35dbcf7a": (-2.5, 2.5, "rcm-lean-concrete-aggregate-receiving-stock-312"),
        "bp-31162f957bc156a9": (0.5, 0.5, "manganese-dioxide-battery-cutoff-stock-312"),
        "bp-3a4c5a92235c6c39": (1.0, 1.0, "nitrate-rich-process-purge-cutoff-handover-312"),
        "bp-f3ca7ebde96f926d": (-1.5, -1.5, "nitrate-rich-process-purge-cutoff-handover-312"),
    }
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": values[0]} for key, values in expected.items())
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, target, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    parent, *helpers = result.value.data
    assert len(helpers) == 3
    by_code = {h["code"]: h for h in helpers}
    for exchange, (_, amount, recipe) in zip(parent["exchanges"][1:], expected.values(), strict=True):
        assert (exchange["amount"], exchange["unit"]) == (amount, "kilogram")
        helper = by_code[exchange["input"][1]]
        assert helper["brightpath_conversion"]["recipe_id"] == recipe
        (production,) = helper["exchanges"]
        assert (production["type"], production["amount"]) == ("production", 1)


def test_steel_heat_coproduct_cannot_be_replaced_with_a_kilogram_of_steel():
    keys = ["bp-e95ed2963be7eca1", "bp-3b5611212c9f50f4", "bp-73e647b7a4f162a8"]
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.0} for key in keys))
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert {
        issue.details["rule_id"]: issue.details["disposition"]
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    } == dict.fromkeys(keys, "reject")


def test_archived_granular_carbon_recipes_cannot_supply_fresh_or_reactivated_product():
    cases = {
        "bp-e808e3bdc371b59f": "new granular sorbent from hard coal",
        "bp-cd9034c7a99199ed": "regional grid electricity, heat and ash treatment",
        "bp-d18c2cde59fa010a": "mix of regional grids and heat suppliers",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.0} for key in cases))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, fragment in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_legacy_unmounted_lcd_uses_complete_native_module_without_extra_assembly():
    original = foreground(
        {**rule("bp-7a3bce81ec325a28")["source"], "type": "technosphere", "amount": 2.5, "formula": "mass"}
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (parent,) = result.value.data
    (exchange,) = parent["exchanges"][1:]
    assert exchange["name"] == exchange["reference product"] == "LCD module, at plant"
    assert (exchange["amount"], exchange["unit"], exchange["formula"]) == (2.5, "kilogram", "mass")


def test_propane_machine_and_north_american_ingot_do_not_use_old_proxies():
    cases = {
        "bp-c2d08833986ab3cf": "candidate burns diesel",
        "bp-3e18b3af2fd06dd1": "European production mix ending at the cast-house gate",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.0} for key in cases))
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, fragment in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_ilmenite_restoration_retains_the_source_limestone_restoration_proxy_by_area():
    original = foreground({**rule("bp-24cd9f366ddc341b")["source"], "type": "technosphere", "amount": 2.25})
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (parent,) = result.value.data
    (exchange,) = parent["exchanges"][1:]
    assert exchange["name"] == exchange["reference product"] == "Recultivation, limestone mine"
    assert (exchange["amount"], exchange["unit"]) == (2.25, "square meter")


def test_delivered_clay_kaolin_and_indian_river_sand_cannot_use_old_candidates():
    cases = {
        "bp-09d503bdaf113659": "movement by road and rail",
        "bp-7d4666b1f033a9c2": "no global finished-product delivery",
        "bp-7ec10f36a2baad3e": "Delivery alone does not fix the extraction mismatch",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.0} for key in cases))
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, fragment in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_single_producer_liquid_chemical_markets_use_reviewed_native_plant_without_helper():
    endpoints = {
        "bp-c3b1beea5639b3e3": "Propylene glycol, liquid, at plant",
        "bp-fc82dcc3d3185026": "Allyl chloride, from reacting propylene and chlorine, at plant",
        "bp-1de3542379924d2f": "Allyl chloride, from reacting propylene and chlorine, at plant",
    }
    amounts = (1.25, 0.75, 2.5)
    original = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": amount, "formula": "dose"}
            for key, amount in zip(endpoints, amounts, strict=True)
        )
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (parent,) = result.value.data
    for exchange, name, amount in zip(parent["exchanges"][1:], endpoints.values(), amounts, strict=True):
        assert exchange["name"] == exchange["reference product"] == name
        assert (exchange["amount"], exchange["unit"], exchange["formula"]) == (amount, "kilogram", "dose")


def test_ketone_market_and_acetoacetic_acid_cannot_use_incomplete_old_routes():
    cases = {
        "bp-73e8940744b37a10": "native candidate only covers the conventional plant",
        "bp-19970a05738136f6": "different products",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.0} for key in cases))
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, fragment in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_indian_hard_coal_market_uses_delivered_mix_not_domestic_storage():
    original = foreground({**rule("bp-f642a8e3a6cd4a5c")["source"], "type": "technosphere", "amount": 2.25})
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (parent,) = result.value.data
    (exchange,) = parent["exchanges"][1:]
    assert exchange["name"] == exchange["reference product"] == "Hard coal supply mix"
    assert (exchange["location"], exchange["amount"], exchange["unit"]) == ("IN", 2.25, "kilogram")


def test_unmatched_regional_energy_and_ash_markets_remain_blocked():
    cases = {
        "bp-32b5efa194773e30": (2.0, "explicitly excluding the Quebec market"),
        "bp-39a1c07a1e6b583c": (2.0, "no Ecuador production input"),
        "bp-29403438166292a1": (2.0, "does not represent the imported coal"),
        "bp-daed85adc1fa3b47": (-2.0, "omits the rest of the physical market"),
    }
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, (amount, _) in cases.items())
    )
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, (_, fragment) in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_foam_glass_market_uses_one_native_plate_without_archived_helper():
    original = foreground({**rule("bp-9186a15d39b6f600")["source"], "type": "technosphere", "amount": 2.25})
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (parent,) = result.value.data
    (exchange,) = parent["exchanges"][1:]
    assert exchange["name"] == exchange["reference product"] == "Foam glass, at plant"
    assert (exchange["amount"], exchange["unit"]) == (2.25, "kilogram")


def test_historical_board_slag_mine_and_carbonate_helpers_remain_blocked():
    cases = {
        "bp-eb7032a456cbff46": "European market adds road and rail",
        "bp-9d3c292927f103ac": "market adds regional road, rail and transoceanic freight",
        "bp-dc22c7fb969d8fa6": "European no-burden slag producer",
        "bp-03f7ef8484d90cd9": "no checked UVEK inventory for the complete built asset",
        "bp-317644ebe59927ef": "not refined cobalt",
        "bp-71ef98905f20abb5": "not lanthanum oxide",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.0} for key in cases))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, fragment in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_legacy_lmo_pack_and_complete_bike_are_distinct_native_products():
    pack = "Battery, LiIo, rechargeable, prismatic, at plant"
    bike = "Electric bicycle, at regional storage"
    expected = {
        "bp-97dd54ac63a53ab2": (pack, "kilogram", 1.25),
        "bp-5148f65d8d339826": (pack, "kilogram", 2.5),
        "bp-e59b181d742d52b6": (bike, "unit", 1),
        "bp-3865c44e3f1f1945": (bike, "unit", 2),
        "bp-577ea8c7bdedf476": (bike, "unit", 3),
    }
    original = foreground(
        *(
            {**rule(key)["source"], "type": "technosphere", "amount": amount, "formula": "quantity"}
            for key, (_, _, amount) in expected.items()
        )
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (parent,) = result.value.data
    for exchange, (name, unit, amount) in zip(parent["exchanges"][1:], expected.values(), strict=True):
        assert exchange["name"] == exchange["reference product"] == name
        assert (exchange["unit"], exchange["amount"], exchange["formula"]) == (unit, amount, "quantity")


def test_reviewed_pulp_chemical_supplies_use_native_plant_once():
    expected = {
        "bp-ff104fcb6360596e": "Chlorine dioxide, at plant",
        "bp-eb13cb39b0f5fbce": "Retention aids, in paper production, at plant",
        "bp-8d2ec25ccb852299": "Sulphite, at plant",
    }
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": 2.25, "formula": "mass"} for key in expected)
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (parent,) = result.value.data
    for exchange, name in zip(parent["exchanges"][1:], expected.values(), strict=True):
        assert exchange["name"] == exchange["reference product"] == name
        assert (exchange["unit"], exchange["amount"], exchange["formula"]) == ("kilogram", 2.25, "mass")


def test_unmatched_biowaste_small_boiler_heat_and_pulp_suppliers_do_not_convert():
    cases = {
        "bp-3265687c876ddcc2": (-1.0, "cannot turn collected material into treatment"),
        "bp-c4d0ead5727b48e9": (1.0, "mostly cogeneration"),
        "bp-1039d8cd20c7b48f": (1.0, "gate-only mill drops material impacts"),
        "bp-e6d31064647d028b": (1.0, "maps both production branches to the same native coproduct"),
    }
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, (amount, _) in cases.items())
    )
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, (_, fragment) in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_liquid_ozone_and_biomass_methanol_map_to_native_reference_products():
    endpoints = {
        "bp-a0edce43a67009b0": ("Ozone, liquid, at plant", "RER"),
        "bp-66eda42a6052dcd5": ("Methanol, from biomass, at regional storage", "CH"),
    }
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": 2.25, "formula": "mass"} for key in endpoints)
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (parent,) = result.value.data
    for exchange, (name, region) in zip(parent["exchanges"][1:], endpoints.values(), strict=True):
        assert exchange["name"] == exchange["reference product"] == name
        assert (exchange["location"], exchange["unit"], exchange["amount"], exchange["formula"]) == (
            region,
            "kilogram",
            2.25,
            "mass",
        )


def test_old_solvent_rare_earth_molybdenum_and_brine_recipes_remain_blocked():
    cases = {
        "bp-2aeccc7be920558e": "without the solvent",
        "bp-607f324065d6487f": "scaled neodymium oxide",
        "bp-082cc2361b7e427d": "scaled neodymium oxide",
        "bp-ae3a127d0bb53da7": "no explicit wet-mass grade",
        "bp-da6fa8e08abc0952": "depends on the unverified concentrate market",
        "bp-8c9638f0b5439efb": "site-specific brine",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.0} for key in cases))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, fragment in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_named_boiling_water_generation_does_not_use_other_region_plant_proxies():
    us = (
        "bp-84cd20d511523861",
        "bp-a5fe71cae06fee0c",
        "bp-dc6454b3927c8fb5",
        "bp-fb1fc16f383a5d7c",
        "bp-7c8046edbb88dcc3",
        "bp-0585e34adb93af3f",
    )
    other = ("bp-219063a93ae81de4", "bp-393b8e47fe2f85e5", "bp-f84a9a8a60006e9b")
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.0} for key in us + other))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == set(us + other)
    assert all(issue.details["disposition"] == "reject" for issue in issues.values())
    assert all("national US candidate" in issues[key].message for key in us)
    assert all("do not agree on any" in issues[key].message for key in other)


def test_named_coproduct_routes_and_chemical_grades_block_generic_proxies():
    cases = {
        "glacial-grade": (
            "bp-35ce346d639d7417",
            "bp-de78e8182f6edec9",
            "bp-7c1d8f1d34d8ad4b",
            "bp-840054050f3c6183",
            "bp-42cf7e5870ac43db",
        ),
        "stated production and allocation boundary": ("bp-e34a0a81f4b9a854", "bp-66972cc5748124fd", "bp-c08e71d9f23a775e"),
        "quenching and operating inventory": ("bp-5e9f6ad10d8f1cea", "bp-a0a9272b00e1276b", "bp-3b2b74ffecb604f6"),
        "no dry-matter assay": ("bp-10aadeb3efadf22a", "bp-fb747e2d020f2735", "bp-ddc2f56713099105"),
    }
    keys = {key: fragment for fragment, group in cases.items() for key in group}
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.0} for key in keys))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == keys.keys()
    for key, fragment in keys.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_reviewed_material_and_blend_links_preserve_supply_quantities():
    endpoints = {
        "bp-8f1f329ac84afcfe": ("Silicon, electronic grade, at plant", "DE"),
        "bp-9c64d2de82f56926": ("Lead concentrate, at beneficiation", "GLO"),
        "bp-ae516e4f23ddaff3": ("Silver, from combined gold-silver production, at refinery", "PE"),
        "bp-1c9c82f3ed085976": ("Gold, from combined gold-silver production, at refinery", "CL"),
        "bp-2322c6e4612155ec": ("Silver, from combined gold-silver production, at refinery", "CL"),
        "bp-33cbe77f23a30696": ("Soybean meal, at oil mill", "BR"),
        "bp-34b936b601292dfc": ("Petrol, two-stroke blend, at regional storage", "CH"),
        "bp-d6841441db21346d": ("xx Glycerine, from palm oil, at esterification plant", "MY"),
        "bp-d93b8c0399a26dc2": ("Ethanol, 99.7% in H2O, from biomass, at distillation", "BR"),
    }
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": 2.25, "formula": "mass"} for key in endpoints)
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (parent,) = result.value.data
    for exchange, (name, region) in zip(parent["exchanges"][1:], endpoints.values(), strict=True):
        assert exchange["name"] == exchange["reference product"] == name
        assert (exchange["location"], exchange["unit"], exchange["amount"], exchange["formula"]) == (
            region,
            "kilogram",
            2.25,
            "mass",
        )


def test_unverified_metal_charges_slag_and_graphite_extraction_are_blocked():
    cases = {
        "bp-166a7df3eaad1da4": "ferrochromium",
        "bp-d17d4396d4c5fc50": "ferrochromium",
        "bp-8fca23d8c2dcba54": "smelter slag fate",
        "bp-bd7a3ab71671dd1d": "smelter slag fate",
        "bp-97a97bd0fec59ae7": "withdrawing graphite",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.0} for key in cases))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, fragment in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_gold_refinery_feed_and_mine_capacity_cannot_be_assumed():
    cases = {
        "bp-d92988c8298deb2b": "global feed market",
        "bp-aa863ba2dded2581": "incoming air and road transport",
        "bp-f795bc3c57b63093": "common design throughput and lifetime",
        "bp-f785cf4d6dfca9bc": "common design throughput and lifetime",
        "bp-0044a0201612d427": "zinc refinery residues",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.0} for key in cases))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, fragment in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_mineral_candidates_require_compatible_process_and_waste_boundaries():
    cases = {
        "bp-8b7e46beaa41d567": "antimony-specific slag streams",
        "bp-5aa7678a2cda687f": "antimony-specific slag streams",
        "bp-415c1b892554aba2": "Australian heavy mineral sands",
        "bp-7bd1cf119aa529a6": "cannot supply the iron",
        "bp-21396a759bfb685a": "without equivalent waste treatment links",
        "bp-9718c15b0028305a": "mixed bastnaesite and monazite",
        "bp-8fbce4259e9caaed": "mixed bastnaesite and monazite",
        "bp-de94ba8b3194486f": "mixed bastnaesite and monazite",
        "bp-9f015c97780b21df": "individual-metal mass basis",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 1.0} for key in cases))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, fragment in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_steel_rolling_landfill_preserves_the_wet_mass_with_a_positive_treatment_demand():
    keys = ("bp-49c569a1657f9dfd", "bp-58d82d8f872738c4")
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -2.5} for key in keys))
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (parent,) = result.value.data
    for exchange in parent["exchanges"][1:]:
        assert exchange["name"] == "Disposal, sludge from steel rolling, 20% water, to residual material landfill"
        assert (exchange["location"], exchange["unit"], exchange["amount"]) == ("CH", "kilogram", 2.5)


def test_general_scrubber_coal_and_sludge_links_preserve_rejections():
    cases = {
        "bp-e95559839ab1adf1": (1.0, "separate gypsum waste and wastewater treatment"),
        "bp-62d48c366097c842": (1.0, "separate gypsum waste and wastewater treatment"),
        "bp-170c3b6eced6e02c": (1.0, "passes the single rest-of-world producer through"),
        "bp-f65fd3db83080085": (1.0, "Milling tailings alone do not verify"),
        "bp-ca06890a8b227170": (1.0, "same unprepared product"),
        "bp-d4999e923693a0e8": (-1.0, "entirely wet oil-separator sludge"),
        "bp-36a7625625cc59e0": (-1.0, "entirely wet oil-separator sludge"),
    }
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for key, (amount, _) in cases.items())
    )
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, (_, fragment) in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_waste_boundary_rejections_also_block_permissive_conversion():
    cases = {
        "bp-01a2f10d82f17680": "changes the delivered-voltage boundary",
        "bp-f838bfed093038af": "rather than pickup of the spent converter",
        "bp-74fb438daa14c581": "does not record that separate catalyst handoff",
        "bp-b95fdd2e1bf567c7": "does not separately document the cut-off iron handoff",
        "bp-3d2635da04cf39a4": "hexavalent chromium",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": -1.75} for key in cases))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, fragment in cases.items():
        assert issues[key].details["disposition"] == "reject" and fragment in issues[key].message


def test_empty_mixed_plastic_cutoff_stock_does_not_add_treatment():
    source = rule("bp-0054fbc2f6f7280f")["source"]
    original = foreground(*({**source, "type": "technosphere", "amount": amount} for amount in (1.75, -1.25)))
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before
    (converted,) = result.value.data
    links = [exchange for exchange in converted["exchanges"] if exchange["type"] == "technosphere"]
    assert [(link["name"], link["location"], link["unit"], link["amount"]) for link in links] == [
        ("xx Recycling mixed plastics", "RER", "kilogram", 1.75),
        ("xx Recycling mixed plastics", "RER", "kilogram", -1.25),
    ]


def test_unverified_treatment_and_chemical_routes_cannot_execute():
    cases = {
        "bp-478558bb4cdfeb49": (-1, "three regional providers"),
        "bp-6a41568fcdb40cf8": (-1, "does not retain the separate board-market freight"),
        "bp-c256cfd5b6a06b97": (-1, "same rejected dismantling recipe"),
        "bp-c17a429c72e02106": (1, "already models partial esterification"),
        "bp-070e9052d0bafbf9": (-1, "surface or trench disposal and plasma incineration"),
        "bp-4a88ca3b0294dfe2": (1, "consumes 1-propanol"),
        "bp-2adfa984b0540abc": (1, "consumes 1-propanol"),
        "bp-3d8ac1efef63ccc5": (1, "recovered benzene"),
        "bp-628ad287fffd9bb5": (1, "recovered cumene"),
        "bp-1ee58b612daa5f30": (1, "no separate resorcinol recovery branch"),
        "bp-5c638625e0bad2bf": (1, "one of the source registry identities"),
    }
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": sign} for key, (sign, _) in cases.items())
    )
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, (_, reason) in cases.items():
        assert issues[key].details["disposition"] == "reject" and reason in issues[key].message


def test_conflicting_supply_phase_and_missing_distribution_block_conversion():
    cases = {
        "unit-process description says gaseous": (
            "bp-fc72ef125f4018e0",
            "bp-e7426eaf2fc237a0",
            "bp-94f326c8ae6df9e2",
            "bp-4bd1768f4f78c776",
            "bp-bc4086f972b8b3f1",
            "bp-d7a4441ac7e6c1fb",
            "bp-d1a63bc971f930f2",
            "bp-d40aa1c9e62e5b27",
            "bp-c57deb1162396b35",
        ),
        "explicit source sea and delivery-van legs": ("bp-a770388f8dc9114f",),
        "without a documented equivalent shipment to end users": ("bp-c431646586d34823", "bp-4a486ab4e9c09f52"),
        "does not document those product distribution legs": ("bp-070ff1cbdc61181c",),
    }
    reasons = {key: reason for reason, keys in cases.items() for key in keys}
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in reasons))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == reasons.keys()
    for key, reason in reasons.items():
        assert issues[key].details["disposition"] == "reject" and reason in issues[key].message


def test_european_monochloroacetic_acid_market_retains_the_kilograms():
    original = foreground({**rule("bp-b63162de09971dca")["source"], "type": "technosphere", "amount": 2.75})
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before and len(result.value.data) == 1
    _, exchange = result.value.data[0]["exchanges"]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        "xx Chloroacetic acid, at plant",
        "RER",
        "kilogram",
        2.75,
    )


def test_specialty_chemical_formulations_and_regional_supply_are_not_interchangeable():
    cases = {
        "bp-9919d80817a53cb9": "no identified tall-oil or rosin input",
        "bp-4bc726fed3558bb7": "Neither authorizes a universal",
        "bp-65a0ab4bcd82b8da": "economically allocated Solvay soda-plant coproduct",
        "bp-72f516b5e0eacada": "from the Sichuan rare-earth-oxide chain",
        "bp-43b6a9f0234e9538": "does not establish isolated salt",
        "bp-5c9bdf4fe5fb4cbb": "instead purchases elemental lithium",
        "bp-3836ac2dbe482318": "not that outbound distribution",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2.75} for key in cases))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, reason in cases.items():
        assert issues[key].details["disposition"] == "reject" and reason in issues[key].message


def test_generic_hydrogen_and_coal_stove_keep_the_reference_quantities():
    hydrogen = ("Hydrogen production, steam methane reforming of natural gas, 25 bar", "CH", "kilogram")
    expected = {
        "bp-bd62f68c428b2e97": hydrogen,
        "bp-24c0c6273a0ce286": hydrogen,
        "bp-7bb50f20e9a2fc80": ("Coal stove, 5-15 kW", "RER", "unit"),
    }
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": amount} for amount, key in enumerate(expected, 1))
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before and len(result.value.data) == 1
    observed = [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]]
    assert observed == [(*target, amount) for amount, target in enumerate(expected.values(), 1)]


def test_rejected_energy_and_vehicle_links_do_not_execute():
    cases = {
        "bp-fa00473838c28001": "does not preserve coproduct allocation",
        "bp-f07df18a1312f4a2": "estimated average distance",
        "bp-7927c1527378db97": "specifically for electricity used in the aluminium industry",
        "bp-b00463aef12202fd": "does not establish the output voltage",
        "bp-515b6d3a619d119e": "omits countries including Libya, Ghana and Sudan",
        "bp-7ea89e3a078e1f30": "applies the factors for one Airbus EC 135 VIP type",
        "bp-5362b524ceb27d65": "no identified second fate for the remainder",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in cases))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, reason in cases.items():
        assert issues[key].details["disposition"] == "reject" and reason in issues[key].message


def test_green_sawdust_uses_native_mill_mix_without_a_helper():
    source = rule("bp-77fb62f005e82cca")["source"]
    original = foreground({**source, "type": "technosphere", "amount": 3.5})
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before and len(result.value.data) == 1
    _, exchange = result.value.data[0]["exchanges"]
    assert (exchange["name"], exchange["location"], exchange["unit"], exchange["amount"]) == (
        "Saw dust, production mix, wet, measured as dry mass, at sawmill",
        "RER",
        "kilogram",
        3.5,
    )


def test_wafer_refrigerant_and_metal_scope_mismatches_block_conversion():
    cases = {
        "bp-105399f58d23ea06": "treatment described for photovoltaic wafer residues",
        "bp-82a9d1270b309da2": "each ten times larger",
        "bp-834dcb7a07761826": "does not give a nickel fraction",
        "bp-c3ec1fbbebe15dd9": "same refining grade",
        "bp-45b288aaf76baa5a": "seven kilograms of inert waste disposal",
        "bp-eaeaec314194e49e": "zinc at regional storage and subtracts zinc concentrate",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in cases))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, reason in cases.items():
        assert issues[key].details["disposition"] == "reject" and reason in issues[key].message


def test_active_acid_and_ethylene_oxide_keep_their_plant_gate_kilograms():
    expected = {
        "bp-965692d59ea27f4d": "Hydrochloric acid, from the reaction of hydrogen with chlorine, at plant",
        "bp-20aeffe0dbc748b1": "Ethylene oxide, at plant",
    }
    original = foreground(
        *({**rule(key)["source"], "type": "technosphere", "amount": i} for i, key in enumerate(expected, 2))
    )
    before = deepcopy(original.data)
    result = execute_background_migration(
        original, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert original.data == before and len(result.value.data) == 1
    links = result.value.data[0]["exchanges"][1:]
    assert [(link["name"], link["location"], link["unit"], link["amount"]) for link in links] == [
        (name, "RER", "kilogram", i) for i, name in enumerate(expected.values(), 2)
    ]


def test_industrial_coproducts_and_conflicting_chemical_references_stay_blocked():
    cases = {
        "bp-a6c687a778b5e5be": "economically allocated coproduct of viscose",
        "bp-7ced9ce7b949ea73": "a saleable grade for the exact source coproduct",
        "bp-f0a13a136ea855fd": "a common allocation and accounting boundary",
        "bp-444a403f4bd32a2c": "forwards one producer without separate delivery",
        "bp-6608003802de6be9": "recovered refinery sulfur",
        "bp-fe3866ff56f1d042": "recovered refinery sulfur",
        "bp-1f2e167a767b658c": "identify the polymer PTFE",
        "bp-b05bb60e6200da3a": "identify the polymer PTFE",
        "bp-763c96d6213131e2": "does not report that substance separately",
        "bp-09d727cfea63b5aa": "does not report that substance separately",
    }
    original = foreground(*({**rule(key)["source"], "type": "technosphere", "amount": 2} for key in cases))
    before = deepcopy(original.data)
    result = execute_background_migration(original, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is original and not result.report.changes
    assert original.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for key, reason in cases.items():
        assert issues[key].details["disposition"] == "reject" and reason in issues[key].message


def test_algerian_lng_preserves_net_energy_and_generic_tdi_preserves_mass():
    gas, tdi = ("bp-bd6915c9bdfd9628", "bp-2b306af8eaa5571c")
    doc = foreground(*({**rule(k)["source"], "type": "technosphere", "amount": 3.0} for k in (gas, tdi)))
    before = deepcopy(doc.data)
    result = execute_background_migration(
        doc, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert doc.data == before and len(result.value.data) == 1
    _, gas_link, tdi_link = result.value.data[0]["exchanges"]
    assert (gas_link["name"], gas_link["location"], gas_link["unit"]) == (
        "Natural gas, liquefied, at freight ship",
        "DZ",
        "cubic meter",
    )
    assert gas_link["amount"] * 37.2 == pytest.approx(3.0 * 36.0)
    assert (tdi_link["name"], tdi_link["location"], tdi_link["unit"], tdi_link["amount"]) == (
        "Toluene diisocyanate, at plant",
        "RER",
        "kilogram",
        3.0,
    )


def test_factory_gate_coproduct_and_repository_links_preserve_rejections():
    cases = {
        "bp-a8be2f7f33e17cdc": (1, "generic road and rail exchanges with no named endpoints"),
        "bp-c7114730f8d2f843": (1, "generic road and rail exchanges with no named endpoints"),
        "bp-dae4c7f94ce27931": (1, "generic road and rail exchanges with no named endpoints"),
        "bp-73f1988d0d13d138": (1, "generic road and rail exchanges with no named endpoints"),
        "bp-d5c825b3935ae915": (1, "does not identify that version or allocation"),
        "bp-001031736762df88": (1, "does not identify that version or allocation"),
        "bp-9c81f373f5a46f9e": (1, "not a kilogram of solution"),
        "bp-0a6306fc72d4b965": (1, "does not independently verify"),
        "bp-bfcb28d73ef1b328": (1, "a chlor-alkali mix with a separate liquefaction burden"),
        "bp-dbd4ac0824521113": (-1, "a repository with its own separate freight"),
        "bp-1e59a8c73287ca30": (-1, "a repository with its own separate freight"),
    }
    doc = foreground(
        *({**rule(k)["source"], "type": "technosphere", "amount": sign} for k, (sign, _) in cases.items())
    )
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for k, (_, reason) in cases.items():
        assert issues[k].details["disposition"] == "reject" and reason in issues[k].message


def test_construction_market_reuses_only_the_reviewed_infrastructure_unit():
    keys = ("bp-2eeffe7bb18ba877", "bp-b5b268c2cc896170")
    doc = foreground(*({**rule(k)["source"], "type": "technosphere", "amount": i} for i, k in enumerate(keys, 1)))
    before = deepcopy(doc.data)
    result = execute_background_migration(
        doc, TARGET, PackageCatalogProvider(), MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    )
    assert result.succeeded, result.report.to_json()
    assert doc.data == before
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        ("Uranium enrichment diffusion plant", "US", "unit", 1),
        ("Uranium enrichment diffusion plant", "US", "unit", 2),
    ]


def test_no_unrestricted_link_for_unverified_grade_freight_or_reference_basis():
    cases = {
        "bp-66a68dd9dc2aab4b": "particular coproduct",
        "bp-2a2a93ed109f3aac": "industrial eco-profile",
        "bp-429ceb894fe308a7": "reopen only if the native raw material grade",
        "bp-aa8b741825dce67b": "reopen only if the native raw material grade",
        "bp-91897b4ef7d4267c": "does not identify those shipments",
        "bp-cfe724f093841f8d": "fuel blends differ",
        "bp-5216bf5280ca52d1": "fuel blends differ",
        "bp-5ef2f48ac03cb7ab": "Reject the one-to-one match",
        "bp-27c98cbbd393191d": "Reject the one-to-one match",
        "bp-890a831792cce052": "Reject the one-to-one match",
    }
    doc = foreground(*({**rule(k)["source"], "type": "technosphere", "amount": 2} for k in cases))
    before = deepcopy(doc.data)
    result = execute_background_migration(doc, TARGET, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert not result.succeeded and result.value is doc and not result.report.changes
    assert doc.data == before
    issues = {
        issue.details["rule_id"]: issue
        for issue in result.report.issues
        if issue.code == "migration.uvek_supplier_quality_blocked"
    }
    assert issues.keys() == cases.keys()
    for k, reason in cases.items():
        assert issues[k].details["disposition"] == "reject" and reason in issues[k].message
