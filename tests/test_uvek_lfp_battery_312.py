"""Replay the archived LFP pack recipe and keep the live supplier decision independent."""

import json
import math
from copy import deepcopy

import pytest

from brightpath import (
    DATA_DIR,
    BackgroundContext,
    BiosphereProfile,
    BrightwayInventory,
    FormatProfile,
    InventoryContext,
    TechnosphereProfile,
)
from brightpath.background.rule_approvals import compatibility_rule_fingerprint
from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.exceptions import MigrationError
from brightpath.migrations.resources import load_uvek_technosphere_resource

REVIEW = json.loads((DATA_DIR / "export/uvek_lfp_battery_312_review.json").read_text())
(ROW,) = REVIEW["records"]


def context(family, version, model="cutoff"):
    return InventoryContext(
        FormatProfile("brightway_excel"),
        BackgroundContext(TechnosphereProfile(family, version, model), BiosphereProfile("ecoinvent", "3.10")),
    )


def consumer(amount, uncertainty=2):
    fg = {"name": "LFP battery user", "reference product": "output", "location": "CH", "unit": "unit"}
    edge = {
        **ROW["original_rule"]["source"],
        "type": "technosphere",
        "amount": amount,
        "formula": "battery_mass",
        "uncertainty type": uncertainty,
        "loc": math.log(abs(amount)) if uncertainty == 2 else amount,
        "scale": 0.2,
        "negative": amount < 0,
        "audit note": "Preserve caller information",
    }
    if uncertainty == 3:
        edge.update(minimum=amount - 1, maximum=amount + 1)
    return [{**fg, "exchanges": [{**fg, "amount": 1, "type": "production"}, edge]}]


def policy(approved=True):
    resource = load_uvek_technosphere_resource()
    rule = next(r for r in resource["replace"] if r["id"] == ROW["rule_id"])
    fingerprint = compatibility_rule_fingerprint(
        resource,
        "replace",
        rule,
        TechnosphereProfile("ecoinvent", "3.12", "cutoff"),
        TechnosphereProfile("uvek", "2025", "cutoff"),
    )
    return MigrationPolicy(
        approved_compatibility_rules=(fingerprint,) if approved else (), on_information_loss=PolicyAction.WARN
    )


@pytest.mark.parametrize("amount", [-2.5, 2.5])
@pytest.mark.parametrize("uncertainty", [2, 3])
@pytest.mark.parametrize("release", ["2025", "2026"])
def test_archived_lfp_packs_keep_signed_mass_statistics_and_delivery(
    amount, uncertainty, release, authored_uvek_review
):
    source = consumer(amount, uncertainty)
    before = deepcopy(source)
    result = BrightwayInventory.from_data(source, context=context("ecoinvent", "3.12")).migrate_background(
        context("uvek", release).background, policy=policy()
    )
    assert source == before and len(result.data) == 2
    edge = result.data[0]["exchanges"][1]
    for key in (
        "amount",
        "formula",
        "uncertainty type",
        "loc",
        "scale",
        "negative",
        "minimum",
        "maximum",
        "audit note",
    ):
        if key in before[0]["exchanges"][1]:
            assert edge[key] == before[0]["exchanges"][1][key]
    (helper,) = result.data[1:]
    assert helper["unit"] == "kilogram"
    assert [e["amount"] for e in helper["exchanges"] if e["type"] == "production"] == [1]
    inputs = [e for e in helper["exchanges"] if e["type"] != "production"]
    assert len(inputs) == 6 and all(e["type"] == "technosphere" for e in inputs)
    packs = [e for e in inputs if e["unit"] == "kilogram"]
    assert len(packs) == 2
    assert all(e["name"] == "Battery, LiIo, rechargeable, prismatic,LiFePO4" for e in packs)
    assert [e["amount"] for e in packs] == [0.7325, 0.2675]
    assert not any("NMC" in e["name"] or "cell" in e["name"].casefold() for e in packs)
    freight = [e for e in inputs if e["unit"] == "ton kilometer"]
    assert [e["amount"] for e in freight] == [0.06231, 0.3196, 1.112, 0.01533]
    for got, want in zip(inputs, REVIEW["recipes"][ROW["recipe_id"]]["inputs"], strict=True):
        for key in ("uncertainty type", "loc", "scale", "negative", "pedigree", "scale without pedigree"):
            if key in want:
                assert got[key] == want[key]


def test_live_lfp_pack_uses_reconstructed_delivery_only_for_reviewed_foregrounds():
    source = consumer(2.5)
    origin = context("ecoinvent", "3.12")
    target = context("uvek", "2025").background
    policy = MigrationPolicy.permissive()
    unreviewed = BrightwayInventory.from_data(source, context=origin)
    with pytest.raises(MigrationError) as failure:
        unreviewed.migrate_background(target, policy=policy)
    (finding,) = [i for i in failure.value.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
    assert finding.details["disposition"] == "outside_foreground_scope"
    assert unreviewed.data == source

    decision = load_uvek_quality_review()["decisions"][ROW["rule_id"]]
    # Only the locomotive has both a workbook code and a CLIC publication code.
    codes_by_identity = {}
    for owner in decision["foregrounds"]:
        codes_by_identity.setdefault(tuple(owner["identity"]), set()).add(owner["code"])
    assert len(decision["foregrounds"]) == 3 and len(codes_by_identity) == 2
    assert {identity[0]: codes for identity, codes in codes_by_identity.items()} == {
        "battery capacity supply, Li-ion MIX, static, ecoinvent 3.12": {"clic-e1323c8ace024f9b83ab436c05f62173"},
        "production of locomotive, fuel cell, hydrogen": {
            "664ef89da77ee1ee5dad042286dc51df",
            "clic-40b6886d7b124ecb8dc57374572e2fa7",
        },
    }
    for owner in decision["foregrounds"]:
        fields = ("name", "reference product", "location", "unit")
        identity = dict(zip(fields, owner["identity"], strict=True))
        data = [
            {
                **identity,
                "code": owner["code"],
                "exchanges": [
                    {**identity, "amount": 1, "type": "production"},
                    deepcopy(source[0]["exchanges"][1]),
                ],
            }
        ]
        result = BrightwayInventory.from_data(data, context=origin).migrate_background(target, policy=policy)
        foreground, helper = result.data
        assert foreground["exchanges"][1]["amount"] == 2.5
        assert helper["brightpath_conversion"]["recipe_id"] == "clic-delivered-lfp-static-capacity-pack"
        inputs = [exchange for exchange in helper["exchanges"] if exchange["type"] != "production"]
        assert len(inputs) == 4
        assert sorted(e["amount"] for e in inputs if e["unit"] == "kilogram") == [0.2, 0.8]


@pytest.mark.parametrize(
    "version,model,approved",
    [
        ("3.9", "cutoff", True),
        ("3.10", "cutoff", True),
        ("3.12", "consequential", True),
        ("3.12", "cutoff", False),
    ],
)
def test_other_profiles_and_missing_approval_keep_the_source_unchanged(version, model, approved):
    source = consumer(-1)
    before = deepcopy(source)
    with pytest.raises(MigrationError):
        BrightwayInventory.from_data(source, context=context("ecoinvent", version, model)).migrate_background(
            context("uvek", "2026").background, policy=policy(approved)
        )
    assert source == before
