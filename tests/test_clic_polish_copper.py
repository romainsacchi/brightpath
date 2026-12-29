"""Check the Głogów intermediate balances and the paired workbook positions."""

from copy import deepcopy
from dataclasses import replace

import pytest

from brightpath import BackgroundContext, BiosphereProfile, FormatProfile, InventoryContext, TechnosphereProfile
from brightpath.background import PackageCatalogProvider, execute_background_migration, uvek_quality
from brightpath.background.migration import UVEK_IMPORT_TARGET
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.migrations.resources import load_uvek_technosphere_resource
from brightpath.models import InventoryDocument
from scripts.review_clic_polish_copper import ANODE, MATTE, reviewed_polish_copper_recipes
from scripts.review_clic_supplier_endpoints import reviewed_clic_helper_recipes

_ANODE = "bp-1240bf1e5820731a"
_SULFATE = "bp-2fe923231e331f54"
_BINDER = "clic-glogow-liquid-binder"
_SHAFT = ("rawclic-reviewed-0183", "clic-c02e87dfd96045ee9c412cf992b79ec0")
_FLASH = ("rawclic-reviewed-0185", "clic-1149d28122684efbabe866e47b88e720")


def test_glogow_intermediates_match_the_archive_resources_and_end_before_electrorefining():
    recipes = dict(reviewed_polish_copper_recipes())
    assert set(recipes) == {ANODE, MATTE}
    assert recipes == {key: item for key, item in reviewed_clic_helper_recipes() if key in recipes}
    packaged = load_uvek_technosphere_resource()["recipes"]
    for key, recipe in recipes.items():
        assert packaged[key] == recipe
        assert recipe["location"] == "PL" and recipe["unit"] == "kilogram"
        assert all(x["amount"] > 0 for x in recipe["inputs"])
        assert all("cathode" not in x.get("name", "").lower() for x in recipe["inputs"])
    anode, matte = ({x.get("recipe") or x["name"]: x["amount"] for x in recipes[k]["inputs"]} for k in (ANODE, MATTE))
    blister = "Copper, blister-copper, at primary smelter"
    concentrate = "Copper concentrate, at beneficiation"
    assert blister not in matte and concentrate not in anode
    assert anode[blister] * 0.98 == pytest.approx(0.9975)
    assert anode["Natural gas, high pressure, at consumer"] == pytest.approx(1.112)
    assert anode["Electricity, high voltage, at grid"] == pytest.approx(0.0274)
    assert anode["Sulfur dioxide"] == pytest.approx(1.494 * 82.5e-6)
    assert anode["Arsenic ion"] * 460e6 == pytest.approx(46.5)
    # Copper in concentrate and returned converter slag balances copper
    # in matte, outgoing slag and the lead-rich fines.
    feed = matte[concentrate]
    assert 0.22 * feed + 0.22 * 0.065 == pytest.approx(0.56 + 0.56 * 2.2 * 0.004 + feed * 43.6 / 900 * 0.017)
    assert matte[_BINDER] == pytest.approx(feed * 110 / 900)
    assert matte["Hard coal coke, at plant"] == pytest.approx(29.5 * feed / 10)
    incoming = feed * (0.12 + (58 * 0.006 + 32 * 0.007) / 900) + matte[_BINDER] * 0.5 * 0.08
    in_gas = incoming - 0.21 - feed * 43.6 / 900 * 0.105
    captured = matte["Quicklime, milled, loose, at plant"] / 1.1
    assert matte["Sulfur dioxide"] + captured == pytest.approx(in_gas * 64.066 / 32.065)
    assert matte["Sulfur dioxide"] == pytest.approx(captured * 0.028 / 0.972)
    assert matte["Process-specific burdens, residual material landfill"] == pytest.approx(1.05 * captured)
    assert all("sulfate" not in name.lower() for name in matte)


def _rows(version, codes):
    decisions = uvek_quality.load_uvek_quality_review()["decisions"]
    decision = decisions[_ANODE]
    assert decision["confidence"] == decisions[_SULFATE]["confidence"] == "medium"
    assert decisions[_SULFATE]["alternatives_only"]
    (scope,) = [
        alt
        for alt in uvek_quality.reviewed_recipe_alternatives(decision)
        if alt["recipe_id"] == ANODE and alt["runtime_foreground_codes"] == {codes[1]: codes[0]}
    ]
    (owner,) = scope["foregrounds"]
    rows = deepcopy(scope["required_inputs"])
    demand = dict(
        zip(("name", "reference product", "location", "unit"), decision["witnesses"]["source"]["identity"], strict=True)
    )
    purchase = {**demand, "type": "technosphere", **scope["exchange_match"]}
    if codes == _FLASH:
        rows.insert(3, purchase)
        assert [x["amount"] for x in rows[:4]] == pytest.approx(
            [v * 0.9976575482095923 / 230000 for v in (20000, 19000, 85, 5200)]
        )
        assert rows[1]["name"] == rows[3]["name"] == "market for copper, anode"
        assert "row 12." in rows[1]["comment"] and "row 14." in rows[3]["comment"]
        assert rows[2]["name"] == "market for copper sulfate"
        assert len(rows) == 13 and rows[-1]["name"] == "Carbon dioxide, fossil"
        (matte,) = [
            a for a in uvek_quality.reviewed_recipe_alternatives(decisions[_SULFATE]) if a["recipe_id"] == MATTE
        ]
        assert matte["runtime_foreground_codes"] == scope["runtime_foreground_codes"]
        assert matte["required_inputs"] == rows[:2] + rows[3:]
    else:
        rows.insert(1, purchase)
        assert len(rows) == 11 and rows[-1]["name"] == "market for sodium cumenesulfonate"
        assert [x["amount"] for x in rows[:2]] == pytest.approx(
            [v * 0.9647632811799408 / 230000 for v in (46000, 3100)]
        )
        if version == "3.10":
            rows[-1].update(
                name="market for sodium cumenesulphonate", **{"reference product": "sodium cumenesulphonate"}
            )
    return owner, rows


def _convert(version, owner, code, rows):
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    data = [{**identity, "code": code, "exchanges": [{**identity, "type": "production", "amount": 1}, *rows]}]
    bio = BiosphereProfile("ecoinvent", "3.10")
    context = InventoryContext(
        FormatProfile("brightway_excel"), BackgroundContext(TechnosphereProfile("ecoinvent", version, "cutoff"), bio)
    )
    doc = InventoryDocument(data=deepcopy(data), context=context)
    policy = replace(MigrationPolicy.strict(), on_heuristic_mapping=PolicyAction.WARN)
    result = execute_background_migration(
        doc, BackgroundContext(UVEK_IMPORT_TARGET, bio), PackageCatalogProvider(), policy
    )
    assert doc.data == data
    if not result.succeeded:
        assert result.value is doc and not result.report.changes
    return result


@pytest.mark.parametrize("version", ["3.10", "3.12"])
@pytest.mark.parametrize("codes", [_SHAFT, _FLASH], ids=["shaft", "flash"])
def test_glogow_stock_preserves_gross_mass_and_leaves_the_blister_row_separate(version, codes):
    owner, rows = _rows(version, codes)
    for code in codes:
        result = _convert(version, owner, code, rows)
        assert result.succeeded, result.report.to_json()[:1700]
        parent, *helpers = result.value.data
        by_key = {h["brightpath_conversion"]["recipe_id"]: h for h in helpers}
        assert len(by_key) == len(helpers)
        out = parent["exchanges"][1:]
        assert len(out) == len(rows)
        i = 3 if codes == _FLASH else 1
        assert out[i]["input"][1] == by_key[ANODE]["code"]
        assert out[i]["amount"] == rows[i]["amount"]
        assert "internal transfers" in out[i]["comment"]
        if codes == _FLASH:
            assert out[1]["name"] == "Copper, blister-copper, at primary smelter"
            assert out[1]["amount"] == rows[1]["amount"]
            assert out[2]["input"][1] == by_key[MATTE]["code"]
            assert out[2]["amount"] == rows[2]["amount"]
            assert "56% copper matte" in out[2]["comment"]
            assert out[-1]["amount"] == rows[-1]["amount"]
            (binder,) = [
                e
                for e in by_key[MATTE]["exchanges"]
                if all(e.get(k) == by_key[_BINDER][k] for k in ("name", "reference product", "unit", "location"))
            ]
            assert binder["amount"] == pytest.approx(0.30705, rel=1e-4)
        else:
            assert MATTE not in by_key
            assert out[-1]["input"][1] == by_key[_BINDER]["code"]
        assert _convert(version, owner, code, rows).value.data == result.value.data


@pytest.mark.parametrize("codes", [_SHAFT, _FLASH], ids=["shaft", "flash"])
def test_glogow_approvals_require_their_companions_both_amounts_and_the_exact_owner(codes):
    owner, rows = _rows("3.12", codes)
    assert not _convert("3.12", owner, "different-site", rows).succeeded
    assert not _convert("3.12", owner, codes[0], rows[:-1]).succeeded
    for i, rid in ([(1, _ANODE), (2, _SULFATE), (3, _ANODE)] if codes == _FLASH else [(1, _ANODE)]):
        assert not _convert("3.12", owner, codes[0], [*rows, rows[i]]).succeeded
        without_purchase = _convert("3.12", owner, codes[0], rows[:i] + rows[i + 1 :])
        if codes == _FLASH:
            assert not without_purchase.succeeded
        else:
            assert without_purchase.succeeded
            assert all(
                d.get("brightpath_conversion", {}).get("recipe_id") != ANODE for d in without_purchase.value.data
            )
        for change in (
            {"amount": -rows[i]["amount"]},
            {"comment": "Other material"},
            {"amount": rows[i]["amount"] * 1.01},
        ):
            edited = deepcopy(rows)
            edited[i].update(change)
            failed = _convert("3.12", owner, codes[1], edited)
            assert not failed.succeeded
            assert any(
                issue.details.get("rule_id") == rid and issue.details.get("disposition") == "outside_foreground_scope"
                for issue in failed.report.issues
            )
