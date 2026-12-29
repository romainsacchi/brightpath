"""Check the RAWCLIC Pangang receipts, statistical allowance and owner restrictions."""

from copy import deepcopy
from dataclasses import replace

import pytest

from brightpath import BackgroundContext, BiosphereProfile, FormatProfile, InventoryContext, TechnosphereProfile
from brightpath.background import PackageCatalogProvider, execute_background_migration, uvek_quality
from brightpath.background.migration import UVEK_IMPORT_TARGET
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.migrations.resources import load_uvek_technosphere_resource
from brightpath.models import InventoryDocument
from scripts.review_clic_pangang import EXHAUST, IRON, STEEL, TAILINGS, pangang_auxiliary, reviewed_pangang_recipes
from scripts.review_clic_supplier_endpoints import reviewed_clic_helper_recipes

_BLAST = "bp-e91e1e6e4a37df11"
_CONVERTER = "bp-0e3c0fc62c6c49be"
_CHEMICAL = "bp-1d21220403ae07ee"
_STEEL_OWNER = ("rawclic-reviewed-0686", "clic-d2f91e8135104c7ca4758c18ad95cf36")
_OXIDE_OWNER = ("rawclic-reviewed-0687", "clic-0ba73030c1d14270b192551eb7cc4fd9")


def test_pangang_receipts_match_the_packaged_resources_and_use_distinct_boundaries():
    recipes = dict(reviewed_pangang_recipes())
    assert set(recipes) == {IRON, STEEL, TAILINGS, EXHAUST}
    assert recipes == {key: item for key, item in reviewed_clic_helper_recipes() if key in recipes}
    packaged = load_uvek_technosphere_resource()["recipes"]
    for key, recipe in recipes.items():
        assert packaged[key] == recipe
        assert recipe["location"] == "CN" and recipe["unit"] == "kilogram"
        assert all(x["amount"] > 0 for x in recipe["inputs"])
    stock, rail = recipes[IRON]["inputs"]
    assert stock["recipe"] == "cutoff-stock-23009c697573b89d369f"
    assert stock["amount"] == 1 and not packaged[stock["recipe"]]["inputs"]
    assert stock["zero_burden_supplier"]["source_profile"] == {
        "family": "ecoinvent",
        "version": "3.12",
        "system_model": "cutoff",
    }
    assert rail["unit"] == "ton kilometer" and rail["amount"] == pytest.approx(3 / 1000)
    haul, recovery, fuel, land = recipes[STEEL]["inputs"]
    assert haul == {**rail, "amount": 12 / 1000}
    assert recovery == {"recipe": "steel-312-recovery-handoff-f30d412c1215c5b3", "amount": 0.15}
    loader, area = recipes[TAILINGS]["inputs"]
    assert loader["unit"] == "megajoule" and loader["amount"] == pytest.approx(0.19 * 35.8 / 1000)
    assert area["name"] == "Occupation, industrial area" and area["amount"] == pytest.approx(0.5 / (2 * 1650))
    assert fuel["amount"] == pytest.approx(0.85 * loader["amount"])
    assert land["amount"] == pytest.approx(0.85 * area["amount"])
    assert "leaching" in recipes[TAILINGS]["rationale"]


def _receipt(rule, recipe, owners):
    decision = uvek_quality.load_uvek_quality_review()["decisions"][rule]
    assert decision["confidence"] == "medium" and decision["alternatives_only"]
    (scope,) = [s for s in uvek_quality.reviewed_recipe_alternatives(decision) if s["recipe_id"] == recipe]
    assert scope["runtime_foreground_codes"] == {owners[1]: owners[0]}
    return scope


def _convert(version, owner, code, rows, *, output=1):
    identity = dict(zip(("name", "reference product", "location", "unit"), owner["identity"], strict=True))
    data = [{**identity, "code": code, "exchanges": [{**identity, "type": "production", "amount": output}, *rows]}]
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


def _paired_steel():
    iron = _receipt(_BLAST, IRON, _STEEL_OWNER)
    steel = _receipt(_CONVERTER, STEEL, _STEEL_OWNER)
    decision = uvek_quality.load_uvek_quality_review()["decisions"][_CHEMICAL]
    (aux,) = [
        item
        for item in uvek_quality.reviewed_native_alternatives(decision)
        if item["foregrounds"] == iron["foregrounds"]
    ]
    assert aux["runtime_foreground_codes"] == {_STEEL_OWNER[1]: _STEEL_OWNER[0]}
    assert all(aux[k] == v for k, v in pangang_auxiliary().items())
    assert aux["target_witness"]["identity"][0] == "Chemicals inorganic, at plant"
    assert iron["foregrounds"] == steel["foregrounds"]
    rows = deepcopy(iron["required_inputs"])
    (slag,) = [r for r in steel["required_inputs"] if r["name"] == "market for blast furnace slag"]
    rows.insert(8, deepcopy(slag))
    # PR3, rows 30–49 and the three separate CO2 releases before the common allocation.
    base = 0.154836525539358 / 702
    assert [r["amount"] / base for r in rows] == pytest.approx(
        [59.4, 185.3, 92.1, 7, 13.7, 114, 138, 21.2, 702, 15, 6, 65, 20, -120, 389.1, 870.1, 166]
    )
    for i, scope in [(8, iron), (9, aux), (13, steel)]:
        assert scope["exchange_match"] == {k: rows[i][k] for k in ("comment", "amount")}
        assert scope["required_inputs"] == rows[:i] + rows[i + 1 :]
    return iron["foregrounds"][0], rows


def test_pangang_native_proxy_requires_verified_negative_companion_reference():
    decision = uvek_quality.load_uvek_quality_review()["decisions"][_CHEMICAL]
    (aux,) = [
        item
        for item in uvek_quality.reviewed_native_alternatives(decision)
        if _STEEL_OWNER[1] in item.get("runtime_foreground_codes", {})
    ]
    deps = decision["dependency_witnesses"]
    (waste,) = [
        d
        for d in deps
        if d["role"] == "source"
        and d["identity"][0] == "market for basic oxygen furnace slag"
        and d["identity"][2] == "RoW"
    ]
    assert uvek_quality._valid_native_alternative_entry(aux, deps)
    assert not uvek_quality._valid_native_alternative_entry(aux)
    others = [entry for entry in deps if entry is not waste]
    assert not uvek_quality._valid_native_alternative({**decision, "dependency_witnesses": others})
    for update in (
        {"role": "target"},
        {"reference_outputs": [[1, True]]},
        {"identity": [*waste["identity"][:2], "RER", "kilogram"]},
    ):
        assert not uvek_quality._valid_native_alternative_entry(aux, [*others, {**waste, **update}])


@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_pangang_steel_keeps_both_slags_and_the_generic_booked_auxiliary(version):
    owner, rows = _paired_steel()
    for code in _STEEL_OWNER:
        result = _convert(version, owner, code, rows)
        assert result.succeeded, result.report.to_json()[:2100]
        parent, *helpers = result.value.data
        by_key = {h["brightpath_conversion"]["recipe_id"]: h for h in helpers}
        assert len(by_key) == len(helpers) and TAILINGS not in by_key
        output = parent["exchanges"][1:]
        assert len(output) == len(rows)
        for pos, key in ((8, IRON), (13, STEEL)):
            assert output[pos]["input"][1] == by_key[key]["code"]
            assert output[pos]["amount"] == abs(rows[pos]["amount"])
        assert output[9]["name"] == "Chemicals inorganic, at plant"
        assert output[9]["amount"] == rows[9]["amount"]
        assert rows[9]["comment"] == output[9]["comment"]
        (change,) = [item for item in result.report.changes if item.details.get("rule_id") == _CHEMICAL]
        assert change.code == "migration.uvek_native_alternative"
        assert change.message == pangang_auxiliary()["reason"]
        assert [x["amount"] for x in output[-3:]] == [x["amount"] for x in rows[-3:]]
        assert _convert(version, owner, code, rows).value.data == result.value.data
    for pos, rid in [(8, _BLAST), (9, _CHEMICAL), (13, _CONVERTER)]:
        for inputs in ([rows[pos]], [*rows, rows[pos]], rows[:pos] + rows[pos + 1 :]):
            assert not _convert(version, owner, _STEEL_OWNER[0], inputs).succeeded
        for change in ({"amount": -rows[pos]["amount"]}, {"comment": "revised stage"}):
            edited = deepcopy(rows)
            edited[pos].update(change)
            failed = _convert(version, owner, _STEEL_OWNER[1], edited)
            assert not failed.succeeded
            assert any(
                issue.details.get("rule_id") == rid and issue.details.get("disposition") == "outside_foreground_scope"
                for issue in failed.report.issues
            )
    assert not _convert(version, owner, _OXIDE_OWNER[1], rows).succeeded
    assert not _convert(version, owner, _STEEL_OWNER[0], rows[1:]).succeeded


@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_pangang_tailings_require_sodium_extraction_and_the_paired_releases(version):
    scope = _receipt(_CONVERTER, TAILINGS, _OXIDE_OWNER)
    (owner,) = scope["foregrounds"]
    rows = deepcopy(scope["required_inputs"])
    (outgoing,) = [r for r in _paired_steel()[1] if r["name"] == "market for basic oxygen furnace slag"]
    rows.insert(6, {**outgoing, **scope["exchange_match"]})
    assert rows[6]["amount"] == -5.136079677971485
    scale = 5.6529178845598125 / 28
    assert [r["amount"] / scale for r in rows[:3]] == pytest.approx([1.868, 1.389, 1.653])
    assert [r["amount"] / scale for r in rows[-5:]] == pytest.approx([6.2, -25.44, 12.2, 0.051, 0.94])
    assert [r["location"] for r in rows[3:5]] == ["RoW", "US"]
    # The 3.10 sodium hydroxide market splits into these two in 3.12.
    if version == "3.10":
        rows[3:5] = [{**rows[3], "amount": 0.7205451403569271}]
    for code in _OXIDE_OWNER:
        result = _convert(version, owner, code, rows)
        assert result.succeeded, result.report.to_json()[:2100]
        parent, *helpers = result.value.data
        by_key = {h["brightpath_conversion"]["recipe_id"]: h for h in helpers}
        assert set(by_key).isdisjoint({IRON, STEEL})
        (receipt,) = [e for e in parent["exchanges"] if e.get("input") and e["input"][1] == by_key[TAILINGS]["code"]]
        assert receipt["amount"] == 5.136079677971485
        assert _convert(version, owner, code, rows).value.data == result.value.data
    for i in [1, 3, len(rows) - 1]:
        assert not _convert(version, owner, _OXIDE_OWNER[1], rows[:i] + rows[i + 1 :]).succeeded
    assert not _convert(version, owner, _STEEL_OWNER[0], rows).succeeded
    edited = deepcopy(rows)
    edited[-4]["amount"] *= -1
    assert not _convert(version, owner, _OXIDE_OWNER[1], edited).succeeded


_FLARE = "bp-e31ee3f54aed3385"
_CALCIUM_OWNER = ("rawclic-reviewed-0679", "clic-97d66fba461a422d8e7cd0e5ef9009d8")


def _calcium_exhaust():
    decision = uvek_quality.load_uvek_quality_review()["decisions"][_FLARE]
    assert decision["confidence"] == "medium" and decision["preserve_base_for_other_foregrounds"]
    (scope,) = uvek_quality.reviewed_recipe_alternatives(decision)
    assert scope["recipe_id"] == EXHAUST
    assert scope["runtime_foreground_codes"] == {_CALCIUM_OWNER[1]: _CALCIUM_OWNER[0]}
    assert scope["exchange_match"] == {"amount": -1019.3145, "comment": None}
    assert scope["reported_waste_mass"] == 20.53
    assert scope["exchange_match"]["amount"] == pytest.approx(-20.53 * 49.65)
    rows = deepcopy(scope["required_inputs"])
    assert [r["amount"] for r in rows] == [
        0.91511,
        1.4,
        0.78,
        15.49,
        0.72941,
        23.0125,
        -7.6,
        0.2,
        0.62,
        2.7,
        0.35882,
        21.3875,
        -0.018,
    ]
    rows.append(
        {
            "name": "market for waste refinery gas",
            "reference product": "waste refinery gas",
            "location": "GLO",
            "unit": "megajoule",
            "type": "technosphere",
            "amount": -1019.3145,
            "negative": True,
        }
    )
    return scope["foregrounds"][0], rows


def test_xichang_replacement_felt_and_outlet_particles_share_one_exhaust_stream():
    recipe = dict(reviewed_pangang_recipes())[EXHAUST]
    pet, process, fine, coarse = recipe["inputs"]
    assert pet["name"] == "Polyethylene terephthalate, granulate, amorphous, at plant"
    assert process["name"] == "Fleece production, polyethylene terephthalate"
    assert pet["amount"] == process["amount"]
    assert pet["amount"] * 20.53 == pytest.approx(1.783874420967271e-5)
    assert [fine["name"], coarse["name"]] == ["Particulate Matter, < 2.5 um", "Particulate Matter, > 2.5 um and < 10um"]
    assert fine["amount"] == coarse["amount"]
    assert (fine["amount"] + coarse["amount"]) * 20.53 == pytest.approx(0.00020920114233948937)
    assert "No flare" in recipe["rationale"] and "stage utilities" in recipe["rationale"]


@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_xichang_oxide_exhaust_replaces_only_the_recorded_vent_and_traces_both_units(version):
    owner, rows = _calcium_exhaust()
    for code in _CALCIUM_OWNER:
        result = _convert(version, owner, code, rows)
        assert result.succeeded, result.report.to_json()[:2400]
        parent, *helpers = result.value.data
        by_key = {h["brightpath_conversion"]["recipe_id"]: h["code"] for h in helpers}
        assert len(by_key) == len(helpers)
        out = parent["exchanges"][1:]
        assert len(out) == 14
        assert [out[i]["amount"] for i in [0, 4, 10]] == [0.91511, 0.72941, 0.35882]
        # Both separate fuel purchases retain their established m³ to MJ rule.
        for index, volume in [(5, 23.0125), (11, 21.3875)]:
            assert out[index]["name"].startswith("Natural gas, high pressure") and out[index]["unit"] == "megajoule"
            assert out[index]["amount"] == pytest.approx(volume * 34.12597605413847)
        assert out[12]["input"][1] == by_key["clic-xichang-water"] and out[12]["amount"] == 0.018
        assert out[13]["input"][1] == by_key[EXHAUST] and out[13]["negative"] is False
        assert out[13]["amount"] == 20.53 and out[13]["unit"] == "kilogram"
        assert not any(e["name"] == "Refinery gas, burned in flare" for d in result.value.data for e in d["exchanges"])
        (change,) = [c for c in result.report.changes if c.details.get("recipe_id") == EXHAUST]
        assert change.details["corrected_amount"] == 20.53 and "factor" not in change.details
        before = change.details["source_exchange"]
        assert before["amount"] == -1019.3145 and before["unit"] == "megajoule"
        assert _convert(version, owner, code, rows).value.data == result.value.data


def test_xichang_vent_requires_all_companions_and_fixed_amount_with_no_fallback_to_flaring():
    owner, rows = _calcium_exhaust()
    direct = {
        "type": "biosphere",
        "name": "Particulate Matter, < 2.5 um",
        "categories": ["air"],
        "amount": 0.0001,
        "unit": "kilogram",
    }
    for extra in (direct, rows[-1]):
        assert not _convert("3.12", owner, owner["code"], [*rows, extra]).succeeded
    assert not _convert("3.12", owner, owner["code"], rows, output=2).succeeded
    for i in (0, 5, 6, 10, 11, 12):
        for inputs in ([*rows, rows[i]], rows[:i] + rows[i + 1 :]):
            assert not _convert("3.12", owner, owner["code"], inputs).succeeded
    for i, update in (
        (13, {"amount": 1019.3145}),
        (13, {"amount": -1019.31}),
        (13, {"formula": "-1019.3145"}),
        (13, {"uncertainty type": 2, "scale": 0.01}),
        (13, {"comment": "revised vent"}),
        (11, {"amount": 21.4}),
        (10, {"loc": 0.35882}),
        (12, {"amount": 0.018}),
    ):
        changed = deepcopy(rows)
        changed[i].update(update)
        assert not _convert("3.12", owner, _CALCIUM_OWNER[1], changed).succeeded
    # The unrelated refinery retains the signed native flare and its strict information-loss check.
    edited = _convert("3.12", owner, "edited-code", rows[-1:])
    assert not edited.succeeded
    assert any(i.code == "migration.uvek_supplier_quality_blocked" for i in edited.report.issues)
    independent = {**owner, "identity": ["independent oil refinery", *owner["identity"][1:]]}
    other = _convert("3.12", independent, "ordinary-refinery", rows[-1:])
    assert not other.succeeded
    assert any(i.code == "migration.technosphere_information_loss" for i in other.report.issues)


def test_xichang_mass_evidence_cannot_approve_revised_amounts_owners_or_different_signs():
    decision = uvek_quality.load_uvek_quality_review()["decisions"][_FLARE]
    (scope,) = uvek_quality.reviewed_recipe_alternatives(decision)
    for invalid in [0, True, -1, None, float("inf")]:
        assert not uvek_quality._valid_recipe_alternative(
            {**decision, "recipe_alternative": {**scope, "reported_waste_mass": invalid}}
        )
    assert not uvek_quality._valid_recipe_alternative(
        {**decision, "recipe_alternative": {**scope, "corrected_amount": 20.53}}
    )
    assert not uvek_quality._valid_recipe_alternative(
        {**decision, "recipe_alternative": {k: v for k, v in scope.items() if k != "required_inputs"}}
    )
    resource = load_uvek_technosphere_resource()
    source = TechnosphereProfile("ecoinvent", "3.12", "cutoff")
    identity = tuple(decision["witnesses"]["source"]["identity"])
    ((operation, rule),) = uvek_quality.reviewed_candidates(resource, source, identities=[identity])[identity]

    def approved(alt=scope, review=decision, base=rule):
        return uvek_quality._check_recipe_alternative(
            resource, operation, base, source, UVEK_IMPORT_TARGET, review, alt
        )

    assert approved()
    for update in (
        {"reported_waste_mass": 20.531},
        {"exchange_match": {"amount": -1019, "comment": None}},
        {"runtime_foreground_codes": {}},
        {"required_inputs": scope["required_inputs"][:-1]},
        {"foregrounds": [{**scope["foregrounds"][0], "code": "changed"}]},
    ):
        assert not approved({**scope, **update})
    assert not approved(review={**decision, "preserve_base_for_other_foregrounds": False})
    assert not approved(base={**rule, "conversion_factor": 1})
