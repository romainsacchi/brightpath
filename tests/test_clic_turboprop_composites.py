"""Verify the independently reconstructed GENESIS composite stock and its narrow use."""

from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts import review_clic_turboprop_composites as composite
from scripts.review_clic_air_filter import VIRGIN

RULE = "bp-7be5d12b415de5cd"


def test_public_stock_recipes_reproduce_the_package_without_double_counting_the_engine_allowance():
    expected = dict(composite.reviewed_turboprop_recipes())
    assert len(expected) == 6
    resource = load_uvek_technosphere_resource()
    assert {key: resource["recipes"][key] for key in expected} == expected
    assert {audit.reviewed_helper_provenance(resource).get(k) for k in expected} == {"uvek_or_public"}
    metal, ceramic, delivery = expected[composite.STOCK]["inputs"]
    assert metal["recipe"] == composite.ALLOY and ceramic["recipe"] == composite.CERAMIC
    assert metal["amount"] == pytest.approx(0.0934 / 0.483766)
    assert ceramic["amount"] == pytest.approx(0.390366 / 0.483766)
    assert delivery["amount"] == 0.30 and delivery["unit"] == "ton kilometer"
    alloy, grit, electricity, gas = expected[composite.ALLOY]["inputs"]
    assert [alloy["amount"], grit["amount"]] == [0.94, 0.06]
    assert electricity["amount"] == pytest.approx(1.01 * 0.21)
    assert gas["amount"] == pytest.approx((0.94 * 0.8 + 1.01 * 0.79) * 3.6)
    assert all(t["amount"] > 0 for recipe in expected.values() for t in recipe["inputs"])
    assert all("machining" not in t.get("name", "").lower() for r in expected.values() for t in r["inputs"])


def test_separate_polymer_and_integrated_fibre_boundaries():
    recipes = dict(composite.reviewed_turboprop_recipes())
    polysilane = recipes[composite.POLYSILANE]["inputs"]
    assert polysilane[0]["recipe"] == composite.DICHLOROSILANE
    feed = polysilane[0]["amount"]
    assert feed * 0.85 * 58.155 / 129.055 == pytest.approx(1)
    assert polysilane[1]["amount"] == pytest.approx(0.36 * feed)
    yield_data = composite.fibre_balance()
    fibre = recipes[composite.FIBRE]["inputs"]
    assert fibre[0] == {"recipe": composite.POLYSILANE, "amount": pytest.approx(1.50 * 20 / 13.4)}
    assert fibre[1] == {"recipe": VIRGIN, "amount": pytest.approx(1.50 * 2.2 * 4 + 198 / 2000)}
    assert yield_data["retention"] == pytest.approx(2179.46 / 2925)
    assert (1.5 - yield_data["early"]) * yield_data["retention"] == pytest.approx(
        1 + yield_data["solid_fibre"] + yield_data["dust"]
    )
    assert yield_data["precursor_residue"] + yield_data["adsorbed"] + yield_data["resin_voc"] + yield_data[
        "methane"
    ] + yield_data["hydrogen"] + 1.5 == pytest.approx(yield_data["polysilane"] + yield_data["xylenes"])
    (power,) = [t for t in fibre if t.get("unit") == "kilowatt hour"]
    assert power["location"] == "JP" and power["amount"] == pytest.approx((4102 / 0.510 + 4016 / 0.469) / 20)
    water = sum(t["amount"] for t in fibre if t.get("name", "").startswith("Tap water"))
    assert water == pytest.approx(1.5 * 910 + 2046)
    assert water == pytest.approx(1000 * sum(t["amount"] for t in fibre if t.get("name") == "Water"))
    assert not any(t.get("unit") == "megajoule" for t in fibre)


@pytest.mark.parametrize("volume, char", [(0.23, 0.35), (0.22, 0.55), (0.4, 0.35)])
def test_panel_closes_mass_and_keeps_free_silicon_separate(volume, char):
    p = composite.panel_balance(volume, char)
    assert p["fibre"] + p["film"] + p["carbide"] + p["free_si"] == pytest.approx(1)
    assert p["fibre"] + p["film"] + p["powder"] + p["black"] + p["char"] + p["silicon"] == pytest.approx(1)
    assert p["char"] == pytest.approx(char * p["resin"])
    assert (p["silicon"] - p["free_si"]) / 28.085 == pytest.approx((p["black"] + p["char"]) / 12.011)
    assert p["free_si"] / 2.33 == pytest.approx(0.13 * (p["free_si"] / 2.33 + p["carbide"] / 3.21))
    assert p["fibre"] / 2.65 * p["density"] == pytest.approx(volume)
    gas = composite.coating_balance(p["fibre"])
    assert gas["coated"] * 24.817 == pytest.approx(p["film"])
    assert gas["boron"] == pytest.approx(gas["coated"] + 2 * gas["metaborate"])
    assert gas["nh3"] == pytest.approx(gas["coated"] + 2 * gas["sulfate"] + gas["vent_nh3"])
    assert 3 * gas["boron"] == pytest.approx(2 * gas["fluorite"] + gas["vent_hf"])
    assert gas["lime"] == pytest.approx(gas["fluorite"] + gas["metaborate"])
    assert gas["acid"] == gas["sulfate"]
    assert 0 < gas["coated"] < gas["boron"]


@pytest.mark.parametrize(
    "total,az91,ti",
    [
        (343.9184409539999, 22.97690208, 89.14924260000002),
        (124.8545864208, 8.341430016, 32.36433552),
        (201.3957526812, 13.455081024, 52.20504828000001),
    ],
)
def test_composite_order_requires_the_exact_engine_and_both_other_gross_metal_charges(total, az91, ti):
    dec = load_uvek_quality_review()["decisions"][RULE]
    assert dec["alternatives_only"] and dec["confidence"] == "medium"
    assert len(dec["recipe_alternative"]) == 3
    (alt,) = [x for x in dec["recipe_alternative"] if x["exchange_match"]["amount"] == total]
    (o,) = alt["foregrounds"]
    (published,) = alt["runtime_foreground_codes"]
    assert alt["runtime_foreground_codes"][published] == o["code"]
    mag, titanium = alt["required_inputs"]
    assert "AZ91" in mag["name"] and mag["amount"] == az91
    assert titanium["name"] == "market for titanium" and titanium["amount"] == ti
    supplier = dict(zip(audit.FIELDS, dec["witnesses"]["source"]["identity"], strict=True))
    purchase = {**supplier, "type": "technosphere", **alt["exchange_match"]}
    identity = dict(zip(audit.FIELDS, o["identity"], strict=True))
    output = {**identity, "type": "production", "amount": 1}
    provider = audit.PackageCatalogProvider()
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)

    def convert(code, inputs, policy=audit.POLICY):
        raw = [{**identity, "code": code, "exchanges": [output, *inputs]}]
        doc = audit.document(deepcopy(raw), context)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, policy)
        assert doc.data == raw
        if not result.succeeded:
            assert result.value is doc and not result.report.changes
        return result

    for code in (o["code"], published):
        result = convert(code, [purchase, mag, titanium])
        assert result.succeeded, result.report.to_json()
        parent, *helpers = result.value.data
        by_id = {e["brightpath_conversion"]["recipe_id"]: e for e in helpers}
        assert set(dict(composite.reviewed_turboprop_recipes())) <= by_id.keys()
        link = parent["exchanges"][1]
        assert link["input"][1] == by_id[composite.STOCK]["code"]
        assert link["amount"] == total and link["comment"].startswith(purchase["comment"])
        assert [x["amount"] for x in parent["exchanges"][2:]] == [az91, ti]
        replay = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
        assert replay.succeeded and replay.value.data == result.value.data
        for rows in [
            [purchase],
            [purchase, mag],
            [purchase, titanium],
            [purchase, mag, mag, titanium],
            [purchase, purchase, mag, titanium],
            [purchase, {**mag, "amount": az91 / 2}, titanium],
            [purchase, mag, {**titanium, "comment": "other use"}],
            [{**purchase, "amount": total / 1.5}, mag, titanium],
            [{**purchase, "comment": "different material"}, mag, titanium],
            [{**purchase, "formula": "quantity"}, mag, titanium],
        ]:
            miss = convert(code, rows, MigrationPolicy.permissive())
            assert not miss.succeeded and any(i.details.get("rule_id") == RULE for i in miss.report.issues)
    assert not convert("another owner", [purchase, mag, titanium], MigrationPolicy.permissive()).succeeded
