"""Regression checks for the two different ortho phenols purchased by SHIFT6m."""

import json
from copy import deepcopy

import pytest

from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_quinoline_phenols import (
    AMINO,
    AMINO_RULE,
    DIAMINE,
    NITRO,
    NITRO_RULE,
    PRECURSOR,
    aminophenol_balance,
    nitrophenol_balance,
    reviewed_diamine_recipe,
    reviewed_phenol_recipes,
    reviewed_phenol_supplies,
)

OWNER = "3c15bd6d1d9955ffab04c149ea47a46b"
ALIAS = "clic-7cb100c714ec419392048adcd2c0edfa"
PURCHASES = ((3, NITRO_RULE, NITRO, 0.4172, "o-nitrophenol"), (4, AMINO_RULE, AMINO, 0.6258, "o-aminophenol"))


def test_clic_quinoline_phenols_use_only_public_chemistry_and_native_flows():
    resource = audit.load_uvek_technosphere_resource()
    provenance = audit.reviewed_helper_provenance(resource)
    recipes = reviewed_phenol_recipes()
    assert set(recipes) == {PRECURSOR, NITRO, AMINO}
    assert not audit.unreviewed_recipe_roots(resource, provenance).intersection(recipes)
    provider = audit.PackageCatalogProvider()
    supplies = provider.load_technosphere(audit.UVEK_IMPORT_TARGET).identities
    biosphere = provider.load_biosphere(audit.OUTPUT_BIOSPHERE).identities
    for recipe_id, recipe in recipes.items():
        assert recipe == resource["recipes"][recipe_id]
        assert provenance[recipe_id] == "uvek_or_public"
        annual = {PRECURSOR: 30_000, NITRO: 9280, AMINO: 6000}[recipe_id]
        (plant,) = [entry for entry in recipe["inputs"] if entry.get("name") == "Chemical plant, organics"]
        assert plant["amount"] * annual * 1000 * 25 == pytest.approx((annual / 50_000) ** 0.6)
        assert any("CC BY 4.0" in url for url in recipe["evidence"])
        seen = set()
        for entry in recipe["inputs"]:
            assert entry["amount"] > 0
            if "recipe" in entry:
                identity = entry["recipe"]
                assert identity in recipes
            elif entry["type"] == "technosphere":
                identity = audit._identity(entry)
                assert identity in supplies
            else:
                identity = (entry["name"], tuple(entry["categories"]), entry["unit"])
                assert identity in biosphere
            assert identity not in seen
            seen.add(identity)
    inputs = {e["name"]: e["amount"] for e in recipes[PRECURSOR]["inputs"]}
    assert inputs["Nitric acid, 50% in H2O, at plant"] == pytest.approx(0.40228608)
    assert inputs["Monochlorobenzene, at plant"] == pytest.approx(0.71750448)
    assert inputs["Sulphuric acid, liquid, at plant"] == pytest.approx(0.00512736)
    assert inputs["Heat, hard coal, at cogen, allocation exergy"] == pytest.approx(15.0624)


def test_assayed_crop_is_not_counted_again_as_recovered_product():
    b = nitrophenol_balance()
    theoretical = 0.250 * 139.109 / 157.55
    assert b["cake"] == pytest.approx(0.210 * 0.92)
    assert b["cake"] / theoretical == pytest.approx(0.875, abs=0.001)
    assert b["recovered"] / (b["recovered"] + b["oxidised"]) == pytest.approx(0.988)
    assert b["output"] * 0.99 == pytest.approx(b["cake"] + b["recovered"])
    assert b["output"] * 0.99 + b["oxidised"] + b["residue"] == pytest.approx(theoretical)
    assert b["brine"] * 0.1203 == pytest.approx(b["salt"])
    assert b["salt"] / 58.443 == pytest.approx(b["caustic"] / 39.997)
    assert b["salt"] / 58.443 == pytest.approx(b["acid"] / 36.461 + 0.250 / 157.55)
    # Restore both aqueous carriers before comparing wet streams.
    mass_in = 0.250 + b["process_water"] + b["caustic"] / 0.5 + b["acid"] / 0.30
    assert mass_in == pytest.approx(
        sum(b[k] for k in ("output", "brine", "oxidised", "residue", "drying", "evaporated"))
    )
    nitro = reviewed_phenol_recipes()[NITRO]
    (ingredient,) = [e for e in nitro["inputs"] if e.get("recipe") == PRECURSOR]
    assert ingredient["amount"] * b["output"] == pytest.approx(0.250)


def test_hydrogenation_charges_only_net_solvent_and_catalyst_makeup():
    b = aminophenol_balance()
    assert b["nitrophenol"] == pytest.approx(139.109 / 109.126 / 0.925)
    assert b["reaction_water"] / 18.01528 == pytest.approx(b["hydrogen"] / 2.01588 * 2 / 3)
    assert b["residue"] + 0.99 == pytest.approx(0.99 / 0.925)
    assert b["ethanol"] == pytest.approx(b["ethanol_solution"] * 0.95 * 0.08)
    assert b["vent"] + b["ethanol_to_water"] == pytest.approx(b["ethanol"])
    assert b["replacement"] == pytest.approx(55.44 / 6000)
    assert b["replacement"] < b["initial_catalyst"]
    assert b["nickel"] + b["aluminium"] == pytest.approx(b["replacement"] + b["precipitate"] / 78.004 * 26.982)
    assert b["acid"] / 36.461 == pytest.approx(b["caustic"] / 39.997)
    assert b["hydrogen_evolved"] / 2.01588 == pytest.approx(1.5 * b["sodium"] / 22.990)
    amino = reviewed_phenol_recipes()[AMINO]
    inputs = {e.get("name", e.get("recipe")): e["amount"] for e in amino["inputs"]}
    assert inputs["Ethanol, 95% in H2O, from sweet sorghum, at distillery"] == pytest.approx(b["ethanol"])
    assert inputs["Nickel, 99.5%, at plant"] * 0.995 == pytest.approx(b["nickel"])
    assert inputs[NITRO] == pytest.approx(b["nitrophenol"])
    assert inputs["Hydrogen production, steam methane reforming of natural gas, 25 bar"] == pytest.approx(b["hydrogen"])
    assert 0.0575 < b["hydrogen"] < 0.060
    for yield_fraction in (0.90, 0.95):
        assert aminophenol_balance(yield_fraction=yield_fraction)["nitrophenol"] * yield_fraction == pytest.approx(
            139.109 / 109.126
        )
    assert aminophenol_balance(ethanol_recovery=1)["vent"] == 0


def _published_purchases(code):
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ledger = audit.load_uvek_quality_review()["decisions"]
    supplies = reviewed_phenol_supplies()
    exchanges = []
    for index, rule, recipe_id, amount, product in PURCHASES:
        ((note, link),) = [
            (note, link)
            for note in proof["reviewed_supplier_intent_notes"]
            for link in note["links"]
            if link["consumer_id"] == 4055 and link["exchange_index"] == index
        ]
        assert link["consumer_publication"] == 6256
        assert link["runtime_code_aliases"] == [ALIAS]
        assert link["runtime_owner"]["code"] == OWNER
        assert note["archived_identity"] == [product + " production", product, "RoW", "kilogram"]
        assert note["archived_amount"] == amount
        decision = ledger[rule]
        assert decision["alternatives_only"] and decision["confidence"] == "medium"
        (scope,) = audit.reviewed_recipe_alternatives(decision)
        assert scope["foregrounds"] == [{"code": OWNER, "identity": link["runtime_owner"]["identity"]}]
        assert scope["runtime_foreground_codes"] == {ALIAS: OWNER}
        assert scope["exchange_match"] == {"amount": amount, "comment": link["archived_comment"]}
        assert scope["recipe_id"] == recipe_id
        assert scope["reason"] == note["basis"] == supplies[rule]["reason"]
        assert scope["evidence"] == note["evidence"] == supplies[rule]["evidence"]
        owner = dict(zip(audit.FIELDS, link["runtime_owner"]["identity"], strict=True))
        if not exchanges:
            exchanges.append({**owner, "type": "production", "amount": 0.8})
        reagent = dict(zip(audit.FIELDS, note["archived_identity"], strict=True))
        exchanges.append(
            {**reagent, "type": "technosphere", "database": link["archived_database"], **scope["exchange_match"]}
        )
    return [{**owner, "code": code, "exchanges": exchanges}]


@pytest.mark.parametrize("code", (OWNER, ALIAS))
def test_separate_buy_and_upstream_demand_share_one_nitrophenol_helper(code):
    data = _published_purchases(code)
    original = deepcopy(data)
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    doc = audit.document(data, source)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    parent, *helpers = result.value.data
    by_id = {row["brightpath_conversion"]["recipe_id"]: row for row in helpers}
    assert len(helpers) == 3 and set(by_id) == {NITRO, AMINO, PRECURSOR}
    assert parent["exchanges"][0]["amount"] == 0.8
    for i, (_, _, recipe_id, amount, _) in enumerate(PURCHASES, 1):
        purchase = parent["exchanges"][i]
        assert purchase["amount"] == amount
        assert purchase["input"][1] == by_id[recipe_id]["code"]
        assert purchase["comment"].startswith(original[0]["exchanges"][i]["comment"])
    (nested,) = [
        e
        for e in by_id[AMINO]["exchanges"]
        if e.get("type") == "technosphere" and audit._identity(e) == audit._identity(by_id[NITRO])
    ]
    assert nested["amount"] == pytest.approx(aminophenol_balance()["nitrophenol"])
    assert original == data == doc.data
    repeat = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
    assert repeat.succeeded and repeat.value.data == result.value.data


@pytest.mark.parametrize("position", (1, 2))
def test_changed_phenol_demands_roll_back_both_helper_chains(position):
    original = _published_purchases(OWNER)
    _, rule, _, amount, _ = PURCHASES[position - 1]
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    for change in ({"code": "other"}, {"amount": -amount}, {"amount": amount + 0.0001}, {"comment": None}, None):
        data = deepcopy(original)
        if change is None:
            data[0]["exchanges"].append(data[0]["exchanges"][position].copy())
        elif "code" in change:
            data[0].update(change)
        else:
            data[0]["exchanges"][position].update(change)
        doc = audit.document(data, source)
        before = deepcopy(doc.data)
        failed = audit.execute_background_migration(doc, audit.TARGET, provider, audit.MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is doc and not failed.report.changes
        assert any(i.details.get("rule_id") == rule for i in failed.report.issues)
        assert doc.data == before


def test_bat4ever_diamine_uses_the_public_isomer_mix_and_net_plant_inputs_once():
    resource = audit.load_uvek_technosphere_resource()
    recipe = resource["recipes"][DIAMINE]
    assert recipe == reviewed_diamine_recipe()
    provenance = audit.reviewed_helper_provenance(resource)
    assert provenance[DIAMINE] == "uvek_or_public"
    assert DIAMINE not in audit.unreviewed_recipe_roots(resource, provenance)
    demand = {e["name"]: e["amount"] for e in recipe["inputs"] if e.get("type") == "technosphere"}
    assert "Aniline, at plant" not in demand
    assert [e["recipe"] for e in recipe["inputs"] if "recipe" in e] == [
        "clic-virgin-granular-hard-coal-activated-carbon-plant"
    ]
    fraction = 1 / (1 + 4068 * 546.26 / (10_000 * 12_500))
    intermediate = 10_734.8 * fraction / 8000
    raw = 1.155 * 0.99 * intermediate
    assert demand["Monochlorobenzene, at plant"] == pytest.approx(raw * 21742.56 * 0.99 / 30_000)
    assert demand["Ammonia, liquid, at regional storehouse"] == pytest.approx(intermediate * 0.249 * 0.99)
    gas = demand["Hydrogen production, steam methane reforming of natural gas, 25 bar"]
    assert gas == pytest.approx(530 * 900 / 8_000_000)
    assert 11_297.6 + gas * 8000 + 4.77 == pytest.approx(8000 + 3393 + 367.47 + 15.03 + 2.97 + 0.9)
    assert demand["Steam, for chemical processes, at plant"] == pytest.approx((28_800 - 2815) / 8000)
