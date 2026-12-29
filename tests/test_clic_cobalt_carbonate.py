"""Keep the BAT4EVER dry carbonate purchase separate from the acetate reaction and other suppliers."""

from copy import deepcopy
import json
from math import fsum

import pytest

from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_cobalt_carbonate import (
    CARBONATE,
    RULE,
    reviewed_acetate_carbonate,
    reviewed_carbonate_finishing,
    reviewed_cobalt_carbonate,
)

OWNER = "c3469dffdc565338b5aa4a3cca352182"
ALIAS = "clic-e867f69dc8c647d4a84b328edffee3d2"
AMOUNT = 0.6926935857908768


def test_cobalt_carbonate_rebuilds_the_packaged_supply_from_public_and_uvek_inputs():
    resource = audit.load_uvek_technosphere_resource()
    recipe = resource["recipes"][CARBONATE]
    assert recipe == reviewed_cobalt_carbonate() == reviewed_acetate_carbonate()["recipe"]
    assert audit.reviewed_helper_provenance(resource)[CARBONATE] == "uvek_or_public"
    assert (recipe["reference product"], recipe["unit"], recipe["location"]) == (
        "cobalt carbonate, dry",
        "kilogram",
        "RER",
    )
    native = audit.PackageCatalogProvider().load_technosphere(audit.UVEK_IMPORT_TARGET).identities
    assert len(recipe["inputs"]) == 24
    for row in recipe["inputs"]:
        assert row["amount"] > 0
        if row["type"] == "technosphere":
            assert audit._identity(row) in native
        else:
            assert row["type"] == "biosphere" and row["categories"][0] == "air"
    changed = {"recipes": {CARBONATE: deepcopy(recipe)}}
    changed["recipes"][CARBONATE]["inputs"][0]["amount"] = 1
    assert audit.unreviewed_recipe_roots(changed, audit.reviewed_helper_provenance(changed)) == {CARBONATE}


def test_cobalt_carbonate_reconciles_metal_carbon_hydrogen_and_recovered_salts():
    inputs = reviewed_cobalt_carbonate()["inputs"]
    supplies = {e["name"]: e["amount"] for e in inputs if e["type"] == "technosphere"}

    def release(name):
        return fsum(e["amount"] for e in inputs if e["type"] == "biosphere" and e["name"] == name)

    # One tonne shipped plus captured sludge and the two residual dust releases.
    cobalt = supplies["Cobalt, at plant"]
    dry_output = 9.922 * 58.9332 / 118.942 / cobalt
    assert dry_output == pytest.approx(9.88191433)
    dust = release("Particulate Matter, < 2.5 um")
    assert release("Cobalt II") == pytest.approx(dust * 58.9332 / 118.942)
    assert (1 + dust) * dry_output + 0.04 == pytest.approx(9.922)
    assert release("Hydrogen") / 2.01588 == pytest.approx(cobalt / 58.9332)
    bicarbonate = supplies["Ammonium bicarbonate, at plant"]
    assert bicarbonate == pytest.approx(15.817 / dry_output + cobalt * 98 / 184 * 79.0553 / 36.461)
    assert bicarbonate / 79.0553 == pytest.approx(cobalt / 58.9332 + release("Carbon dioxide, fossil") / 44.0095)
    # Chloride in the recovered ammonium salt excludes escaped acid and captured sodium chloride.
    hcl = supplies["Hydrochloric acid, 30% in H2O, at plant"]
    caustic = supplies["Sodium hydroxide, 50% in H2O, membrane cell, at plant"]
    chloride = (hcl - release("Hydrochloric acid")) / 36.461 - caustic / 39.997
    scrubbed = 2 * supplies["Sulphuric acid, liquid, at plant"] / 98.079
    assert chloride == pytest.approx(bicarbonate / 79.0553 - release("Ammonia") / 17.0305 - scrubbed)
    assert chloride * 53.491 == pytest.approx(1.47008349)
    assert supplies["Water, deionised, water balance according to MoeK 2013, at plant"] == pytest.approx(0.0821061)
    assert release("Water") == pytest.approx(0.0027485, abs=5e-8)
    assert supplies["Electricity, medium voltage, at grid"] == pytest.approx(1.5993898)
    assert supplies["Heat, natural gas, at industrial furnace 1MW"] == pytest.approx(8.9463808)
    bag = supplies["Packaging film, LDPE, at plant"]
    assert bag == pytest.approx(0.155 / 25)
    assert supplies["Transport, transoceanic container ship"] == pytest.approx((1 + bag) * 18)
    assert supplies["Transport, freight, lorry, 32t-40t gross weight, fleet average"] == pytest.approx(1 + bag)


@pytest.mark.parametrize("code", [OWNER, ALIAS])
def test_cobalt_carbonate_is_scoped_to_the_exact_bat4ever_reagent_and_retains_acetate_carbon(code):
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((note, link),) = [
        (n, l)
        for n in proof["reviewed_supplier_intent_notes"]
        for l in n["links"]
        if l["consumer_id"] == 3827 and l["exchange_index"] == 2
    ]
    assert link["consumer_publication"] == 6028
    assert note["archived_identity"] == ["market for cobalt carbonate", "cobalt carbonate", "GLO", "kilogram"]
    assert note["archived_amount"] == AMOUNT and note["archived_amount_sign"] == 1
    assert link["runtime_code_aliases"] == [ALIAS]
    assert link["runtime_owner"]["code"] == OWNER
    assert "0.Precursors!A189" in link["archived_comment"]
    decision = audit.load_uvek_quality_review()["decisions"][RULE]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    (scope,) = audit.reviewed_recipe_alternatives(decision)
    assert scope["recipe_id"] == CARBONATE
    assert scope["foregrounds"] == [{"code": OWNER, "identity": link["runtime_owner"]["identity"]}]
    assert scope["runtime_foreground_codes"] == {ALIAS: OWNER}
    assert scope["exchange_match"] == {"amount": AMOUNT, "comment": link["archived_comment"]}
    assert scope["reason"] == note["basis"] == reviewed_acetate_carbonate()["reason"]

    (correction,) = [n for n in proof["background_supplier_corrections"] if n["links"][0]["consumer_id"] == 3827]
    assert correction["required_reagent"] == {"archived_identity": note["archived_identity"], "archived_amount": AMOUNT}
    owner = dict(zip(audit.FIELDS, link["runtime_owner"]["identity"], strict=True))
    reagent = dict(zip(audit.FIELDS, note["archived_identity"], strict=True))
    proxy = dict(zip(audit.FIELDS, correction["archived_identity"], strict=True))
    data = [
        {
            **owner,
            "code": code,
            "exchanges": [
                {**owner, "type": "production", "amount": 1},
                {**reagent, "type": "technosphere", "database": link["archived_database"], **scope["exchange_match"]},
                {
                    **proxy,
                    "type": "technosphere",
                    "database": link["archived_database"],
                    "amount": correction["archived_amount"],
                },
            ],
        }
    ]
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    doc = audit.document(data, source)
    original = deepcopy(data)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == CARBONATE
    _, purchase, gas = parent["exchanges"]
    assert audit._identity(purchase) == audit._identity(helper)
    assert purchase["input"][1] == helper["code"] and purchase["amount"] == AMOUNT
    assert purchase["comment"].startswith(link["archived_comment"])
    assert (gas["type"], gas["name"], gas["amount"]) == (
        "biosphere",
        "Carbon dioxide, fossil",
        pytest.approx(AMOUNT * 44.0095 / 118.942),
    )
    assert any(
        i.code == "migration.uvek_supplier_quality_approved"
        and i.details.get("rule_id") == RULE
        and "ozone depletion" in i.message
        for i in result.report.issues
    )
    assert doc.data == original
    repeat = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
    assert repeat.succeeded and repeat.value.data == result.value.data

    for change in (
        {"code": "other"},
        {"location": "FI"},
        {"amount": -AMOUNT},
        {"amount": 0.693},
        {"comment": None},
        None,
    ):
        data = deepcopy(original)
        row = data[0]
        if change is None:
            row["exchanges"].append(row["exchanges"][1].copy())
        elif "code" in change or "location" in change:
            row.update(change)
            if "location" in change:
                row["exchanges"][0].update(change)
        else:
            row["exchanges"][1].update(change)
        other = doc.replace(data=data)
        before = deepcopy(other.data)
        failed = audit.execute_background_migration(other, audit.TARGET, provider, audit.MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is other and not failed.report.changes
        assert any(i.details.get("rule_id") == RULE for i in failed.report.issues)
        assert other.data == before


def test_bat4ever_carbonate_finishing_closes_cobalt_carbon_salts_and_water():
    quantities, recipe = reviewed_carbonate_finishing()
    resource = audit.load_uvek_technosphere_resource()
    service = "clic-bat4ever-carbonate-finishing"
    assert recipe == resource["recipes"][service]
    assert audit.reviewed_helper_provenance(resource)[service] == "uvek_or_public"
    salt = -quantities[9]
    assert salt == pytest.approx(1.19272547)
    rows = recipe["inputs"]
    assert all(e["amount"] > 0 for e in rows)
    supplied = {e["name"]: e["amount"] * salt for e in rows if e["type"] == "technosphere"}
    assert set(supplied) == {
        "Hydrochloric acid, 30% in H2O, at plant",
        "Sulphuric acid, liquid, at plant",
        "Chemical plant, organics",
        "Disposal, hazardous waste, 25% water, to hazardous waste incineration",
    }

    def release(name):
        return salt * fsum(e["amount"] for e in rows if e["type"] == "biosphere" and e["name"] == name)

    # Use the cobalt contents declared by the two CLIC suppliers.
    chloride = quantities[4] * 58.9331 / 129.8331
    sulfate = quantities[5] * 58.9331 / 154.99
    assert chloride / sulfate == pytest.approx((7945 / 237.93) / (7105 / 281.10))
    dry = 9.922 - 0.040 - (0.0045 + 0.0153) / 300
    assert chloride + sulfate == pytest.approx((1 + 0.040 / dry) * 58.9332 / 118.942 + release("Cobalt II"))
    assert quantities[7] / 79.0553 == pytest.approx(9.922 / dry / 118.942 + release("Carbon dioxide, fossil") / 44.0095)
    # The chloride in the caustic scrubber forms NaCl. Sulfate includes the ammonia scrubber.
    hcl = supplied["Hydrochloric acid, 30% in H2O, at plant"]
    acid = supplied["Sulphuric acid, liquid, at plant"]
    naoh = quantities[6] * 0.32
    nh4cl = 2 * chloride / 58.9332 + (hcl - release("Hydrochloric acid")) / 36.461 - naoh / 39.997
    nh4so4 = sulfate / 58.9332 + acid / 98.079
    assert nh4cl + 2 * nh4so4 + release("Ammonia") / 17.0305 == pytest.approx(quantities[7] / 79.0553)
    assert salt == pytest.approx(nh4cl * 53.491 + nh4so4 * 132.139 + naoh / 39.997 * 58.443)
    # Water in the two purchased solutions plus reaction water, excluding the internal wash loop.
    water = (
        quantities[10] * 1000
        + hcl * 0.7 / 0.3
        + naoh
        + (release("Carbon dioxide, fossil") / 44.0095 + naoh / 39.997) * 18.0153
    )
    assert water == pytest.approx(release("Water") * 1000 + 0.020 / dry + salt * 0.108 / 10.6892)


@pytest.mark.parametrize("consumer,publication,region", [(3854, 6055, "FI"), (3857, 6058, "CN")])
def test_bat4ever_carbonate_only_applies_to_the_complete_published_balance(consumer, publication, region):
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers, reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    pairs = {
        link["exchange_index"]: (review, link)
        for review in proof["foreground_quantity_corrections"]
        for link in review["links"]
        if link["consumer_id"] == consumer
    }
    amounts, _ = reviewed_carbonate_finishing()
    assert {i: r["corrected_amount"] for i, (r, _) in pairs.items()} == amounts
    assert all(link["consumer_publication"] == publication for _, link in pairs.values())
    owner = pairs[9][1]["runtime_owner"]
    (alias,) = pairs[9][1]["runtime_code_aliases"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    assert identity["location"] == region
    rows = [{**identity, "type": "production", "amount": 1}]
    for i in range(1, 10):
        review, link = pairs[i]
        rows.append(
            {
                **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
                "type": "technosphere",
                "database": link["archived_database"],
                "amount": review["archived_amount"],
                "comment": link["archived_comment"],
                **({"input": list(review["archived_input"])} if i in (4, 5) else {}),
            }
        )
    rows.append(deepcopy(pairs[10][1]["archived_biosphere_exchange"]))
    raw = {**identity, "code": owner["code"], "exchanges": rows}
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    targets = {audit._identity(rows[i]) for i in (4, 5)}
    original = deepcopy(raw)

    for code in (owner["code"], alias):
        data = [{**raw, "code": code}]
        assert not reviewed_clic_exchange_blockers(data, source.technosphere)
        doc = audit.document(data, source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY, targets)
        assert result.succeeded, result.report.to_json()
        parent, helper = result.value.data
        assert helper["brightpath_conversion"]["recipe_id"] == "clic-bat4ever-carbonate-finishing"
        linked = {e["name"]: e for e in parent["exchanges"]}
        assert len(linked) == len(rows)
        assert linked[helper["name"]]["amount"] == -amounts[9]
        assert linked[helper["name"]]["input"][1] == helper["code"]
        assert linked["Electricity, medium voltage, at grid"]["location"] == region
        assert linked["Sodium hydroxide, 50% in H2O, membrane cell, at plant"]["amount"] == pytest.approx(
            0.32 * amounts[6]
        )
        for i in (4, 5):
            salt = linked[rows[i]["name"]]
            assert (salt["input"], salt["amount"]) == (rows[i]["input"], amounts[i])
        assert not any("solvent" in e["name"] for ds in result.value.data for e in ds["exchanges"])
        assert raw == original

    # One changed, extra, uncertain or missing flow prevents the whole edit.
    for i in range(11):
        changed = deepcopy(raw)
        changed["exchanges"][i]["amount"] *= 1.1
        assert not reviewed_exchange_edits(changed, source.technosphere)
    for i, change in (
        (1, {"formula": "demand"}),
        (4, {"input": ["other", "code"]}),
        (6, {"uncertainty type": 2}),
        (10, {"comment": "new basis"}),
    ):
        changed = deepcopy(raw)
        changed["exchanges"][i].update(change)
        assert reviewed_clic_exchange_blockers([changed], source.technosphere)
        assert not reviewed_exchange_edits(changed, source.technosphere)
    for inputs in (rows[:-1], [*rows, rows[1]], [*rows, {"type": "biosphere", "name": "Water", "amount": 1}]):
        assert not reviewed_exchange_edits({**raw, "exchanges": inputs}, source.technosphere)
    assert not reviewed_exchange_edits({**raw, "code": "another"}, source.technosphere)
