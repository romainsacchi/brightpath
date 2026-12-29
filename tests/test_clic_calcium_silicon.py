"""Check the finished calcium–silicon supply and the exact Australian ferronickel proxy."""

import json
from copy import deepcopy

import pytest

from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_calcium_silicon import (
    ALLOY,
    CALCINED_COKE,
    PASTE,
    reviewed_calcium_silicon_recipes,
    reviewed_ferronickel_alloy,
)

RULE = "bp-bef8d713152f0c82"
OWNER = "rawclic-reviewed-0403"
ALIAS = "clic-a35e7b24ca8e4e5c984722bf581f25d0"


def test_calcium_silicon_paste_keeps_only_the_binder_and_shared_paste_operations():
    resource = audit.load_uvek_technosphere_resource()
    recipes = resource["recipes"]
    assert {name: recipes[name] for name in (PASTE, ALLOY)} == reviewed_calcium_silicon_recipes()
    provenance = audit.reviewed_helper_provenance(resource)
    for name in (ALLOY, PASTE, CALCINED_COKE):
        assert provenance[name] == "uvek_or_public"

    paste = recipes[PASTE]["inputs"]
    assert len(paste) == 17
    assert paste[0] == {"recipe": CALCINED_COKE, "amount": 0.85}
    bell_bay = recipes["clic-soderberg-electrode-paste-bell-bay"]["inputs"]
    for binder, reference in zip(paste[1:13], bell_bay[21:], strict=True):
        assert binder == {**reference, "amount": pytest.approx(reference["amount"] * 0.15 / 0.25)}
    power = bell_bay[7]
    assert paste[13] == {**power, "amount": pytest.approx(power["amount"] - 0.75 * 1000 / 950)}
    assert paste[14:] == [bell_bay[8], bell_bay[19], bell_bay[20]]
    altered = {"recipes": deepcopy({name: recipes[name] for name in (PASTE, ALLOY, CALCINED_COKE)})}
    altered["recipes"][PASTE]["inputs"][0]["amount"] = 0.75
    assert audit.unreviewed_recipe_roots(altered, audit.reviewed_helper_provenance(altered)) == {PASTE, ALLOY}


def test_calcium_silicon_replaces_crushing_dust_and_counts_carbon_and_cooling_once():
    alloy = audit.load_uvek_technosphere_resource()["recipes"][ALLOY]
    assert (alloy["location"], alloy["unit"]) == ("RER", "kilogram")
    tapped = 1 / (1 - 0.0004)
    inputs = alloy["inputs"]
    assert len(inputs) == 20
    supplies = {row["name"]: row["amount"] / tapped for row in inputs if row.get("type") == "technosphere"}
    assert len(supplies) == 8
    assert supplies["Silica sand, at plant"] == pytest.approx(1.5)
    assert supplies["Limestone, crushed, for mill"] == pytest.approx(0.9)
    assert supplies["Hard coal coke, at plant"] == pytest.approx(7122 * 0.0036)
    assert inputs[2]["unit"] == "megajoule"
    assert inputs[3] == {"recipe": PASTE, "amount": pytest.approx(0.12 * tapped)}
    assert supplies["Steel, low-alloyed, at plant"] == pytest.approx(0.12 * 389 / 5368)
    electricity = supplies["Electricity, high voltage, at grid"]
    assert electricity == pytest.approx(9.5 * (1 + 63668 / 645071))
    assert supplies["Electric arc furnace converter"] == pytest.approx(4e-11, abs=1e-20)
    day = electricity / (101500 * 24)
    purge = supplies["Treatment, sewage, unpolluted, to wastewater treatment, class 3"]
    assert purge == pytest.approx(305 * day)
    assert inputs[9]["name"] == "Water" and inputs[9]["unit"] == "cubic meter"
    evaporation = inputs[9]["amount"] / tapped
    assert evaporation == pytest.approx(1100 * day)
    assert supplies["Water, decarbonised, at plant"] / 1000 == pytest.approx(purge + evaporation)

    stack = {
        row["name"]: row["amount"] / tapped
        for row in inputs
        if row.get("categories") == ["air", "non-urban air or from high stacks"]
    }
    co2 = stack["Carbon dioxide, fossil"]
    assert stack["Carbon monoxide, fossil"] == pytest.approx(0.02334)
    assert stack["Methane, fossil"] == pytest.approx(0.001)
    assert co2 / 44.009 + 0.02334 / 28.010 + 0.001 / 16.043 == pytest.approx(
        (2.39 + 0.32) / 44.009 + 0.90 * 0.97 / 100.086
    )
    assert stack["Nitrogen oxides"] == pytest.approx(60 * 34.3e-6)
    assert stack["Sulfur dioxide"] == pytest.approx(60 * 48.3e-6)
    assert stack["Particulate Matter, < 2.5 um"] == pytest.approx(60 * 22e-6)
    assert stack["Dioxins, measured as 2,3,7,8-tetrachlorodibenzo-p-dioxin"] == pytest.approx(
        60 * 0.0008e-12, abs=1e-24
    )
    assert inputs[-1]["categories"] == ["air"]
    assert inputs[-1]["amount"] == pytest.approx(tapped * 0.0008)


@pytest.mark.parametrize("version,code", [("3.10", OWNER), ("3.12", ALIAS)])
def test_ferronickel_uses_calcium_silicon_only_for_the_reviewed_two_grams(version, code):
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((note, link),) = [
        (row, item)
        for row in proof["reviewed_supplier_intent_notes"]
        for item in row["links"]
        if item["consumer_id"] == 4727 and item["exchange_index"] == 7
    ]
    assert link["consumer_publication"] == 6928
    assert note["archived_amount"] == 0.002 and note["archived_amount_sign"] == 1
    assert link["archived_comment"] is None
    assert link["runtime_code_aliases"] == [ALIAS]
    assert note["archived_identity"] == [
        "market for sodium silicate, without water, in 48% solution state",
        "sodium silicate, without water, in 48% solution state",
        "RoW",
        "kilogram",
    ]
    owner = link["runtime_owner"]
    assert owner["code"] == OWNER
    assert owner["identity"] == [
        "concentration, production and refining of ferronickel",
        "ferronickel",
        "AU",
        "kilogram",
    ]
    decision = audit.load_uvek_quality_review()["decisions"][RULE]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    (scope,) = audit.reviewed_recipe_alternatives(decision)
    assert scope["recipe_id"] == ALLOY
    assert scope["foregrounds"] == [{"code": OWNER, "identity": owner["identity"]}]
    assert scope["runtime_foreground_codes"] == {ALIAS: OWNER}
    assert scope["exchange_match"] == {"amount": 0.002, "comment": None}
    assert scope["reason"] == note["basis"] == reviewed_ferronickel_alloy()["reason"]

    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    purchase = dict(zip(audit.FIELDS, note["archived_identity"], strict=True))
    data = [
        {
            "code": code,
            **identity,
            "exchanges": [
                {**identity, "type": "production", "amount": 1},
                {**purchase, "type": "technosphere", "amount": 0.002},
            ],
        }
    ]
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", version, "cutoff"), audit.OUTPUT_BIOSPHERE)
    doc = audit.document(data, source)
    original = deepcopy(data)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    foreground, *generated = result.value.data
    helpers = {row["brightpath_conversion"]["recipe_id"]: row for row in generated}
    assert len(generated) == 3 and set(helpers) == {ALLOY, PASTE, CALCINED_COKE}
    for consumer, name, amount in (
        (foreground, ALLOY, 0.002),
        (helpers[ALLOY], PASTE, 0.12 / 0.9996),
        (helpers[PASTE], CALCINED_COKE, 0.85),
    ):
        # Nested helpers link by full identity. The foreground also carries a database key.
        (demand,) = [
            e
            for e in consumer["exchanges"]
            if e["type"] == "technosphere" and audit._identity(e) == audit._identity(helpers[name])
        ]
        assert demand["amount"] == pytest.approx(amount)
        if consumer is foreground:
            assert demand["input"][1] == helpers[name]["code"]
    assert any(
        issue.code == "migration.uvek_supplier_quality_approved"
        and issue.details.get("rule_id") == RULE
        and "ionising radiation" in issue.message
        and "29%" in issue.message
        for issue in result.report.issues
    )
    assert doc.data == original
    repeat = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
    assert repeat.succeeded and repeat.value.data == result.value.data
    for change in (
        {"code": "other"},
        {"location": "BR"},
        {"amount": -0.002},
        {"amount": 0.0028},
        {"comment": "silicate"},
        None,
    ):
        changed = deepcopy(original)
        row = changed[0]
        if not change:
            row["exchanges"].append(row["exchanges"][1].copy())
        elif "code" in change or "location" in change:
            row.update(change)
            if "location" in change:
                row["exchanges"][0].update(change)
        else:
            row["exchanges"][1].update(change)
        other = doc.replace(data=changed)
        before = deepcopy(other.data)
        failed = audit.execute_background_migration(other, audit.TARGET, provider, audit.MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is other and not failed.report.changes
        assert any(issue.details.get("rule_id") == RULE for issue in failed.report.issues)
        assert other.data == before
