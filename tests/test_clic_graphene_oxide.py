"""Graphene oxide supply preserves element and water balances through treatment."""

import pytest

from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts.review_clic_graphene_oxide import OXIDE, graphene_oxide_inputs, reviewed_graphene_oxide


def test_graphene_oxide_covers_oxidation_and_treatment_once():
    recipe = reviewed_graphene_oxide()
    assert load_uvek_technosphere_resource()["recipes"][OXIDE] == recipe
    rows = {row["name"]: row["amount"] for row in recipe["inputs"]}
    assert "Graphite, battery grade, at plant" not in rows
    assert rows["Graphite, at plant"] == 1.4213
    assert rows["Potassium nitrate, as K2O, at regional storehouse"] / 0.44 == pytest.approx(0.7107)
    assert rows["Potassium nitrate, as N, at regional storehouse"] / 0.14 == pytest.approx(0.7107)
    # Treatment adds two moles of permanganate for three moles in the acid wash.
    manganese = rows["Potassium permanganate, at plant"] / 158.034
    assert manganese * 3 / 5 * 158.034 == pytest.approx(8.5279)
    magnesium = rows["Magnesium oxide, at plant"] / 40.304
    sulfate = rows["Sulphuric acid, liquid, at plant"] / 98.079
    nitrate = 0.7107 / 101.103 - rows["Nitrogen oxides"] / 46.006
    potash = sulfate - magnesium
    assert nitrate + 2 * potash == pytest.approx(
        0.7107 / 101.103 + manganese + rows["Potassium hydroxide, at regional storage"] / 56.106
    )
    deposit = rows["Disposal, hazardous waste, 0% water, to underground deposit"]
    assert deposit == pytest.approx(manganese * 86.936 + potash * 174.26 + magnesium * 138.381 + nitrate * 101.103)
    gases = rows["Carbon monoxide, fossil"] / 28.01 + rows["Carbon dioxide, fossil"] / 44.009
    assert gases * 12.011 + 47.06 / 75.03 == pytest.approx(1.4213)
    assert rows["Process-specific burdens, hazardous waste incineration plant"] == pytest.approx(
        (1.4213 * 1.4 - 1) / 0.8
    )
    assert not any("photovoltaic" in name.lower() for name in rows)
    # Recompose the whole nitrate salt and carrier water. Wet fines
    # are burnt within this boundary. Only the mineral waste leaves it.
    supply = sum(
        e["amount"]
        for e in recipe["inputs"]
        if e["type"] == "technosphere"
        and e["unit"] == "kilogram"
        and not e["name"].startswith(("Disposal", "Process-specific"))
    )
    supply += 0.7107 * (1 - 0.14 - 0.44) + 0.02 * 45.8 + rows["Hydrogen peroxide, 50% in H2O, at plant"]
    released = sum(
        e["amount"] * (1000 if e["unit"] == "cubic meter" else 1) for e in recipe["inputs"] if e["type"] == "biosphere"
    )
    assert supply == pytest.approx(1 + deposit + released, abs=0.002)


def test_graphene_oxide_wash_is_condensed_without_discharging_the_salts():
    def totals(wash):
        results = graphene_oxide_inputs(wash=wash)
        return {
            "fresh": next(e["amount"] for e in results if e["name"].startswith("Tap water")),
            "liquid": next(e["amount"] * 1000 for e in results if e.get("categories") == ["water", "surface water"]),
            "vapour": next(e["amount"] * 1000 for e in results if e["name"] == "Water" and e["categories"] == ["air"]),
            "residue": next(e["amount"] for e in results if e["name"].startswith("Disposal,")),
        }

    low, high = totals(0), totals(200)
    assert low["residue"] == high["residue"]
    assert high["liquid"] - low["liquid"] > 200  # condensate and extra tower blowdown
    assert high["fresh"] - low["fresh"] == pytest.approx(
        high["liquid"] - low["liquid"] + high["vapour"] - low["vapour"], abs=0.0001
    )
