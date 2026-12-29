"""Check the units of native suppliers shared by several CLIC inventories."""

import pytest

from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.clic_chemical_utilities import hypochlorite_solution_mass
from scripts.review_clic_pvp import PVP
from scripts.review_clic_turboprop_composites import FIBRE

_HDPE = "clic-mechanically-recycled-hdpe-pellets"
_RECLAIMED_WATER = "clic-mineral-sands-reclaimed-process-water"
_QUARTZ = "clic-a100-quartz-resonator"
_CARBONATE = "clic-huainan-battery-grade-ethyl-methyl-carbonate"
_DISTILLATE = "Ethanol, 99.7% in H2O, from biomass, at distillation"
_NVP = 1 / (1 - 0.02 * 0.001)


@pytest.fixture(scope="module")
def recipes():
    resource = load_uvek_technosphere_resource()
    proof = audit.reviewed_helper_provenance(resource)
    for recipe_id in (_HDPE, _RECLAIMED_WATER, _QUARTZ, _CARBONATE, FIBRE, PVP):
        assert proof[recipe_id] == "uvek_or_public"
    return resource["recipes"]


def _purchase(recipe, name, location="RER"):
    (row,) = (e for e in recipe["inputs"] if e.get("name") == name)
    assert (row["type"], row["unit"], row["location"]) == ("technosphere", "kilogram", location)
    return row["amount"]


@pytest.mark.parametrize(
    "recipe_id, solution, concentration",
    [
        (_HDPE, 0.14 / 1_000, 0.125),
        (PVP, 3e-5 * _NVP, 0.14),
        (_RECLAIMED_WATER, 0.0014, 0.12),
    ],
)
def test_hypochlorite_solution_conserves_the_surveyed_active_mass(recipes, recipe_id, solution, concentration):
    purchased = _purchase(recipes[recipe_id], "Sodium hypochlorite, 15% in H2O, at plant")
    assert purchased * 0.15 == pytest.approx(solution * concentration, rel=1e-12)


@pytest.mark.parametrize("strength", [0.0, -0.15, 15, float("nan")])
def test_solution_strength_must_be_a_positive_mass_fraction(strength):
    with pytest.raises(ValueError, match="fraction"):
        hypochlorite_solution_mass(1, strength)


def test_pellet_wash_keeps_the_other_active_mass_suppliers(recipes):
    pellet = recipes[_HDPE]
    assert _purchase(pellet, "Sodium hydroxide, 50% in H2O, membrane cell, at plant") == pytest.approx(0.00235 * 0.50)
    assert _purchase(pellet, "Hydrogen peroxide, 50% in H2O, at plant") == pytest.approx(2.9e-8 * 0.35, rel=1e-12)


@pytest.mark.parametrize(
    "recipe_id, supplier, location, active",
    [
        (FIBRE, _DISTILLATE, "RER", 40 / 2_000),
        (PVP, _DISTILLATE, "RER", _NVP * 0.002),
        (_CARBONATE, _DISTILLATE, "CN", 3745.534 / (6250 + 1250 + 2603.062 + 1.389)),
        (_QUARTZ, "Ethanol from ethylene, at plant", "RER", 57 * (212 / 223) / 106_000),
    ],
)
def test_anhydrous_ethanol_mass_is_already_on_the_supplier_basis(recipes, recipe_id, supplier, location, active):
    assert _purchase(recipes[recipe_id], supplier, location) == pytest.approx(active, rel=1e-12)


def test_binder_accounts_for_winter_table_b23_treated_water_once(recipes):
    aqueous = [
        e
        for e in recipes[PVP]["inputs"]
        if e.get("type") == "biosphere"
        and tuple(e["categories"]) == ("water", "surface water")
        and e["unit"] == "kilogram"
    ]
    expected = {
        "TOC, Total Organic Carbon": 3.5e-5,
        "Potassium I": 0.011,
        "Ammonium": 3.8e-4,
        "Nitrate": 3.3e-4,
        "Nitrite": 1.2e-5,
    }
    assert len(aqueous) == len(expected)
    assert {e["name"]: e["amount"] / _NVP for e in aqueous} == pytest.approx(expected, rel=1e-12)
    (emitted,) = (e for e in recipes[PVP]["inputs"] if e.get("name") == "Ethanol")
    assert emitted["type"] == "biosphere" and emitted["categories"][0] == "air"
    assert emitted["amount"] == _purchase(recipes[PVP], _DISTILLATE)
