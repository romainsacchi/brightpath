"""Direct CO2 plausibility checks for mixed ecoinvent and UVEK foregrounds."""

from copy import deepcopy

import pytest

from brightpath.utils import inspect_brightway_inventory


def _warnings(name, product, unit="kilogram", *, amount=10, co2=0):
    output = {"name": "heating at furnace", "reference product": "heating", "location": "CH", "unit": "megajoule"}
    data = [
        {
            **output,
            "comment": "Direct emissions screening",
            "exchanges": [
                {**output, "type": "production", "amount": 1},
                {
                    "type": "technosphere",
                    "name": name,
                    "reference product": product,
                    "unit": unit,
                    "amount": amount,
                    "location": "RER",
                },
                {
                    "type": "biosphere",
                    "name": "Carbon dioxide, fossil",
                    "categories": ("air",),
                    "unit": "kilogram",
                    "amount": co2,
                },
            ],
        }
    ]
    original = deepcopy(data)
    result = inspect_brightway_inventory(data, require_simapro_category=False, validate_units=False)
    assert not result[0]
    assert result == inspect_brightway_inventory(data, require_simapro_category=False, validate_units=False)
    assert data == original
    return result[1]


@pytest.mark.parametrize(
    "label,unit",
    [
        ("Heat, natural gas, at industrial furnace 1MW", "megajoule"),
        ("heat, district or industrial, other than natural gas", "megajoule"),
        ("Electricity, natural gas, at combined cycle power plant", "kilowatt hour"),
        ("xx Cooling energy, natural gas, at cogen unit", "megajoule"),
        ("natural gas, burned in gas turbine", "megajoule"),
        ("Diesel, burned in building machine, average", "megajoule"),
        ("Heat, heavy fuel oil, at industrial furnace 1MW", "megajoule"),
        ("Hydrogen production, steam methane reforming of natural gas, 25 bar", "kilogram"),
        ("carbon dioxide, captured from natural gas", "kilogram"),
        ("syngas, from natural gas", "kilogram"),
        ("SOx retained, in hard coal flue gas desulfurisation", "kilogram"),
        ("Petroleum coke, at refinery", "kilogram"),
        ("Hard coal coke, at plant", "kilogram"),
        ("Disposal, hard coal ash, to residual material landfill", "kilogram"),
        ("biodiesel", "kilogram"),
        ("Synthetic natural gas from wood, at plant", "megajoule"),
        ("Diesel engine, at plant", "kilogram"),
        ("fuel tank, compressed natural gas", "kilogram"),
        ("water pump operation, diesel", "megajoule"),
    ],
)
def test_upstream_combustion_and_distinct_products_are_not_raw_fuels(label, unit):
    assert _warnings(label, label, unit) == []


def test_a_named_fuel_in_a_supplier_name_does_not_override_product_identity():
    assert _warnings("natural gas production, converted to hydrogen", "hydrogen") == []
    assert _warnings("petroleum refinery operation", "kerosene") == []


def test_unlabelled_input_can_still_use_an_explicit_fuel_market_name():
    from brightpath.validation.combustion import matches_direct_fuel

    exchange = {"name": "market group for natural gas, high pressure"}
    assert matches_direct_fuel(exchange, ("natural gas",))
    assert not matches_direct_fuel({**exchange, "product": "heat, from natural gas"}, ("natural gas",))


@pytest.mark.parametrize(
    "name,product,unit,amount,co2",
    [
        ("market for natural gas", "natural gas, high pressure", "megajoule", 10, 0.561),
        ("market group for diesel", "diesel", "liter", 10, 26.8),
        ("market for petrol", "petrol, unleaded", "liter", 10, 23.1),
        ("market for LPG", "liquefied petroleum gas", "kilogram", 10, 30.0),
        ("Hard coal supply mix", "hard coal", "kilogram", 10, 24.2),
        ("market for heavy fuel oil", "heavy fuel oil", "kilogram", 10, 31.1),
        ("Light fuel oil, at regional storage", "light fuel oil", "kilogram", 10, 31.7),
        (
            "xx Natural gas, from low pressure network",
            "xx natural gas, from low pressure network",
            "kilogram",
            10,
            27.5,
        ),
        ("compressed natural gas", "compressed natural gas", "kilogram", 10, 27.5),
        ("diesel", "low-sulfur diesel", "kilogram", 10, 31.5),
        (
            "Natural gas burnt in furnace, excluding carbon dioxide",
            "natural gas burnt in furnace, excluding carbon dioxide",
            "megajoule",
            10,
            0.561,
        ),
    ],
)
def test_raw_fuels_and_explicit_exclusion_still_trigger_mass_balance(name, product, unit, amount, co2):
    (warning,) = _warnings(name, product, unit, amount=amount)
    assert f"about {co2:.2f} kg of Carbon dioxide, fossil" in warning
    assert _warnings(name, product, unit, amount=amount, co2=co2) == []
    assert _warnings(name, product, unit, amount=-amount) == []
