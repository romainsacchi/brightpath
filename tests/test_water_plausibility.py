"""Direct water-flow checks on activities using ecoinvent and UVEK labels."""

from copy import deepcopy

import pytest

from brightpath.utils import inspect_brightway_inventory


def _flow(name, categories, amount=1.0, unit="cubic meter"):
    return {"type": "biosphere", "name": name, "categories": categories, "amount": amount, "unit": unit}


def _warnings(*flows):
    product = {"name": "washing", "reference product": "washing", "location": "CH", "unit": "kilogram"}
    data = [
        {**product, "comment": "Water check", "exchanges": [{**product, "type": "production", "amount": 1}, *flows]}
    ]
    before = deepcopy(data)
    args = dict(require_simapro_category=False, validate_units=False)
    errors, warnings = inspect_brightway_inventory(data, **args)
    assert not errors
    assert (errors, warnings) == inspect_brightway_inventory(data, **args)
    assert data == before
    return warnings


def _intake(amount=1.0):
    return _flow("Water, cooling, unspecified natural origin", ("natural resource", "in water"), amount)


@pytest.mark.parametrize(
    "release",
    [
        _flow("Water", ("air",)),
        _flow("Water", ("air", "urban air close to ground"), 0.08),
        _flow("Water", ("water", "surface water")),
        _flow("Water", ["water", "ground-"]),
        _flow("Water vapour", ("air",), 0.2, "kilogram"),
        _flow("Water vapor", ("air",), 0.2, "kilogram"),
        _flow("Water", ("soil", "agricultural")),
    ],
)
def test_named_water_release_includes_evaporation(release):
    # This check tests presence. Incomplete balances require a separate calculation.
    assert _warnings(_intake(), release) == []


@pytest.mark.parametrize(
    "flow",
    [
        _intake(0.0),
        _flow("Water, well, in ground", ("natural resource", "in water"), -0.0),
        _flow("Bromine", ("natural resource", "in water"), 1, "kilogram"),
        _flow("Energy, potential (in hydropower reservoir)", ("natural resource", "in water"), 1, "megajoule"),
        _flow("Occupation, inland waterbody, unspecified", ("natural resource", "land"), 1, "square meter-year"),
        _flow("Volume occupied, reservoir", ("natural resource", "in water"), 1, "cubic meter-year"),
    ],
)
def test_zero_withdrawals_and_other_resources_do_not_trigger_water_warnings(flow):
    assert _warnings(flow) == []


@pytest.mark.parametrize(
    "flow",
    [
        _flow("Nitrate", ("water", "surface water"), 0.01, "kilogram"),
        _flow("Heat, waste", ("water",), 1.2, "megajoule"),
        _flow("Water", ("water", "ground-"), 0),
        _flow("Wastewater", ("water",)),
        _flow("Water", ("air",), 0),
    ],
)
def test_an_emission_to_water_does_not_in_itself_return_water(flow):
    (warning,) = _warnings(_intake(), flow)
    assert "no water release flows were found" in warning


@pytest.mark.parametrize("direction", [1, -1])
def test_water_releases_of_the_opposite_sign_are_reported(direction):
    (warning,) = _warnings(_intake(direction), _flow("Water", ("water", "surface water"), -direction))
    assert "opposite signs" in warning
    assert "no water release" not in warning
    assert _warnings(_intake(direction), _flow("Water", ("water", "surface water"), direction)) == []


def test_intake_name_and_compartment_both_matter():
    (warning,) = _warnings(_flow("Water, in air", ("natural resource", "in air")))
    assert "no water release flows were found" in warning
    assert _warnings(_flow("Water", ("air",))) == []
