"""Shared utility inputs for public CLIC chemical supply scenarios.

Cooling inventory adapted from the ChemE-as-Code process library, Process Intelligence
Research, Delft University of Technology, © 2026 Artur Schweidtmann (CC BY 4.0).
Scale make-up, blowdown and electricity to each process's circulating water.
"""

HYPOCHLORITE_BASIS = (
    "https://www.stowa.nl/sites/default/files/assets/PUBLICATIES/Publicaties%202012/STOWA%202012-06.pdf#page=46 "
    "(STOWA 2012-06, section 4.21, Figure 25, reference kilogram of 15% sodium hypochlorite solution)"
)
DRY_CHEMICAL_BASIS = (
    "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/"
    "overview_methodology_ecoinvent%20version%202.pdf#page=24 "
    "(legacy chemical inventories, section 4.5.8, active mass and separate carrier)"
)
_STACK = ("air", "non-urban air or from high stacks")
_SURFACE = ("water", "surface water")
PLANT_EVIDENCE = (
    "https://www.research-collection.ethz.ch/server/api/core/bitstreams/ce2ac691-c88f-4bdd-9206-ed0503e14b75/content#page=4 "
    "(Hischier et al., p. 61, 50,000 tonne/year reference plant with a 50-year life)",
    "https://etheses.whiterose.ac.uk/id/eprint/34028/1/PhDThesis_MariaFernandaRojasMichaga_Final.pdf#page=83 "
    "(Rojas Michaga, p. 65, Eq. 4-4, capacity scaling of chemical plant infrastructure. "
    "The BrightPath scenarios assume 25 years of production at design capacity.)",
)
UTILITY_EVIDENCE = (
    "https://www.lcaforum.ch/Portals/0/DF_Archive/DF27/Wernet_paperGeisler.pdf#page=6 "
    "(Geisler et al., specialty chemical reaction and solvent regeneration utility ranges, process analogues)",
    "https://raw.githubusercontent.com/ChemE-as-Code/process-library/147b2e556f090af3690f60ad8bde6ba5cdd536af/processes/utility-cooling-tower/lca/dataset.yaml "
    "(Cooling water analogue, 10 K range, recirculation, make-up, power and blowdown. Adapted from the "
    "ChemE-as-Code process library, Process Intelligence Research, Delft University of Technology, "
    "© 2026 Artur Schweidtmann, CC BY 4.0)",
    "https://creativecommons.org/licenses/by/4.0/ (CC BY 4.0)",
    "https://www.sciencedirect.com/science/article/abs/pii/S2352554121002175 "
    "(Industrial wastewater treatment electricity benchmark for China)",
    *PLANT_EVIDENCE,
)


def hypochlorite_solution_mass(solution_kg, active_fraction):
    """Express a reported bleach purchase as kg of the 15% UVEK solution at the same NaOCl dose."""
    if not 0 < active_fraction <= 1:
        raise ValueError("The fraction of active NaOCl must be positive and at most one.")
    return solution_kg * active_fraction / 0.15


def plant_units(annual, lifetime=25):
    """Allocate a capacity-scaled chemical plant per kg from tonnes/year and years in service."""
    if annual <= 0 or lifetime <= 0:
        raise ValueError("Plant capacity and lifetime must be positive")
    equivalent_plants = (annual / 50_000) ** 0.6
    return float(f"{equivalent_plants / (annual * 1000 * lifetime):.12g}")


def material(name, amount, location="RER", unit="kilogram"):
    """Build a single positive native UVEK supply."""
    return {
        "type": "technosphere",
        "name": name,
        "reference product": name,
        "unit": unit,
        "location": location,
        "amount": amount,
    }


def release(name, amount, categories=_STACK, unit="kilogram"):
    """Build a direct release in the output biosphere."""
    return {"type": "biosphere", "name": name, "categories": list(categories), "amount": amount, "unit": unit}


def utilities(
    *,
    annual,
    power,
    heat,
    cooling,
    fresh,
    wastewater,
    nitrogen=0,
    drying=0,
    region="CN",
    heat_source="Heat, hard coal, at cogen, allocation exergy",
):
    """Scale plant life (tonnes/year), delivered heat (MJ), power (kWh), water (kg) and nitrogen (Nm³)."""
    # Circulating water is not fresh consumption. Scale a 10 MW cooling tower
    # to the kg circulated through a 10 K rise. The input includes its pumps.
    scale = cooling * 4.186 * 10 / 36_000_000
    intake = scale * 17883.56
    vapour = scale * 12008.503 + drying
    blowdown = scale * 5875.05
    # The native hydraulic service has no oxygen demand or effluent burden.
    # Allow 0.9 kWh/m3 in total for industrial process water, inclusive of
    # the 0.028 kWh/m3 of electricity already present in the hydraulic service.
    power += scale * 193.97 + wastewater / 1000 * (0.9 - 0.028)
    inputs = [
        material("Electricity, medium voltage, at grid", power, region, "kilowatt hour"),
        material(heat_source, heat, region, "megajoule"),
        material("Tap water, water balance according to MoeK 2013, at user", fresh + intake, region),
        material(
            "Treatment, sewage, unpolluted, to wastewater treatment, class 3",
            (wastewater + blowdown) / 1000,
            "CH",
            "cubic meter",
        ),
        material("Chemical plant, organics", plant_units(annual), unit="unit"),
        release("Water", vapour / 1000, ("air",), "cubic meter"),
        release("Water", (wastewater + blowdown) / 1000, _SURFACE, "cubic meter"),
    ]
    if nitrogen:
        inputs.append(material("Nitrogen, liquid, at plant", nitrogen * 1.2506))
    return inputs
