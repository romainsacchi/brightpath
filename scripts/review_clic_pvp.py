"""Delivered polyvinylpyrrolidone for the GENESIS lithium-sulfur cathode.

Acetylene supply adapted from ChemE-as-Code, Process Intelligence Research,
Delft University of Technology, © 2026 Artur Schweidtmann, CC BY 4.0.
Link the gate inventory to UVEK and include cooling and waste treatment.
"""

if __package__:
    from scripts.clic_chemical_utilities import (
        DRY_CHEMICAL_BASIS,
        HYPOCHLORITE_BASIS,
        UTILITY_EVIDENCE,
        hypochlorite_solution_mass,
        material,
        release,
        utilities,
    )
else:
    from clic_chemical_utilities import (
        DRY_CHEMICAL_BASIS,
        HYPOCHLORITE_BASIS,
        UTILITY_EVIDENCE,
        hypochlorite_solution_mass,
        material,
        release,
        utilities,
    )

PVP = "clic-genesis-pvp-powder"
RULE = "bp-29d55aa1af445f74"
_HEAT = "Heat, natural gas, at heat plant"
_WATER = "Water, deionised, water balance according to MoeK 2013, at plant"
_NAOH = "Sodium hydroxide, 50% in H2O, production mix, at plant"
_VOC = "NMVOC, non-methane volatile organic compounds"
_ACETYLENE_SHARE = 6285.084 * 47.97 / (6285.084 * 47.97 + 36184.508 * 22.52)


def pvp_inputs(*, acetylene_share=_ACETYLENE_SHARE, dryer=4.87, wash=4000 / (30 * 1400), cop=2):
    """Supply a kg of dry PVP, with resin, heat and effluent on one mass basis."""
    # Recover fines from the cyclone and bag filter. Assume 98% then
    # 99.9% collection. The dry polymer equivalent excludes carrier water.
    nvp = 1 / (1 - (1 - 0.98) * (1 - 0.999))
    # Haus et al. S22, Fos-IdR. The acetylene and KOH entries in this
    # column are transposed: each mole of NVP contains one vinyl group.
    # The base case and the purge (S23) support 0.28 kg of acetylene.
    # Acetylene-1: per hour of joint production, normalized to the
    # acetylene content of the gas sent directly to the monomer line.
    plant = nvp * 0.28 * acetylene_share / (6285.084 * 0.99441795)
    soot, spent = plant * 2898.612, plant * 11.25
    # The fired heater uses the recovered off-gas plus support fuel.
    # Charge the gas supply once, then the calculated stack releases.
    # Approximate NOx by UVEK's gas furnace rate per MJ of total firing.
    fuel = plant * (397.2 + 2.7) * 3600
    power = plant * 9551.5
    steam = plant * 6917.8 * 3.6
    cooling = plant * 111417.4 * 3.6
    # Monomer purification, then S26 treatment of purge gas, spent
    # organics and aqueous effluent. Keep their utilities and emissions
    # together. Do not add a second incinerator or sewage treatment.
    power += nvp * (0.74 + 1.09 / (3.6 * cop) + 0.042)
    steam += nvp * 1.80
    cooling += nvp * (1.10 + 0.042 + 1.09 * (1 + 1 / cop))
    # CN104193869A, example 1. Approximate the solution strengths by
    # mass. UVEK uses active mass for peroxide and the aqueous acids.
    ammonia = nvp * 0.002 * 0.25
    peroxide = nvp * 0.001 * 0.30
    water = nvp * 2 + ammonia * 3 + peroxide * 0.7 / 0.3
    # Two kg water per dry kg of powder. Distribute the spray-dryer
    # survey total between fuel and electricity in the reported ratio.
    evaporated = water + peroxide * 18.015 / 34.015
    dryer_fuel = evaporated * dryer * 27 / 28
    power += evaporated * dryer / 28 / 3.6
    # Geisler's low utility case for mixing and cooling only. Heat the
    # liquid from 20 to 70 °C before reaction, and a separate monthly
    # wash to 80 °C. Use water heat capacity for the solution.
    power += 0.7 / 3.6
    steam += ((nvp + water) * 50 + wash * 60) * 4.186 / 1000
    cooling += 70 * 4.186 * 10 / 1000
    # Acid scrubber, liquor leaves for recovery as 15% ammonium
    # sulfate with no credit. Allow all the ethanol to evaporate.
    captured = ammonia * 0.99
    acid = captured * 98.079 / (2 * 17.031)
    scrub_water = (acid + captured) * (1 / 0.15 - 1)
    return [
        material("Natural gas, high pressure, at consumer", fuel, "DE", "megajoule"),
        material("Oxygen, liquid, at plant", plant * 35047.962),
        material("N-methyl-2-pyrrolidone, at plant", plant * 12.5),
        material("Process-specific burdens, hazardous waste incineration plant", soot + spent, "CH"),
        material("Hazardous waste incineration plant", (soot + spent) / (20_000_000 * 40), "CH", "unit"),
        material("Butyrolactone", nvp * 0.90, "GLO"),
        material("Ammonia, steam reforming, liquid, at plant", nvp * (0.19 + 0.0012 * 0.25) + ammonia),
        material("Potassium hydroxide, at regional storage", nvp * 0.016),
        material(_WATER, nvp * (0.37 + 0.0024) + water - peroxide + wash, "DE"),
        {"recipe": "clic-virgin-granular-hard-coal-activated-carbon-plant", "amount": nvp * 8e-6},
        {"recipe": "clic-guangdong-copper-sulfate-pentahydrate", "amount": nvp * 2.1e-5 * 249.68 / 159.61},
        {"recipe": "clic-us-tungsten-sodium-hydrosulfide-at-plant", "amount": nvp * 1.9e-5 * 0.30},
        material("Quicklime, in pieces, loose, at plant", nvp * 2.8e-4, "CH"),
        material("Hydrochloric acid, 30% in H2O, at plant", nvp * 3.3e-4 * 0.32),
        material("Nitric acid, 50% in H2O, at plant", nvp * 5.3e-4 * 0.50),
        material("Sulphuric acid, liquid, at plant", nvp * 7.4e-3 * 0.96 + acid),
        material("Sodium hypochlorite, 15% in H2O, at plant", hypochlorite_solution_mass(nvp * 3e-5, 0.14)),
        material(_NAOH, nvp * 1.1e-2 * 0.50),
        material("Ethanol, 99.7% in H2O, from biomass, at distillation", nvp * 0.002),
        material("Hydrogen peroxide, 50% in H2O, at plant", peroxide),
        material("Natural gas, burned in industrial furnace 1MW", nvp * (1.26 + 0.156) + dryer_fuel, "CH", "megajoule"),
        *utilities(
            annual=50_000,
            power=power,
            heat=steam,
            cooling=cooling * 1000 / (4.186 * 10),
            fresh=scrub_water,
            wastewater=plant * 16996.7 + wash,
            drying=evaporated + soot * 0.9 + plant * 1848.335212,
            region="DE",
            heat_source=_HEAT,
        ),
        release("Water", nvp * 0.57 * 0.989 / 1000, ("water", "surface water"), "cubic meter"),
        # Winter, Table B.23, Fos-IdR. Report the dissolved ions as their
        # own masses in the treated discharge. The table gives no second N load.
        release("TOC, Total Organic Carbon", nvp * 3.5e-5, ("water", "surface water")),
        release("Potassium I", nvp * 1.1e-2, ("water", "surface water")),
        release("Ammonium", nvp * 3.8e-4, ("water", "surface water")),
        release("Nitrate", nvp * 3.3e-4, ("water", "surface water")),
        release("Nitrite", nvp * 1.2e-5, ("water", "surface water")),
        release("Acetylene", plant * 0.04855731337),
        release("Benzene", plant * 0.3826158656),
        release("Methane, fossil", plant * 0.09806184563),
        release("Carbon monoxide, fossil", plant * 0.002448640495 + nvp * 2.9e-6),
        release(
            "Carbon dioxide, fossil",
            plant * 7502.768261 + (0.1 * soot / 12.011 + spent * 5 / 99.13) * 44.009 + nvp * 0.39,
        ),
        release(_VOC, plant * (0.5721428852 + 0.0003125016719) + nvp * 3.9e-7),
        release("Nitrogen oxides", plant * 27.1 * 3600 * 1.9e-5 + nvp * 7.2e-4),
        release("Nitrogen", nvp * 0.027),
        release("Ammonia", ammonia - captured + nvp * 3.2e-5),
        release("Ethanol", nvp * 0.002),
        release("Particulate Matter, < 2.5 um", nvp - 1),
        material(
            "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul", 0.13, unit="ton kilometer"
        ),
        material("Transport, freight, rail", 0.24, unit="ton kilometer"),
        material("Transport, barge", 0.27, unit="ton kilometer"),
    ]


def reviewed_pvp():
    """Use dry PVP for the one cathode purchase identified in the GENESIS workbook."""
    return {
        "name": "Polyvinylpyrrolidone, dry powder, K30 proxy, delivered for cathode production",
        "reference product": "polyvinylpyrrolidone, dry",
        "location": "RER",
        "unit": "kilogram",
        "inputs": pvp_inputs(),
        "rationale": (
            "Only CLIC 4276, Battery Li-S row 30. The PVC entry represents PVP surfactant. Keep its mass as dry "
            "polymer. Use European N-vinylpyrrolidone from butyrolactone and acetylene, aqueous polymerisation, "
            "spray drying and delivery. Include monomer purification and waste treatment. Leave cathode mixing "
            "and drying in the pack. Match the 14% bleach dose to 15% solution, balance dry ethanol "
            "against evaporation and retain the four ions in the treated water. Medium confidence. "
            "Neither the producer nor the grade is specified. "
            "Assume a K30 powder, energy allocation with synthesis gas, recovery of unreacted pyrrolidone "
            "and dry fines, and one reactor batch per day. Gas losses, cooling, cleaning, dryer energy and "
            "scrubbing are estimates. The acetylene design lacks measured fugitive emissions. The native "
            "butyrolactone route retains UVEK's simplified upstream gas model."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC 4276, publication 6477, exchange 23)",
            "https://zenodo.org/records/8250228 (GENESIS, Battery Li-S, row 30, PVP proxy)",
            "https://ars.els-cdn.com/content/image/1-s2.0-S0378775317300368-mmc1.docx "
            "(Deng et al., sections 2.2 and 2.4, composite inputs and Table S10)",
            "https://doi.org/10.1039/D2GC01219G (Haus et al., main fossil case and supplement S22–26, "
            "Fos-IdR, 0.28 kg acetylene and 0.016 kg KOH in the reversed pair, NO2 as nitrogen oxides)",
            "https://www.research-collection.ethz.ch/bitstreams/18831891-f31d-4c94-aeb7-05a3e075cb13/download#page=241 "
            "(Winter, 2023, Tables B.19 and B.23, conventional monomer and treated effluent, Fos-IdR)",
            HYPOCHLORITE_BASIS,
            DRY_CHEMICAL_BASIS,
            "https://patents.google.com/patent/CN104193869A/zh (K30, example 1, aqueous recipe and spray drying)",
            "https://raw.githubusercontent.com/ChemE-as-Code/process-library/147b2e556f090af3690f60ad8bde6ba5cdd536af/"
            "processes/acetylene-1/lca/dataset.yaml (adapted gate and utility data, unreviewed design. "
            "Process Intelligence Research, Delft University of Technology, © 2026 Artur Schweidtmann, CC BY 4.0. "
            "Allocate by heating value and add UVEK supplies, cooling, NOx and waste treatment.)",
            "https://patents.google.com/patent/US5824834A/en (BASF, comparative example 2, gas, water and soot)",
            "https://doi.org/10.1002/14356007.a01_097.pub4 (Pässler et al., water quench, soot treatment, Table 6)",
            "https://www.basf.com/global/en/media/news-releases/2015/01/p-15-120 (PVP in Ludwigshafen)",
            "https://www.yearnchemical.com/news/80.html (K30 procedure, 3.1.4–5, monthly cleaning scenario)",
            "https://doi.org/10.1081/DRT-200047665 (Baker and McKenzie, average spray dryer energy split)",
            "https://www.qianlima.com/bid-636015728.html (Huafu, ammonia scrubber, cyclones and fabric filters)",
            "https://sdc.org.uk/wp-content/uploads/2022/06/1988JS079.pdf (paired dry collectors, efficiency limits)",
            "https://emis.vito.be/en/bat/tools-overview/sheets/acid-scrubber (acid capture and spent liquor recovery)",
            "https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng (PEF, 4.4.3.4, European delivery)",
            *UTILITY_EVIDENCE,
        ],
    }
