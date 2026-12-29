"""Reviewed disposal scenarios for specific CLIC industrial waste exchanges."""

from math import exp

if __package__:
    from scripts.clic_chemical_utilities import UTILITY_EVIDENCE, material, release
else:
    from clic_chemical_utilities import UTILITY_EVIDENCE, material, release

UNDERGROUND = "clic-chinese-collected-underground-disposal"
SHANDONG = "clic-chinese-industrial-hazardous-waste-landfill"
MINERAL = "clic-hazardous-mineral-landfill"
SLUDGE = "clic-encapsulated-industrial-sludge-landfill"
_HONG = (
    "https://media.springernature.com/full/springer-static/image/art%3A10.1007%2Fs11367-016-1228-0/"
    "MediaObjects/11367_2016_1228_Fig1_HTML.gif"
)
_REPORT = "https://destocamine.fr/wp-content/uploads/2023/12/61-FNADE-ACV-KI-Rapport-2002.pdf"
_ROAD = "Transport, freight, lorry, 16t-32t gross weight, fleet average"
_FOEN = "https://www.bafu.admin.ch/dam/it/sd-web/t4ePrWF0xz9r/BAFU20XY%20LCI%20Data%20Quality%20Requirements%20DQRv2.1%20.pdf"
_HAUL = _FOEN + "#page=20 (Table 4.4, residual landfill haul)"
# Table 5, incoming tonnes. Soil and asbestos have their own reporting categories.
_SHARE = 48346.1 / (48346.1 + 22635.6)

# FNADE tables 26 (stable) and 24 (stabilised). Grams below the clay barrier per
# tonne received. Sum operation and closure to year 100, then the two later
# periods to year 10,000. Exclude the potential outside this time horizon.
# Columns are early stable, early stabilised, late stable and late stabilised.
_LEACHATE = {
    "Chloride": (7.72 + 19.93, 17.58 + 45.36, 1119.80 + 11198.02, 2548.73 + 25487.27),
    "Sulfate": (2.40 + 6.19, 5.60 + 14.46, 347.78 + 3477.75, 812.46 + 8124.61),
    "Nitrate": (0.093 + 0.24, 0.011 + 0.028, 13.56 + 135.57, 1.59 + 15.86),
    "Fluoride": (0.00042 + 0.0011, 0.00043 + 0.0011, 0.061 + 0.61, 0.063 + 0.63),
    "Cyanide": (0.000014 + 0.000036, 0.000027 + 0.000069, 0.002 + 0.020, 0.0039 + 0.039),
    "Calcium II": (3.62 + 9.35, 6.21 + 16.03, 525.56 + 5255.61, 901.04 + 9010.41),
    "Magnesium": (0.013 + 0.032, 0.0016 + 0.0042, 1.82 + 18.18, 0.23 + 2.35),
    "Sodium I": (1.17 + 3.01, 7.39 + 19.06, 169.04 + 1690.43, 1071.18 + 10711.79),
    "Potassium I": (1.86 + 4.79, 3.65 + 9.41, 269.07 + 2690.75, 528.80 + 5287.99),
    "Mercury II": (0, 0, 0.0031 + 0.031, 0.000026 + 0.00026),
    "Cadmium II": (0, 0, 0.0054 + 0.054, 0.00022 + 0.0022),
    "Arsenic ion": (0, 0, 0.018 + 0.18, 0.015 + 0.15),
    "Zinc II": (0, 0, 0.017 + 0.17, 0.020 + 0.20),
    "Iron ion": (0, 0, 0.0056 + 0.056, 0.010 + 0.10),
    # Table 15 reports total and hexavalent chromium. Table 24 estimates
    # more Cr(VI) than total Cr. Cap it at total Cr in the stabilised route.
    "Chromium III": (0, 0, 0.0045 + 0.045 - (0.00023 + 0.0023), 0),
    "Chromium VI": (0, 0, 0.00023 + 0.0023, 0.00037 + 0.0037),
    "Copper ion": (0, 0, 0.0040 + 0.040, 0.012 + 0.12),
    "Tin ion": (0, 0, 0.0084 + 0.084, 0.037 + 0.37),
    "Lead II": (0, 0, 0.012 + 0.12, 0.042 + 0.42),
    "Cobalt II": (0, 0, 0.0036 + 0.036, 0.0026 + 0.026),
    "Aluminium III": (0, 0, 0.89 + 8.94, 4.24 + 42.35),
    "Nickel II": (0, 0, 0.017 + 0.17, 0.019 + 0.19),
    "Manganese II": (0, 0, 0.0049 + 0.049, 0.0026 + 0.026),
    "Vanadium V": (0, 0, 0.00072 + 0.0072, 0.0026 + 0.026),
    "Selenium IV": (0, 0, 0.0020 + 0.020, 0.0026 + 0.026),
    "Hydrocarbons, unspecified": (0, 0, 2.71 + 27.14, 0.36 + 3.63),
    "Phenol": (0, 0, 46.32 + 463.23, 6.19 + 61.90),
    "Suspended solids, unspecified": (0, 0, 4.64 + 46.42, 0.62 + 6.20),
    "TOC, Total Organic Carbon": (0, 0, 33.84 + 338.38, 4.52 + 45.21),
    "COD, Chemical Oxygen Demand": (0, 0, 114.76 + 1147.58, 15.33 + 153.34),
}


def _inputs(share):
    # Tables 5, 12 and 18-21, section 9.1. All inputs per kg received.
    # Table 19 is the total for ten sites. The hall and plant mass are
    # per representative site, annualised over 28 operating years.
    annual = 483_461
    per_tonne = share / annual
    additives = 168_647 * per_tonne
    water = 270_856 * per_tonne
    placed = 1 + water + additives
    works = share / (28 * 48_346_100)
    yield material(_ROAD, 0.05 + additives * 0.12, "CH", "ton kilometer")
    yield material("Process-specific burdens, residual material landfill", placed, "CH")
    yield material("Residual material landfill facility", placed / 480_000_000, "CH", "unit")
    yield material("Building, hall", 2345 * works, "CH", "square meter")
    yield material("Metal working machine, unspecified, at plant", 157_000 * works)
    yield material("Portland cement, strength class Z 42.5, at plant", share * 80 / 526, "CH")
    yield material(
        "Electricity, medium voltage, at grid",
        (2_200_000 / 918_890 + 5_390_298 * per_tonne) / 1000,
        "FR",
        "kilowatt hour",
    )
    # Recovered leachate circulates internally. Tap water bounds fresh demand
    # from above because the remaining water supply also includes runoff.
    yield material(
        "Tap water, water balance according to MoeK 2013, at user",
        15_000 / 918_890 + (270_856 - 196_683) * per_tonne,
        "FR",
    )
    yield material(
        "Heavy fuel oil, burned in industrial furnace 1MW, non-modulating", 128 * per_tonne / 0.024272, unit="megajoule"
    )
    yield material("Lubricating oil, at plant", 7305 * per_tonne / 1000)
    for name, (a, b, c, d) in _LEACHATE.items():
        for compartment, stable, treated in (("ground-", a, b), ("ground-, long-term", c, d)):
            grams = stable * (1 - share) + treated * share
            if grams:
                yield release(name, grams / 1e6, ("water", compartment))


def _chinese_collection():
    return material(_ROAD, 50 / 1000, unit="ton kilometer")


def _collected_underground_disposal():
    return {
        "name": "Collection of dry hazardous waste for underground disposal",
        "reference product": "collection and underground disposal of dry hazardous waste",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            _chinese_collection(),
            material("Disposal, hazardous waste, 0% water, to underground deposit", 1, "DE"),
        ],
        "rationale": (
            "Retain the tungsten workbook's dry hazardous waste proxy. Use Hong's Chinese industrial waste "
            "collection distance of 50 km and the UVEK German salt mine for packaging and disposal. "
            "The mine represents the disposal technology. The haul is a local scenario. "
            "The study gives no moisture, conditioning or receiving site. No separate drying or solidification is inferred."
        ),
        "evidence": [
            "https://zenodo.org/records/15075067/files/W_LCIs_BW_Final_v2.xlsx (PR1_WC_CN, row 68)",
            _HONG + " (Hong et al., Figure 1b, incoming road transport only)",
            "UVEK 2025, German dry hazardous waste deposit and European freight lorry.",
        ],
    }


def _collected_copper_waste():
    return {
        "name": "Collection and municipal incineration of copper waste",
        "reference product": "collection and municipal incineration of copper waste",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            _chinese_collection(),
            material("Disposal, copper, 0% water, to municipal incineration", 1, "CH"),
        ],
        "rationale": (
            "Model one kg of waste under the Yangtze workbook's copper disposal assumption. Use Hong's "
            "50 km road haul for Chinese industrial waste and the Swiss dry copper incineration inventory "
            "for treatment and ash handling. The receiver, composition and moisture are unknown. "
            "No second haul for the incoming waste, recovered metal credit or separate slag disposal."
        ),
        "evidence": [
            "https://zenodo.org/records/15075067/files/Zn_LCIs_BW_Final_v2.xlsx (PR2_Zn_CN_Yangtze_Hydro, row 118)",
            _HONG + " (Hong et al., Figure 1b, incoming road transport only)",
            "UVEK 2025, European freight lorry and Swiss dry copper disposal in municipal incineration.",
        ],
    }


_PAPER_SLUDGE_PATHS = {
    "Arsenic ion": (1.39e-07, 1.32e-06, 2.21e-09, 4.44e-11),
    "Cadmium II": (1.37e-08, 2.28e-07, 1.79e-10, 7.36e-13),
    "Cobalt II": (4.68e-07, 4.25e-06, 2.3e-10, 1.44e-14),
    "Lead II": (1.82e-08, 4.68e-05, 5.53e-11, 5.49e-12),
    "Mercury II": (2.34e-09, 1.7e-07, 2.96e-09, 1.25e-14),
    "Nickel II": (1.89e-07, 8.73e-06, 7.78e-11, 5.29e-15),
    "Chromium III": (1.37e-10 + 4.57e-8, 6.19e-8, 2.18e-11, 3.18e-15),
    "Copper ion": (6.45e-8, 8.45e-5, 7.1e-11, 1.36e-12),
    "Tin ion": (1.75e-8, 1.18e-5, 1.05e-11, 3.24e-11),
    "Zinc II": (1.16e-6, 0.000106, 8.31e-10, 4.22e-11),
}


def _sludge_releases(name, masses):
    paths = (
        ("water", "surface water"),
        ("water", "ground-, long-term"),
        ("air", "non-urban air or from high stacks"),
        ("air", "urban air close to ground"),
    )
    return [release(name, amount, path) for amount, path in zip(masses, paths, strict=True)]


def _sanitary_disposal(kg, *, electricity=7e-5, grid="CH"):
    """Swiss sanitary landfill operation, facility, sewer and basic leachate treatment per wet mass."""
    return [
        material("Process-specific burdens, sanitary landfill", kg, "CH"),
        material("Sanitary landfill facility", kg * 5.56e-10, "CH", "unit"),
        material("Sewer grid, class 3", kg * 5.45e-10, "CH", "kilometer"),
        material("Wastewater treatment plant, class 3", kg * 1.42e-11, "CH", "unit"),
        material("Electricity, low voltage, at grid", kg * electricity, grid, "kilowatt hour"),
        material("Light fuel oil, burned in boiler 100kW, non-modulating", kg * 3.46e-5, "CH", "megajoule"),
        material("Natural gas, burned in boiler modulating >100kW", kg * 4.68e-5, unit="megajoule"),
        material("Disposal, paper, 11.2% water, to municipal incineration", kg * 3.88e-5, "CH"),
        material("Disposal, plastics, mixture, 15.3% water, to municipal incineration", kg * 3.88e-5, "CH"),
        material(_ROAD, kg * 7.75e-7, "CH", "ton kilometer"),
        release("Heat, waste", kg * 0.000252, ("air", "urban air close to ground"), "megajoule"),
    ]


def _ferronickel_sludge():
    # Ma Fig. 1 and RAWCLIC row 22 describe the same 10 kg per tonne.
    # The volume conversion belongs only to the exact archived exchange.
    kg = 721
    inputs = [
        material(_ROAD, kg * 50 / 1000, unit="ton kilometer"),
        *_sanitary_disposal(kg),
    ]
    # MEE 3213 g/t alloy, then relative releases within each element in
    # UVEK's sanitary disposal of wastewater sludge from pulp and paper.
    # Use only the split, never the mill's load, carbon or methane.
    metals = {
        "Arsenic ion": 1.01,
        "Cadmium II": 0.82,
        "Cobalt II": 0.33,
        "Lead II": 1.59,
        "Mercury II": 0.03591,
        "Nickel II": 0.32,
    }
    for name, grams in metals.items():
        routes = _PAPER_SLUDGE_PATHS[name]
        captured = kg / 10 * grams / 1000 * 0.88
        inputs.extend(_sludge_releases(name, (captured * mass / sum(routes) for mass in routes)))
    return {
        "name": "Collection and sanitary landfill of ferronickel process water sludge",
        "reference product": "ferronickel process water sludge for landfill",
        "location": "CN",
        "unit": "cubic meter",
        "inputs": inputs,
        "rationale": (
            "Only for the 10 kg of sludge per tonne of ferronickel in Ma et al. The recorded volume implies "
            "721 kg per cubic metre. Use a 50 km collection estimate and Swiss landfill operation, construction "
            "and basic leachate treatment. Apply the Chinese rotary kiln route's metal loads per tonne of alloy "
            "and assume continuous coagulation captures 88% in sludge. Conservatively distribute each captured "
            "metal across the same release pathways as in UVEK's landfilled wastewater sludge, with no retention. "
            "Exclude mill organics, methane, cement treatment and the original smelter water treatment. The site, "
            "haul, assay, organic content, unreported elements and actual leaching remain uncertain."
        ),
        "evidence": [
            "https://link.springer.com/article/10.1007/s11367-019-01600-2/figures/1 (Ma et al., Figure 1)",
            "https://zenodo.org/records/15075067/files/Ni_LCIs_BW_Final_v2.xlsx (PR8_FeNi_CN_Smelting_Laterites, row 22)",
            "https://www.membranes.com.cn/xingyedongtai/gongyexinwen/2017-04-18/28938.html (Jiangsu Delong, sections 2(2) and 2(4), reuse and landfill after coagulation)",
            "https://www.mee.gov.cn/uplodfile/3213%E9%95%8D%E9%92%B4%E5%86%B6%E7%82%BC%E8%A1%8C%E4%B8%9A%E7%B3%BB%E6%95%B0%E6%89%8B%E5%86%8C.pdf#page=24 (MEE 3213, sections 2 and 3 and continuation 8, pp. 23–24)",
            _HONG + " (Hong et al., Figure 1b, industrial waste collection distance only)",
            "UVEK 2025, Disposal, inert material, 0% water, to sanitary landfill, CH (operations, infrastructure, leachate services and waste heat only).",
            "UVEK 2025, Disposal, sludge from pulp and paper production, 25% water, to sanitary landfill, CH (relative water and air releases within each of six metals only).",
        ],
    }


def _tungsten_sewage_sludge():
    """Treatment of one wet kilogram of the named sludge at the landfill gate."""
    # Yuan et al. use a tonne at 80% water. Scale biogenic gas and other air emissions by dry solids.
    scale = 0.25 / 200
    air = {
        "Carbon dioxide, non-fossil": 49.62,
        "Methane, non-fossil": 14.87,
        "Dinitrogen monoxide": 0.001,
        "Nitrogen oxides": 0.13,
        "Sulfur dioxide": 0.03,
        "Carbon monoxide, non-fossil": 0.02,
        "NMVOC, non-methane volatile organic compounds": 0.002,
        "Particulate Matter, > 2.5 um and < 10um": 0.005,
        "Hydrogen sulfide": 0.006,
        "Ammonia": 0.004,
    }
    # Yuan's 5% raw leachate by wet mass. Screen treated discharges at GB 16889-2008 Table 2 limits.
    litres = 0.05
    water = {
        "COD, Chemical Oxygen Demand": 100,
        "Nitrogen": 40 - 25,
        "Ammonium": 25 * 18 / 14,
        "Phosphorus": 3,
    }
    # Dry sludge, mg/kg from the 107-plant Chinese survey. Use only the relative emission
    # paths of UVEK landfilled paper sludge, keeping the source material out of this inventory.
    metals = {
        "Arsenic ion": 20.2,
        "Cadmium II": 2.01,
        "Chromium III": 93.1,
        "Copper ion": 219,
        "Mercury II": 2.13,
        "Nickel II": 48.7,
        "Lead II": 72.3,
        "Zinc II": 1058,
        "Tin ion": (0.005 + 0.005) * 1e6 / 200,
    }
    inputs = [
        *_sanitary_disposal(1, electricity=litres * 25 / 1000, grid="CN"),
        *(release(name, amount * scale, ("air",)) for name, amount in air.items()),
        *(release(name, mg * litres / 1e6, ("water", "surface water")) for name, mg in water.items()),
    ]
    limits = {"Arsenic ion": 0.1, "Cadmium II": 0.01, "Chromium III": 0.1, "Mercury II": 0.001, "Lead II": 0.1}
    for name, mg in metals.items():
        mass = mg * 0.25 / 1e6
        split = _PAPER_SLUDGE_PATHS[name]
        first, late, gas, sludge = (mass * part / sum(split) for part in split)
        if name in limits:
            treated = min(first, limits[name] * litres / 1e6)
            late += first - treated
            first = treated
        inputs.extend(_sludge_releases(name, (first, late, gas, sludge)))
    return {
        "name": "Sanitary landfill of municipal sewage sludge, 75% water, at landfill gate",
        "reference product": "sanitary disposal of wet sewage sludge",
        "location": "CN",
        "unit": "kilogram",
        "inputs": inputs,
        "rationale": (
            "For CLIC 4982 only. The workbook specifies sewage sludge at 75% moisture and the published comparison "
            "names landfill. Use Chinese landfill air releases per dry solid, municipal sludge metal concentrations "
            "and Swiss sanitary landfill operation per wet kg. Use a Chinese membrane power estimate for treated "
            "leachate. Screen metals over the full horizon without a permanent retention credit. Approximate chromium "
            "as trivalent, the hydrocarbon trace as NMVOC and PM10 by the coarse fraction. The site, quantity, "
            "feed, speciation, gas capture and long-term leaching remain uncertain. Exclude collection and the "
            "separate sewage treatment. Do not send the deposited residue to a second landfill."
        ),
        "evidence": [
            "https://zenodo.org/records/15075067/files/W_LCIs_BW_Final_v2.xlsx (PR1_WC_CN, rows 24 and 30)",
            "https://research.chalmers.se/publication/507067/file/507067_AdditionalFile_2aa9acca.pdf#page=28 "
            "(Furberg et al., Table S18, sewage sludge to landfill, separate from sewage treatment)",
            "https://lcdn.tiangong.earth/datasetdetail/process.xhtml?lang=en&uuid=a923078e-dc0b-459e-aa6a-1026be09243e"
            "&version=00.01.005 (Yuan et al. 2015, municipal sludge, air, estimated leachate and tin balance)",
            "https://files.h2o-china.com/paper/solidwaste/2012/06/107_1339560408.pdf "
            "(Yang et al. 2009, averages for 107 Chinese municipal treatment plants)",
            "https://doi.org/10.1007/s11783-013-0600-6 (national survey, collection year and geographic coverage)",
            "https://www.mee.gov.cn/ywgz/fgbz/bz/bzwb/gthw/gtfwwrkzbz/200804/W020120719581734247724.pdf "
            "(GB 16889-2008, Table 2, upper bounds for treated leachate in the study period)",
            "https://doi.org/10.3390/en16196872 (Chinese leachate membrane bioreactors, 20 to 30 kWh per cubic metre)",
            "https://semspub.epa.gov/work/03/116857.pdf (reduction of chromium in an organic landfill)",
            "UVEK 2025, Swiss sanitary landfill of inert material, basic services excluding electricity, Chinese "
            "low-voltage supply and Swiss pulp and paper sludge landfill metal paths, chromium as total Cr.",
        ],
    }


def _chinese_landfill():
    # Hong et al., Figure 1b. Quantities are per tonne entering solidification.
    # The 1.50 tonnes placed already include binder and returned treatment sludge.
    # Leachate and process water pass through the same recovery unit once.
    water_treated = (780 + 2.80) / 1000
    # Treat the reported cell oil as mobile diesel. Use the fuel input per MJ
    # of UVEK building machine operation and the 97.6% UVEK film yield.
    # FHWA Table 5-18, midpoint dry weights in kN/m³ for A-6 and A-1.
    clay = 1.04 * 16.65 / 9.80665
    gravel = 0.81 * 19.6 / 9.80665
    liner = 0.02 * 0.940 / 0.976
    return {
        "name": "Treatment of industrial hazardous waste, with collection, solidification and lined landfill",
        "reference product": "industrial hazardous waste for landfill",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            _chinese_collection(),
            material("Portland cement, strength class Z 42.5, at plant", 0.39739, "CH"),
            material("Quicklime, milled, loose, at plant", 0.07029, "CH"),
            material("EDTA, ethylenediaminetetraacetic acid, at plant", 58.11e-6),
            {"recipe": "clic-sodium-sulfide-primary-production", "amount": 150.91e-6},
            {"recipe": "clic-genesis-dry-sodium-thiosulfate", "amount": 52.47e-6},
            material("Tap water, water balance according to MoeK 2013, at user", 0.23, "CN"),
            material(
                "Diesel, burned in building machine, average",
                (31.86 + 0.57 * 0.84) / (1000 * 0.023364),
                "CH",
                "megajoule",
            ),
            material(
                "Electricity, medium voltage, at grid",
                (2.80 + 0.63 + 35.3 * water_treated) / 1000,
                "CN",
                "kilowatt hour",
            ),
            material("Clay, at mine", clay, "CH"),
            material("Gravel, round, at mine", gravel, "CH"),
            material("Polyethylene, HDPE, granulate, at plant", liner),
            material("Extrusion, plastic film", liner),
            material("Fleece, polyethylene, at plant", 0.00172),
            release("Occupation, dump site", 0.00116, ("natural resource", "land"), "square meter-year"),
        ],
        "rationale": (
            "Use the Chinese industrial hazardous waste landfill model cited by Ma et al. for one kg collected. "
            "Hong et al. include a 50 km haul, stabilisation and a lined cell. Recovered coal ash enters without upstream burdens. "
            "Assume dry active salts, EDTA as a production proxy for the unspecified chelant, quicklime, diesel for the cell oil, compacted clay, "
            "round gravel, HDPE film at 940 kg/m³ and polyethylene fleece. Count the reported land area for one year. "
            "Use electricity per cubic metre from a full-scale plant with biological treatment, reverse osmosis and concentrate evaporation. "
            "Apply it to leachate and process wastewater at water density. Return sludge internally and reuse water without credit. "
            "Actual waste chemistry, containment lifetime, reagent and liner grades, supply distances, ancillary treatment chemicals "
            "and long-term leakage are unknown. No direct discharge or separate disposal of the conditioned mass is added."
        ),
        "evidence": [
            _HONG + " (Hong et al., Figure 1b, landfill only)",
            "https://download.s21i.faiusr.com/25185595/0/0/ABUIABA9GAAgpp--jQYosKKTuQE.pdf (Guanzhong assessment, Tables 3.2-3, 3.2-12, 3.2-14 and 4.6-9, Shandong treatment and water reuse)",
            "https://doi.org/10.3390/en16196872 (Tsompanoglou et al., sections 2.1 and 3.2, leachate treatment electricity only)",
            "https://www.fhwa.dot.gov/engineering/geotech/pubs/05037/05037.pdf#page=202 (FHWA Table 5-18, dry unit weights of compacted soils)",
            "https://geosynthetic-institute.org/grispecs/gm13r.pdf#page=4 (GM13 section 4.1, minimum density for HDPE liner sheet)",
            "https://assets.publishing.service.gov.uk/media/601c2224e90e0711d52b26da/MCPD_Technical_Standard_v1.1_Final.pdf#page=57 (AMPS, density for diesel oil)",
            "UVEK 2025, Swiss building machine diesel input and European film extrusion yield.",
        ],
    }


IRON_DUST = "clic-highveld-iron-dust-landfill"
LADLE_DUST = "clic-highveld-vanadium-dust-landfill"
MAPOCHS_DUST = "clic-mapochs-vanadium-dust-collection"

# Release potential (mg/kg dry dust) for smelting and oxygen blowing, then
# cumulative fractions through years 100 and 60,000. Convert oxides to the
# element, except P and S expressed as phosphate and sulfate. Zero indicates
# no inventory estimate. The last two columns use FOEN 2023 avgTKLF AE/AG
# with the ZA example site (245 mm/year net infiltration, 18 °C, 10 m cell).
_DUST = {
    "Aluminium III": (0, 10690.98274, 0.0002850966282, 0.1710579769),
    "Arsenic ion": (28, 28, 0.003024289549, 0.837539953),
    "Calcium II": (0, 198685.4504, 0.0001368448901, 0.08210693403),
    "Cadmium II": (9, 9, 1.27692373e-05, 0.007661542381),
    "Chloride": (0, 800, 0.01606200546, 0.9999396554),
    "Chromium VI": (1668.799574, 3763.143039, 0.001641816252, 0.6268964581),
    "Copper ion": (50, 70.30043372, 4.2017181e-05, 0.0252103086),
    "Iron ion": (500511.2704, 356709.6883, 5.467756112e-06, 0.003280653667),
    "Mercury II": (6, 6, 6.98106119e-05, 0.04188636714),
    "Potassium I": (0, 1826.332865, 0.08164889037, 1),
    "Magnesium": (0, 59701.14629, 0.0001270723657, 0.0762434194),
    "Manganese II": (2633.170278, 1858.708431, 1.651202116e-05, 0.009907212697),
    "Sodium I": (0, 3486.761645, 0.1213596556, 1),
    "Nickel II": (60, 125.7280566, 0.0002335907135, 0.1401544281),
    "Phosphate": (1338.143729, 10571.33546, 9.885568597e-05, 0.05931341158),
    "Lead II": (180, 0, 3.87423708e-06, 0.002324542248),
    "Sulfate": (0, 4199.457886, 0.02408656996, 1),
    "Antimony ion": (47, 47, 0.02703436415, 0.9999999278),
    "Silicon": (96907.61114, 26082.96856, 0.001407082851, 0.8442497104),
    "Tin ion": (85, 85, 9.099796672e-06, 0.005459878003),
    "Strontium II": (0, 202.9434756, 6.928397811e-05, 0.04157038687),
    "Titanium ion": (0, 2217.590935, 6.928397811e-05, 0.04157038687),
    "Thallium I": (4, 4, 6.928397811e-05, 0.04157038687),
    "Vanadium V": (4973.881544, 2408.740474, 0.002363293254, 0.7582023702),
    "Zinc II": (920, 715.0272183, 8.209775178e-06, 0.004925865107),
}


def _residual_inputs(cement=0, water=0, water_location="ZA"):
    if cement:
        yield material("Cement, unspecified, at plant", cement, "CH")
        yield material("Tap water, water balance according to MoeK 2013, at user", water, water_location)
        yield material("Transport, freight, rail", cement * 0.1, unit="ton kilometer")
        yield material(_ROAD, cement * 0.04, unit="ton kilometer")
        yield material("Disposal, cement, hydrated, 0% water, to residual material landfill", cement + water, "CH")
    yield material("Process-specific burdens, residual material landfill", 1, "CH")
    yield material("Residual material landfill facility", 1 / 480_000_000, "CH", "unit")


def _dust_landfill(iron):
    # FOEN 2023, residual landfill D107:D116, I108 and J108. Per kg of
    # direct waste the hydrated binder carries its own landfill burdens.
    product = "vanadium-bearing iron furnace dust" if iron else "vanadium extraction dust"
    inputs = list(_residual_inputs(0.4, 0.6))
    for name, (smelting, blowing, early, total) in _DUST.items():
        potential = (smelting if iron else blowing) / 1e6
        if potential:
            inputs.append(release(name, potential * early, ("water", "surface water")))
            inputs.append(release(name, potential * (total - early), ("water", "ground-, long-term")))
    basis = (
        "Use the Highveld furnace balance for iron, silicon, vanadium and chromium. Treat the carbon "
        "as solid reductant. Use blast furnace flue dust for manganese, phosphorus, copper, nickel, lead and zinc. "
        if iron
        else "Use the Chengyu converter dust analysis for oxygen blowing of vanadium-bearing iron. The analysis "
        "covers steelmaking and vanadium extraction together. Use its composition only, excluding its reuse route. "
    )
    return {
        "name": f"Treatment of {product}, cement solidification and residual landfill",
        "reference product": product,
        "location": "ZA",
        "unit": "kilogram",
        "inputs": inputs,
        "rationale": (
            f"{basis}Use the Handan gas-cleaning residue as a proxy for six unreported trace elements. "
            "Model one dry kg at the landfill gate. Include cement, its delivery and mixing water. Landfill "
            "the dust and hydrated binder once each. Use Swiss UVEK infrastructure and binder, European "
            "freight and South African water. Apply the FOEN model with its South African example climate "
            "to the dust. Early releases enter surface water and later ones enter groundwater. Count mobile "
            "chromium as chromium VI, a conservative assumption. Site moisture, speciation, trace composition "
            "and actual leaching remain uncertain. Waste collection is separate."
        ),
        "evidence": [
            *(
                [
                    "https://repository.up.ac.za/server/api/core/bitstreams/e880918f-9c37-4fd1-a489-4d1786a3b3cd/content#page=3 (Steinberg and Pistorius, Tables 1–2, Highveld dust partition and mass balance)",
                    "https://patents.google.com/patent/GB2575875A/en (Table 6, FD1 blast furnace flue dust, minor constituents)",
                ]
                if iron
                else [
                    "https://sthjt.sc.gov.cn/sthjt/c103939/2023/1/9/c0196d3d855e4b309566ce872af28f29/files/%E5%85%AC%E7%A4%BA%E6%9C%AC-20230109094629920.pdf#page=181 (Chengyu vanadium converter assessment, Tables 3.4-4 and 3.4-5, bulk oxides and separate leach test)",
                ]
            ),
            "https://www.greennovo.com/wp-content/uploads/2024/11/%E6%AD%A3%E6%96%87-%E9%82%AF%E9%83%B8%E9%91%AB%E8%81%94%E7%8E%AF%E4%BF%9D%E7%A7%91%E6%8A%80%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%E5%9B%BA%E4%BD%93%E5%BA%9F%E7%89%A9%E8%B5%84%E6%BA%90%E7%BB%BC%E5%90%88%E5%88%A9%E7%94%A8%E6%8A%80%E6%94%B9%E9%A1%B9%E7%9B%AE%E6%8A%A5%E5%91%8A%E4%B9%A61.pdf#page=115 (Handan Xinlian environmental impact report, Table 2-1-10, As, Cd, Hg, Sb, Sn and Tl in ironmaking gas-cleaning residue)",
            "https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf#page=24 (FOEN, sections 4–4.3, mass conservation, cement, water and timing)",
            "https://www.doka.ch/WasteTools2023.zip (Central Repository 2023 site L and Municipal Incineration 2023 Clim, avgTKLF and residual landfill sheets)",
            "UVEK 2025, Swiss residual landfill operation, facility capacity, cement and hydrated binder treatment.",
        ],
    }


def _electric_steel_collection():
    """Limit the electric steel residue scenarios to collection up to the recovery gate."""
    common = [
        "https://zenodo.org/records/15075067/files/Fe_LCIs_BW_Final_v1.xlsx "
        "(RAWCLIC, PR8_CrudeSteel_DE and PR9_CrudeSteel_KR, refining and parent inventories)",
        "https://ars.els-cdn.com/content/image/1-s2.0-S0921344925005865-mmc3.xlsx "
        "(RAWCLIC source selection, rows 187 and 189)",
        "https://doi.org/10.1016/j.jclepro.2020.122239 (Liu et al., country steel inventories)",
        "https://doi.org/10.3390/su13084540 (Xie et al., Tables 1 and 2, haul and loader scenarios)",
        "UVEK 2025, global diesel machinery and European 16–32 t road freight",
    ]
    korea = [
        *common,
        "https://doi.org/10.1016/j.ecolind.2020.107306 "
        "(Liu et al., section 3.4 and Table 3, matching Korean magnitudes and source attribution)",
        "https://www.osti.gov/servlets/purl/810269#page=40 "
        "(The Industrial Ecology of Steel, Table 4 and pp. 33–34, furnace ranges and mixed units)",
        "https://www.dongkuk.com/upload/pdf/2022_steel_for_green_en.pdf#page=44 "
        "(Dongkuk, 2021 steelmaking slag and dust, road aggregate and zinc recovery)",
        "https://www.dongkuk.com/upload/pdf/2023_steel_for_green_en.pdf#page=52 "
        "(Dongkuk, 2022 steel slag and dust both fully recycled)",
        "https://j-kirr.or.kr/articles/xml/GGXd/ (Korean EAF dust recovery, section 3.1)",
    ]
    germany = [
        *common,
        "https://www.umweltbundesamt.de/sites/default/files/medien/publikation/long/2488.pdf#page=51 "
        "(German electric steelmaking BAT report, Table 3-1 and dry gas cleaning at major plants)",
        "https://www.feralpigroup.com/sites/default/files/esf-20480-umwelterklaerung-2020_rz_ansicht_hoch%20%281%29%20%281%29.pdf#page=58 "
        "(Feralpi Riesa, casting scale, separator sludge, dry dust and coarse gas cleaning residues)",
    ]
    boundary = (
        " Use one kilogram as handed over. Allow a loader-equivalent handling pass at 0.19 L/t and "
        "35.8 MJ/L and a 100 km lorry scenario to an external receiver. Stop at receipt for recovery. "
        "Exclude reprocessing, product credits, new sludge drying and additional direct releases. "
        "The plant, moisture, actual destination and distance are unknown."
    )

    def collection(product, location, basis, evidence):
        return {
            "name": f"Collection of {product} for external recovery",
            "reference product": f"receipt of {product} for recovery",
            "unit": "kilogram",
            "location": location,
            "inputs": [
                material(
                    "Diesel, burned in building machine, with particle filter", 0.19 * 35.8 / 1000, "GLO", "megajoule"
                ),
                material(_ROAD, 100 / 1000, unit="ton kilometer"),
            ],
            "rationale": basis + boundary,
            "evidence": evidence,
        }

    german = (
        "PR8 has a separate sludge row, two slag rows, wastewater and a scrap-based electric furnace "
        "profile. German electric furnaces use dry dedusting. Use the external collection of wet "
        "residues at Riesa as a proxy for this sludge. The works recovers separated scale and sends "
        "oil and water separator sludge to an external recovery operator. The exact material is unclear. "
        "Exclude petroleum refinery treatment, coarse gas-cleaning solids and a second wastewater service."
    )
    korean = (
        "The Korean values for power, particulates, dust, nitrogen oxides and sulfur dioxide match "
        "the numerical scale of the electric arc column of Table 4. The table mixes mass units. "
        "Preserve the CLIC quantities and check the emission units and the parent iron balance "
        "before interpreting impacts. Use Dongkuk's reported recycling as a Korean proxy."
    )
    return {
        "clic-german-steel-sludge-collection": collection("electric steelworks sludge", "DE", german, germany),
        "clic-korean-steel-slag-collection": collection(
            "electric steelmaking slag",
            "KR",
            korean + " The furnace table reports generic slag. Liu's later table calls it blast furnace "
            "slag and RAWCLIC uses a converter market. Neither label verifies the furnace. "
            "Use collection for aggregate recovery at the recorded 261 kg/t.",
            korea,
        ),
        "clic-korean-steel-fines-collection": collection(
            "steelmaking dust and sludge",
            "KR",
            korean + " The furnace table groups dust and sludge at 20–40 kg/t. Use collection of "
            "these fines at 30.4 kg/t, with zinc recovery as the receiving proxy. The conflicting "
            "digester and refinery labels lack a corresponding process in the furnace inventory. "
            "Keep both particulate releases separately.",
            korea,
        ),
    }


def _steel_slag_receipt(electric):
    # The surveyed mass includes internal reuse. Only the external
    # recovery share needs delivery. Both branches stop at the cut-off.
    if electric:
        # FEhS Table 2, 2021 to 2023, million tonnes. Metallurgical
        # reuse represents internal recovery across furnace types.
        used = 3.78 + 3.34 + 3.25
        internal = 0.51 + 0.50 + 0.46
        stored = 0.76 + 0.75 + 0.71
        disposed = 0.44 + 0.58 + 0.45
        total = used + stored + disposed
        external = (used - internal) / total
        stored /= total
        disposed /= total
        handoff = "steel-312-recovery-handoff-f0326ff94722ab2f"
        waste = "slag, unalloyed electr. steel"
        product = "electric steelmaking slag"
        basis = (
            "The German refining model uses a scrap charge and furnace electrodes. Use unalloyed electric steel "
            "slag as the proxy for both recorded slag services. Apply German 2021 to 2023 steelmaking slag "
            "destinations across all furnace types. Treat metallurgical use as local. "
        )
        evidence = [
            "https://fehs.de/wp-content/uploads/2025/07/FEhS-Institute-Report-2022.pdf#page=16 (Table 2, 2021)",
            "https://fehs.de/wp-content/uploads/2025/07/FEhS-Institute-Report-2024.pdf#page=26 (Table 2, 2022 and 2023)",
        ]
    else:
        # Worldsteel Figure 20. All four shares refer to the full mass.
        external, stored, disposed = 0.582, 0.070, 0.115
        handoff = "steel-312-recovery-handoff-f30d412c1215c5b3"
        waste = "basic oxygen furnace wastes"
        product = "basic oxygen furnace slag"
        basis = (
            "Use the international survey for one kg of converter slag after metal separation. Include internal "
            "recovery because this workbook makes no separate deduction. The 23.3% used on site needs no external "
            "delivery. The global survey represents the modelled market, not measured Chinese practice. "
        )
        evidence = [
            "https://worldsteel.org/zh-hans/media/publications/by-products/?do_download_id=7e44400421d1dbe1560532b421410642#page=42 (Worldsteel, Figure 20, converter slag)",
        ]
    return {
        "name": f"Collection, recovery and disposal of {product}",
        "reference product": f"receipt of {product}",
        "unit": "kilogram",
        "location": "DE" if electric else "GLO",
        "inputs": [
            {"recipe": handoff, "amount": 1 - disposed - stored},
            material(f"Disposal, {waste}, 0% water, to residual material landfill", disposed, "CH"),
            material(_ROAD, external * 100 / 1000, unit="ton kilometer"),
            material(
                "Diesel, burned in building machine, with particle filter",
                stored * 0.19 * 35.8 / 1000,
                "GLO",
                "megajoule",
            ),
            release(
                "Occupation, industrial area",
                stored * 0.5 / (2 * 1650),
                ("natural resource", "land"),
                "square meter-year",
            ),
        ],
        "rationale": (
            basis + "Use Swiss dry residual landfill and the existing input-free stock for recovery. Stop at "
            "handoff without metal or aggregate credits. Allow 100 km by road to external users. Model local "
            "storage with one loader pass (0.19 L/t, 35.8 MJ/L), six months of occupation, a 2 m pile and "
            "1,650 kg/m³ loose density. Destinations, distance, moisture and storage duration are uncertain. "
            "Exclude later processing, pile runoff, permanent disposal of stored slag and separate dust or sludge."
        ),
        "evidence": [
            *evidence,
            "https://doi.org/10.3390/su13084540 (Xie et al., Tables 1 and 2, haul and loader scenarios)",
            "https://www.asa-inc.org.au/uploads/default/files/asa_qrg_3_steel_furnace_slag_guide.pdf#page=1 (Table 1, bulk density)",
            "https://www.fhwa.dot.gov/publications/research/infrastructure/structures/97148/ssa2.cfm (stockpile guidance)",
            "UVEK 2025, residual landfill, diesel machinery and freight lorry. Existing cut-off stock for recovery.",
        ],
    }


def _yangtze_kiln_slag():
    # Grudinsky Table 1, kg/kg dry slag (S as sulfate and P as phosphate),
    # followed by cumulative FOEN residual landfill fractions at 100 and 60,000 years.
    assay = {
        "Iron ion": (0.2623, 1.734027872e-05, 0.01040416723),
        "Calcium II": (0.0899, 0.0004339858046, 0.2603914827),
        "Silicon": (0.054, 0.004462380604, 1),
        "Aluminium III": (0.028, 0.000904146947, 0.5424881682),
        "Magnesium": (0.044, 0.0004029935121, 0.2417961073),
        "Manganese II": (0.02, 5.236573164e-05, 0.03141943898),
        "Sodium I": (0.0054, 0.3365559139, 1),
        "Potassium I": (0.0021, 0.2367144008, 1),
        "Phosphate": (0.0016 * 94.97 / 30.974, 0.0003135079753, 0.1881047852),
        "Sulfate": (0.022 * 96.06 / 32.06, 0.07638742988, 1),
        "Zinc II": (0.0081, 2.603623624e-05, 0.01562174175),
        "Copper ion": (0.0082, 0.0001332520352, 0.07995122111),
        "Lead II": (0.003, 1.228663997e-05, 0.007371983983),
        "Arsenic ion": (0.0034, 0.00955968709, 0.9968595982),
        "Antimony ion": (0.0006, 0.08324608827, 1),
        "Nickel II": (0.00066, 0.0007408026249, 0.4444815749),
        "Titanium ion": (0.0014, 0.0002197251426, 0.1318350856),
        "Vanadium V": (0.0001, 0.007475665212, 0.9889159576),
        "Chromium III": (0.004, 0.005197531955, 0.9561355756),
        "Barium II": (0.002, 0.0002197251426, 0.1318350856),
    }
    inputs = [_chinese_collection(), *_residual_inputs()]
    for name, (mass, early, total) in assay.items():
        inputs.append(release(name, mass * early, ("water", "surface water")))
        inputs.append(release(name, mass * (total - early), ("water", "ground-, long-term")))
    return {
        "name": "Collection and residual landfill of zinc volatilization kiln slag",
        "reference product": "collection and disposal of zinc kiln slag",
        "location": "CN",
        "unit": "kilogram",
        "inputs": inputs,
        "rationale": (
            "Keep the workbooks' disposal scenario per kg of dry kiln slag. Include 50 km by road, "
            "UVEK residual landfill operation and capacity, and water releases. Use a published zinc kiln slag "
            "assay as a proxy. Assume the remaining coke is stable and dissolved chromium is trivalent. "
            "Use regional runoff as a proxy for net infiltration. The assay, moisture, leaching and actual "
            "destination are uncertain. Exclude metal recovery, furnace dust and other zinc residues."
        ),
        "evidence": [
            "https://doi.org/10.3390/su172210171 (Grudinsky et al., Table 1 and Figure 1, untreated kiln slag and residual coke)",
            "https://patentimages.storage.googleapis.com/66/6b/4b/36899db68bc15d/CN101781709A.pdf#page=5 (Zhuzhou smelter, Tables 1 to 4, comparable iron, copper and coke bearing slag)",
            "https://www.doka.ch/WasteTools2023.zip (FOEN 2023, Municipal Incineration workbook, Clim and avgTKLF AE/AG, 10 m residual landfill)",
            "https://doi.org/10.3390/rs15051373 (Xiangjiang basin study area, 775 mm annual runoff at Xiangtan)",
            "https://ewsdata.rightsindevelopment.org/files/documents/81/WB-P147381_WPvEj2H.pdf#page=5 (World Bank, Zhuzhou mean temperature 17.4 °C)",
            _HONG + " (Hong et al., Figure 1b, Chinese industrial waste road transport only)",
            "UVEK 2025, freight lorry, residual material landfill process and facility.",
        ],
    }


_YIMEN_ANNUAL_KG = 21_000_000


def rigid_cell_inputs():
    """Return collection, construction and operation per kg, without waste-specific emissions."""
    # Yimen design, Tables 3.3-1, 3.4.1-1 to 3, 3.5.2-1 and 3.5.3-1.
    # Allocate the walls and floor once per block. The yearly supplies
    # include the cover. One drainage net on the floor, two protective
    # fleeces and a membrane on both the floor and the walls.
    capacity = 198_000_000
    annual = _YIMEN_ANNUAL_KG
    base = 33 * 23.2**2
    floor = 528 * 27.59
    walls = 528 * 4 * 5.3 * 9
    concrete = (base * 0.5 + (base - floor) * 9) / capacity + 140 / annual
    lining = (floor + walls) / capacity + 1400 / annual
    polymer = (lining * 0.002 * 940 + floor / capacity) / 0.976
    return [
        _chinese_collection(),
        material("Concrete, normal, at plant", concrete, "CH", "cubic meter"),
        material("Reinforcing steel, at plant", concrete * 120),
        material("Polyethylene, HDPE, granulate, at plant", polymer),
        material("Extrusion, plastic film", polymer),
        material("Fleece, polyethylene, at plant", lining * 2 * 0.6),
        material("Electricity, medium voltage, at grid", 1_063_340 / annual, "CN", "kilowatt hour"),
        material("Diesel, burned in building machine, average", 10_000 / annual / 0.023364, "CH", "megajoule"),
        material("Tap water, water balance according to MoeK 2013, at user", 5_795_000 / annual, "CN"),
        {"recipe": "clic-virgin-granular-hard-coal-activated-carbon-plant", "amount": 580 / annual},
        release("Occupation, dump site", 27_740 * 11 / capacity, ("natural resource", "land"), "square meter-year"),
    ]


def _arsenic_sulfide_cell():
    annual = _YIMEN_ANNUAL_KG
    # Table 4.4.2-3 distinguishes stack PM10 and fugitive total dust.
    # Apply AP-42 transfer size multipliers to the latter.
    pm10 = 255 + 100 * 0.35 / 0.74
    return {
        "name": "Collection and rigid landfill of arsenic sulfide filter cake",
        "reference product": "collection and disposal of arsenic sulfide filter cake",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            *rigid_cell_inputs(),
            release("Hydrogen sulfide", (49 + 46) / annual),
            release("Hydrogen sulfide", (50 + 50) / annual, ("air",)),
            release("Particulate Matter, > 10 um", (355 - pm10) / annual, ("air",)),
            release("Particulate Matter, > 2.5 um and < 10um", pm10 * 0.85 / annual, ("air",)),
            release("Particulate Matter, < 2.5 um", pm10 * 0.15 / annual, ("air",)),
        ],
        "rationale": (
            "Use a dedicated Chinese rigid cell for one wet kg of sulfide filter cake from smelter acid treatment. "
            "Yimen handles the same waste from copper smelting. Assume the solid cake passes its acceptance checks. "
            "Use the planned 198,000 tonnes for civil works and 21,000 tonnes per year for operations and capping. "
            "Use a 50 km collection scenario, European materials and Swiss concrete and machinery. Model extrusion "
            "for membrane and net, activated carbon for filter media and the detailed air inventory for releases. "
            "Water is treated and reused. Sludge and filters stay in the cell. Exclude upstream precipitation, "
            "additional treatment, recovery and a second landfill. The receiver, moisture, support structure, minor "
            "reagents, dust composition and long-term containment are uncertain."
        ),
        "evidence": [
            "https://www.ym.gov.cn/u/cms/ymxzfxxgk/202309/18172214dnf6.pdf#page=82 (Yimen final assessment, sections 3.2–3.5, 4.3 and 4.4.2, rigid cells, annual supplies, detailed gas inventory and water reuse)",
            "https://zb.chinalco.com.cn/zbxx/001002/001002002/20250320/03745e41-582b-4290-a5df-f4c465382303.html (Yimen operator, section 2, initial cells commissioned in December 2024)",
            "https://www.ecostandard.org/wp-content/uploads/2024/10/Driving-GPP-in-construction-Ramboll-November-2024.pdf#page=45 (Ramboll, 120 kg reinforcement per cubic metre proxy)",
            "https://feichenghuabo.com/zh/3d-composite-drainage-net/?product=3d-composite-drainage-net (Huabo, 6 mm drainage core, 1 kg per square metre)",
            "https://www.epa.gov/sites/default/files/2020-10/documents/13.2.4_aggregate_handling_and_storage_piles.pdf (AP-42, 13.2.4, handling dust size multipliers)",
            _HONG + " (Hong et al., Figure 1b, waste collection only)",
            "UVEK 2025, Swiss CEM I concrete, 0.023364 kg diesel per MJ of equipment operation and 97.6% film yield. Use HDPE density 940 kg/m³.",
        ],
    }


def _mapochs_collection():
    return {
        "name": "Collection and treatment of vanadium extraction dust, residual landfill",
        "reference product": "vanadium extraction dust for collection",
        "location": "ZA",
        "unit": "kilogram",
        "inputs": [
            material(_ROAD, 0.05, unit="ton kilometer"),
            {"recipe": LADLE_DUST, "amount": 1},
        ],
        "rationale": (
            "Collect one kg of dust from the Mapochs soft-blowing step for solidification and landfill. "
            "Use the Swiss 50 km collection scenario with a European lorry. The actual haul is unknown. "
            "Keep the separately recorded oxygen-furnace and inert wastes outside this service."
        ),
        "evidence": [
            "https://zenodo.org/records/15075067/files/V_LCIs_BW_Final_v1.xlsx (Mapochs PR4, rows 126–128)",
            _HAUL,
        ],
    }


# IAI regional product sheets G91 (anode) and I91 (electrolysis).
# kg of named elements per dry kg. The solid carbon is not dissolved
# organic carbon. The second assay also reports oxygen and 0.7% other.
_ANODE = {"F": 0.04, "Fe": 0.07, "Na": 0.025, "S": 0.01, "Si": 0.005}
_BATH = {"F": 0.349, "Na": 0.134, "Al": 0.104, "S": 0.0181, "Cl": 0.0168, "K": 0.0102, "Ca": 0.0149}
_IONS = {
    "P": "Phosphate",
    "Ti": "Titanium ion",
    "Mg": "Magnesium",
    "F": "Fluoride",
    "Fe": "Iron ion",
    "Na": "Sodium I",
    "S": "Sulfate",
    "Si": "Silicon",
    "Al": "Aluminium III",
    "Cl": "Chloride",
    "K": "Potassium I",
    "Ca": "Calcium II",
    "Sr": "Strontium II",
    "Mn": "Manganese II",
    "Cr": "Chromium III",
    "Zn": "Zinc II",
}
# FOEN WasteTools 2023, site columns R to U, 10 m cell, avgTKLF AE/AG.
# Fraction mobilised by year 100 and year 60,000 for each climate class.
_CLIMATES = ("hyperarid", "dry", "moist", "wet")
_TRANSFER = {
    "P": (
        (0.0001007788693, 0.06046732157),
        (4.028232611e-05, 0.02416939567),
        (0.000120963893, 0.0725783358),
        (0.0002018017235, 0.1210810341),
    ),
    "Ti": (
        (7.063186001e-05, 0.04237911601),
        (2.823226376e-05, 0.01693935826),
        (8.477873207e-05, 0.05086723924),
        (0.0001414347193, 0.08486083156),
    ),
    "Mg": (
        (0.000129544489, 0.07772669343),
        (5.178023321e-05, 0.03106813993),
        (0.0001554909856, 0.09329459136),
        (0.0002594026044, 0.1556415626),
    ),
    "F": (
        (0.000500760414, 0.259575421),
        (0.000200189058, 0.113190829),
        (0.00060102769, 0.302829325),
        (0.00100248149, 0.45217018),
    ),
    "Fe": (
        (5.57412832e-06, 0.00334447699),
        (2.22803507e-06, 0.00133682104),
        (6.6905718e-06, 0.00401434308),
        (1.11617516e-05, 0.00669705094),
    ),
    "Na": ((0.123568421, 1), (0.0513547942, 1), (0.146418497, 1), (0.232112929, 1)),
    "S": ((0.024555161, 1), (0.00981494445, 1), (0.02947332, 1), (0.0491697699, 1)),
    "Si": ((0.00143445688, 0.860674127), (0.00057336682, 0.344020092), (0.00172176459, 1), (0.00287238657, 1)),
    "Al": (
        (0.000290643027, 0.174385816),
        (0.000116172937, 0.069703762),
        (0.000348855988, 0.209313593),
        (0.000581989699, 0.349193819),
    ),
    "Ca": (
        (0.000139507133, 0.0837042795),
        (5.57624019e-05, 0.0334574411),
        (0.000167449049, 0.10046943),
        (0.000279352011, 0.167611207),
    ),
    "K": ((0.0831693771, 1), (0.0341124263, 0.999999999), (0.0989767708, 1), (0.159598298, 1)),
    "Cl": (
        (0.0163719111, 0.999950048),
        (0.0065764581, 0.980916038),
        (0.0196186842, 0.999993129),
        (0.0325144485, 0.999999998),
    ),
    "Sr": (
        (7.063186001e-05, 0.04237911601),
        (2.823226376e-05, 0.01693935826),
        (8.477873207e-05, 0.05086723924),
        (0.0001414347193, 0.08486083156),
    ),
    "Mn": (
        (1.68332535e-05, 0.0100999521),
        (6.728420471e-06, 0.004037052283),
        (2.020478985e-05, 0.01212287391),
        (3.370726019e-05, 0.02022435612),
    ),
    "Cr": (
        (0.001673730145, 0.6339844417),
        (0.0006693431309, 0.3308455273),
        (0.00200862507, 0.7007233963),
        (0.003348700828, 0.8663581964),
    ),
    "Zn": (
        (8.369491864e-06, 0.005021695119),
        (3.345369948e-06, 0.002007221969),
        (1.004581938e-05, 0.00602749163),
        (1.675924621e-05, 0.01005554773),
    ),
}


def _landfill_releases(assay, climate):
    # Elemental transfer first. Convert to compound units only when
    # assigning the target flow. Keep particulate size and composition
    # separate as in the FOEN residual landfill model, rows 127–132.
    arid = climate == "hyperarid"
    air = ("non-urban air or from high stacks", "low population density, long-term")
    wind = [0.0, 0.0]
    for element, mass in assay.items():
        first, total = _TRANSFER[element][_CLIMATES.index(climate)]
        ion = _IONS[element]
        factor = {"S": 96.06 / 32.06, "P": 94.97 / 30.974}.get(element, 1)
        if arid:
            yield release("Sulfur" if element == "S" else ion, mass * total * 0.9, ("soil", "industrial"))
            name, factor = {
                "F": ("Hydrogen fluoride", 20.006 / 18.998),
                "Cl": ("Hydrochloric acid", 36.46 / 35.45),
            }.get(element, (ion, factor))
            for j, fraction in enumerate((first, total - first)):
                dust = mass * fraction * 0.1
                wind[j] += dust
                yield release(name, dust * factor, ("air", air[j]))
        else:
            yield release(ion, mass * first * factor, ("water", "surface water"))
            yield release(ion, mass * (total - first) * factor, ("water", "ground-, long-term"))
    if arid:
        for compartment, dust in zip(air, wind, strict=True):
            for size, share in (("> 10 um", 0.5), ("> 2.5 um and < 10um", 0.3), ("< 2.5 um", 0.2)):
                yield release("Particulate Matter, " + size, dust * share, ("air", compartment))


def _carbon_landfill(stage, climate):
    anode = stage == "anode"
    product = "anode cleaning carbon residue" if anode else "carbon skimmings from aluminium electrolysis"
    climate_basis = (
        "Assume upward water flow. Count 90% of mobilised elements in industrial soil and 10% in windblown dust. "
        "Use the airborne HF and HCl flows as equivalents for fluoride and chloride in dust. "
        if climate == "hyperarid"
        else "Route the first 100 years of leachate to surface water and the rest through year 60,000 to groundwater. "
    )
    # Only the two African inventories use the dry scenario and the Mozal treatment proxy.
    use_mozal_treatment = climate == "dry"
    basis = (
        "Use Qatalum dust from anode manufacture as a proxy for discarded cleaning residue. The sample has 85% "
        "carbon, 7% iron and 4% fluoride. "
        if anode
        else "Use the Henan analysis of carbon removed from the electrolyte before recovery. The sample has 23.3% "
        "carbon and 34.9% fluorine. "
    )
    conditioning = (
        "Use the historical Mozal cementation practice as a regional proxy. Assume 12% cement per kg of residue "
        "and the FOEN water to cement ratio. Use South African water and count the hydrated binder separately. "
        if use_mozal_treatment
        else "Model direct placement without added binder. "
    )
    sources = (
        [
            "https://www.mdpi.com/1996-1944/13/15/3295 (Irshidat and Al-Nuaimi, sections 1, 2.1 and 3.1, Table 4, as-received dust and carbon phases)",
            "https://bahrainbourse.com/ESGDocuments/21082023080250En/21082023080250En_File1.pdf#page=39 (Alba, bath and steel contamination in discarded anode cleaning dust)",
        ]
        if anode
        else [
            "https://www.mdpi.com/2075-4701/11/1/145 (section 2.1, Tables 1 and 2, cryolite and elemental composition before flotation)",
            "https://www.canada.ca/content/dam/eccc/migration/cepa/2022/lcpe-cepa/272730b3-996d-4903-89e2-daf0a12a588f/copaluminum-cdpaluminium-2015dec_eng.pdf (section 3.1.7, carbon skimmed from the cryolite bath)",
        ]
    )
    if use_mozal_treatment:
        sources.append(
            "https://disclosuresservice.ifc.org/api/File/downloadfile?id=%5C10323_ERS%5CAMR+report+Final+-+September+2002.pdf#page=30 (Mozal, p. 30 and Table 14, cementation of carbon dust and dose for fluorinated waste)"
        )
    return {
        "name": f"Collection and treatment of {product}, {climate} residual landfill",
        "reference product": product,
        "location": "GLO",
        "unit": "kilogram",
        "inputs": [
            material(_ROAD, 0.05, unit="ton kilometer"),
            *(_residual_inputs(0.12, 0.18) if use_mozal_treatment else _residual_inputs()),
            *_landfill_releases(_ANODE if anode else _BATH, climate),
        ],
        "rationale": (
            f"{basis}Collect one dry kg by lorry over a modelled 50 km and use Swiss UVEK landfill operations "
            f"and capacity. {conditioning}Apply FOEN's {climate} landfill scenario to the reported minerals. "
            f"{climate_basis}Keep the solid carbon in place. Exclude pot lining, flue dust, recycling and "
            "energy credits. The local mixture, actual haul, conditioning and releases are uncertain. "
            "The sample does not identify trace organics."
        ),
        "evidence": [
            *sources,
            "https://downloads.unido.org/ot/48/07/4807199/20001-_21244.pdf#page=19 (UNIDO, Table 7, streams 3–8, carbon from paste manufacture, anode cleaning and bath residues)",
            "https://www.doka.ch/WasteDisposalMixDoka2018.pdf#page=21 (Doka, Table 4.1 and Appendix A, infiltration classes and country examples)",
            "https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf#page=24 (FOEN, sections 4 and 5, first-order waste, optional binder and release pathways)",
            "https://www.doka.ch/WasteTools2023.zip (2023 Central Repository site R to U and Municipal Incineration, Clim, avgTKLF and residual landfill sheets)",
            _HAUL,
            "UVEK 2025, residual landfill operating service and facility capacity, European lorry.",
        ],
    }


def _sponge_residues():
    # Assays and dry salt proxy before leaching, in kg of element per kg collected.
    mg = 24.305 / 95.205
    yield (
        "slag-furnace-dust",
        "dust from smelting titanium slag",
        {
            "Ti": 0.4005 * 47.867 / 79.865,
            "Fe": 0.2987,
            "Al": 0.0169 * 53.964 / 101.961,
            "Si": 0.0846 * 28.085 / 60.083,
            "P": 0.0004 * 61.948 / 141.943,
            "S": 0.0075 * 32.06 / 80.057,
            "Mg": 0.0145 * 24.305 / 40.304,
            "Ca": 0.0018 * 40.078 / 56.077,
        },
        "Use captured electric furnace dust as a proxy for the solid discarded during slag smelting. "
        "Table 1 reports total iron and seven oxides. The dust sample may differ from the discarded fines.",
        [
            "https://patents.google.com/patent/CN111471868A/en (background and Table 1, disposal and assay of furnace dust)",
            "https://patents.google.com/patent/CN115679110A/en (background, variation in dust composition and recovery)",
        ],
    )
    yield (
        "reduction-salt",
        "discarded magnesium chloride from titanium reduction",
        {"Mg": mg, "Cl": 1 - mg},
        "Use anhydrous magnesium chloride as the dry limit for off-grade salt from reduction and distillation. "
        "Moisture and impurities would lower its chloride content. Pangang sells rejects for reuse. "
        "Model only the disposal requested in this workbook, excluding returned salt, magnesium and any sale.",
        [
            "https://sthjt.sc.gov.cn/sthjt/c103939/2022/10/21/2a058015e2284a58ada5890d1125af8b/files/0ec76c8acabc48c78f4ffdd699dbf214.pdf#page=123 (Pangang, off-grade salt from reduction and Table on p. 251, S4-1)",
            "https://pdf.dfcfw.com/pdf/H2_AN202606171823631590_1.pdf#page=130 (Jinda, integrated plant, rejected salt, handling and recovery, pp. 130–131)",
            "https://www.cas.cn/cm/202307/t20230703_4919802.shtml (Chinese Academy of Sciences, anhydrous salt after reduction and distillation)",
        ],
    )
    sodium = 0.22 * 22.99 / 58.44
    potassium = 0.47 * 39.098 / 74.548
    yield (
        "electrolysis-salt",
        "salt slag from magnesium recovery in titanium production",
        {
            "Mg": 0.065 * mg + 0.18 * 24.305 / 40.304 + 0.04,
            "Na": sodium,
            "K": potassium,
            "Cl": 0.065 * (1 - mg) + 0.22 - sodium + 0.47 - potassium,
        },
        "Use the Pangang cell slag sample with magnesium, sodium and potassium chlorides, magnesium oxide "
        "and metal. The 2.5% unspecified impurities receive disposal only. Some baths use calcium chloride "
        "instead of potassium chloride. Exclude gas cleaning residues and the magnesium refining stage.",
        [
            "https://patents.google.com/patent/CN104651621B/en (Pangang, previous disposal and example salt slag composition)",
            "https://sthj.guizhou.gov.cn/zwgk/zdlyxx/hjpj/jsxmslgs/202502/P020250221347566355527.pdf#page=74 (Zunyi, sections 3.2.3.4 and 4.2, chloride slag and landfill)",
        ],
    )


def _sponge_landfills():
    for key, product, assay, basis, evidence in _sponge_residues():
        yield f"clic-titanium-{key}-landfill", {
            "name": f"Collection and disposal of {product}, residual material landfill",
            "reference product": product,
            "location": "CN",
            "unit": "kilogram",
            "inputs": [
                material(_ROAD, 0.05, unit="ton kilometer"),
                *_residual_inputs(),
                *_landfill_releases(assay, "wet"),
            ],
            "rationale": (
                f"{basis} Collect one kilogram over 50 km by road. Use Swiss landfill operation and capacity "
                "without binder. Estimate releases from the named elements with the FOEN wet climate proxy for "
                "China, to surface water through year 100 and groundwater thereafter through year 60,000. "
                "The haul, site, composition and release rates are estimates. Count no recovery credit."
            ),
            "evidence": [
                *evidence,
                _HAUL,
                "https://www.doka.ch/WasteDisposalMixDoka2018.pdf#page=30 (Doka, China, class 4 and Table 4.1)",
                "https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf#page=24 (FOEN, sections 4 and 5, landfill releases)",
                "https://www.doka.ch/WasteTools2023.zip (Central Repository site U, Municipal Incineration Clim and avgTKLF, columns AE and AG)",
                "UVEK 2025, European lorry and Swiss residual material landfill, operation and facility per kg placed.",
            ],
        }


def _foil_pretreatment():
    # One kg of accounted reagents. Crenna specifies 0.62 kg active acid per kg of
    # 50% caustic. Both are foreground purchases. Supply only the small shortfall.
    acid = 0.62 / 1.62
    trim = acid * 80 / 98.08 - 0.5 / 1.62
    salt = acid * 142.04 / 98.08
    # Send the slurry to the dryer at 35% solids. Recirculate enough condensate
    # to condition the feed. The balance makes up part of the cooling water.
    feed = salt / 0.35
    residue = salt / 0.95
    returned = feed - (1 + 2 * trim)
    evaporated = feed - residue
    hours = evaporated / 2_252
    # Chemin's three circuits all have a 6 K rise. Allocate shared make-up by
    # circulation. Use the same tower evaporation model as clic_chemical_utilities.
    makeup = hours * 7_500 * 223 / (118 + 380 + 223)
    fresh = makeup - (evaporated - returned)
    vapour = hours * 223_000 * 4.186 * 6 / 36_000_000 * 12_008.503
    purge = makeup - vapour
    # Three 30 m² dryers and three 51.6 m² condensers. Allocate the shared
    # steel frame by installed power. Assume 20 h/day, 330 days/year and 25 years.
    share = hours / (20 * 330 * 25)
    equipment = 3 * (18_800 + 1_100) * share
    structure = 150_000 * 119.625 / 567.75 * share
    return {
        "name": "Treatment of mixed acid and caustic residue from battery foil cleaning",
        "reference product": "treatment of battery foil cleaning reagents",
        "location": "RER",
        "unit": "kilogram",
        "inputs": [
            material("Sodium hydroxide, 50% in H2O, production mix, at plant", trim),
            material("Steam, for chemical processes, at plant", hours * 3_031),
            material("Electricity, medium voltage, at grid", hours * 119.625, unit="kilowatt hour"),
            material("Water, deionised, water balance according to MoeK 2013, at plant", fresh),
            material("Facilities, chemical production", equipment),
            material("Disposal, facilities, chemical production", equipment),
            material("Steel, low-alloyed, at plant", structure),
            material(
                "Treatment, sewage, unpolluted, to wastewater treatment, class 3", purge / 1_000, "CH", "cubic meter"
            ),
            release("Water", purge / 1_000, ("water", "surface water"), "cubic meter"),
            release("Water", vapour / 1_000, ("air",), "cubic meter"),
            material(_ROAD, residue * 500 / 1_000, unit="ton kilometer"),
            material("Disposal, hazardous waste, 0% water, to underground deposit", salt, "DE"),
        ],
        "rationale": (
            "One kg of the acid and caustic counted as waste in the four collector foil inventories. "
            "The 0.62 acid to 50% caustic ratio is the same for both metals. Charge only the extra caustic "
            "needed to neutralise the residual acid. Assume a European on-site dryer and screened underground "
            "disposal for the salts. Recycle condensate for slurry conditioning and cooling without credit. "
            "Only cooling purge goes to the hydraulic treatment service. Send all sulfate to the solid residue. "
            "Use wet mass for delivery and dry mass for disposal. The archive gives one kg of metal per kg of "
            "foil and no rinse water or separate metal loss. This estimate covers only the recorded reagents. "
            "It excludes unidentified contaminants, separate plant buildings, bath regeneration and rinse treatment. "
            "The plant, energy use, salt acceptance and ultimate outlet are uncertain."
        ),
        "evidence": [
            "https://ars.els-cdn.com/content/image/1-s2.0-S0921344921002287-mmc2.xlsx (Crenna et al., NMC811 and NCA rows 158–161 and 186–189, both neutralisation notes and waste formulas)",
            "https://doi.org/10.1021/es903729a (Notter et al., Table S13, 50% caustic solution)",
            "https://www.gsb.bayern/leistungen/chemisch-physikalische-behandlung (compatible spent acids and alkalis as treatment reagents)",
            "https://environmentclearance.nic.in/writereaddata/FormB/agenda/18122020L0QCSLE1246Proceedings.pdf#page=2 (Royal Mysore, 246.1, high-salt effluent from multiple sectors including electroplating, drying and disposal)",
            "https://www.hetero.com/pdf/Infra-EC-Compliance%28June2024%29.pdf#page=254 (Chemin mixed salt dryer, section 3 and utility summary pp. 264–265. Assume rated load and 330 operating days per year)",
            "https://www.ks-cz.com/en-data/documents/waste-management-underground-waste-disposal_en.pdf#page=1 (K+S, galvanic and metal industry residues, compatibility and packaging criteria)",
            _FOEN + "#page=20 (Table 4.4, haul to subsurface deposit)",
            *UTILITY_EVIDENCE[1:3],
            "https://andy-montgomery-vzk3.squarespace.com/s/2-InCon-ThinFilm-ShortPath-Evaporation-Technology.pdf#page=7 (GIG Karasek, 30 m² thin-film unit, empty mass)",
            "https://www.coprinox.it/en/listings/924269-50m2-heat-exchanger-condenser-ss316l-ped-certified (50 m² stainless steel condenser proxy)",
            "https://restservice.epri.com/publicdownload/000000000001015592/0/Product#page=83 (EPRI, 30-year brine concentrator comparison. Assume 25 years for the dryer system)",
        ],
    }


def _alumina_salt_cake():
    # Wet tonnes received, including the portion that dissolves. The net rate is in m3/year.
    # Use incremental capacity for the embankment and the full Phase 3 cell for the final cover.
    annual = 16_224_000
    raise_share = 6_000 / (22_500 * annual)
    cover_share = 6_000 / (72_760 * annual)
    cell = 4_500 * raise_share
    cover = 10_000 * cover_share
    rock_volume = (24_000 + 1_000 + 400 + 1_800 + 760 + 40) * raise_share
    rock = rock_volume * 22_000 / 9.81
    # GCL includes two textiles. Use finished fleece for these and the separate geotextiles.
    clay = (cell + cover) * 4.6
    fleece = 0.3 * (cell + cover) + (6_000 * 0.2 + 2_000) * raise_share + cover
    film = (cell + 2 * cover) * 0.002 * 940 / 0.976
    polyester = 3_300 * 0.32 * raise_share
    coating = 3_300 * 0.27 * raise_share
    # One 2 x 1 x 1 m cage with diaphragm, plus an 8 m2 tail using the same mesh as its 11 m2 panels.
    wire = 800 / 2 * 17 * (1 + 8 / 11) * raise_share
    # Tailored to the 2019 disposal route. Do not add a commercial waste collection service.
    # Truck cycle includes return. The working point covers placement by excavator, not the haul.
    truck = (2 * 1.1 / 20 + 7.5 / 60) * 27.9 * (14e6 / 370_000) / 34_000
    placement = 0.027
    # Irish earthworks proxies for tracking and installing each composite system once.
    construction = rock_volume * 3.971314286 + (cell + cover) * 12.54825
    # Reuse process sand and excavate cover soils on site. Allow one km for internal redistribution.
    soils = cover * (0.6 + 0.3)
    sand = 2_000 * raise_share + cover * 0.25
    restoration = (soils + sand) * 5.98455
    # A short local truck route for imported rock. European defaults for liner and steel deliveries.
    imports = film * 0.976 + fleece + clay + polyester + coating + wire
    road = (rock * 5 + imports * 100 + 8 * raise_share * 2_200 * 50) / 1_000
    rain = 12_000 * 0.9776 / annual
    pump = rain * 1_100 * 9.81 * 20 / (0.6 * 3_600_000)
    return {
        "name": "Lined surface disposal of hazardous alumina refinery salt cake",
        "reference product": "lined surface disposal of hazardous alumina refinery salt cake",
        "location": "RER",
        "unit": "kilogram",
        "inputs": [
            material("Gravel, crushed, at mine", rock, "CH"),
            material("Concrete, normal, at plant", 8 * raise_share, "CH", "cubic meter"),
            material("Bentonite, at processing", clay, "DE"),
            material("Polyethylene, HDPE, granulate, at plant", film),
            material("Extrusion, plastic film", film),
            material("Fleece, polyethylene, at plant", fleece),
            material("Polyethylene terephthalate, granulate, amorphous, at plant", polyester),
            material("Fleece production, polyethylene terephthalate", polyester),
            material("Polyethylene, LDPE, granulate, at plant", coating),
            material("Steel, converter, unalloyed, at plant", wire),
            material("Wire drawing, steel", wire),
            material("Transport, freight, lorry, 32t-40t gross weight, fleet average", road, unit="ton kilometer"),
            material("Transport, freight, rail", imports * 0.2, unit="ton kilometer"),
            material("Excavation, hydraulic digger, average", soils, "CH", "cubic meter"),
            material(
                "Diesel, burned in building machine, with particle filter",
                truck + placement + construction + restoration,
                "GLO",
                "megajoule",
            ),
            material("Electricity, low voltage, at grid", pump, "IE", "kilowatt hour"),
            release("Occupation, dump site", 12_000 / annual, ("natural resource", "land"), "square meter-year"),
        ],
        "rationale": (
            "One wet kg from the refinery loading point through internal haul, placement, lined storage, leachate "
            "return and cover. Use the Irish design as a regional proxy. Charge the raise over wet receipts at "
            "6,000 m³ net fill per year and the 2018 cap over the full cell. Treat the loader and caustic recovery "
            "as refinery operations. Assume intact containment and no new land conversion or caustic credit. "
            "The actual haul, equipment duty, polymer grades, post-closure losses and energy overlap are uncertain. "
            "Exclude minor fittings, long-term monitoring and later wet oxidation."
        ),
        "evidence": [
            "https://leap.epa.ie/docs/1ebd8f52-bbd2-453f-b4cf-d3b0ef0db9b9.pdf#page=62 (Aughinish 2019, wet receipts and separate bauxite waste)",
            "https://leap.epa.ie/docs/8565ffa4-4015-4669-bd4d-f2d832106103.pdf#page=15 (Golder, sections 3.4, 4.4, 7, 8 and 10, slope model, net fill, rock, wire baskets and lining)",
            "https://irishriverproject.com/wp-content/uploads/2022/04/P0035_Aughinish-Alumina_CRAMP_Redacted.pdf#page=56 (2018 closure schedule item 3 and drawing 2, one hectare of cover)",
            "https://www.pleanala.ie/publicaccess/EIAR-NIS/318302/EIAR/EIAR%20Main%20Text/EIAR%20%28All%20Chapters%29.pdf?r=496616 (Aughinish EIAR, chapters 3, 4, 10, 14 and 17, local quarry, containment, vehicles and fuel)",
            "https://www.directminingservices.com/wp-content/uploads/2011/05/Caterpillar-Performance-Handbook-Edition-41.pdf#page=1293 (740 dumper, medium fuel range, assumed 1.1 km each way at 20 km/h, 7.5 minutes stopped, 34 t loaded)",
            "https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf (Doka, section 3.9.1, diesel for placement)",
            "https://publications.tii.ie/media/0pic3tc4/3-edrpd-final-report-february-2010.pdf#page=18 (Irish road earthworks, items 18, 20 and 22, spreading, compaction and geosynthetics)",
            "https://help.geostru.eu/pdf/MDC_EN.pdf#page=31 (gabion mass with diaphragm, 2.7 mm wire)",
            "https://www.geofabrics.co/sites/default/files/2022-11/EPD%20Maccaferri%20Paralink_S-P-01463.pdf#page=6 (Table 1, UK ParaLink 200 reinforcement grid)",
            "https://www.met.ie/cms/assets/uploads/2024/07/Shannon-Aiport-1981%E2%80%932010-averages.html (Shannon rainfall, assume 20 m pump head, 60% efficiency and 1,100 kg/m³ liquor)",
            _FOEN + "#page=19 (FOEN Table 4.2, construction materials, assumed 5 km local rock haul)",
            "UVEK 2025, 97.6% film yield, European materials and truck, Irish power, Swiss excavation and aggregate.",
        ],
    }


def _tenke_oxide_residue():
    # The 2007 design quotes combined residue solids, not the mass of the 46% pulp.
    # Use the matched full pond and return dam areas for one liner per facility.
    area = (216 + 20) * 10_000 / 115_000_000_000
    film = area * 0.00125 * 940 / 0.976
    # Starter embankments contain four years of production. Reuse mine rock.
    rock = 1_800_000 / (4 * 365 * 6_980_000)
    # Same placement and liner installation proxies as the Kırka disposal ponds.
    works = (rock + area * 0.30) * 3.971314286 + area * 12.54825
    land = ("natural resource", "land")
    esia = "https://www.dfc.gov/sites/default/files/esia/2007/tenke/"
    design = esia + "Volume%20A%20ESIA%20Introduction%20and%20Project%20Description.pdf"
    return {
        "name": "Lined storage of neutralised copper and cobalt process residues at Tenke Fungurume",
        "reference product": "on-site storage of neutralised oxide ore processing residue",
        "location": "CD",
        "unit": "kilogram",
        "inputs": [
            material("Polyethylene, HDPE, granulate, at plant", film),
            material("Extrusion, plastic film", film),
            material("Diesel, burned in building machine, with particle filter", works, "GLO", "megajoule"),
            release("Transformation, from unknown", area, land, "square meter"),
            release("Transformation, to dump site", area, land, "square meter"),
            release("Occupation, dump site", area * 41, land, "square meter-year"),
        ],
        "rationale": (
            "Store one kg of dry, neutralised solids in the lined pond. The oxide ore tests classified the "
            "residue as non-acid-generating. The plant pumps water back from the return dam. Leave lime, "
            "process power and net water in the processing inventory. No off-site haul, sulphide oxidation "
            "or routine discharge of pond water. Use the full 236 ha over 115 million tonnes and 41 years "
            "as an upper estimate for staged occupation. Use a 1.25 mm liner between the two design thicknesses, "
            "300 mm of native soil and the starter embankment rate for later raises. Count placement of reused "
            "rock, not new quarrying. Later earthworks, closure cover, ancillary equipment and releases after "
            "liner failure are uncertain. The design does not establish zero long-term leakage."
        ),
        "evidence": [
            "https://zenodo.org/records/12724733/files/bat4everDB.xlsx (0.Co rows 112–157, industrial route)",
            "https://greet.anl.gov/files/update_cobalt (Dai et al., sections 2.1–2.2 and Appendices B–C, Tenke inventory and joint processing)",
            design + "#page=193 (section A4.4, 7,000 tonnes of ore per day)",
            design + "#page=208 (A4.5, 6,980 t/day, neutralisation, storage capacity and life)",
            design + "#page=214 (Figure A4.5-3, 216 ha storage and 20 ha return dam)",
            esia
            + "Volume%20E%20General%20Appendices.pdf#page=321 (tailings report, four-year embankments, section 1.2 liner and section 1.6 construction volumes)",
            "https://www3.dfc.gov/environment/eia/tenke/Volume%20B%20Baseline%20Part%202A.pdf#page=56 (Appendix B2.3-I, sections 5.3 and 6.5.2.3, neutralisation tests and water balance)",
            "https://www.miningdataonline.com/reports/TenkeFungurume_TR_2014-07-21.pdf (sections 18.7 and 20.7, installed liners and process water return)",
            "https://geosynthetic-institute.org/grispecs/gm13r.pdf#page=4 (GM13, 940 kg/m³ minimum sheet density)",
            "https://publications.tii.ie/media/0pic3tc4/3-edrpd-final-report-february-2010.pdf#page=18 (earthworks and liner installation proxies)",
            "UVEK 2025, European HDPE and extrusion at 97.6% yield and global construction diesel.",
        ],
    }


def _alluvial_septic_treatment():
    # The service unit is the organic solids M4 alone. In the public balance
    # 7,300 kg / 40.6 kmol matches the 180 g/mol human waste in Table S1-2.
    settled = 0.60
    digested = settled * 0.73
    spread = settled - digested
    discharged = 1 - settled
    # Hexose equivalent. Anaerobic C6H12O6 -> 3 CH4 + 3 CO2.
    # The remaining solids on aerated soil mineralise to 6 CO2 per mole.
    return {
        "name": "On-site septic treatment of domestic organic solids at an alluvial gold mine",
        "reference product": "septic treatment of domestic organic solids",
        "location": "CO",
        "unit": "kilogram",
        "inputs": [
            release("Methane, non-fossil", digested * 3 * 16 / 180, ("air",)),
            release("Carbon dioxide, non-fossil", (3 * digested + 6 * spread) * 44 / 180, ("air",)),
            release("TOC, Total Organic Carbon", discharged * 6 * 12 / 180, ("water",)),
            release("COD, Chemical Oxygen Demand", discharged * 6 * 32 / 180, ("water",)),
        ],
        "rationale": (
            "Treat one kg of the M4 human solids in the mine's domestic wastewater. Model suspended organic "
            "matter as a carbohydrate equivalent at the study's 180 g/mol. This is a proxy for the reported "
            "organic fraction, not an assay of whole sewage. Assume 60% settles and 73% of that fraction "
            "degrades anaerobically in three years. Use aerobic breakdown on green areas for the remaining "
            "sludge, following the El Bagre camp practice. No fertilizer credit. The dredges' sludge use is "
            "uncertain. Report organic carbon and oxygen demand for the same effluent, with the receiving "
            "water unspecified because the share of pond versus infiltration discharge is unknown. No "
            "nutrient analysis, secondary polishing or later decay in the receiving water. Water and power "
            "remain in the mine inventory. The study excludes equipment construction and off-site transport."
        ),
        "evidence": [
            "https://doi.org/10.1007/s11367-023-02141-5 (Cano-Londoño et al., section 2.1 and Table 1 notes a, b and *, alluvial services and exclusions)",
            "https://www.mdpi.com/1996-1073/18/13/3247 (Cano-Londoño et al., domestic wastewater treatment in alluvial services)",
            "https://mdpi-res.com/d_attachment/energies/energies-18-03247/article_deploy/energies-18-03247-s001.zip (Tables S1-2, S5-1 and S5-2, human solid waste, A10 + M4 = A11, 40.6 kmol of M4 per year)",
            "https://www.anla.gov.co/images/documentos/autos/2024-05-30-anla-auto-11568-31122021.pdf#page=12 (ANLA, 2021, dredge and camp septic discharges, maintenance and sludge removal under MMF4)",
            "https://minedocs.com/21/MinerosSA_Nechi_TR_Aug15_2020.pdf#page=150 (Nechí technical report, pp. 18-4 to 18-5, camp tanks and use of sludge on green areas)",
            "https://lca-net.com/wp-content/uploads/WW-LCI-v.5_model-documentation_20230111.pdf (WW LCI sections 3.8.3–4, Table 17, Figure 10, Eq. 1, 28 and 70, settling, anaerobic degradation, oxygen demand and land application)",
            "https://webbook.nist.gov/cgi/cbook.cgi?ID=C492626&Mask=26F (NIST, C6H12O6, molecular mass and solid enthalpy as a check on the choice of carbohydrate equivalent)",
        ],
    }


def _aitik_lime_sludge():
    # SM-A and RAWCLIC encode one tonne per m³. Use fresh LDS from MEND
    # Table 1 for the solids that settle with the flotation tailings.
    dry = 1000 * 0.034
    tailings = (36_360_915 - 306_642) * 1000
    occupied = dry * 13_000_000 / tailings
    # The 14 km² and 750 Mt belong to the same pre-expansion design.
    transformed = dry * 14_000_000 / 750_000_000_000
    land = ("natural resource", "land")
    return {
        "name": "Settling of mine water lime sludge with tailings at Aitik",
        "reference product": "on-site settling of mine water sludge",
        "location": "SE",
        "unit": "cubic meter",
        "inputs": [
            release("Occupation, dump site", occupied, land, "square meter-year"),
            release("Transformation, from unknown", transformed, land, "square meter"),
            release("Transformation, to dump site", transformed, land, "square meter"),
        ],
        "rationale": (
            "At Aitik the lime precipitate from acidic runoff settles in the tailings pond. Allocate pond land "
            "to the settled solids. Use 34 kg per recorded cubic metre as a low-density sludge estimate. "
            "Use the 2015 pond area and ore less concentrate for occupation, and the earlier matched design "
            "area and capacity for transformation. The site inventory already reports lime, power and water "
            "releases. Add no sewage processing, haul, second metal discharge or separate water demand. "
            "The solids content and any overlap with the mine occupation are uncertain. No closure phase."
        ),
        "evidence": [
            "https://doi.org/10.1007/s11367-021-02018-5 (Sanjuan-Delmás et al., sections 2.2 and 3.1, lime treatment of acidic runoff and mixing with tailings)",
            "https://static-content.springer.com/esm/art%3A10.1007%2Fs11367-021-02018-5/MediaObjects/11367_2021_2018_MOESM1_ESM.xlsx (SM-A rows 6, 8–19, 30, 40, 46–47 and 51, 2015 site inputs and discharges)",
            "https://zenodo.org/records/15075067/files/Cu_LCIs_BW_Final_v2.xlsx (PR13_Cu_SE_Pyro, row 26, implied 1,000 kg per cubic metre)",
            "https://norden.diva-portal.org/smash/get/diva2%3A1108991/FULLTEXT02.pdf#page=39 (WASCIOUS, Table 7, Aitik liming, sedimentation and clarification)",
            "https://www.havochvatten.se/download/18.236b78771a0fcbaf3a9b5a5f/1794409744197/dom-mmd-m-3093-12-aitik-deldom-141003.pdf#page=44 (Aitik permit, sections on sand and sludge disposal and water handling, earlier 750 Mt capacity and expansion)",
            "https://mend-nedem.org/wp-content/uploads/2013/01/3.42.3.pdf (MEND 3.42.3, Table 1, 3.4% average fresh low-density sludge solids)",
            "https://www.diva-portal.org/smash/get/diva2%3A817236/FULLTEXT01.pdf#page=6 (Jansson 2015, section 2.1, 13 km² Aitik tailings pond)",
            "https://resource.sgu.se/produkter/pp/pp2016-1-rapport.pdf#page=46 (SGU, Bergverksstatistik 2015, Table 14, Aitik ore processed and copper concentrate, no underground backfill)",
            "https://stud.epsilon.slu.se/15870/1/ettlinger_v_190809.pdf (Ettlinger, pp. 15, 32, 14 km² at 750 Mt and site pumping energy)",
            "https://utslappisiffror.naturvardsverket.se/sv/Sok/Anlaggningssida/?pid=1952 (Swedish EPA, Aitik, measured 2015 water releases match SM-A)",
            "UVEK 2025, Disposal, non-sulfidic tailings, off-site, land flow types only. No generic storage duration.",
        ],
    }


def _bandirma_borogypsum():
    # Per recorded m³ in PR1 row 40. The workbook divided Türkbay's 0.9171 kg
    # by 721. Neither that volume nor the 0.4171 kg difference is a plant yield.
    units = 721 / 0.9171
    feed = 1.5 * units
    # Close the B2O3 balance using the acid plant's feed grade and the
    # Bandırma cake analysis. Allow 40% free moisture for haul and storage.
    oxide = feed * 0.43 - units * 69.62 / (2 * 61.83)
    dry = oxide / 0.0652
    wet = dry / 0.60
    volume = wet / 1750
    inputs = [
        material("Excavation, hydraulic digger, average", volume, "CH", "cubic meter"),
        material(_ROAD, wet * 4 / 1000, unit="ton kilometer"),
        material("Process-specific burdens, residual material landfill", wet, "CH"),
        material("Residual material landfill facility", volume / 300_000, "CH", "unit"),
    ]
    # Use the mean of the two local filter assays for sulfate and strontium.
    # Bound other oxides by Bigadiç inputs, especially As in the lower-As ore.
    # FOEN avgTKLF, 310.92 mm/y net precipitation and 14 °C. Entries are
    # kg of the named substance, then fractions released at 100 and 60,000 y.
    assay = {
        "Boron": (oxide * 2 * 10.81 / 69.62, 0.0341894588, 0.999999999),
        "Calcium II": (dry * 0.2638 * 40.08 / 56.08, 0.000173699723, 0.104219834),
        "Sulfate": (dry * (0.4419 + 0.3903) / 2, 0.0305735239, 1),
        "Strontium II": (dry * (0.0053 + 0.0047) / 2 * 87.62 / 103.62, 8.79434211e-5, 0.0527660526),
        "Sodium I": (dry * 0.0016 * 45.98 / 61.98, 0.151448016, 1),
        "Magnesium": (dry * 0.0115 * 24.31 / 40.31, 0.000161295279, 0.0967771672),
        "Aluminium III": (feed * 0.0016 * 53.96 / 101.96, 0.000361878366, 0.21712702),
        "Iron ion": (feed * 0.00045 * 111.69 / 159.69, 6.94032287e-6, 0.00416419372),
        "Arsenic ion": (feed * 6e-6 * 149.84 / 197.84, 0.00383722157, 0.900416775),
        "Silicon": (feed * 0.052 * 28.09 / 60.09, 0.00178603601, 1),
    }
    for name, (mass, early, total) in assay.items():
        inputs.append(release(name, mass * early, ("water", "ocean")))
        inputs.append(release(name, mass * (total - early), ("water", "ground-, long-term")))
    return {
        "name": "Collection and disposal of boric acid filter cake at Ağıldere",
        "reference product": "borogypsum disposal per recorded sludge volume",
        "location": "TR",
        "unit": "cubic meter",
        "inputs": inputs,
        "rationale": (
            "Treat one gypsum-rich filter residue per kg of boric acid. Estimate 1.26 kg of dry residue from the "
            "boron balance and 2.10 kg of cake at 60% solids. Load, haul 4 km and place at Ağıldere. Use UVEK "
            "residual landfill operation and capacity, with releases modelled for this cake and the lower arsenic "
            "content of Bigadiç ore. The recorded volume scales this service only for PR1 row 40. Row 41 is a "
            "calculated difference, with no second waste stream. Actual losses to liquor, the filter mix, "
            "moisture and drainage are uncertain. Exclude production utilities, mixed factory wastewater and credits."
        ),
        "evidence": [
            "https://www.mdpi.com/article/10.3390/su14031787/s1 (Türkbay et al., Table S1 f, borrowed sludge estimate and calculated mineral difference)",
            "https://zenodo.org/records/15075067 (RAWCLIC, PR1 rows 35–42 and 53–54, scale of the two estimates and external ore supply)",
            "https://www.sbb.gov.tr/wp-content/uploads/2022/08/Kimya-Sektoru-Ozel-Ihtisas-Komisyonu-Bor-Bilesikleri-Alt-Komisyon-Raporu.pdf#page=21 (DPT, Table 2 and section aa, 43% B2O3 concentrate, 96% acid, gypsum formation and filtration)",
            "https://doi.org/10.30728/boron.311162 (Guliyev, section 2 and Table 1, dried Bandırma filter residue)",
            "https://www.academia.edu/42679679/BOR_ATIKLARININ_%C3%87%C3%96KT%C3%9CR%C3%9CLMES%C4%B0_B%C4%B0T%C4%B0RME_TEZ%C4%B0 (section 3.1.1, Table 3.1, 1995 solid analyses of the Bandırma press and vacuum filters)",
            "https://ies.idu.edu.tr/wp-content/uploads/2021/05/IES20_TamMetinKitabi_v6-1.pdf#page=69 (IES 2020, Table 3, chemical analysis of ground colemanite from Bigadiç, 6 ppm As2O3)",
            "https://www.etimaden.gov.tr/storage/tenders/z4XHosJutY9Glnl1H1rHc2vaQ4n12gnHk9rwjqMd.pdf#page=14 (Eti Maden, Bandırma incoming filter cake, 55–65% solids and sulfate range before trial pressing)",
            "https://www.etimaden.gov.tr/index.php/ihale-yonetim-sistemi/13936 (Eti Maden, 2019, loading, truck haul, unloading and placement of filter sludge at Ağıldere)",
            "https://bandirmamanset.com/haber/dunya_bor_fiyatlarini_biz-16080 (site operator, 4 km from boron plants to Ağıldere)",
            "https://avesis.gazi.edu.tr/yonetilen-tez/d391c0b5-9719-475d-b664-3f05b0e5d033/bor-minerallerinin-cevreye-etkisi-bandirma-borik-asit-uretim-tesisi-ornegi (Şahin, 2002, gypsum-rich waste, water return, marine discharge and seepage)",
            "https://www.bandirma.edu.tr/tr/www/Sayfa/Goster/Bandirmada-Iklim-1084 (local mean temperature)",
            "https://www.doka.ch/WasteDisposalMixDoka2018.pdf (Appendix A, Turkey, precipitation less evaporation)",
            "https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf (FOEN, Tables 3.1 and sections 3–4, default residual landfill geometry and transfer model)",
            "https://www.doka.ch/WasteTools2023.zip (FOEN, Municipal Incineration 2023, Clim and avgTKLF, 10 m depth and 1,750 kg per cubic metre)",
            "UVEK 2025, excavation, lorry transport and Swiss residual material landfill operating and infrastructure modules.",
        ],
    }


_POND_LAND = (
    "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/"
    "overview_methodology_ecoinvent%20version%202.pdf#page=39 "
    "(section 5.7.3, unknown prior land use for the full pond footprint, as in UVEK 2025 off-site tailings disposal)"
)


def _pond_land(area, years):
    """Record the initial change of land use once and occupation over the pond lifetime."""
    land = ("natural resource", "land")
    return (
        release("Transformation, from unknown", area, land, "square meter"),
        release("Transformation, to dump site", area, land, "square meter"),
        release("Occupation, dump site", area * years, land, "square meter-year"),
    )


def _bigadic_colemanite_rejects():
    # Per kg of dry ore loss. Türkbay Table S1 (c, e) reports water separately.
    water = 3.1012 / 0.349
    fines = water * 0.08 / (1 - 0.08)
    # Charge space for settled material only. Use Kırka's 60% settled
    # solids as a proxy, separate from the 8% solids in the incoming stream.
    retained = fines * (1 / 0.60 - 1)
    volume = fines / 2420 + retained / 1000
    share = volume / 9_400_000
    area = 1_000_000 * share
    fill = 1_230_000 * share
    # Yılmaz, Table 1, Çamköy column. CLIC already carries the water output.
    solutes = {
        "Boron": 545,
        "Arsenic ion": 0.5,
        "Sodium I": 110,
        "Potassium I": 10,
        "Magnesium": 20,
        "Strontium II": 14,
        "Manganese II": 0.01,
        "Sulfate": 800,
        "Chloride": 20,
    }
    return {
        "name": "Sorting reject disposal and settling of colemanite fines at Bigadiç",
        "reference product": "disposal of colemanite rejects, per dry kilogram",
        "location": "TR",
        "unit": "kilogram",
        "inputs": [
            material("Disposal, non-sulfidic tailings, off-site", 1 - fines, "GLO"),
            material("Excavation, hydraulic digger, average", fill, "CH", "cubic meter"),
            material(
                "Diesel, burned in building machine, with particle filter", fill * 3.971314286, "GLO", "megajoule"
            ),
            *_pond_land(area, 20),
            *[
                release(name, ppm * (water - retained) * 1e-6, ("water", "surface water"))
                for name, ppm in solutes.items()
            ],
        ],
        "rationale": (
            "Per kg of concentrate, assign about 0.079 kg of coarse sorting rejects to the UVEK surface dump for land "
            "and 0.270 kg of fines to Çamköy. Estimate the split from 3.1012 kg of wash water and 8% incoming solids. "
            "Charge pond land and earthworks by the volume of settled fines, using 60% solids and 20 years of use. "
            "For the historical December release, apply pond chemistry to the water left after settling. "
            "Allow 2.92 L of discharge per kg of concentrate before reuse or evaporation. Keep utilities, water and overburden "
            "in the foreground. Give no recovery credit."
        ),
        "evidence": [
            _POND_LAND,
            "https://www.mdpi.com/article/10.3390/su14031787/s1 (Türkbay et al., Table S1 a–e, water, ore density and dry ore balance)",
            "https://api.maden.org.tr/uploads/portal/resimler/ekler/c0f63c15f8749d7_ek.pdf#page=2 (Göktepe, section 2.1 and Table 1, separate rejects, fine slurry and shared pond sample)",
            "https://tezara.org/theses/50145 (Delice, 1996, Bigadiç concentrator tailings, 3–13% solids and 200 m³/h on average)",
            "https://tezara.org/theses/8813 (Coşanay, Bigadiç washing residue, 8.01% initial solids in a settling test)",
            "https://dergipark.org.tr/tr/download/article-file/475986#page=3 (Barış et al., Tables 2 and 4 and section 4, coarse reject range, sorting trials and manual line capacity)",
            "https://www.yumpu.com/tr/document/view/42100299/balikesiricd2009pdf-11130kb-may-03-2011-120000-am (Balıkesir 2009 environmental report, Table D.7 and Çamköy, pp. 119–121, dam volumes and December release to the Simav)",
            "https://acikerisim.balikesir.edu.tr/server/api/core/bitstreams/1c73a627-ff1c-4297-8aef-b2d85d347980/content#page=2 (Çelik and Öz, reservoir area, 1991 completion, slurry pumping and seasonal boron levels)",
            "https://www.etimaden.gov.tr/storage/uploads/2018/05/TURKCERAPOR_pdf.pdf#page=53 (Eti Maden, Çamköy expansion around 2010, use 20 years as a proxy for the original capacity)",
            "https://polen.itu.edu.tr/server/api/core/bitstreams/4e2617da-26b1-46dd-a7b7-8cab855bb8c7/content#page=38 (Aksu, Kırka Pond 3, settled solids proxy)",
            "https://publications.tii.ie/media/0pic3tc4/3-edrpd-final-report-february-2010.pdf#page=18 (item 20, earthworks proxy)",
            "https://dergipark.org.tr/tr/download/article-file/587995#page=4 (Yılmaz, sections 1 and 2.1 and Table 1, Çamköy water before dilution)",
            "https://www.etimaden.gov.tr/storage/2025/Eti%20Maden%202024%20Sustainability%20Report.pdf#page=43 (later water reuse and recovery practices)",
            "UVEK 2025, land for non-sulfidic tailings, excavation and diesel machinery.",
        ],
    }


def _kirka_screen_rejects():
    # One kg of estimated dry screen rejects. Moisture affects handling, not the CLIC mass.
    wet = 1 / (1 - 0.20)
    km = 0.65396
    trips = wet / 25_000
    # Caterpillar 966H, 730 and D6T proxies. Five 4 m³ buckets at 80% fill
    # can load 25 t at the operator's 1,691 kg/m³. Count the return once.
    loading = 5 * 0.55 / 60
    haul = 2 * km / 20 + (0.7 + 1.1) / 60 + loading
    # D6T semi-universal blade, 15 m push, average operator, sticky material, 50 min/h.
    placement = wet / (570 * 1_370 * 0.75 * 0.80 * 0.83)
    diesel = trips * (15.15 * loading + 19.65 * haul) + 25.55 * placement

    # Turkish controlled handling and haul dust factors. Count one active
    # year of placement, not 130 years of continuous surface disturbance.
    handling = 2 * 0.005 * wet / 1000
    road = 0.35 * 2 * km * trips
    wind = 2.9 * 365 * 5.1e-5 / 10_000
    pm10 = handling * 0.35 / 0.74 + road * 1.5 / 4.9 + wind * 0.5
    pm25 = handling * 0.053 / 0.74 + road * 0.15 / 4.9 + wind * 0.5 * 0.15

    # The native service contains only land. Apply the regional Feb–Apr
    # runoff by month to its m²·yr, scaled to Kırka precipitation. Bound the
    # dissolved salts by borax saturation and both dry oxide assays.
    # Solubilities in weight percent, linearly interpolated at 1.4, 4.8 and 10.2 °C.
    runoff = (
        (14.40, 1.99 + 1.4 / 5 * (2.46 - 1.99)),
        (25.33, 1.99 + 4.8 / 5 * (2.46 - 1.99)),
        (10.93, 3.09 + 0.2 / 5 * (3.79 - 3.09)),
    )
    dissolved = sum(mm * pct / (100 - pct) for mm, pct in runoff) * 375.1 / 383.6 * 0.00663
    kmol = min(dissolved / 381.37, 0.0399 / (2 * 69.62), 0.0258 / 61.98)
    return {
        "name": "Haulage and disposal of screened clay from borax refining",
        "reference product": "disposal of borax screen rejects, per dry kilogram",
        "location": "TR",
        "unit": "kilogram",
        "inputs": [
            material("Disposal, non-sulfidic tailings, off-site", 1.0, "GLO"),
            material("Diesel, burned in building machine, with particle filter", diesel * 35.7, "GLO", "megajoule"),
            release("Particulate Matter, > 10 um", handling + road + wind - pm10),
            release("Particulate Matter, > 2.5 um and < 10um", pm10 - pm25),
            release("Particulate Matter, < 2.5 um", pm25),
            release("Boron", kmol * 4 * 10.81, ("water", "surface water")),
            release("Sodium I", kmol * 2 * 22.99, ("water", "surface water")),
        ],
        "rationale": (
            "Kırka screens coarse clay out before the thickener and before either borax crystallisation step. "
            "Treat the study's estimated mineral remainder as these rejects. Load 1.25 kg of damp clay per dry kg, "
            "haul it 654 m to the dump, return empty and push it down the slope. Use the UVEK non-sulfidic tailings service "
            "only for land. Include dust during handling, haulage and the first year of dumping. Estimate boron "
            "and sodium in runoff assuming cold water saturates with borax and reaches the stream without capture. "
            "This conservative scenario is not a measured discharge. Actual moisture, haulage, water contact, "
            "retention and long-term drainage are uncertain. Exclude the separate pond sludge, plant utilities, "
            "recycling credits and municipal waste services."
        ),
        "evidence": [
            "https://www.mdpi.com/article/10.3390/su14031787/s1 (Türkbay et al., Table S2 n–o, mineral residue after subtracting thickener solids)",
            "https://dergipark.org.tr/en/download/article-file/375654#page=2 (Ediz et al., section 1, common screening before the 66 and 46 °C crystallisers)",
            "https://dergipark.org.tr/tr/download/article-file/375764#page=2 (Ediz and Özdağ, section 1 and Table 1, screen rejects and thickener fines)",
            "https://doi.org/10.1016/j.jeurceramsoc.2005.07.039 (Kurama et al., disposal of dewatering sieve waste, Table 1, 3.99% B2O3 and 2.58% Na2O)",
            "https://www.etimaden.gov.tr/storage/tenders/2018/07/tekniksartname.pdf#page=7 (sections 3.4.4–5, 1.691 t/m³, 15–25% moisture)",
            "https://www.etimaden.gov.tr/storage/tenders/2023/07/WNG3JHe4FMMPRU4PxT96tWTKo5gvVEJAmHvEsObz.pdf#page=5 (sections 3.2.3, 3.5.5.2, 3.5.6.13 and 6.1, 653.96 m average haul, road watering, fleet requirements)",
            "https://www.directminingservices.com/wp-content/uploads/2011/05/Caterpillar-Performance-Handbook-Edition-41.pdf (sections 1, 9, 10, 12 and 20, production curves, cycle times and medium fuel rates. Assume 20 km/h.)",
            "https://www.climatechangeauthority.gov.au/sites/default/files/2020-06/Target-Progress-Review/Transport-Greenhouse-Gas-Emissions-Projections-2013-2050/Transport%20greenhouse%20gas%20emissions%20projections%202013%20-%202050.pdf#page=101 (Table A-6, diesel lower heating value)",
            "https://resmigazete.gov.tr/eskiler/2014/12/20141220-2.htm (article 25, Table 12.6, controlled loading, tipping, driving and storage dust)",
            "https://www.epa.gov/sites/default/files/2020-10/documents/13.2.2_unpaved_roads.pdf (AP-42, Table 13.2.2-2, industrial road particle split at reference conditions)",
            "https://www.epa.gov/sites/default/files/2020-10/documents/13.2.4_aggregate_handling_and_storage_piles.pdf (AP-42, transfer size multipliers)",
            "https://www.dcceew.gov.au/sites/default/files/documents/mining.pdf (NPI mining, wind erosion PM10 split)",
            "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=P100RFZB.TXT (US EPA, wind erosion PM2.5 share)",
            "https://tao.tcgu.org.tw/index.php/articles/archive/hydrology/item/download/1104_83dc4237e6c620a347ff93dedfb1ed7b (Yuce and Ugurluoglu Yasin, rain dissolves solid waste near the stream)",
            "https://www.etimaden.gov.tr/storage/tenders/2021/10/jt9ZvI2kAQaEAV1dEJrSzUZUlK6sfEDNvhMbPYO3.pdf#page=2 (Kırka, 375.1 mm per year)",
            "https://www.ogm.gov.tr/kavakcilik/yayinlarimiz-sitesi/Yayinlarimiz/Teknik%20B%C3%BClten/TB_no_193.pdf#page=12 (Eskişehir, Table 2, monthly temperatures and modelled runoff, 383.6 mm of rain)",
            "https://www.borax.com/media/1345b73676/borax-decahydrate.pdf#page=2 (US Borax, saturated solution by mass, 0–15 °C)",
            "UVEK 2025, dump occupation 0.00663 m²·yr and transformation 0.000051 m² per kg, filtered diesel machinery.",
        ],
    }


def _kirka_pond(product):
    # Kökkılıç §2.4 gives separate pond feeds for concentration and refining.
    # Aksu measured 60% solids in the settled deposit at Pond 3.
    tincal = product == "tincal"
    if tincal:
        dry = 1
        water = 2_700_000 / 350_000
        name = "tincal concentrator solids, per dry kilogram"
        basis = (
            "Kırka sent 350,000 tonnes of dry solids with 2.7 million tonnes of water to its ponds. "
            "The coarse fraction settles in Pond 4 and fines in Pond 3. Water returns via Pond 1. "
            "Treat the earlier estimate of 125,000 tonnes as an alternative for the same pond service. "
            "The dry sample assay does not establish an additional disposal stream. "
        )
    else:
        # Türkbay S2 (m–o) and RAWCLIC PR2/PR3. The implied 721 kg/m³ undoes
        # the workbook conversion. It is not the physical density of a slurry.
        penta = product == "pentahydrate"
        dry = 721 * (0.40 if penta else 1)
        water = dry * (1 / 0.20 - 1)
        name = f"borax {product} sludge, per recorded volume"
        basis = (
            "One recorded m³ represents 721 kg of estimated wet sludge at 40% solids, or 288.4 kg of dry residue."
            if penta
            else "One recorded m³ represents 721 kg of estimated dry solids. The workbook already removed the liquid."
        )
        basis += (
            " The two historical lines sent twice the reported wet mass at half the solids fraction. "
            "Use the conserved dry mass for storage and the plant dilution for the internal water circuit. "
        )
    retained = dry * (1 / 0.60 - 1)
    returned = water - retained
    volume = dry / 2_500 + retained / 1_000
    # Court of Accounts 2019, Tables 23–24. Take the larger of billed
    # and revised quantities per item. Include revised price tranches once.
    share = volume / 20_000_000
    area = 2_360_987 * share
    rock = 2_563_278.859 * share
    fill = (1_221_365.52 + 188_287.59) * share
    soils = (1_776_424.97 + 2_385_134.053) * share
    drainage = (18_672.508 + 650_000) * share
    liner = (2_220_000 * 0.002 + 159_316.724 * 0.0025) * share * 940 / 0.976
    # Use the same earthworks and geosynthetics factors as the refinery salt cake.
    installation = (rock + fill + drainage) * 3.971314286 + (2_220_000 + 159_316.724) * share * 12.54825
    power = returned * 9.81 * 30 / (0.65 * 3_600_000)
    return {
        "name": f"Settling and storage of {name}",
        "reference product": f"pond disposal of {name}",
        "location": "TR",
        "unit": "kilogram" if tincal else "cubic meter",
        "inputs": [
            material("Gravel, crushed, at mine", rock * 22_000 / 9.81, "CH"),
            material("Gravel, round, at mine", drainage * 19_600 / 9.80665, "CH"),
            material("Excavation, hydraulic digger, average", soils, "CH", "cubic meter"),
            material("Concrete, normal, at plant", 86_800 * share, "CH", "cubic meter"),
            material("Polyethylene, HDPE, granulate, at plant", liner),
            material("Extrusion, plastic film", liner),
            material("Fleece, polyethylene, at plant", 169_222.349 * share * 0.4),
            material("Diesel, burned in building machine, with particle filter", installation, "GLO", "megajoule"),
            material("Electricity, low voltage, at grid", power, "TR", "kilowatt hour"),
            *_pond_land(area, 20),
        ],
        "rationale": (
            basis
            + (
                "Allow 60% settled solids as in Pond 3. "
                if tincal
                else "Allow 60% settled solids as in the neighbouring concentrator pond. "
            )
            + "Use the Kırka Pond 7 first "
            "stage as a lined storage proxy for 20 years at one million m³ per year. Allow one 30 m lift at "
            "65% efficiency for clarified water. Assume gravity delivery, intact containment and internal reuse. "
            "Do not charge fresh water, sewage treatment, flocculant or separate coarse waste here. "
            "The site utilities may include pumping. Actual settling, seepage, evaporation, minor works and "
            "long-term releases after closure are uncertain."
        ),
        "evidence": (
            [
                "https://www.mdpi.com/article/10.3390/su14031787/s1 (Türkbay et al., Table S2, calculations h, j–l)",
                "https://zenodo.org/records/15075067/files/B_LCIs_BW_Final_v1.xlsx (RAWCLIC PR2 rows 22–25)",
                "https://polen.itu.edu.tr/server/api/core/bitstreams/d0a29c26-b026-467d-8da4-198c65d5dd64/content#page=27 (Kökkılıç, section 2.4, concentrator solids and carrier water)",
                "https://dergipark.org.tr/en/download/article-file/228373#page=2 (Özdemir et al., 125,000 tonnes of slurry and Table 1, dried solids assay)",
                "https://api.maden.org.tr/uploads/portal/resimler/ekler/1f07bf95f0113ee_ek.pdf#page=1 (Kıpçak and Özdemir, earlier plant estimate attributed to Etibank, 2000)",
            ]
            if tincal
            else [
                "https://www.mdpi.com/article/10.3390/su14031787/s1 (Türkbay et al., Table S2, calculations m–o)",
                "https://zenodo.org/records/15075067/files/B_LCIs_BW_Final_v1.xlsx (RAWCLIC PR2 row 39 and PR3 row 14)",
                "https://www.sbb.gov.tr/wp-content/uploads/2022/08/Kimya-Sanayi-Ozel-Ihtisas-Komisyonu-Bor-Bilesikleri-Alt-Komisyonu-Raporu.pdf#page=13 (Kırka, Figure 2 and sections 1–2, thickener to pond before both crystallisers)",
                "https://polen.itu.edu.tr/server/api/core/bitstreams/d0a29c26-b026-467d-8da4-198c65d5dd64/content#page=27 (Kökkılıç, section 2.4, combined refining sludge and solids)",
            ]
        )
        + [
            _POND_LAND,
            "https://polen.itu.edu.tr/server/api/core/bitstreams/4e2617da-26b1-46dd-a7b7-8cab855bb8c7/content#page=38 (Aksu, sections 3.1 and 4.1, separate pond feeds, water return and Pond 3 sample)",
            "https://eski.imo.org.tr/resimler/ekutuphane/pdf/18542_39_48.pdf#page=7 (Kırka clay cake grain weight 24.53 kN/m³, proxy for mineral grains)",
            "https://siyasalparadigmalar.org/wp-content/uploads/2021/08/ETI-MADEN-2016.pdf#page=142 (Court of Accounts, Penta water return, planned settling and transfer to Pond 1)",
            "https://siyasalparadigmalar.org/wp-content/uploads/2021/02/ETI%CC%87-MADEN-2019.pdf#page=70 (Court of Accounts, Tables 23–24, phase one, ETİ 03, 06–09, 11, 13, 17, 18 and 22)",
            "https://ilgazlar.com/portfolio/eti-maden-kirka-7-nolu-atik-goleti/ (contractor, capacity and area at 1055 m)",
            "https://www.scribd.com/document/806170659/Eti-Maden-Yeni-Atik-Baraji-CED-Raporu-2 (Eti Maden environmental assessment, pp. 5–6, water containment and anticipated waste volume)",
            "https://www.fhwa.dot.gov/engineering/geotech/pubs/05037/05037.pdf#page=202 (Table 5-18, compacted drainage aggregate)",
            "https://leap.epa.ie/docs/8565ffa4-4015-4669-bd4d-f2d832106103.pdf#page=15 (Golder, rock fill proxy)",
            "https://publications.tii.ie/media/0pic3tc4/3-edrpd-final-report-february-2010.pdf#page=18 (earthworks and liner installation proxies)",
            "https://geosynthetic-institute.org/grispecs/gm13r.pdf#page=4 (GM13, HDPE liner density)",
            "UVEK 2025, European materials, Swiss earthworks and aggregate, 97.6% film yield, Turkish electricity.",
        ],
    }


def _north_american_scrubber_pond():
    # Use the same public design basis as the Krasnoyarsk pond, with regional pumping electricity.
    area = 347_000 / 2_255_740_000
    liner = area * 0.0015 * 940
    pumping = (4 + 3) * 9.81 * 30 / (0.65 * 3_600_000)
    return {
        "name": "Disposal of aluminium electrolysis scrubber sludge to lined pond",
        "reference product": "disposal of aluminium electrolysis scrubber sludge to lined pond",
        "location": "RNA",
        "unit": "kilogram",
        "inputs": [
            material("Polyethylene, HDPE, granulate, at plant", liner),
            material("Extrusion, plastic film", liner),
            material("Excavation, hydraulic digger, average", area * 0.9, "CH", "cubic meter"),
            material("Electricity, low voltage, at grid", pumping, "RNA", "kilowatt hour"),
            *_pond_land(area, 30),
        ],
        "rationale": (
            "Model on-site disposal of one kg of reported wet scrubber residue after gas cleaning. Hawesville "
            "used a lined pond for calcium fluoride slurry. Use the Krasnoyarsk pond as a capacity proxy "
            "(347,000 m² for 2,255,740 tonnes). Assume 30 years, 0.9 m of earthworks and a 1.5 mm HDPE "
            "liner at 940 kg/m³. Pump 4 kg of slurry and return 3 kg of water at 30 m head and 65% efficiency. "
            "Circulation is internal. Exclude scrubbing, lime dosing, other dust and off-site transport. "
            "Local moisture, site dimensions, closure and releases to air and water remain unquantified."
        ),
        "evidence": [
            _POND_LAND,
            "https://semspub.epa.gov/work/04/11167778.pdf#page=5 (EPA, section 2.1, New South Pond and separate closed ponds)",
            "https://www.epa.gov/system/files/documents/2025-04/permit-v-24-010-final-4-16-2025.pdf#page=136 (Hawesville, wet scrubbers and circulation, PDF pp. 136 and 190)",
            "https://pravo.ppt.ru/prikaz/rosprirodnadzor/n-348-300081 (Krasnoyarsk pond, area, capacity and wastes, entry 24-00046-Х-00592-250914)",
            "https://www.govinfo.gov/content/pkg/CFR-2024-title40-vol28/pdf/CFR-2024-title40-vol28-part264.pdf#page=118 (compacted soil depth analogue)",
            "https://environmentclearance.nic.in/writereaddata/Form-1A/HomeLinks/TGM_Comman%20Hazardous%20Waste%20Treatment_010910_NK.pdf#page=78 (1.5 mm containment liner analogue)",
            "UVEK 2025 polymer, extrusion, excavation and North American low-voltage electricity.",
        ],
    }


def _bell_bay_slag():
    # Annual site operations per kg received. Only the raw slag share of the
    # mapped piles is charged here. The other material is jigging tailings.
    annual_kg = (117_609 + 110_668) * 1000 / 2
    area = 97_000 * 900 / (900 + 150) / annual_kg
    spray = 57_000_000 * area / (442_000 + 97_000)
    # One loading and one tipping operation, plus wind over the exposed area.
    # Water carts operate for five months. Metals describe the same dust.
    control = 1 - 0.5 * 5 / 12
    hectare_hours = area / 10_000 * 365 * 24
    dust = ((0.025 + 0.012) / 1000 + 0.4 * hectare_hours) * control
    pm10 = ((0.012 + 0.0043) / 1000 + 0.2 * hectare_hours) * control
    # mm of rain times square metres gives litres. Use measured filtrate
    # concentrations in mg/L only for base seepage, with no attenuation.
    seepage = (688 + 707) / 2 * area * 0.37
    ground = ("water", "ground-")
    return {
        "name": "Handling and open storage of cooled silicomanganese slag",
        "reference product": "stockpiling of silicomanganese slag",
        "location": "AU",
        "unit": "kilogram",
        "inputs": [
            material(
                "Diesel, burned in building machine, average", (0.00034 + 0.00019 + 1.6e-8) * 35.7, "CH", "megajoule"
            ),
            material("Tap water, water balance according to MoeK 2013, at user", spray, "AU"),
            release("Water", spray / 1000, ("air",), "cubic meter"),
            release("Occupation, industrial area", area, ("natural resource", "land"), "square meter-year"),
            release("Particulate Matter, > 10 um", dust - pm10),
            release("Particulate Matter, > 2.5 um and < 10um", pm10 * 0.85),
            release("Particulate Matter, < 2.5 um", pm10 * 0.15),
            release("Manganese II", dust * 0.11 * 54.938 / 70.937),
            release("Aluminium III", dust * 0.16 * 2 * 26.982 / 101.961),
            release("Copper ion", seepage * 0.17e-6, ground),
            release("Zinc II", seepage * 0.05e-6, ground),
            release("Manganese II", seepage * 0.10e-6, ground),
        ],
        "rationale": (
            "Break cooled slag in the casting bay and move it to an open stockpile at Bell Bay. Allocate the shared "
            "footprint by stored volume, then spread annual occupation, dust and seepage over annual receipts. "
            "Allocate mains water by area across operations and stockpiles and assume it evaporates. Use quarry "
            "machine fuel, Australian dust factors and slag composition for the metal content of that dust. "
            "Estimate drainage with a mature rock pile and a water test on silicomanganese furnace slag. "
            "Site emissions are estimates. No road haul, metal recovery, cement, permanent "
            "burial or credit for later use. The boundary ends with material held on site."
        ),
        "evidence": [
            "https://epa.tas.gov.au/Documents/TEMCO%20Slag%20Re-Use%20EMP%2015%20Oct%202021.PDF#page=7 (Bell Bay, handling, oxide content and leaching, pp. 7–8)",
            "https://epa.tas.gov.au/Documents/EPA%20RTI%20009%20-%20TEMCO%20AERs.pdf#page=61 (FY20 and FY21 Tables 2, 3 and 8, mains water, rainfall, slag output and section 4.4 on dust control)",
            "https://epa.tas.gov.au/Documents/EPA%20RTI%20030%20-%20Part%20B.pdf#page=11 (Figure 2 and section 9.1.7, footprint and separate volumes in 2019)",
            "https://doi.org/10.3390/su13084540 (Xie et al., Table 2, excavator, loader and sprinkler fuel)",
            "https://www.climatechangeauthority.gov.au/sites/default/files/2020-06/Target-Progress-Review/Transport-Greenhouse-Gas-Emissions-Projections-2013-2050/Transport%20greenhouse%20gas%20emissions%20projections%202013%20-%202050.pdf#page=101 (Table A-6, diesel lower heating value)",
            "https://www.dcceew.gov.au/sites/default/files/documents/fferrou.pdf#page=11 (NPI ferroalloy manual, Table 4 on TEMCO and the mining factors)",
            "https://www.dcceew.gov.au/sites/default/files/documents/mining.pdf (NPI mining manual v3.1, section 5.2.1.2, Table 4 and Appendix A, sections 1.1.2, 1.1.6 and 1.1.18)",
            "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=P100RFZB.TXT (US EPA, AP-42 fine fraction for transfers and wind erosion)",
            "https://papers.acg.uwa.edu.au/d/802_7_Williams/7_Williams.pdf (Williams, mean base seepage for older full-scale rock piles)",
            "https://nepis.epa.gov/Exe/ZyPDF.cgi/P100K7Y4.PDF?Dockey=P100K7Y4.PDF#page=39 (US EPA, Volume IV, Appendix B, Table B-3, silicomanganese furnace slag filtrate)",
            "UVEK 2025 Australian mains water and Swiss diesel machinery.",
        ],
    }


_UNLINED_OPERATIONS = [
    "https://openjicareport.jica.go.jp/pdf/11841582_02.pdf#page=68 (Table 2.2.2-38, cover)",
    "https://doi.org/10.1016/j.wasman.2014.02.017 (Table 4, Gong waste handling and Caterpillar cover only)",
    "https://doi.org/10.2166/9781789063318_0001 (Table 1.3, unlined dump medians)",
    "https://doi.org/10.14445/23488352/IJCE-V12I3P114 (section 3.1, untreated volume and Table 3, phosphorus)",
]
_UNLINED_CLOSURE = [
    "https://asianpubs.org/index.php/ajchem/article/download/8738/8726/8770 (Ningbo Tables 1 and 4, site and leachate after closure)",
    "https://backend.orbit.dtu.dk/ws/files/130475520/ENV2009_145.pdf#page=40 (100-year drainage scenarios)",
]


def _burial_operations(covered):
    """Spread the waste and daily soil cover at the compacted site."""
    return [
        material("Excavation, hydraulic digger, average", covered * 4.5 / 45_300, "CH", "cubic meter"),
        material(
            "Diesel, burned in building machine, average",
            covered * (0.218 + 0.540 + 0.185 + 0.232 * 4.5 / 45.3) * 43 / 1000,
            "CH",
            "megajoule",
        ),
    ]


def _unlined_site(covered, dumped=0):
    """Allocate land and untreated leachate by mass placed on each type of site."""
    buried = covered + dumped
    # Raw leachate at unlined sites. Vinti et al. dump medians in mg/L, supplemented by Chimpu P.
    leachate = {
        "COD, Chemical Oxygen Demand": 10_700,
        "BOD5, Biological Oxygen Demand": 1335,
        "Ammonium": 986.5 * 18 / 14,
        "Phosphorus": 2.15,
        "Arsenic ion": 0.24,
        "Cadmium II": 0.11,
        "Chromium III": 0.37,
        "Copper ion": 0.35,
        "Iron ion": 11.08,
        "Mercury II": 0.20,
        "Manganese II": 0.52,
        "Nickel II": 0.55,
        "Lead II": 0.29,
        "Zinc II": 0.75,
    }
    # Delhi active dumps, site-life footprint at the published throughput. Ningbo survey, Table 1.
    dump_land = (26.22 + 29.62 + 22.89) * 10_000 / ((3200 + 2100 + 1200) * 365 * 1000)
    dump_area = (26.22 + 29.62 + 22.89) * 10_000 / ((3200 * 12 + 2100 * 24 + 1200 * 11) * 365 * 1000)
    covered_land = 9956 / (41 * 365 * 1000)
    covered_area = covered_land / 10
    area = dumped * dump_area + covered * covered_area
    land = dumped * dump_land + covered * covered_land
    # A 100-year screen. Represent years 1–10 by the operating discharge. After that use closed sites,
    # including only measured species. No liner, gas recovery or leachate treatment in either route.
    drainage = dumped * dump_area * (30 * 450 + 60 * 400) + covered * covered_area * (30 * 200 + 60 * 180)
    post_closure = {
        "COD, Chemical Oxygen Demand": 167.4,
        "Ammonium": 76.1 * 18 / 14,
        "Phosphorus": 3.3,
        "Chromium III": 0.0811,
        "Copper ion": 0.1063,
        "Zinc II": 0.4751,
        "Cadmium II": 0.0034,
        "Lead II": 0.0492,
        "Nickel II": 0.0409,
    }
    water = {
        name: (buried * 0.4 * value + drainage * post_closure.get(name, 0)) * 1e-6 for name, value in leachate.items()
    }
    return [
        *(release(name, value, ("water", "ground-")) for name, value in water.items()),
        release("Occupation, dump site", land, ("natural resource", "land"), "square meter-year"),
        release("Transformation, to dump site", area, ("natural resource", "land"), "square meter"),
        release("Transformation, from unspecified", area, ("natural resource", "land"), "square meter"),
    ]


COTTON_BURIAL = "clic-francini-cotton-burial"


def _cotton_burial():
    """One kg of cotton at a compacted, soil-covered site with no collection of gas or leachate."""
    # Charania II-5: moisture and dry cellulose fraction in dyed fabric. Count only cellulose carbon.
    carbon = (1 - 0.084) * 0.854 * 72 / 162
    # IPCC 2019: anaerobic placement, textile DOCf, dry temperate decay over 100 years.
    decomposed = carbon * 0.5 * (1 - exp(-0.04 * 100))
    return {
        "name": "Treatment of cotton textile at an unlined, soil-covered landfill",
        "reference product": "cotton disposal at an unsanitary landfill",
        "location": "RoW",
        "unit": "kilogram",
        "inputs": [
            *_burial_operations(1),
            release("Methane, non-fossil", decomposed * 0.5 * 16 / 12, ("air",)),
            release("Carbon dioxide, non-fossil", decomposed * 0.5 * 44 / 12, ("air",)),
            *_unlined_site(1),
        ],
        "rationale": (
            "Use dyed cotton for the coat and its fibre losses. The site compacts and covers waste, without "
            "a liner, gas recovery or leachate treatment. Model cellulose decay for 100 years with equal "
            "gas volumes, no oxidation credit and no storage credit. Charge land, operating equipment and "
            "untreated drainage per kg deposited. Dissolved metals represent a share of mixed site drainage. "
            "The actual climate, site, fibre moisture and leaching after 100 years are unknown. Haulage is separate."
        ),
        "evidence": [
            "https://zenodo.org/records/17348137 (Francini et al., Table A4, 100% cotton and burial)",
            "https://repository.lib.ncsu.edu/server/api/core/bitstreams/c6371e39-e3c0-4d0d-abd3-907a2065da18/content#page=33 "
            "(Charania, Tables II-5 and II-6, dyed cotton composition and methane yield check)",
            "https://www.ipcc-nggip.iges.or.jp/public/2019rf/pdf/5_Volume5/19R_V5_3_Ch03_SWDS.pdf "
            "(Chapter 3, Tables 3.0–3.3 and first-order decay, controlled placement, no recovery)",
            "UVEK 2025 excavation and diesel machinery, Swiss operating proxies",
            *_UNLINED_OPERATIONS,
            *_UNLINED_CLOSURE,
        ],
    }


_COLLECTION_DISTANCE = "https://documents1.worldbank.org/curated/en/194951468163153443/pdf/698740ESW0P0910au0SWM0Holistic02007.pdf (vehicle travel and open dump assumptions)"
_COLLECTED_RESIDUAL = tuple(share / 50 for share in (13, 21, 9, 7))


def _tungsten_waste_wood():
    """Collected natural wood for the untreated-wood market in the Chinese concentrate workbook."""
    covered, dumped, burned, incinerated = _COLLECTED_RESIDUAL
    # IPCC wet-climate wood decay over 100 years. Use the covered site and the mean of both dump depths.
    carbon = (covered + dumped * (0.4 + 0.8) / 2) * 0.43 * 0.1 * (1 - exp(-0.035 * 100))
    dry = 0.85 * burned
    # Uncovered wet and dry timber piles, mean g/kg dry fuel. Count named compounds only once.
    benzene = (757 + 115) / 2e6
    naphthalene = (17 + 4.4) / 2e6
    benzo = (1.7 + 0.16) / 2e6
    air = {
        "Carbon dioxide, non-fossil": carbon * 0.5 * 44 / 12 + dry * (1689 + 1785) / 2000,
        "Methane, non-fossil": carbon * 0.5 * 16 / 12 + dry * (5.7 + 1.1) / 2000,
        "Carbon monoxide, non-fossil": dry * (82 + 29) / 2000,
        "Particulate Matter, < 2.5 um": dry * (18 + 4.5) / 2000,
        "Benzene": dry * benzene,
        "NMVOC, non-methane volatile organic compounds": dry * ((4106 + 612) / 2e6 - benzene),
        "Naphthalene": dry * naphthalene,
        "Benzo(a)pyrene": dry * benzo,
        "PAH, polycyclic aromatic hydrocarbons": dry * ((88 + 15) / 2e6 - naphthalene - benzo),
        "Dioxins, measured as 2,3,7,8-tetrachlorodibenzo-p-dioxin": dry * (0.18 + 0.077) / 2e12,
        "Nitrogen oxides": burned * 0.00106,
        "Sulfur dioxide": burned * 0.000225,
        "Dinitrogen monoxide": dry * 0.00015,
    }
    # UVEK industrial hardwood and softwood chip furnaces, dry ash per dry kg.
    ash = dry * (0.00024 / 0.056689 + 0.00024 / 0.053312) / 2
    # Use only the mineral composition of UVEK pure wood ash. No spreading service or fertiliser credit.
    soil = {
        "Aluminium III": 0.0208,
        "Arsenic ion": 6.7e-6,
        "Cadmium II": 1.42e-5,
        "Calcium II": 0.284,
        "Chloride": 0.0032,
        "Chromium VI": 0.000195,
        "Cobalt II": 1.8e-5,
        "Copper ion": 0.000163,
        "Iron ion": 0.0228,
        "Lead II": 6.5e-5,
        "Magnesium": 0.0321,
        "Manganese II": 0.02,
        "Mercury II": 1e-7,
        "Molybdenum VI": 3.7e-6,
        "Nickel II": 5.52e-5,
        "Phosphorus": 0.0098,
        "Potassium I": 0.0545,
        "Silicon": 0.0826,
        "Sulfur": 0.0092,
        "Titanium ion": 0.00138,
        "Vanadium V": 3.95e-5,
        "Zinc II": 0.00166,
    }
    return {
        "name": "Collection and disposal of untreated wood from tungsten concentration",
        "reference product": "collected untreated wood for disposal",
        "location": "RoW",
        "unit": "kilogram",
        "inputs": [
            material("Transport, municipal waste collection, lorry 21t", 30 / 1000, "CH", "ton kilometer"),
            material("Disposal, wood untreated, 20% water, to municipal incineration", incinerated, "CH"),
            *_burial_operations(covered),
            *(release(name, value, ("air",)) for name, value in air.items()),
            *(release(name, value * ash, ("soil", "industrial")) for name, value in soil.items()),
            *_unlined_site(covered, dumped),
        ],
        "rationale": (
            "For CLIC 4982 only. Use the global collected residual mix for the archived untreated wood service. "
            "One 30 km collection trip, 26% covered unlined landfill, 42% dumping, 18% open burning and 14% "
            "incineration. Use wet-climate wood decay over 100 years with no gas recovery, oxidation or carbon "
            "storage credit. Shared drainage represents the disposal site. Use wood pile emissions and pure wood "
            "ash left at the site for the open fire. Actual routes, moisture, ash mobility and the reported "
            "quantity are uncertain. No sale, fuel substitution or link to particleboard manufacturing."
        ),
        "evidence": [
            "https://zenodo.org/records/15075067/files/W_LCIs_BW_Final_v2.xlsx (PR1_WC_CN, row 26)",
            "https://research.chalmers.se/publication/507067/file/507067_AdditionalFile_2aa9acca.pdf#page=28 "
            "(Furberg et al., Table S18, wood waste separately from iron, rock, sludge and gangue)",
            "https://doi.org/10.1038/s41467-021-27624-7 (Gómez-Sanabria et al., global collected waste, 2015)",
            "https://doi.org/10.22022/ECE/10-2021.17598 (GAINS EF, MSW_WOOD, NOx and SO2 for open burning)",
            "https://www.ipcc-nggip.iges.or.jp/public/2006gl/vol5.html (Tables 2.4 and 5.6, dry matter, carbon and N2O)",
            "https://www.ipcc-nggip.iges.or.jp/public/2019rf/pdf/5_Volume5/19R_V5_3_Ch03_SWDS.pdf "
            "(Tables 3.0 to 3.3, poorly degradable wood, unmanaged sites and moist tropical climate)",
            "https://doi.org/10.1177/0734242X231200742 (Table 1, wood decay and degradable carbon)",
            "https://doi.org/10.1016/j.atmosenv.2016.11.034 (Tables 3 to 5, uncovered wet and dry timber piles)",
            _COLLECTION_DISTANCE,
            *_UNLINED_OPERATIONS,
            *_UNLINED_CLOSURE,
            "UVEK 2025, Swiss municipal collection, natural wood incineration, earthworks, 300 kW industrial "
            "hardwood and softwood chip furnaces and direct mineral composition of pure wood ash on land.",
        ],
    }


def _wickerts_residual_waste():
    """Supply the reviewed municipal market in Wickerts Table S38 and RAWCLIC aluminium recycling."""
    # Retain only the four collected residual routes. The GAINS fire share includes dump fires.
    covered, dumped, burned, incinerated = _COLLECTED_RESIDUAL
    # GAINS 2015 waste composition, g/kg wet. Average the two open dump depths.
    dump_methane = dumped * (33.282 + 22.195) / 2000
    covered_methane = covered * 49.939 / 1000
    # Equal gas volumes before oxidation. Only the covered fraction oxidises methane in the cap.
    gas_co2 = (dump_methane + covered * (2 * 55.471 - 49.939) / 1000) * 44 / 16
    # IPCC dry matter and biogenic CO2 calculated for collected burning only.
    dry_burned = burned * 0.66903
    biogenic_fraction = 336.38 / (336.38 + 142.612)
    dioxins = "Dioxins, measured as 2,3,7,8-tetrachlorodibenzo-p-dioxin"
    # Speciate two of the organics inside the GAINS total.
    formaldehyde = dry_burned * 0.00233
    chloromethane = dry_burned * 0.000702
    air = {
        "Carbon dioxide, fossil": burned * 0.142612,
        "Carbon dioxide, non-fossil": gas_co2 + burned * 0.33638,
        "Methane, non-fossil": dump_methane + covered_methane + burned * 0.007675,
        "Dinitrogen monoxide": dry_burned * 0.00015,
        "Carbon monoxide, fossil": burned * 0.042 * (1 - biogenic_fraction),
        "Carbon monoxide, non-fossil": burned * 0.042 * biogenic_fraction,
        "Nitrogen oxides": burned * 0.00106,
        "Sulfur dioxide": burned * 0.000225,
        "NMVOC, non-methane volatile organic compounds": burned * 0.00846 - formaldehyde - chloromethane,
        "Formaldehyde": formaldehyde,
        "Chloromethane": chloromethane,
        "Hydrogen cyanide": dry_burned * 0.000432,
        "Particulate Matter, < 2.5 um": burned * 0.00874,
        "Hydrochloric acid": dry_burned * 0.00232,
        "Ammonia": dry_burned * 0.000761,
        dioxins: burned * 300e-12,
        "Mercury II": burned * 0.21e-6,
        "Lead II": burned * 0.03e-6,
        "Nickel II": burned * 0.405e-6,
        "Copper ion": burned * 0.06e-6,
        "Cadmium II": burned * 0.015e-6,
        "Chromium III": burned * 0.775e-6,
        "Zinc II": burned * 13.725e-6,
    }
    # Iskandar mixed waste, remove bulk metal and glass from mineral ash before applying dry analyses.
    ash = 0.076 - 0.025 - 0.015
    soil = {
        dioxins: 10e-12,
        "Aluminium III": ash * 0.034,
        "Iron ion": ash * 0.017,
        "Zinc II": ash * 142e-6,
        "Copper ion": ash * 369e-6,
        "Cadmium II": ash * 0.3e-6,
        "Titanium ion": ash * 742e-6,
        "Antimony ion": ash * 3e-6,
        "Chromium III": ash * 112e-6,
        "Cobalt II": ash * 12e-6,
        "Nickel II": ash * 41e-6,
        "Vanadium V": ash * 25e-6,
    }
    return {
        "name": "Treatment, mixed municipal waste, collected residual routes",
        "reference product": "mixed municipal waste treatment",
        "location": "GLO",
        "unit": "kilogram",
        "inputs": [
            material("Transport, municipal waste collection, lorry 21t", 30 / 1000, "CH", "ton kilometer"),
            material("Disposal, municipal solid waste, 22.9% water, to municipal incineration", incinerated, "CH"),
            *_burial_operations(covered),
            *(release(name, value, ("air",)) for name, value in air.items()),
            *(release(name, value * burned, ("soil", "industrial")) for name, value in soil.items()),
            *_unlined_site(covered, dumped),
        ],
        "rationale": (
            "Wickerts S38 and RAWCLIC aluminium recycling row 24 select mixed municipal waste. Keep the "
            "published CLIC mass. Model the selected service with public global collected-waste data, including "
            "26% covered landfill without capture, 42% open dump, 18% open burning and 14% incineration. "
            "Use UVEK for collection, machinery and municipal incineration. Use untreated leachate and landfill gas "
            "at both unlined sites. Count fires once, including mineral ash left on site. No recycling credit or aluminium "
            "precipitate. Treatment shares, metal releases, land and moisture are proxies. This reproduces the "
            "published markets only. The real industrial residues and receiving facilities remain uncertain. Leaching is "
            "screened over 100 years. Measured chloromethane from six burns drives ozone depletion and varies widely."
        ),
        "evidence": [
            "https://doi.org/10.1021/acssuschemeng.3c00141.s001 and https://doi.org/10.1021/acssuschemeng.4c01782.s001 (S3.13.5 and S38)",
            "https://zenodo.org/records/15075067/files/Al_LCIs_BW_Final_v2.xlsx (PR10_Al_CN_Recycling, row 24)",
            "https://doi.org/10.1038/s41467-021-27624-7 (2015 collected waste)",
            "https://doi.org/10.22022/ECE/10-2021.17598 (GAINS GLO 2015 ECLIPSE_V6b_CLE and EF)",
            "IPCC 2006 Guidelines, Vol. 2 Table 1.2 and Vol. 5 Chapters 2, 3 and 5 (diesel, dry matter, gases)",
            _COLLECTION_DISTANCE,
            *_UNLINED_OPERATIONS,
            "https://doi.org/10.5194/acp-16-11043-2016 (Table 3, mixed garbage gases)",
            "https://toolkit.pops.int/publish/Main/II_061_OpenBurning.html (6b, waste dump fires)",
            "https://aaqr.org/articles/aaqr-12-10-oa-0272.pdf#page=6 (Table 3, mixed waste metal ranges)",
            "https://www.jstage.jst.go.jp/article/emcr/2/0/2_20210017/_html (global mercury proxy)",
            "https://doi.org/10.12944/CWE.16.1.21 (Table 1, site area and throughput)",
            "https://www.env.go.jp/earth/coop/lowcarbon-asia/english/project/data/EN_MYS_2023_03.pdf#page=80 "
            "(Iskandar mixed waste, Tables 3-8, 3-10 and 3-11, composition and ash)",
            *_UNLINED_CLOSURE,
            "UVEK 2025, Swiss collection, average excavation and diesel machinery, mixed municipal waste incineration",
        ],
    }


def _xichang_water():
    # Sichuan assessment, Tables 2.3-1, 2.7.2-1 and 2.7.4-1. Row 69 is
    # water-treatment cake. Rows 67 and 68 are separate solid wastes.
    wet = 35_205_900 / (58 * (8_160 + 8_400) / 2)
    dry = wet * 0.60
    # Estimate make-up from the CaO equivalent in the dry residue.
    # Keep the stage I limestone purchase separate from this lime.
    lime = dry * 0.2648
    # Neutralisation, clarification and filtration, then cake pressing.
    power = 0.38 + 0.15 + 2.70 * dry / 1_000
    inputs = [
        material("Quicklime, milled, loose, at plant", lime, "CH"),
        material("Electricity, medium voltage, at grid", power, "CN", "kilowatt hour"),
        material("Wastewater treatment plant, class 4", 2.6582e-8, "CH", "unit"),
        material("Wastewater treatment plant, class 3", 5.6882e-9, "CH", "unit"),
        material(_ROAD, wet * 50 / 1_000, unit="ton kilometer"),
        material("Process-specific burdens, residual material landfill", wet, "CH"),
        material("Residual material landfill facility", wet / (1_750 * 300_000), "CH", "unit"),
    ]
    # Pangang CN104060093A, example 1, kg per kg of dry cake. Use
    # sulfate, phosphate and elemental metals. FOEN 2023 avgTKLF,
    # 393.79 mm/y and 17.69 °C, cumulative fractions at 100 and 60,000 y.
    assay = {
        "Calcium II": (0.1892507846, 0.0002201117433, 0.132067046),
        "Manganese II": (0.084, 2.655919239e-05, 0.01593551544),
        "Vanadium V": (0.001, 0.003798566864, 0.8980711079),
        "Phosphate": (0.001839671983, 0.0001590070142, 0.09540420852),
        "Iron ion": (0.0029, 8.794755355e-06, 0.005276853213),
        "Magnesium": (0.008985101104, 0.0002043928708, 0.1226357225),
        "Sulfate": (0.469213849, 0.03874267356, 1),
        "Chromium III": (0.0003, 0.00263950292, 0.7952151841),
        "Silicon": (0.008133128069, 0.002263259221, 1),
        "Aluminium III": (0.002699058454, 0.0004585711297, 0.2751426778),
        "Titanium ion": (0.00455505165, 0.0001114416271, 0.06686497625),
    }
    for name, (mass, early, total) in assay.items():
        inputs.append(release(name, dry * mass * early, ("water", "surface water")))
        inputs.append(release(name, dry * mass * (total - early), ("water", "ground-, long-term")))
    return {
        "name": "Neutralisation and reuse of vanadium precipitation wastewater, Xichang",
        "reference product": "treatment of calcium roasting wastewater for reuse",
        "location": "CN",
        "unit": "cubic meter",
        "inputs": inputs,
        "rationale": (
            "Keep the final stage volume in Zhang et al. Use Xichang's lime treatment, filtration, "
            "clarification and reuse. Allocate 35,205.9 t of water treatment cake over 58 m³/h and "
            "8,280 h per year. Assume 60% solids and use a Pangang gypsum residue analysis for lime "
            "demand and potential landfill releases. Use Swiss infrastructure, Chinese power and a "
            "50 km haul to residual landfill. The station loads, moisture, lime purity, actual haul and "
            "long-term losses are uncertain. Assume internal wash water. No river discharge of process "
            "water, freshwater credit, second tailings treatment or allocation to exhaust gas."
        ),
        "evidence": [
            "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923000630-mmc1.pdf (Zhang et al., S1 and Table S3)",
            "https://zenodo.org/records/15075067/files/V_LCIs_BW_Final_v1.xlsx (PR1 row 22)",
            "https://sthjt.sc.gov.cn/sthjt/c103939/2022/9/30/70b4670ddb8947cbb7d1501cb867dd4b/files/fb76264dcad647b5a5377414d06ed3ff.pdf#page=91 (Xichang, PDF pp. 61, 82–85, 91 row 69, 145, 172 and 238–239)",
            "https://www.pzhsteel.com.cn/oss/pgjt/2025-12-04/userfiles/%E6%94%80%E9%92%A2%E9%9B%86%E5%9B%A2%E8%A5%BF%E6%98%8C%E9%92%A2%E9%92%92%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%E7%AA%81%E5%8F%91%E7%8E%AF%E5%A2%83%E4%BA%8B%E4%BB%B6%E5%BA%94%E6%80%A5%E9%A2%84%E6%A1%88%EF%BC%88%E5%85%A8%E5%86%8C%EF%BC%89_1764821608910.pdf#page=217 (operator, risk assessment pp. 57–58 and 74, reuse and sludge landfill)",
            "https://patents.google.com/patent/CN104060093A/zh (Pangang, lime treatment and example 1 residue analysis)",
            "https://www.gtft.cn/cn/article/doi/10.7513/j.issn.1004-7638.2017.02.015 (Xichang field study, Tables 2 and 3)",
            "https://files.dnr.state.mn.us/input/environmentalreview/polymet/appendix_a.pdf#page=9 (gypsum filter cake solids)",
            "https://researchbriefings.files.parliament.uk/documents/RP99-10/RP99-10.pdf#page=28 (Wheal Jane lime treatment power)",
            "https://doi.org/10.1002/gch2.201600016 (in-plant pumping, mixing, flocculation, settling and gravity filtration)",
            "https://papers.acg.uwa.edu.au/d/2455_01_Chinchankar/01_Chinchankar.pdf#page=10 (Table 2, press per dry tonne)",
            _HONG + " (Hong et al., Figure 1b, Chinese disposal haul)",
            "https://www.doka.ch/WasteTools2023.zip (Municipal Incineration, Clim and avgTKLF, residual landfill)",
            "UVEK 2025, class 4 and 3 wastewater infrastructure per cubic metre, Swiss residual landfill and quicklime.",
        ],
    }


def _nickel_mill_tailings():
    # One kg in a settled impoundment. Lakefield measured 73.4% solids
    # and 2142.5 kg/m³ after settling the mill blend for 24 hours.
    # Use the UVEK convention for long-term storage, 70% and 2200 kg/m³.
    # Keep the native land flows and both groundwater periods. Scale
    # corresponding releases together by the change in elemental load.
    # Columns: dry g/t, reference mg/kg, UVEK kg through year 100 and later.
    # The original certificate (PDF p. 93) gives 170 g/t P. The summary
    # gives 470. Use the certificate and check the summary separately.
    assay = {
        "Aluminium III": (31000, 27800, 1.5191e-6, 0.00091066),
        "Barium II": (250, 460, 4.5566e-9, 2.7302e-6),
        "Cadmium II": (21, 7.16, 1.561e-8, 7.1422e-6),
        "Calcium II": (20000, 11900, 0.00015063, 0.011744),
        "Chromium VI": (72, 42.6, 3.8207e-9, 2.226e-6),
        "Cobalt II": (140, 18.6, 3.4362e-8, 1.8556e-5),
        "Copper ion": (1600, 277, 9.2931e-8, 5.5594e-5),
        "Iron ion": (370000, 45400, 4.3367e-6, 0.0025988),
        "Lead II": (140, 468, 9.143e-9, 5.4709e-6),
        "Magnesium": (10000, 7400, 4.2012e-5, 0.0073537),
        "Manganese II": (650, 875, 1.3929e-6, 0.00083455),
        "Nickel II": (5600, 22.8, 1.4902e-8, 8.925e-6),
        "Phosphate": (170, 493, 0.00059483, 0.00091564),
        "Sodium I": (12000, 1460, 9.8491e-6, 0.0014215),
        "Sulfate": (190000, 14600, 0.0055896, 0.038302),
        "Zinc II": (160, 791, 6.2854e-7, 0.00037661),
        # Onaping 2024 reported concentrations fill gaps in the mill assay.
        # These are deposits, never field discharges or leaching rates.
        "Arsenic ion": (3, 284, 1.8911e-8, 1.1114e-5),
        "Selenium IV": (15.5, 6.81, 1.7366e-8, 5.3227e-6),
        "Vanadium V": (180, 57, 5.3474e-9, 3.1147e-6),
        # Half the analytical detection limits for censored values.
        "Antimony ion": (10, 79.2, 6.0972e-9, 3.566e-6),
        "Beryllium II": (0.5, 1.45, 4.1095e-9, 1.4486e-6),
        "Molybdenum VI": (25, 7.02, 1.6157e-7, 6.8622e-6),
        "Tin ion": (10, 11.6, 1.0728e-8, 6.4311e-6),
    }
    # Proxy unmeasured elements with the remaining UVEK solids. Their
    # proportion falls because the mill blend is rich in iron and sulfur.
    releases = {
        "Boron": (2.7228e-5, 0.00028313),
        "Bromine": (4.4703e-10, 1.5752e-7),
        "Chloride": (3.9052e-9, 1.3761e-6),
        "Fluoride": (1.6137e-6, 0.00056864),
        "Mercury II": (2.7927e-11, 1.6729e-8),
        "Nitrate": (1.3034e-5, 8.9315e-5),
        "Potassium I": (9.0406e-6, 0.0041394),
        "Scandium": (8.0514e-9, 2.5301e-6),
        "Silicon": (1.4071e-6, 0.00084271),
        "Silver I": (6.5878e-10, 3.9453e-7),
        "Strontium II": (5.872e-7, 0.00011138),
        "Thallium I": (1.1078e-9, 6.6422e-7),
        "Titanium ion": (8.4103e-9, 5.0397e-6),
        "Tungsten": (1.3969e-7, 9.6124e-6),
    }
    remainder = 0.70 * (1e6 - sum(row[0] for row in assay.values()))
    reference_remainder = 700000 - sum(row[1] for row in assay.values())
    scale = remainder / reference_remainder
    releases = {name: (first * scale, later * scale) for name, (first, later) in releases.items()}
    for name, (dry, reference, first, later) in assay.items():
        # Rounded reference concentrations must never release more
        # than the mass deposited. Compare ions on an elemental basis.
        factor = {"Sulfate": 96.06 / 32.06, "Phosphate": 94.97 / 30.974}.get(name, 1)
        ratio = 0.70 * dry / max(reference, 1e6 * (first + later) / factor)
        releases[name] = (first * ratio, later * ratio)
    land = ("natural resource", "land")
    inputs = [
        release("Occupation, dump site", 0.0011818, land, "square meter-year"),
        release("Transformation, from unknown", 9.0909e-6, land, "square meter"),
        release("Transformation, to dump site", 9.0909e-6, land, "square meter"),
    ]
    for name, (first, later) in releases.items():
        inputs.append(release(name, first, ("water", "ground-")))
        inputs.append(release(name, later, ("water", "ground-, long-term")))
    return {
        "name": "Disposal of sulfidic nickel mill tailings, Strathcona blend, settled impoundment",
        "reference product": "disposal of sulfidic nickel mill tailings",
        "location": "CA",
        "unit": "kilogram",
        "inputs": inputs,
        "rationale": (
            "One kg of settled waste at deposition. Use the Strathcona mill blend of pyrrhotite tailings and "
            "slimes, excluding sand for mine fill. Apply the UVEK land and leaching model once. Replace the "
            "mixed-ore composition where data permit. Scale other elements with the remaining solids. Preserve the early and later groundwater pathways and "
            "native chemical forms. No pumping, mill operation or second disposal service. This Canadian proxy "
            "estimates potential releases. Actual moisture, site chemistry, cover and long-term leakage are unknown."
        ),
        "evidence": [
            "https://mend-nedem.org/wp-content/uploads/PCA-1.pdf (Strathcona, pp. 2, 12, 20, Table 2, "
            "PDF pp. 93–94, original assays of the blend, and p. 115, settled density and solids)",
            "https://pollution-waste.canada.ca/sradapi/v2/npri/Details/ReportPdf?language=4105&npriId=1233&reportYear=2024 "
            "(Onaping tailings concentrations, arsenic, selenium and vanadium, assumed on solids)",
            "UVEK 2025, Disposal, sulfidic tailings, off-site, GLO, 37 early and 37 later groundwater flows "
            "and three land flows. Apply the original global mobility and speciation assumptions.",
            "https://www.doka.ch/SulfidicTailingsDisposalDoka.pdf (FOEN model, sections 2.3–3, Tables 3.1, 3.3 and "
            "4.5, settled water, reference composition, release fractions and land)",
            "https://www.doka.ch/04_TailingsDoka2018.pdf (sections 3.3.2 and 4, deposited mass and waste composition)",
        ],
    }


def _graphite_calcium_sludge():
    # Engels Table 7, kg per kg of sludge as shipped. Leiyang Table 2-8
    # and p. 87 give F capture and dry precipitate per kg of captured F.
    fluorine = 180 * 18.998 / 20.006 * (717.243 / 718.96) / 917
    calcium_per_f = 40.078 / (2 * 18.998)
    dry = fluorine * (1_591.036 / 717.243)
    other = dry - fluorine * (1 + calcium_per_f)
    # Liu et al. Fig. 1c, rounded elemental fractions. Strip out the
    # sample's own CaF2 before using its remaining matrix for other solids.
    sample = {
        "Ca": 0.42 - 0.07 * calcium_per_f,
        "Si": 0.07,
        "Fe": 0.05,
        "Al": 0.029,
        "Mg": 0.014,
        "Cl": 0.005,
        "S": 0.005,
        "K": 0.005,
        "Na": 0.003,
        "Ti": 0.0028,
        "P": 0.0015,
        "Sr": 0.00045,
        "Mn": 0.00045,
        "Cr": 0.00028,
        "Zn": 0.00012,
    }
    matrix = other / (1 - 0.07 * (1 + calcium_per_f))
    assay = {element: share * matrix for element, share in sample.items()}
    assay["F"] = fluorine
    assay["Ca"] += fluorine * calcium_per_f
    return {
        "name": "Landfill of calcium sludge from graphite purification",
        "reference product": "disposal of calcium sludge from graphite purification",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [*_residual_inputs(), *_landfill_releases(assay, "wet")],
        "rationale": (
            "CLIC 4556 sends 917 kg of calcium sludge to landfill per tonne of purified graphite. "
            "Its petroleum refinery label would give the wrong waste and leachate. Start at the gate. "
            "Keep lime, water treatment and the 3 km haul separate. Use the published HF dose on an active "
            "basis and the Leiyang graphite design's fluoride capture and dry precipitate per kg of fluorine. "
            "Model calcium fluoride plus smaller precipitates using Liu's graphite sludge for the latter. "
            "Use Swiss UVEK residual landfill operations and capacity per kg received without added binder. "
            "Use the FOEN wet climate model for China, with surface water releases over 100 years and "
            "groundwater releases thereafter through year 60,000. This is a medium-confidence disposal "
            "route. The actual acid strength, moisture, minor elements, conditioning and leaching are uncertain. "
            "No recovery or avoided production is credited."
        ),
        "evidence": [
            "https://ars.els-cdn.com/content/image/1-s2.0-S0959652622001172-mmc1.docx (Engels et al., Table 7, HF, CaO, sludge landfill and separate freight)",
            "https://www.leiyang.gov.cn/DFS/file/2023/05/29/20230529085820647xeu4g2.pdf#page=39 (Huilong graphite project, Table 2-8, Fig. 2-1 and printed p. 87, fluoride balance and dry sludge, excluding its recovery route)",
            "https://doi.org/10.1007/s11356-022-24298-6 (Liu et al., Fig. 1c, graphite purification sludge, minor element proxy only)",
            "https://www.doka.ch/WasteDisposalMixDoka2018.pdf#page=21 (Table 4.1 and Appendix A, Chinese climate class)",
            "https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf#page=24 (FOEN, sections 4 and 5, optional binder and leachate pathways)",
            "https://www.doka.ch/WasteTools2023.zip (2023 Central Repository site U, Municipal Incineration, Clim, avgTKLF and residual landfill)",
            "UVEK 2025, residual material landfill operations and facility capacity in Switzerland.",
        ],
    }


def _ronnskar_lime_sludge():
    # The smelter reports dry solids. Trucks move sludge at 15% solids.
    # The cell volume reflects the denser, settled sludge at 30% solids.
    hauled = 1 / 0.15
    volume = 1 / (0.30 * 1_700)
    inputs = [
        material("Excavation, hydraulic digger, average", hauled / 1_000, "CH", "cubic meter"),
        material(_ROAD, hauled / 1_000, unit="ton kilometer"),
        material("Process-specific burdens, residual material landfill", hauled, "CH"),
        material("Residual material landfill facility", volume / 300_000, "CH", "unit"),
    ]
    # kg per dry kg, then cumulative fractions at 100 and 60,000 years.
    # FOEN avgTKLF, Stage B geometry, 50 then 286.38 mm/y of percolation.
    # Use measured sulfate once. Se uses the settled residual waste proxy.
    assay = {
        "Calcium II": (0.23, 0.000113446023, 0.389442657),
        "Sulfate": (0.174, 0.0199680498, 1),
        "Sodium I": (0.07, 0.101705429, 1),
        "Fluoride": (0.07, 0.000407233195, 0.752971933),
        "Magnesium": (0.035, 0.000105344486, 0.361631331),
        "Chloride": (0.032, 0.0133339921, 1),
        "Iron ion": (0.031, 4.53283412e-06, 0.0155605187),
        "Zinc II": (0.0074, 6.80600018e-06, 0.0233639463),
        "Nickel II": (0.0014, 0.000193649449, 0.664768616),
        "Antimony ion": (0.0009, 0.0224641615, 1),
        "Copper ion": (0.0003, 3.48327372e-05, 0.119575401),
        "Arsenic ion": (0.0005, 0.00250782062, 0.999819499),
        "Lead II": (0.00011, 3.2117881e-06, 0.011025572),
        "Cadmium II": (3e-05, 1.05858479e-05, 0.0363395791),
        "Mercury II": (1.8e-05, 5.78738183e-05, 0.19867187),
        "Tin ion": (0.002, 7.54383847e-06, 0.025896831),
        "Selenium IV": (1.010237862e-05, 0.0224641615, 1),
    }
    for name, (mass, early, total) in assay.items():
        inputs.append(release(name, mass * early, ("water", "surface water")))
        inputs.append(release(name, mass * (total - early), ("water", "ground-, long-term")))
    return {
        "name": "Collection and disposal of lime sludge from Rönnskär water treatment, Deponi 16",
        "reference product": "lime sludge from final water treatment, dry mass",
        "location": "SE",
        "unit": "kilogram",
        "inputs": inputs,
        "rationale": (
            "Start at the settling pond after water treatment. Model one reported kg as dry solids, following "
            "the operator's reporting convention. Excavate 6.67 kg wet sludge at about one tonne per cubic "
            "metre, haul it 1 km on site and place it in Stage B. Size the cell for 1.96 litres after settling. "
            "Use Swiss UVEK equipment and residual landfill operations and European freight. No cement, "
            "incineration, extra wastewater treatment or recovery credit. Apply the FOEN landfill model to "
            "the 2018 assay. Take half the tin reporting limit and use the residual landfill mean for selenium. "
            "Count releases to surface water for 100 years and then to groundwater through year 60,000. "
            "The mass basis, haul, permeability, selenium and releases are estimates. Preserve the original "
            "quantity despite a possible unit error in the study's waste table."
        ),
        "evidence": [
            "https://doi.org/10.1007/s11367-021-02018-5 (Sanjuan-Delmás et al., SM-B rows 8–14 and 38, water emissions and lime sludge)",
            "https://zenodo.org/records/15075067 (RAWCLIC Rönnskär workbooks, row 109, refinery sludge proxy)",
            "https://www.ebhportalen.se/wp-content/uploads/Ronnskarsverken-M-7429-13-inkl.-MD.pdf#page=87 (M 1012-09, sections 4.2.6.2 and 7.3.6.2, dry mass, cell volumes and area)",
            "https://www.boliden.com/48e727/globalassets/operations/smelters/ronnskar/info-narboende/samradsunderlag-deponi-16_boliden-ronnskar-220119.pdf#page=16 (Boliden, sections 4.1 and 6.3–6.6, excavation, Figure 10, covered trucks and drainage)",
            "https://www.naturvardsverket.se/497b3b/contentassets/781859e933a341fab467a6212408a590/240418/2023-08-31-mmd-umea.pdf#page=14 (M 2347-22, Table 1, density, Stage B wells and pp. 47–48, moisture and dry reporting)",
            "https://www.riksdagen.se/sv/dokument-och-lagar/dokument/svensk-forfattningssamling/forordning-2001512-om-deponering-av-avfall_sfs-2001-512/ (section 31, historical non-hazardous landfill cover limit, scenario only)",
            "https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf#page=12 (FOEN, Table 3.1, sections 3.3 and 4, selenium, censored data, element transfer and time horizons)",
            "https://www.doka.ch/WasteTools2023.zip (Municipal Incineration 2023, Clim and avgTKLF, residual material landfill)",
            "https://www.doka.ch/WasteDisposalMixDoka2018.pdf#page=21 (Appendix A, Sweden, precipitation less actual evapotranspiration)",
            "https://www.boliden.com/48e738/globalassets/products-new/iron-sand/documents/samradsunderlag_gallande_deponi_for_jarnsand.pdf#page=24 (Figure 6-1, Skellefteå airport, about 3 degrees Celsius)",
            "UVEK 2025, excavator, lorry, residual material landfill operation and 300,000 cubic metre facility.",
        ],
    }


def _remelting_dross():
    # One kg of 2015 European skimmings. At steady state G kg of granules
    # circulate per kg of slag S. The charge contains 0.44 + 0.8 G S kg metal,
    # 0.56 + 0.1 G S kg other solids and 0.27 S kg salt (including granule salt).
    granules = 0.06 * 0.75 / 0.8
    oxide = 0.035 * (1 + 48 / 53.963)
    slag = (0.56 + 0.44 * oxide) / (1 - 0.27 - 0.06 - granules * (0.1 + 0.8 * oxide))
    metal = (0.44 + 0.8 * granules * slag) * (1 - 0.035) - 0.06 * slag
    # Boin & Bertram, external salt charge and crystallised salt returned.
    # Granules circulate separately. Never recover salt from the parent flux.
    fresh = (0.27 - 0.1 * granules) * slag * (1 - 609 / 625)

    # Use the European tilting furnace midpoint per kg of metal recovered.
    # Scale Erandio's gas, power and oxygen together. Scale the separate
    # recovery plant per kg of slag and captured fines, including recirculation.
    furnace = metal * 2.25 / (3.6 * (0.9215 + 0.078))
    gas = 3.6 * (0.9215 * furnace + 0.3756 * slag)
    treated = slag / 147_773_000
    # Subtract the matching UVEK gas combustion emissions from stack totals.
    # Model only Erandio NOx above combustion and Valladolid PM10 and NH3 net
    # of the second stage burner. Erandio HCl and HF are half reporting limits.
    return {
        "name": "Collection and recycling of European remelting dross, with salt slag recovery",
        "reference product": "remelting dross for metal and salt recovery",
        "location": "RER",
        "unit": "kilogram",
        "inputs": [
            material(
                "Transport, freight, lorry, diesel, 40t gross weight, fleet average, long haul",
                0.15 * (1 + metal),
                unit="ton kilometer",
            ),
            material("Sodium chloride, powder, at plant", fresh * 2 / 3),
            material("Potassium chloride, as K2O, at regional storehouse", fresh / 3 * 0.60),
            material("Oxygen, liquid, at plant", 0.14 * furnace),
            material("Quicklime, milled, loose, at plant", 0.00557 * metal, "CH"),
            material("Natural gas, burned in industrial furnace 1MW", gas, "CH", "megajoule"),
            {"recipe": "clic-european-medium-voltage-electricity", "amount": 0.078 * furnace + 0.0947 * slag},
            material("Diesel, burned in building machine, average", 0.077 * metal + 0.0324 * slag, "CH", "megajoule"),
            material("Tap water, water balance according to MoeK 2013, at user", 0.94 * metal + 1.0429 * slag, "ES"),
            material("Nitrogen, liquid, at plant", 0.00129 * slag),
            material("Sulphuric acid, liquid, at plant", 0.0256 * slag),
            release("Nitrogen oxides", (0.001081 - 0.9215 * 3.6 * 1.9e-5) * furnace),
            release("Hydrochloric acid", 0.028e-3 / 2 * metal + 9.16 * 36.46 / 35.45 * treated),
            release("Hydrogen fluoride", 0.002e-3 / 2 * metal),
            release("Particulate Matter, > 2.5 um and < 10um", 476.62 * treated - 0.3756 * 3.6 * 1e-7 * slag),
            release("Ammonia", 87.08 * treated - 0.3756 * 3.6 * 1e-9 * slag),
            release("Phosphine", 250.93 * treated),
        ],
        "rationale": (
            "Collect one kg of skimmings with 44% metal. Haul it 150 km to an integrated recycler and return "
            "the recovered metal over the same distance. Use a tilting rotary furnace, recover granules, wash "
            "the slag and captured solids, scrub the gas and crystallise the salt. Reuse granules and salt "
            "internally. Charge only replacement flux, two parts sodium chloride to one part commercial potassium "
            "chloride. Leave the original remelting flux and scrap charge intact. Pass on washed oxides and "
            "ammonium sulphate for industrial use. Assign no avoided production. The exact furnace, distance, "
            "feed salts, releases and treatment site are unknown. Spanish plant averages include other feeds."
        ),
        "evidence": [
            "https://european-aluminium.eu/wp-content/uploads/2023/01/European-Aluminium_Environmental-Profile-Report-2018_full-version.pdf#page=74 (sections 8.7–8.8 and Table 8-2)",
            "https://alustory.international-aluminium.org/wp-content/uploads/2022/03/aluminium_scrap_recy_1192024928.pdf#page=5 (Boin and Bertram, tilting furnace and Figures 4–6)",
            "https://emis.vito.be/sites/emis/files/study/BREF-non-ferrometaalindustrie_versie_2017.pdf#page=442 (sections 4.1.5, 4.2.5 and Tables 4.3, 4.28 and 4.29)",
            "https://images.befesa.com/media/2025/10/Environmental_Statement_Erandio_2024-68f8cd1e98cbc.pdf#page=32 (Befesa Erandio, sections 8.2–8.8)",
            "https://images.befesa.com/media/2025/10/DA_EMAS_2024_V3_FIRMADA_en-GB-68f2826023f0b.pdf#page=32 (Befesa Valladolid, Tables 1 and 28 and sections 6.1–6.4)",
            "https://doi.org/10.4028/www.scientific.net/MSF.630.27 (Koltun et al., 300 km round trip for external treatment)",
            "UVEK 2025, Swiss industrial natural gas furnace air emissions and European potassium chloride at 60% K2O.",
        ],
    }


def _cathode_residue(fluorinated):
    # Zhang et al., inventory_chemical. Treat the unretained 5% as solid.
    # Ion mass per kg of waste, then Swiss FOEN AE/AG fractions at 100 and 60,000 years.
    if fluorinated:
        product = "sodium vanadium fluorophosphate synthesis residue"
        phosphate = 0.138617255 / (0.138617255 + 0.05983314225)
        vanadium = phosphate * 50.9415 / 145.9129
        phosphorus = phosphate * 94.97 / 145.9129
        ions = {
            "Sodium I": ((1 - phosphate) * 22.99 / 41.988, 0.2993307573, 1),
            "Fluoride": ((1 - phosphate) * 18.998 / 41.988, 0.001349954697, 0.5553732105),
        }
        basis = (
            "Split the dry loss in the ratio of the coated phosphate and sodium fluoride charges. "
            "Use the ideal phosphate formula implicit in the workbook yield. Assume no loss to exhaust. "
        )
    else:
        product = "vanadium phosphate synthesis residue"
        scale = 0.05 / 0.023742571
        vanadium = scale * 0.09094 * 2 * 50.9415 / 181.88
        phosphorus = scale * 0.13206 * 94.97 / 132.06
        ions = {"Nitrate": (scale * 0.13206 * 2 * 62 / 132.06, 0.09576041951, 1)}
        basis = (
            "Assign five percent of the pentoxide and diammonium phosphate to the dry balance loss. "
            "Treat residual carbon black as solid carbon. Count mobile nitrogen as nitrate. "
        )
    ions["Vanadium V"] = (vanadium, 0.006484268922, 0.9798233618)
    ions["Phosphate"] = (phosphorus, 0.0002717961048, 0.1630776629)
    inputs = [material(_ROAD, 0.05, unit="ton kilometer"), *_residual_inputs(0.4, 0.6, "CH")]
    for name, (potential, early, total) in ions.items():
        inputs.append(release(name, potential * early, ("water", "surface water")))
        inputs.append(release(name, potential * (total - early), ("water", "ground-, long-term")))
    return {
        "name": f"Collection and treatment of {product}, cement solidification and residual landfill",
        "reference product": product,
        "location": "RER",
        "unit": "kilogram",
        "inputs": inputs,
        "rationale": (
            f"{basis}Collect one dry kg over 50 km. Use the Swiss residual landfill model for inorganic "
            "chemical waste. Include binder supply, mixing water, transport and disposal of hydrated cement "
            "separately from disposal of the residue. Use the feed balance for the residue composition and the "
            "FOEN Swiss site for early surface water and later groundwater releases. No incineration or metal "
            "credit. The coating fraction, residue assay, leaching and receiving site are unknown."
        ),
        "evidence": [
            "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx (Zhang et al., inventory_chemical H45 and rows 63–95)",
            "https://www.doka.ch/13_I_WasteTreatmentGeneral.pdf#page=31 (section 4.1.2, residual landfill proxy for inorganic solids)",
            "https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf#page=24 (FOEN, sections 4–4.3, conditioning and timing)",
            "https://www.doka.ch/WasteTools2023.zip (Central Repository 2023 site B, Municipal Incineration 2023 residual landfill, Clim and avgTKLF sheets)",
            _HAUL,
            "UVEK 2025, European freight and Swiss cement, tap water, hydrated binder disposal and residual landfill.",
        ],
    }


def _dry_chemical_residue():
    return {
        "name": "Collection and underground disposal of dry chemical residue",
        "reference product": "dry chemical residue for subsurface disposal",
        "location": "RER",
        "unit": "kilogram",
        "inputs": [
            material(_ROAD, 0.5, unit="ton kilometer"),
            material("Disposal, hazardous waste, 0% water, to underground deposit", 1, "DE"),
        ],
        "rationale": (
            "Use a German salt mine as a containment scenario for the dry solids and separately reported "
            "waste salt from the NaPBA process. Assume both are ready for deposit. Add the FOEN 500 km "
            "incoming haul once. UVEK includes packaging and storage. No drying, recovery credit or assumed "
            "leaching. The study gives no receiving site, moisture or analysis of the salt. This scenario "
            "does not establish hazardous status or site acceptance."
        ),
        "evidence": [
            "https://zenodo.org/records/4742246 (Peters et al., ESI-3 Inventory Tables E103–E108)",
            "https://www.kpluss.com/shared/.downloads/certificates/efb-kpluss-zielitz-en.pdf#page=1 (Zielitz underground deposit, permanent storage of solid salts including cyanide-bearing salts, 06 03 11 and 06 03 14)",
            "https://ec.europa.eu/environment/pdf/waste/landfill/annexes_a1.pdf#page=111 (Herfa-Neurode site review)",
            "https://www.doka.ch/13_I_WasteTreatmentGeneral.pdf#page=31 (section 4.1.4, underground disposal of dry solids)",
            _FOEN + "#page=20 (Table 4.4, haul to subsurface deposit)",
            "UVEK 2025, German dry hazardous waste deposit and European freight lorry.",
        ],
    }


def reviewed_landfill_recipes():
    """Return treatments per recorded unit, with collection only for market links."""
    recipes = {
        key: {
            "name": f"Treatment of {product}, with collection and lined landfill",
            "reference product": product,
            "location": "FR",
            "unit": "kilogram",
            "inputs": list(_inputs(share)),
            "rationale": (
                f"{basis} Use the French class 1 survey for conditioning, electricity, water, fuel and reagent haul. "
                "Leachate reused as mixing water is internal. Tap water bounds other water use including runoff. "
                "Follow the survey's cut-off for recovered binders and unspecified trace reagents. "
                "Use Swiss Portland cement and UVEK landfill operation and construction for the mass placed, "
                "including additives and mixing water. Use the Swiss 50 km road scenario for waste collection. "
                "Groundwater releases use the survey's class average through year 100 and for years 101–10,000. "
                "Count total chromium once, limiting Cr(VI) to that total. The study's crushed samples and assumed "
                "long-term liner failure may overstate releases. The actual receiver, haul, binder dose and "
                "waste-specific leaching are unknown."
            ),
            "evidence": [
                f"{_REPORT}#page=17 (FNADE and BIO Intelligence Service, 2002, Tables 5, 12 and 19–21, site and treatment inputs)",
                f"{_REPORT}#page=31 (Tables 15, 24 and 26, estimated releases below the clay barrier)",
                f"{_REPORT}#page=44 (Table 32 and section 9.1, separate scenarios, limits and cement per tonne)",
                _HAUL,
                "UVEK 2025, Swiss residual material landfill facility and operating modules, fuel input of the European 1 MW heavy oil furnace.",
            ],
        }
        for key, product, share, basis in (
            (
                SLUDGE,
                "industrial sludge for encapsulation",
                1,
                "Stabilise the full mass of sludge with a hydraulic binder before landfill.",
            ),
            (
                MINERAL,
                "hazardous mineral waste",
                _SHARE,
                "Use the 68.1% stabilisation share for industrial solids excluding soil and asbestos. Place the rest directly.",
            ),
        )
    }
    recipes.update(_sponge_landfills())
    recipes["clic-collected-smelter-carbon-mixture"] = {
        "name": "Collection and sanitary landfill of mixed carbon waste from aluminium smelting",
        "reference product": "mixed smelter carbon waste for landfill",
        "location": "GLO",
        "unit": "kilogram",
        "inputs": [
            material(_ROAD, 0.01, unit="ton kilometer"),
            material("Disposal, asphalt, 0.1% water, to sanitary landfill", 1, "CH"),
        ],
        "rationale": (
            "Use UVEK's landfill proxy for the smelter carbon category. The 6.8 kg per tonne in the Swiss "
            "liquid-metal model matches the European survey's carbon waste. The same proxy tracks anode "
            "carbon in the separate paste inventory. Use one kg per kg actually reported in electrolysis, "
            "plus 10 km by lorry. Exclude spent lining, scrubber sludge, recovery and fuel credits. "
            "Asphalt is a modelling proxy. The survey gives no composition for these mixtures. The landfill "
            "does not predict specific fluoride releases. Site, containment and distance remain uncertain."
        ),
        "evidence": [
            "https://international-aluminium.org/wp-content/uploads/2022/11/Appendix-A-2019-Life-Cycle-Inventory_v3-1.xlsx (South America and Europe, I91 and separate waste rows 77–93)",
            "https://pubs.usgs.gov/of/2010/1256/pdf/ofr2010-1256..pdf#page=35 (Figures 11 and 15, European smelter landfill by waste type, EAA 2008)",
            "https://www.dflca.ch/inventories/Hintergrund/Stolz_Frischknecht_2016-Oekobilanz-Aluminium-Bauprodukte_v1.0-Web.pdf#page=16 (Tables 3.3 and 3.5, anode and electrolysis disposal)",
            "https://european-aluminium.eu/wp-content/uploads/2022/10/environmental-profile-report-for-the-european-aluminium-industry.pdf#page=25 (Table 3-4, 9.6 kg carbon waste per tonne of anodes)",
            _FOEN + "#page=20 (Table 4.4, sanitary landfill and European lorry class)",
            "UVEK 2025, Aluminium, primary, liquid, at plant and Anode, aluminium electrolysis, RER. Swiss sanitary disposal proxy and European road freight.",
        ],
    }
    recipes["clic-european-remelting-dross-recycling"] = _remelting_dross()
    recipes["clic-collected-dry-chemical-residue"] = _dry_chemical_residue()
    recipes["clic-sib-phosphate-residue"] = _cathode_residue(False)
    recipes["clic-sib-fluorophosphate-residue"] = _cathode_residue(True)
    recipes["clic-xichang-water"] = _xichang_water()
    recipes["clic-nickel-mill-tailings"] = _nickel_mill_tailings()
    recipes["clic-graphite-calcium-sludge"] = _graphite_calcium_sludge()
    recipes["clic-ronnskar-lime-sludge"] = _ronnskar_lime_sludge()
    recipes[COTTON_BURIAL] = _cotton_burial()
    recipes["clic-wickerts-residual-waste"] = _wickerts_residual_waste()
    recipes["clic-tungsten-collected-wood"] = _tungsten_waste_wood()
    recipes["clic-tungsten-sewage-sludge"] = _tungsten_sewage_sludge()
    recipes["clic-foil-reagent-salt-disposal"] = _foil_pretreatment()
    recipes["clic-european-alumina-salt-cake-lined-disposal"] = _alumina_salt_cake()
    recipes["clic-north-american-electrolysis-scrubber-sludge-pond"] = _north_american_scrubber_pond()
    recipes["clic-bell-bay-silicomanganese-slag-stockpiling"] = _bell_bay_slag()
    recipes[UNDERGROUND] = _collected_underground_disposal()
    recipes["clic-tenke-oxide-residue"] = _tenke_oxide_residue()
    recipes["clic-arsenic-sulfide-rigid-landfill"] = _arsenic_sulfide_cell()
    recipes["clic-yangtze-copper-waste"] = _collected_copper_waste()
    recipes["clic-bat4ever-collected-sanitary-landfill"] = {
        "name": "Sanitary landfill for inert material, including collection, BAT4EVER scenario",
        "reference product": "sanitary landfill for inert material, including collection",
        "location": "RER",
        "unit": "kilogram",
        "inputs": [
            material("Disposal, inert material, 0% water, to sanitary landfill", 1, "CH"),
            material(_ROAD, 10 / 1_000, unit="ton kilometer"),
        ],
        "rationale": (
            "Reproduce BAT4EVER's generic landfill assumption for the mass of cells sent to landfill. "
            "The archived market supplies sanitary burial of inert material and collection. "
            "Use Swiss sanitary disposal with leachate handling and add the FOEN European lorry trip once. "
            "The landfill's own freight moves sludge. The Swiss site and standard distance are proxies. "
            "This scenario does not predict battery-specific leaching or describe actual disposal practice."
        ),
        "evidence": [
            "https://zenodo.org/records/12724732 (BAT4EVER, 11.EoL, rows 42, 58 and 74)",
            "https://cordis.europa.eu/project/id/957225/results (BAT4EVER D6.2, Table 2-2 and section 11.1)",
            _FOEN + "#page=20 (Table 4.4, 10 km to sanitary landfill, European lorry class in note 1)",
            "UVEK 2025, Swiss sanitary disposal of inert material and European 16–32 t road freight.",
        ],
    }
    recipes.update(_electric_steel_collection())
    recipes["clic-german-electric-steel-slag"] = _steel_slag_receipt(electric=True)
    recipes["clic-converter-slag-including-internal-recovery"] = _steel_slag_receipt(electric=False)
    recipes["clic-yangtze-zinc-kiln-slag"] = _yangtze_kiln_slag()
    recipes["clic-alluvial-septic-treatment"] = _alluvial_septic_treatment()
    recipes["clic-aitik-lime-sludge"] = _aitik_lime_sludge()
    recipes["clic-bandirma-borogypsum"] = _bandirma_borogypsum()
    recipes["clic-bigadic-colemanite-rejects"] = _bigadic_colemanite_rejects()
    recipes["clic-kirka-screened-clay-dump"] = _kirka_screen_rejects()
    recipes["clic-kirka-tincal-pond"] = _kirka_pond("tincal")
    for hydrate in ("pentahydrate", "decahydrate"):
        recipes[f"clic-kirka-borax-{hydrate}-pond"] = _kirka_pond(hydrate)
    recipes["clic-ferronickel-sludge-landfill"] = _ferronickel_sludge()
    recipes[SHANDONG] = _chinese_landfill()
    recipes[IRON_DUST] = _dust_landfill(True)
    recipes[LADLE_DUST] = _dust_landfill(False)
    recipes[MAPOCHS_DUST] = _mapochs_collection()
    for stage in ("anode", "electrolysis"):
        for climate in _CLIMATES:
            recipes[f"clic-{stage}-carbon-landfill-{climate}"] = _carbon_landfill(stage, climate)
    return recipes
