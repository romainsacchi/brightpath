"""Public models for CLIC purchases where mass or energy alone does not identify the service."""

from math import fsum, pi

if __package__:
    from scripts.clic_chemical_utilities import material, release
else:
    from clic_chemical_utilities import material, release


ENZYME = "bp-55a841faae9fa9c8"
POWER = "bp-023f7765de659691"
PROTEIN = "clic-us-cellulase-protein-at-hydrolysis"
FORMULATION = "clic-brazilian-cellulase-formulated-product"
DEXTROSE = "clic-maize-dextrose-dry-basis"
MINE_POWER = "clic-katanga-hydro-at-medium-voltage"
ORE = "clic-siasteragi-oxide-ore-storage"
SLUDGE = "clic-siasteragi-settled-process-solids"
PAD = "clic-siasteragi-lined-heap-capacity"
ARCHIVE = "https://zenodo.org/records/24278693"
FUEL_BOOK = (
    "https://github.com/polca/premise/blob/f02894b4e1ac01a76196f90662e9c91a59dde7b4/"
    "premise/data/additional_inventories/lci-biofuels.xlsx"
)
TASK_39 = (
    "https://www.ieabioenergy.com/wp-content/uploads/2020/11/"
    "Task-39-Phase-2.2-Ethanol-2G-Comparison-of-Biofuel-Life-Cycle-Analysis-Tools.pdf#page=27"
)
GREET = "https://www.energy.gov/documents/45zcf-greet-2026-09102026"
NREL = "https://www.energy.gov/sites/prod/files/2014/03/f14/47764.pdf"
WET_MILL = "https://doi.org/10.1021/acssuschemeng.4c09569 (Do et al., Table 1 and fuel efficiencies in Methods)"
STEEP = "clic-fermentation-corn-steep-liquor-50pc"
WATER = "Tap water, water balance according to MoeK 2013, at user"


def _model(name, product, location, inputs, rationale, evidence, unit="kilogram"):
    return {
        "name": name,
        "reference product": product,
        "unit": unit,
        "location": location,
        "inputs": inputs,
        "rationale": rationale,
        "evidence": evidence,
    }


def _endpoint(key, model):
    return {
        "target": {"recipe_ref": key},
        "factor": 1,
        "recipe": model,
        "reason": model["rationale"],
        "evidence": model["evidence"],
        "clear_shared_loss": True,
    }


def reviewed_dextrose():
    """Supply one dry kg of refined carbohydrate with milling and refining utilities."""
    return _model(
        "Dextrose from maize wet milling, dry equivalent, at plant",
        "dextrose, dry equivalent",
        "US",
        [
            material("Corn, at farm", 1 / 0.47, "US"),
            material("Heat, natural gas, at CHP power plant", 1.2 * 0.806, "US", "megajoule"),
            material("Heat, hard coal, at cogen, allocation exergy", 0.4 * 0.658, "US", "megajoule"),
            material("Electricity, low voltage, at grid", 0.3 / 3.6, "US", "kilowatt hour"),
            material(WATER, 0.3 * 3.785411784, "US"),
            material("Sulphuric acid, liquid, at plant", 0.0009),
            material("Sodium hydroxide, 50% in H2O, production mix, at plant", 0.0054),
            material("Hydrochloric acid, 30% in H2O, at plant", 0.0014),
            material("Ammonia, liquid, at regional storehouse", 0.0002),
            material("Calcium chloride, CaCl2, at plant", 0.00001),
        ],
        "US industrial wet milling with process-level allocation per dry kg dextrose. Convert gas and coal inputs "
        "to useful heat with the published efficiencies. Use US maize and utilities, with European chemical and "
        "US cogeneration heat proxies. Minor additives, induced land use and delivery are outside the estimate.",
        [WET_MILL, "UVEK 2025 US corn, process heat, electricity and tap water inventories."],
    )


def reviewed_us_protein():
    """Represent the integrated GREET demand per kg assayed protein supplied to hydrolysis."""
    # NREL Area 400 net demand. The dry dextrose and concentrated steep liquor are
    # additional purchases. The whole plant already reports net electricity.
    protein = 490
    part = 67 / protein / (1.4 + 2 + 0.3 + 0.4 + 0.92 + 0.2)
    return _model(
        "Cellulase protein in broth, integrated US ethanol, at hydrolysis",
        "cellulase protein in broth",
        "US",
        [
            {"recipe": DEXTROSE, "amount": 2418 / protein},
            {"recipe": STEEP, "amount": 164 / protein},
            material("Ammonia, liquid, at regional storehouse", 115 / protein),
            material("Sulphur dioxide, liquid, at plant", 16 / protein),
            material("Ammonium sulphate, as N, at regional storehouse", 1.4 * part * 28.014 / 132.14),
            material("Phosphoric acid, industrial grade, 85% in H2O, at plant", 2 * part * 97.994 / 136.086 / 0.85),
            material("Potassium hydroxide, at regional storage", 2 * part * 56.1056 / 136.086),
            material("Magnesium sulphate, at plant", 0.3 * part),
            material("Calcium chloride, CaCl2, at plant", 0.4 * part),
            material("Rape oil, at oil mill", 0.92 * part),
            release("Carbon dioxide, non-fossil", 2287 / protein, ("air",)),
        ],
        "One kilogram of assayed cellulase protein in on-site broth at hydrolysis. The US workbook uses "
        "106.73 g/US gallon before allocation, consistent with the separate GREET 1.33 g/MJ entry. "
        "The repeated 0.23 g/MJ comments refer to a different pathway. Keep the reviewed sorghum unit correction "
        "and each allocation once. Normalize the NREL A400 purchases and separate fermentation vent to the "
        "490 kg/h net protein demand. Count dry dextrose rather than syrup mass. Keep shared water, steam, "
        "wastewater and net power with the integrated plant. The vent represents additional purchased glucose "
        "carbon. The original feedstock balance and capture assumptions are unchanged. Phosphate precursors, "
        "rape oil, and regional supplies proxy minor inputs. Omit trace additives and product finishing. "
        "This model supports the specified protein dose only. Specific enzyme activity is unmeasured.",
        [
            ARCHIVE
            + " (US switchgrass, miscanthus, poplar and forage sorghum ethanol, reviewed allocations and capture variants)",
            FUEL_BOOK
            + " (GREET rows 53, 78, 104, 131, 158, 185, 486, 1030, 1055, 1080, 1107, 1134, 1161, 2234, 2254 and 2274)",
            TASK_39 + " (section 4.2.1, integrated GREET utilities, Tables 7 and 10)",
            "https://www.osti.gov/servlets/purl/1824336/ (Table 6, historical 85 US gallons/dry short ton)",
            "https://doi.org/10.1007/s10529-012-1057-6 (Dunn et al., Table 1, lower loading of 10 g/kg dry feed)",
            "https://doi.org/10.1002/bbb.1634 (Johnson, protein assay and loading per dry biomass)",
            GREET + " (GREET1_2025, Pretreatment H159 and Enzymes_Yeast X, protein versus formulated product in R)",
            NREL + " (section 3.4, Tables 18, 20, 30, 35 and 36, Appendix D, net protein and dry inputs)",
            WET_MILL,
        ],
    )


def reviewed_brazilian_formulation():
    """Represent purchased formulation separately from the US protein dose."""
    # GREET1_2025 Enzymes_Yeast R23:R42. Natural gas is fuel input.
    mj_per_kg = 1055.05585262 / 907.18474
    return _model(
        "Formulated cellulase for standalone straw ethanol, at plant",
        "formulated cellulase",
        "BR",
        [
            {"recipe": DEXTROSE, "amount": 1.26},
            {"recipe": STEEP, "amount": 0.18},
            material("Ammonia, liquid, at regional storehouse", 0.06),
            material("Glycerine, from rape oil, at esterification plant", 0.4, "CH"),
            material("Sodium chloride, powder, at plant", 0.2),
            material("Electricity, medium voltage, at grid", 3.44 * mj_per_kg / 3.6, "BR", "kilowatt hour"),
            material("Natural gas, burned in industrial furnace 1MWth", 1.93 * mj_per_kg, "CH", "megajoule"),
            release("Carbon dioxide, non-fossil", 1.26 * 2287 / 2418, ("air",)),
        ],
        "One kg of purchased commercial cellulase formulation for the Brazilian standalone straw cases. "
        "The workbook formulas and standalone VSB column use 0.85 g/MJ before allocation, including the row "
        "whose comment cites 0.23. Use GREET's off-site formulated product inventory with salt and glycerine. "
        "It has its own manufacturing energy. Use Brazilian electricity, a Swiss gas furnace, US dry dextrose, "
        "concentrated steep liquor and European additives as proxies. Scale the NREL biogenic vent by dextrose. "
        "Carrier water, process effluent, supplier distance and actual formulation are unknown. This purchase "
        "represents the reported generic product mass only. It cannot supply an assayed protein or activity dose.",
        [
            ARCHIVE + " (1561, 1562 and 1563, standalone purchase by product mass)",
            FUEL_BOOK + " (Pereira et al. 2019 rows 103 and 125 and Parameters B5, F97 and G97)",
            TASK_39 + " (Table 7 VSB column for standalone conversion and Table 10 for the separate integrated case)",
            GREET + " (GREET1_2025 Enzymes_Yeast R17:R42, formulated product, energy per short ton)",
            NREL + " (Appendix D, separate vent per dry glucose as a production proxy)",
            WET_MILL,
        ],
    )


# Hydro generation in the Katanga network. Each row contains 2022 MWh,
# mean flooded km², gross evaporated m³/kWh and nominal head in metres.
# Sites follow the GRanD crosswalk used in the separate 2022 rail model.
_KATANGA = {
    "Nseke": (1487461.23, 2.1121281676303503, 0.002298927974972049, 180),
    "Nzilo": (577376.47, 194.97011329899343, 0.545349176416328, 74.5),
    "Koni": (262355.84, 2.9783295708129907, 0.01886773432093856, 56),
    "Mwadingusha": (526605.2, 161.15720629307563, 0.519231366287306, 114),
}


def reviewed_mine_power():
    """Deliver one metered kWh to the four reviewed hydrometallurgical plants."""
    # Table 7 is one combined T&D loss relative to generation. Use the
    # native medium-voltage ratio only to size the upstream network service.
    # Do not multiply the aggregate loss by either of the native grid losses.
    gross = 1 / (1 - 0.21)
    high = 1.01478779501836
    total = fsum(row[0] for row in _KATANGA.values())
    area = gross * fsum(row[1] for row in _KATANGA.values()) * 1000 / total
    evaporation = gross * fsum(mwh * evap for mwh, _, evap, _ in _KATANGA.values()) / total
    volume = gross * fsum((0.025, 2.77, 0.028, 1.267)) * 1e6 / total
    turbine = gross * fsum(mwh * 3.6e6 / (1000 * 9.81 * head * 0.9) for mwh, _, _, head in _KATANGA.values()) / total
    # UVEK tropical reservoir operation. Scale surface emissions and related
    # land transformation with the regional area instead of the native water.
    area_factor = area / 0.018
    sf6 = 3.4e-13 * gross
    land = ("natural resource", "land")
    water = ("natural resource", "in water")
    return _model(
        "Hydroelectricity for Katanga copper and cobalt processing, medium voltage, at grid",
        "electricity, medium voltage",
        "CD",
        [
            material("Transmission network, electricity, medium voltage", 1.86e-8, "CH", "kilometer"),
            material("Transmission network, electricity, high voltage", high * 6.82e-9, "CH", "kilometer"),
            material("Sulphur hexafluoride, liquid, at plant", 1.1169e-7 + sf6),
            release("Sulfur hexafluoride", 1.1169e-7, ("air",)),
            release("Sulfur hexafluoride", sf6),
            release("Dinitrogen monoxide", high * 5e-6, ("air",)),
            release("Ozone", high * 4.5e-6, ("air",)),
            release("Heat, waste", 0.014519 + high * 0.088899, ("air",), "megajoule"),
            release("Heat, waste", 0.011879 + high * 0.0046789, ("soil",), "megajoule"),
            material("Reservoir hydropower plant", gross * 8.888888889e-14, "BR", "unit"),
            material("Lubricating oil, at plant", gross * 3.244e-8),
            release("Oils, unspecified", gross * 9.76e-9, ("soil", "industrial")),
            release("Oils, unspecified", gross * 2.268e-8, ("water", "surface water")),
            release("Energy, potential (in hydropower reservoir), converted", gross * 3.79, water, "megajoule"),
            release("Carbon dioxide, from soil or biomass stock", area_factor * 0.03085106322),
            release("Methane, non-fossil", area_factor * 0.000556068375),
            release("Water", evaporation, ("air",), "cubic meter"),
            release("Water, turbine use, unspecified natural origin", turbine, water, "cubic meter"),
            release("Water", turbine, ("water",), "cubic meter"),
            release("Volume occupied, reservoir", volume, water, "cubic meter-year"),
            release("Occupation, lake, artificial", area, land, "square meter-year"),
            release("Occupation, industrial area", gross * 0.00018, land, "square meter-year"),
            release("Transformation, from unknown", area / 150 + gross * 1.2e-6, land, "square meter"),
            release("Transformation, to industrial area", gross * 1.2e-6, land, "square meter"),
            release("Transformation, to unspecified", area / 150, land, "square meter"),
        ],
        "One kWh delivered at medium voltage. Respect each separately metered demand including electrowinning. "
        "Use the mine study's hydro supply and combined national 21% transmission and distribution loss scenario "
        "once per delivered kWh. Retain both African network stages, their voltage conversion, equipment and technical "
        "releases. Do not add the native loss multipliers or assume all national losses are dissipated heat. "
        "Use the four documented local storage stations as a representative hydro supply, with 2022 dispatch and "
        "regional water estimates. Meter-specific losses, the Inga interconnection share and historical dispatch "
        "are unknown. Estimate the equal turbine intake and return with 90% efficiency. Model gross evaporation "
        "separately. Use UVEK tropical infrastructure and operating factors scaled to local surface area for "
        "surface emissions. This is a mine supply scenario, unsuitable for national or railway power.",
        [
            ARCHIVE + " (3848 and 3851, copper and cobalt processing in the DRC)",
            "https://zenodo.org/records/15075067 (RAWCLIC PR2 cobalt and PR17 copper, including both copper demands)",
            "https://greet.anl.gov/files/update_cobalt (Dai et al. 2018, sections 2.3 and 2.5, Table 7 and Appendix D)",
            "https://minedocs.com/12/TenkeFungurume_TR_2014-07-21.pdf (sections 5.2.3 and 18.3, substation, mines and hydro plants)",
            "https://plan.gouv.cd/download/7845/?tmstv=1779351046&v=7846#page=66 (2022 Congolese plant dispatch)",
            "https://doi.org/10.5281/zenodo.14526360 (reservoir types and storage)",
            "https://doi.org/10.5281/zenodo.6042127 (GRanD 4044–4047, three gross evaporation estimates, 2007–2016)",
            "https://www.ivanhoemines.com/wp-content/uploads/20004kn20resupd200326rev0.pdf#page=427 (section 18.1.4.1, heads)",
            "https://fr.scribd.com/document/805232162/COURS-DE-PRODUCTION-1 (Nseke nominal head)",
            "https://esu-services.ch/fileadmin/download/publicLCI/flury-2012-hydroelectric-power-generation.pdf#page=45 (tropical operations)",
            "UVEK 2025 African high and medium voltage grid inventories and tropical reservoir equipment and operations.",
        ],
        "kilowatt hour",
    )


_COPPER_STUDY = "https://onlinelibrary.wiley.com/doi/pdfdirect/10.1002/ieam.4857"
_COPPER_EVIDENCE = [
    _COPPER_STUDY + "#page=3 (Shahraki et al., oxide ore and separate extraction and electrowinning solids)",
    _COPPER_STUDY + "#page=4 (Table 1, 190 tonnes of ore sludge and 5.76 kg of waste sludge per tonne cathode)",
    _COPPER_STUDY + "#page=7 (settling, liquid return and two storage footprints for three years)",
    "https://zenodo.org/records/15075067/files/Cu_LCIs_BW_Final_v2.xlsx (PR8_Cu_IR_Hydro, rows 17–21)",
    "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=1000434M.TXT (Lisbon Valley draft EIS, sections 2.2.4.2, "
    "heap closure, disposal of separated extraction solids and cell sludge on the leach pad)",
    "https://sigmageosynthetics.com/wp-content/uploads/2014/12/GRI-GM13-Technical-Data.pdf (sheet density threshold)",
]


def _storage_area(area):
    land = ("natural resource", "land")
    return [
        release("Transformation, from unknown", area, land, "square meter"),
        release("Transformation, to dump site", area, land, "square meter"),
        release("Occupation, dump site", 3 * area, land, "square meter-year"),
    ]


def reviewed_oxide_residues():
    """Account for the two Siasteragi storage footprints once per cathode system."""
    # Three years at the study's nominal 2,000 t/y of cathode. The two
    # diameters describe projected footprints. Neither determines dry mass.
    tonnes = 3 * 2000
    ore = 190_000 * tonnes
    solids = 5.76 * tonnes
    mine_area = pi * (165 / 2) ** 2 / ore
    pad_area = pi * (116 / 2) ** 2 / (ore + solids)
    # One 80-mil sheet over the pad. Do not apply the double channel liner
    # to the whole site. Model earthmoving of local clay and cover material.
    sheet = pad_area * 0.080 * 0.0254 * 940
    pad = _model(
        "Lined oxide heap, containment and cover, Siasteragi scenario",
        "lined heap storage capacity, as received",
        "IR",
        [
            material("Polyethylene, HDPE, granulate, at plant", sheet),
            material("Extrusion, plastic film", sheet),
            material("Excavation, hydraulic digger, average", pad_area * (1 + 3) * 0.3048, "CH", "cubic meter"),
            *_storage_area(pad_area),
        ],
        "Allocate the reported 116 m diameter heap footprint once by the combined as-reported load. Assume "
        "full occupation for the three-year assessment. Use Lisbon Valley as a containment design analogue "
        "with one 80 mil HDPE liner at 940 kg/m³, a foot of clay and a three-foot local cover scenario. "
        "Earthmoving represents placement. Native European material and excavation inventories proxy construction. "
        "The ore provides drainage material. No new ore purchase. The design, closure work and site utilisation "
        "are approximations. Piping, leak detection, long-term seepage and post-closure occupation are unknown. "
        "No claim of zero long-term metal release or site-specific toxicity is supported.",
        _COPPER_EVIDENCE,
    )
    bulk = _model(
        "Storage of oxide mine and spent heap material, Siasteragi",
        "storage of bulk oxide residue",
        "IR",
        [{"recipe": PAD, "amount": 1}, *_storage_area(mine_area)],
        "Per reported kg of bulk residue, keep the mine footprint of diameter 165 m separate from the shared "
        "116 m heap. Count one mass from Table 1 and distribute both footprints over the reported throughput. "
        "The mine-to-heap split is unreported. This is an area allocation for the combined process. Keep "
        "ore processing in the foreground. No off-site sulphidic flotation treatment or second ore mass.",
        _COPPER_EVIDENCE,
    )
    sludge = _model(
        "Placement of settled extraction and electrowinning solids on lined oxide heap, Siasteragi",
        "on-site containment of settled process sludge, as received",
        "IR",
        [{"recipe": PAD, "amount": 1}],
        "Receive one kg of reported settled process sludge after liquid separation. Preserve the reported "
        "as-received 5.76 kg per tonne of cathode. No inferred dry-solids fraction. The study shows settling "
        "and solution return. The Lisbon Valley design places separated extraction solids and cell sludge on "
        "the heap. Model co-placement in the lined pad with its own capacity share, conditional on the same "
        "buyer's distinct bulk oxide residue. Leave solution recovery and extraction energy with the foreground. "
        "No additional mineral tailings, hazardous incineration, displaced metal, or second liquid treatment. "
        "This is a contained storage scenario. The local final destination, metal speciation and moisture are "
        "unmeasured. It cannot describe a generic refinery sludge or long-term release inventory.",
        _COPPER_EVIDENCE,
    )
    return {PAD: pad, ORE: bulk, SLUDGE: sludge}


# Each 3.12 market supplies a single plant output without freight or loss.
# Keep the market and direct producer on the same kilogram and process boundary.
WATER_SOURCES = {
    "BR": ("bp-7431264e8037a627", "bp-9936a7c05d7b75ad"),
    "CA": ("bp-be3d5782d2d74037", "bp-c0c46fae6af082eb"),
    "CH": ("bp-9b6b68753c5e8cb5", "bp-434445dbe4cd53a3"),
    "CN": ("bp-2c87af773f68847e", "bp-25ea8fb003cf3f2d"),
    "DE": ("bp-b2ae35d1623aa77f", "bp-4bff414a06365157"),
    "ES": ("bp-6983448ac196d4e1", "bp-f367e882041a6d50"),
    "FR": ("bp-295a2857acc1f338", "bp-bf394155006e6eaa"),
    "GB": ("bp-c4181fc2830439b1", "bp-f2c11b24913480d8"),
    "IN": ("bp-a55991d52eed7e95", "bp-2a57a5b257806a8c"),
    "RU": ("bp-735f825c980b81f7", "bp-4f05e9a3e4ce7eb6"),
    "RoW": ("bp-c5ad7d30b2b18c4c", "bp-960ad9e9e01b179c"),
    "US": ("bp-fac4a1f43671b603", "bp-0026abaf873c52b7"),
    "ZA": ("bp-f15e4a6a029e8ddb", "bp-672db349118e0b57"),
}
CRUSHING_SOURCES = {
    "GLO": ("bp-fa6694540aee637f", "bp-acb935c5b7f088ec"),
    "RER": ("bp-98d34aa5afb3f58b",),
}


def reviewed_crushing(grid):
    """Add the HP400 SX drive energy to UVEK's per-kg machine and wear service."""
    return _model(
        "Rock crushing, including drive electricity",
        "rock crushing",
        grid,
        [
            material("Crushing, rock", 1),
            material("Electricity, medium voltage, at grid", 650 / (1000 * 907.18474), grid, "kilowatt hour"),
        ],
        "One kg of rock passes through the crusher. The UVEK HP400 SX service covers the machine, wear, "
        "lubrication and incoming freight. Add drive electricity once. The measured 1,625,000 kWh per "
        "5,000 hours at 500 short tons per hour gives 650 kWh per 1,000 short tons. Use the European "
        "grid for Europe and the global grid for RoW and the global service market. Keep extraction, "
        "other plant power, haulage and grinding separate. Hardness, size reduction, actual grid and "
        "throughput can differ. No site-specific dust or ore recovery estimate.",
        [
            "https://www.aceee.org/wp-content/uploads/proceedings-1980-2020/1999/SS99_Panel1_Paper47.pdf#page=5 "
            "(Nordberg HP400 SX, Table 2 and the normalized use phase on the next page)",
            "Direct review of 3.12 cut-off rock crushing, its two producers and UVEK 2025 Crushing, rock. "
            "Both producers include power. The European machine inventory has no drive electricity.",
        ],
    )


def reviewed_decarbonised_water(region):
    """Represent chemical decarbonisation per kg of industrial water leaving treatment."""
    grid = "GLO" if region == "RoW" else region
    # One mole of hydrated lime consumes one mole of calcium bicarbonate
    # and yields two moles of CaCO3. The design dose is in CaCO3 equivalents.
    equivalent_kg = 1.03 * 230e-6
    additional_lime = equivalent_kg * 74.093 / 100.087 - 2.06e-7
    wet_cake = 2 * equivalent_kg / 0.70
    # The native service includes the Table A.2 chemical freight and disposal.
    # Add freight on extra lime and collect the entire wet residue once.
    return _model(
        "Decarbonised water, lime treatment and residue management, at plant",
        "water, decarbonised",
        region,
        [
            material("Water, decarbonised, at plant", 1),
            material("Electricity, medium voltage, at grid", 350 / (1_000_000 * 3.785411784), grid, "kilowatt hour"),
            material("Lime, hydrated, packed, at plant", additional_lime, "CH"),
            material(
                "Disposal, decarbonising waste, 30% water, to residual material landfill", wet_cake - 5.55e-7, "CH"
            ),
            material(
                "Transport, freight, lorry, fleet average",
                (100 * additional_lime + 50 * wet_cake) / 1000,
                unit="ton kilometer",
            ),
            material("Transport, freight, rail", 600 * additional_lime / 1000, unit="ton kilometer"),
        ],
        "Supply one kg of industrial decarbonised water at the plant. The 3.12 market passes through its "
        "one local producer. Keep the European water inventory, including withdrawal, acid, iron salt and "
        "process effluent. Use 350 kWh per million US gallons of treatment alone on the national grid "
        "(global for RoW). Model a hard-water case with 230 mg/l as CaCO3 on 1.03 l of feed. Assume "
        "calcium bicarbonate removal with hydrated lime, two moles of precipitate per mole of lime, "
        "and a Swiss residual landfill at 70% dry solids. Deduct lime and disposal already present. "
        "Apply the native 100 km road and 600 km rail scenario to additional lime and 50 km road to the "
        "wet cake. The assumed hardness can strongly affect lime demand. Plant energy, actual solids and "
        "water scarcity are uncertain. No deionisation, distribution or treatment after customer use.",
        [
            "https://support.ecoinvent.org/water-supply (process water grades and decarbonisation function)",
            "https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Energy/"
            "Task12_Water_Footprint_PV.pdf#page=32 (IEA PVPS T12-11, Table A.2, water, chemicals, freight and waste)",
            "https://mn.gov/commerce-stat/pdfs/20210917_tap_wtp_e2market_study.pdf "
            "(Minnesota Department of Commerce, Table 10, treatment at three lime softening plants)",
            "https://cms2.revize.com/revize/mtpleasant/water/Joint%20Water%20Study%20Final%20Report%202019.pdf#page=34 "
            "(Joint Water Study, design lime dose as CaCO3. Only the dose is used.)",
            "https://www.lawa.de/media/grundlagen_beurteilung_waermebelastungen_gewaesser_teil_1_binnengewaesser_1977_1552306823.pdf#page=63 "
            "(LAWA section 3.2.2, lime treatment of cooling water and carbonate precipitation)",
            "https://www.doka.ch/13_I_WasteTreatmentGeneral.pdf#page=60 (Doka, carbonate waste at 30% moisture)",
            "https://www.bafu.admin.ch/dam/it/sd-web/t4ePrWF0xz9r/BAFU20XY%20LCI%20Data%20Quality%20Requirements%20DQRv2.1%20.pdf#page=20 "
            "(FOEN Table 4.4, road haul to residual material landfill)",
            "UVEK 2025 plant, lime, treatment residue and electricity references. The native plant lacks direct power.",
        ],
    )


def reviewed_industrial_endpoints():
    """Return supplier approvals shared by independent buyers of the exact 3.12 services."""
    approvals = {}
    for region, rule_ids in WATER_SOURCES.items():
        model = reviewed_decarbonised_water(region)
        for rule_id in rule_ids:
            approvals[rule_id] = _endpoint(f"decarbonised-water-treatment-{region.lower()}", model)
    for grid, rule_ids in CRUSHING_SOURCES.items():
        model = reviewed_crushing(grid)
        for rule_id in rule_ids:
            approvals[rule_id] = _endpoint(f"rock-crushing-with-power-{grid.lower()}", model)
    return approvals


_RESIN_PLANTS = {
    "HDPE": ("Polyethylene, HDPE, granulate, at plant", "polyethylene, high density, granulate"),
    "LDPE": ("Polyethylene, LDPE, granulate, at plant", "polyethylene, low density, granulate"),
    "PP": ("Polypropylene, granulate, at plant", "polypropylene, granulate"),
}

# The two input axes are resin grade and the representative distribution route.
# Each exact market buys one local grade. No recipe transports European product
# across an ocean solely because the native production proxy is European.
_RESIN_MARKETS = {
    "RER": {
        "HDPE": ("bp-8b0b137161accffe",),
        "LDPE": ("bp-34edf668d9203c6d",),
        "PP": ("bp-2e95468160171f94",),
    },
    "US": {
        "HDPE": ("bp-5d694fe15cea6b20",),
        "LDPE": ("bp-e6c0494c59f30a9a",),
        "PP": ("bp-35a32a80b9b0f7f2",),
    },
    "JP": {
        "HDPE": ("bp-79d5c94884fad96e", "bp-6cf0d4b822fe100a", "bp-43885bd65975b3ae"),
        "LDPE": ("bp-dc15e7975dcb2364", "bp-a4bc31958488c3a2"),
        "PP": ("bp-5cefe08656dc1f08", "bp-441edc9ec2eb8247"),
    },
    "GLO": {
        "HDPE": ("bp-95f6d31801263014",),
        "LDPE": ("bp-c0d7c6c294f74d24",),
        "PP": ("bp-c7a321dfc3d7235c", "bp-509f9817c34db38d", "bp-28feeb139604cb8e"),
    },
}


def _resin_freight(route):
    """Return freight per kg, assumptions and independent evidence for each scenario."""
    heavy = "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul"
    if route == "RER":
        return (
            [
                material(heavy, 0.13, unit="ton kilometer"),
                material("Transport, freight, rail", 0.24, unit="ton kilometer"),
                material("Transport, barge", 0.27, unit="ton kilometer"),
            ],
            "The JRC intra-European supplier-to-factory default for industrial inputs adds 130 km by heavy lorry, "
            "240 km by rail and 270 km by barge. Granules enter conversion before any packaging is formed.",
            ["https://publications.jrc.ec.europa.eu/repository/handle/JRC125046 (section 4.4.7.4, other products)"],
        )
    if route == "US":
        # US CFS Table A6 gives million ton-miles and thousand tons. The
        # mass units cancel. Divide by 1,000 for one kg and use half per mode.
        half_tkm = (66_488 / 103_657) * 1.609344 / 2
        return (
            [
                material(heavy, half_tkm, unit="ton kilometer"),
                material("Transport, freight, rail, diesel", half_tkm, "US", "ton kilometer"),
            ],
            "Use the mass-weighted US freight distance for primary plastics and rubber or sheets. Divide 66,488 "
            "million ton-miles by 103,657 thousand tons. Allocate equal freight work to road and US diesel rail "
            "as in the Franklin HDPE resin case. The broader commodity class, road fleet and use of the HDPE "
            "mode split for other resins are approximations.",
            [
                "https://www.bts.gov/sites/bts.dot.gov/files/pictures/2017%20CFS%20Final%20Data%20Report_0.pdf "
                "(2017 Commodity Flow Survey, Table A6, SCTG 241)",
                "https://p2infohouse.org/ref/47/46191.pdf (Franklin Associates, HDPE resin to filler, equal "
                "truck and rail ton-miles, mode split only)",
            ],
        )
    if route == "JP":
        return (
            [
                material(
                    "Transport, freight, lorry, diesel, 18t gross weight, 2006, EURO-IV, long haul",
                    0.5,
                    unit="ton kilometer",
                )
            ],
            "Use 500 km by road for domestic Asian delivery, following the Japanese plastic packaging rule "
            "for raw material procurement between manufacturing sites. Only the distance is transferred. The "
            "European lorry has its own payload and loading. Country, coastal shipping and rail shares differ.",
            ["https://www.cfp-japan.jp/common/pdf_permission/001334/PA-BC-03.pdf#page=19 (Annex D.1, domestic road)"],
        )
    if route == "GLO":
        return (
            [material(heavy, 0.68, unit="ton kilometer")],
            "Use 680 km by heavy lorry from pellet maker to converter. The CSIR case averages three South African "
            "destinations. Use it as a regional distribution scenario for Africa, Latin America and remaining "
            "markets. It estimates neither a global average nor local sea or rail shares. The fleet differs.",
            [
                "https://www.csir.co.za/sites/default/files/Documents/CSIR%20PS%20LCA%20report_Final_May%202023%20"
                "update.pdf#page=109 (Table 24, pellets to manufacturers)",
            ],
        )
    raise ValueError(f"Unknown granulate distribution scenario {route!r}.")


def reviewed_resin_markets():
    """Deliver unpacked virgin resin to a converter, preserving grade and mass."""
    decisions = {}
    for route, polymers in _RESIN_MARKETS.items():
        for grade, keys in polymers.items():
            plant, product = _RESIN_PLANTS[grade]
            freight, scenario, sources = _resin_freight(route)
            recipe = _model(
                f"{grade} granulate, delivered to converter",
                product,
                route,
                [material(plant, 1), *freight],
                f"Deliver one kg of virgin {grade} granulate. Each source market buys one kg of that grade "
                "and adds freight. Represent the producer with the European UVEK plant and model regional "
                "delivery once. " + scenario + " Production technology, feedstock and electricity mix vary. "
                "Exclude compounded grades, recycled feedstock, forming, use and treatment. Keep separately "
                "reviewed factory-gate orders on their own freight basis.",
                [
                    "https://plasticseurope.org/wp-content/uploads/2021/12/PlasticsEurope-Ecoprofiles-program-and-"
                    "methodology_V3.0.pdf#page=4 (unpacked resin leaving the production site)",
                    *sources,
                ],
            )
            for key in keys:
                decisions[key] = _endpoint(f"delivered-{grade.lower()}-granulate-{route.lower()}", recipe)
    return decisions


def reviewed_functional_endpoints():
    """Return 3.12 service endpoints, with buyer conditions enforced in the quality ledger."""
    enzyme = _endpoint(PROTEIN, reviewed_us_protein())
    enzyme["retired_recipe"] = "clic-cellulase-fermentation-preparation"
    return {
        ENZYME: enzyme,
        POWER: _endpoint(MINE_POWER, reviewed_mine_power()),
        **reviewed_industrial_endpoints(),
        **reviewed_resin_markets(),
    }


def reviewed_functional_helpers():
    """Return supporting processes and alternative service boundaries."""
    return {DEXTROSE: reviewed_dextrose(), FORMULATION: reviewed_brazilian_formulation(), **reviewed_oxide_residues()}
