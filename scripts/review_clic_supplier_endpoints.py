"""Author exact 3.12 supplier changes for the published CLIC inventories."""

import json

from brightpath import DATA_DIR
from brightpath.background.migration import UVEK_IMPORT_SOURCE
from brightpath.migrations.schema import intern_review, rule_identifier

if __package__:
    from scripts.archive_uvek_unreferenced_reviews import referenced_review_ids, refresh_forward_coverage
    from scripts.review_uvek_cutoff_stocks import stock_recipe, zero_supplier_binding
else:
    from archive_uvek_unreferenced_reviews import referenced_review_ids, refresh_forward_coverage
    from review_uvek_cutoff_stocks import stock_recipe, zero_supplier_binding

CLIC_24278693_SHA256 = "c25dd435fbfe8f1a34d7489ec9b23622663b9a7620aa8f0956d9656833f195a6"
# Previously reviewed foreground uses that need a different supplier or better evidence.
# See docs/workflows/ecoinvent-to-uvek.rst for the review findings.
CLIC_24278693_REUSE_EXCLUSIONS = {
    ("bp-ef673f7bc19f4581", 1388): (
        "The original FKM gasket inventory does not list these two wastes. Identify the two streams and "
        "confirm the treatment boundary for fluoropolymer manufacturing residues."
    ),
    **dict.fromkeys(
        (("bp-ef673f7bc19f4581", rid) for rid in (1825, 1826)),
        "The two allocation cases have the same waste quantity, which is absent from the published GREET "
        "refining table. Establish the shared waste stream and disposal route once for both cases.",
    ),
    ("bp-ef673f7bc19f4581", 4342): (
        "The North American aluminium quantity matches the IAI scrubber sludge row. Identify the sludge "
        "composition, moisture basis and receiving treatment before reusing generic incineration."
    ),
    ("bp-ef673f7bc19f4581", 4521): (
        "The Qinghai gold workbook lists a generic incineration row separately from landfill and wastewater. "
        "Establish what waste it covers and whether it includes cyanide-process residue needing special treatment."
    ),
    ("bp-ef673f7bc19f4581", 4991): (
        "The European tungsten workbook gives generic hazardous incineration as its sole waste exchange. "
        "Identify the residue and confirm the quantity basis and treatment for that stream."
    ),
    **dict.fromkeys(
        (
            ("bp-e5c0f91e3ad85dad", 4326),
            ("bp-d072bb271c449f54", 4335),
            ("bp-ffaef0670fe0ba5c", 4350),
        ),
        "The three RAWCLIC alumina workbooks use 40.6 MJ per cubic metre to reproduce IAI survey energy. "
        "The existing high-pressure gas suppliers cover the delivery function in all three regions. "
        "Resolve the gross or net basis of the shared IAI survey energy once for all three inventories.",
    ),
    ("bp-1d21220403ae07ee", 4803): (
        "The two Mountain Pass flotation rows reproduce the separate fluorosilicic-acid and flocculant doses in "
        "Marx et al., Table S9. Review those uses separately before extending the generic-chemical approval."
    ),
    ("bp-1d21220403ae07ee", 4804): (
        "The remaining Mountain Pass separation row reproduces the natural-gas dose in Marx et al., Table S12. "
        "Resolve the fuel reference and its energy basis. The separate chemical allowance has a scoped approval."
    ),
    ("bp-4a50212522570988", 4091): (
        "The original fingerprint sensor identifies a Chinese ingot supplier. The reviewed battery precedent "
        "is for European plant-gate supply."
    ),
    **dict.fromkeys(
        ((rule, 4714) for rule in (
            "bp-4a50212522570988", "bp-429da3042fec5ed3", "bp-e02d16ccfeda8765",
            "bp-f9aea52c716f45a3", "bp-7bb87cea8e133871", "bp-77caad1ae56bd18e",
        )),
        "The Colombian ferronickel recipe uses a different aluminium purchase. Establish the supply geography "
        "and delivery basis for this input before reusing the European plant-gate precedent.",
    ),
    **dict.fromkeys(
        (("bp-dc071fc3d9a52df4", rid) for rid in (3862, 3863)),
        "The copper inventory gives a negative sulfur dioxide exchange. The existing approval covers a positive "
        "liquid reagent purchase. The recorded recovery or credit needs its own review.",
    ),
    **dict.fromkeys(
        (("bp-e1c5c137f358792d", rid) for rid in (3707, 3708)),
        "ABB lists production in China and Romania for this frame. The receiving factory or production shares "
        "remain unclear, so the existing European ABS delivery scenario needs further evidence.",
    ),
    ("bp-4b5ffb9631a00fd6", 2664): (
        "The locomotive exchange points to the LFP market but its dose note describes the use of an NMC622 "
        "pack and a different capacity. Confirm the installed chemistry and pack basis before reusing the LFP pack."
    ),
    ("bp-d77c499a4733bd9a", 3640): (
        "The static mix specifies an NCA pack at about 199 Wh/kg. The native NCA cell is used in the PSI "
        "passenger-car pack at about 140 Wh/kg. A complete pack at the archived capacity per kilogram still needs evidence."
    ),
    ("bp-dd3e07b2dd28af80", 3650): (
        "The HOK filtration grades have about 300 m²/g surface area and 9% ash. "
        "This use needs evidence for a high-purity carbon carrier for palladium."
    ),
    ("bp-dd3e07b2dd28af80", 4602): (
        "The Indian steel workbook buys granular activated carbon and gives no end use. "
        "The current powdered sorbent approval is for flue-gas cleaning. Identify the use and the required "
        "sorbent form or establish an independent granular supplier."
    ),
    ("bp-12e7a5399b37ae6a", 4591): (
        "The coke workbook credits a negative sulfur exchange. The existing refinery coproduct approval covers "
        "positive elemental sulfur purchases. Establish the quality and quantity basis of the displaced product."
    ),
    **dict.fromkeys(
        (
            (rule, rid)
            for rule in ("bp-6e3f61d03dd09ea6", "bp-58981d0406fe685b")
            for rid in (1221, 1222, 1258, 1259)
        ),
        "Crenna's collector-foil tables use the spent-solvent market for the caustic and acid pretreatment "
        "residue. Establish the alkalinity, salt content and receiving treatment before reusing incineration.",
    ),
    **dict.fromkeys(
        ((rule, 1203) for rule in (
            "bp-bad5423fd503d150", "bp-36935fcb496acfd3", "bp-0460c70592f60770", "bp-1e572a24c4c85844",
            "bp-64d27d9b41870b7d", "bp-7664f1609c9684c2", "bp-302e3e90194d0d8e",
        )),
        "Wickerts et al., section S3.13.5 and Table S38 describe carbon-rich filter cake from battery leaching. "
        "The municipal waste proxy needs evidence that the receiving treatment accepts this industrial residue.",
    ),
    ("bp-1c1655bacef211d9", 4742): (
        "Sources for this ferroniobium route describe hydrated lime in concentration and lime flux in "
        "aluminothermic reduction. Identify the stage and chemical form of the archived purchase before reusing "
        "a limestone or quicklime decision."
    ),
    ("bp-1c1655bacef211d9", 4935): (
        "A related published silica-sand inventory selects packed milled lime at a different dose. Establish "
        "which lime form and supply apply to the archived US magnetic-separation route."
    ),
    ("bp-4a8d844635b7637e", 4627): (
        "The lead-concentrate workbook and archive both give a positive waste rubber exchange. Its magnitude is "
        "about 70% of the rubber purchase, matching the pattern of three related zinc concentrates that record a "
        "negative waste demand. Confirm the intended direction before applying the treatment mapping."
    ),
    ("bp-5c29c14c8825b76f", 4982): (
        "The tungsten concentrate workbook records 24.57 kg of untreated wood disposal per kilogram of "
        "concentrate alongside a separate particleboard input below 0.001 cubic metre. Confirm the origin "
        "and quantity basis of this waste stream before reusing a wood-treatment approval."
    ),
    ("bp-c7c88174c5f11ce8", 2156): (
        "The Swiss hypochlorite quantity follows a different scale from the seven comparable EPR materials. "
        "Confirm the active or solution mass basis before extending the French and European approval."
    ),
    **dict.fromkeys(
        (
            ("bp-e5c0f91e3ad85dad", 4326),
            ("bp-d072bb271c449f54", 4335),
            ("bp-ffaef0670fe0ba5c", 4350),
        ),
        "The global, Oceania and Russia/Other Europe alumina volumes all reproduce the IAI survey energy "
        "at 40.6 MJ per cubic metre. The published survey form and report leave gross or net unspecified. "
        "One confirmation covers all three before conversion to UVEK net megajoules.",
    ),
    **dict.fromkeys(
        (("bp-25dc5bf33df45b6a", rid) for rid in (4462, 4708)),
        "The shared Australian flash-smelting model uses hard coal as a fuel and reductant with 70% "
        "carbon on a dry basis. The native storage model gives no matching reductant grade.",
    ),
    **dict.fromkeys(
        (("bp-53c0adf7200922ad", rid) for rid in (4462, 4708)),
        "The remaining flash-furnace flux is nominal 54% silica by raw mass. The approved industrial "
        "silica sand covers the separate 99% converter flux. Identify a matching flux and its other constituents.",
    ),
    ("bp-c4d523bcaba06d16", 5006): (
        "The original study reports recovered iron slag as an output. The workbook buys the same mass as iron scrap."
    ),
    ("bp-1d21220403ae07ee", 5006): (
        "The original inventory has no matching 20.53 kg general chemical input. Verify the composition and basis of the workbook row."
    ),
    ("bp-aaad45c466e08242", 5006): (
        "The published doses are for two lime charges. Their quicklime or hydrated-lime basis remains unspecified."
    ),
    ("bp-aaad45c466e08242", 4731): "Bai et al. Table S6 specifies lime without the lime grade or hydration basis.",
    ("bp-529dc0b438712e04", 4731): (
        "Bai et al. reports coke by mass. The archive converts it to energy at an implied 18.6 MJ/kg. "
        "Confirm the heating-value convention before choosing the native factor."
    ),
    ("bp-3c10f9aaee8ffe42", 4731): (
        "Table S6 reports wastewater treatment and separate COD and ammonia releases. The receiving treatment and influent grade are unspecified."
    ),
    ("bp-aa056a9baa1ba455", 4731): (
        "Table S6 gives industrial hazardous waste mass without its composition, moisture or treatment route."
    ),
    ("bp-64d27d9b41870b7d", 4731): (
        "Table S6 gives municipal solid waste mass without identifying landfill or incineration."
    ),
    ("bp-ab66d17baa663f1c", 4678): (
        "The Bolzano study gives 0.70 kg of ferrosilicon per kg of magnesium. Even at complete silicon utilization, "
        "the reported dose needs at least 82.5% silicon if it is the sole reductant. Confirm the alloy grade and basis."
    ),
    ("bp-c4d523bcaba06d16", 4678): (
        "Cherubini et al. Table 2 gives the iron as a residue. The workbook records its mass as a scrap purchase."
    ),
    ("bp-82ca8cadae025cdb", 3978): "Thermal paste is a distinct functional material.",
    ("bp-82ca8cadae025cdb", 4107): "The SHIFT6m epoxy sourcing scenario must retain its distinct supplier.",
    ("bp-82ca8cadae025cdb", 4109): "The SHIFT6m epoxy sourcing scenario must retain its distinct supplier.",
    ("bp-0d8a6f1f99941aa5", 1412): (
        "Zhang et al.'s sinter inventory lists hard coal and petroleum coke separately. "
        "The hard coal needs a documented use and grade, including whether it is low-volatile fuel in the sinter bed."
    ),
    ("bp-0d8a6f1f99941aa5", 5012): "Pangang buys a washed coking-coal blend. The native market supplies steam coal.",
    ("bp-0d8a6f1f99941aa5", 4590): (
        "RAWCLIC iron workbook PR4_CrudeSteel_CN, row 103, confirms the coal purchase. "
        "The table does not specify its role in the coal production process or its grade."
    ),
    **dict.fromkeys(
        (("bp-0d8a6f1f99941aa5", rid) for rid in (4591, 4595)),
        "The workbook uses hard coal as a material charge for coke production. "
        "A verified coking-coal supply needs grade and preparation evidence beyond the steam-coal mix.",
    ),
    ("bp-0d8a6f1f99941aa5", 4721): (
        "The mining and concentration fuel has a separate exchange approval. The remaining refining purchase "
        "in PR6_Ni_CN_GFEM row 117 needs evidence of its function."
    ),
    ("bp-0d8a6f1f99941aa5", 4970): (
        "The chloride-route pigment workbook aggregates hard coal. Confirm the share used as fuel and any share "
        "used for production of the titanium-rich feedstock."
    ),
    ("bp-3c10f9aaee8ffe42", 1159): "The archived wastewater splits do not reconcile with cooling water.",
    ("bp-3c10f9aaee8ffe42", 1165): "This is a lithium nitrate synthesis stream, with no matching cooling-water flow.",
    ("bp-abc1d07ff55a5bbe", 1332): (
        "The archive includes a treatment row but explicitly says the original inventory assumed no further "
        "wastewater treatment. Confirm whether the row represents a deliberate treatment scenario."
    ),
    ("bp-3c10f9aaee8ffe42", 2005): "Flotation effluent has no documented residual composition or receiving treatment.",
    **dict.fromkeys(
        ((rule, 3706) for rule in ("bp-3e43100f56430f0c", "bp-5c29c14c8825b76f")),
        "Each archived packaging waste demand exceeds the ABB declaration's aggregate installation recycling "
        "mass. The manual allows energy recovery, and the declaration gives no treatment split by material. "
        "Confirm the receiving scenario for paperboard and plywood.",
    ),
    ("bp-3c10f9aaee8ffe42", 4801): "The mine workbook does not describe the stream or document a receiving plant.",
    **dict.fromkeys(
        (("bp-3c10f9aaee8ffe42", rid) for rid in (4976, 4977, 5038)),
        "Gediga et al. Table 2 identifies the smaller row as incoming wastewater and the larger as effluent. "
        "The incoming row needs a supply decision. The outgoing row still needs evidence about receiving treatment.",
    ),
    **dict.fromkeys(
        (("bp-3c10f9aaee8ffe42", rid) for rid in (4975, 5037)),
        "The only archived wastewater quantity matches an input to mining and concentration in Gediga et al. Table 2. "
        "Establish the incoming water supply and treatment boundary before converting it.",
    ),
    ("bp-3c10f9aaee8ffe42", 4590): (
        "RAWCLIC iron workbook PR4_CrudeSteel_CN, row 107, confirms the wastewater volume. "
        "The table does not identify the stream, its condition at discharge, or the receiving treatment."
    ),
    **dict.fromkeys(
        (("bp-3c10f9aaee8ffe42", rid) for rid in (4587, 4593)),
        "The sinter workbook gives no stream origin. Wet cleaning and cooling water need different treatment.",
    ),
    (
        "bp-58981d0406fe685b",
        1164,
    ): "The reported dioxolane disposal volume and the archived waste mass are unreconciled.",
    ("bp-ed9567d915d3e1af", 2009): "The needle-coke recipe uses a selected anisotropic precursor.",
    ("bp-8b0b137161accffe", 4240): (
        "Appendix 10 specifies a factory in pieces. The reviewed factory alternative only covers the archived placeholder."
    ),
    ("bp-1a8ff64b231266fb", 4584): "The Shandong coke steam amount needs confirmation of its unit and reference basis.",
    (
        "bp-7800445b89bff35e",
        4710,
    ): "The nickel oxide reduction balance needs coal with a documented dry carbon basis. The native storage proxy was reviewed for sintering fuel.",
    **dict.fromkeys(
        (("bp-1240bf1e5820731a", rid) for rid in (4507, 4509)),
        "The remaining copper-anode-labelled exchange supplies a semi-finished product of unspecified grade. The flash furnace blister-copper exchange has its own approval.",
    ),
    **dict.fromkeys(
        (("bp-1104956dff1c701e", rid) for rid in (3933, 3935, 3936)),
        "The tab workbook specifies 99.99% nickel. The native reference is labelled 99.5%.",
    ),
    **dict.fromkeys(
        (("bp-b70ddddeca802ef5", rid) for rid in range(2688, 2697)),
        "The freight-ship construction proxy omits engine and electronics coverage documented for this vessel.",
    ),
}

EUROPEAN_ELECTRICITY = "https://www.entsoe.eu/publications/statistics-and-data/"
WEEE_STUDY = "https://doi.org/10.1016/j.eiar.2005.04.003"
IPCC_DIESEL = "https://www.ipcc-nggip.iges.or.jp/public/2006gl/pdf/2_Volume2/V2_1_Ch1_Introduction.pdf"
POLYMER_DELIVERY = "https://publications.jrc.ec.europa.eu/repository/handle/JRC125046"
POLYCARBONATE = (
    "https://plasticseurope.lca-data.com/datasetdetail/process.xhtml"
    "?uuid=c4161063-3fde-4540-ad1c-f2da1828bf7b&version=00.00.000"
)
ABS_DELIVERY = "https://eplca.jrc.ec.europa.eu/permalink/PLASTIC_LCI/Plastics%20LCA_Report%20II_LCA%20Case%20Studies_2020.06.03.pdf"
LITHIUM_SULFUR_BUS_BARS = (
    "https://doi.org/10.1021/acssuschemeng.3c00141",
    "https://doi.org/10.1021/acssuschemeng.3c00141.s001",
    "https://doi.org/10.1111/jiec.12072",
)
COPPER_SCRAP_DELIVERY = "https://www.rskdatabasen.se/infoDocs/EPD/EPD_0001601.pdf"
COPPER_ENVIRONMENTAL_FOOTPRINT_RULES = "https://internationalcopper.org/wp-content/uploads/2024/06/1.-Copper-OEFSR.pdf"
OIL_AND_GAS_INVENTORIES = (
    "https://esu-services.ch/fileadmin/download/publicLCI/meili-2021-LCI%20for%20the%20oil%20and%20gas%20extraction.pdf"
)
GAS_TRANSPORT_INVENTORIES = (
    "https://esu-services.ch/fileadmin/download/publicLCI/bussa-2021-LCI%20for%20the%20gas%20distribution.pdf"
)
PV_ELECTRICAL_INSTALLATIONS = (
    "https://www.dflca.ch/inventories/Hintergrund/Jungbluth_et_al_2012-LCI-Photovoltaics_v1.1.pdf"
)
UVEK_ELECTRICITY_MIXES = "https://www.bafu.admin.ch/dam/en/sd-web/sk1lTsVsPFP8/report_update_lci_electricity_mixes.pdf"
WORLD_STEEL = "https://worldsteel.org/data/world-steel-in-figures/world-steel-in-figures-2026/"
STEEL_DELIVERY = (
    "https://susproc.jrc.ec.europa.eu/product-bureau/sites/default/files/2026-03/Task%204%20LCA%20analysis_0.pdf"
)
EUROPEAN_FREIGHT = "https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng"
EPOXY_PROFILE = "https://plasticseurope.org/sustainability/circularity/life-cycle-thinking/eco-profiles-set/"
PELAMIS_COATING_INVENTORY = "https://www.research.ed.ac.uk/files/65126131/IJLCA_Postprint_Supplementary_Info.pdf"
PALLAS_NANOWIRE_STUDY = "https://doi.org/10.1007/s11367-020-01791-z"
PELAMIS_CORRECTION = "https://link.springer.com/article/10.1007/s11367-021-02011-y"
PELAMIS_ROAD_EVIDENCE = [
    PELAMIS_CORRECTION,
    "https://pmc.ncbi.nlm.nih.gov/articles/PMC6383585/",
    "https://www.aramis.admin.ch/?DocumentID=73117",
]
ETHYLENE_HYDRATION_LCI = "https://www.scribd.com/document/1070781198/2007-LCI-Petrochemical-Solvents-Sutter"
LEGACY_CHEMICAL_MASS_BASIS = (
    "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/"
    "overview_methodology_ecoinvent%20version%202.pdf"
)
OIL_PRODUCT_DISTRIBUTION = (
    "https://esu-services.ch/fileadmin/download/publicLCI/"
    "jungbluth-2018%20LCI%20of%20storage%20and%20distribution%20for%20oil%20products.pdf"
)
SWISS_RAIL = "https://www.era.europa.eu/assets/factsheets/switzerland/ERA_factsheet_CH.html"
SWISS_CONCRETE_DELIVERY = (
    "https://www.astra.admin.ch/dam/astra/fr/dokumente/standards_fuer_nationalstrassen/"
    "astra_8b001_anwendung_der_oekobilanz.pdf.download.pdf/8B001d.pdf"
)
LIQUID_HYDROGEN_SHIP_SUPPLEMENT = "https://ars.els-cdn.com/content/image/1-s2.0-S0306261926003181-mmc1.docx"
DUTCH_READY_MIX_DELIVERY = (
    "https://mijn.co2-prestatieladder.nl/filestore/si/23181116/23496/23181122/"
    "Ketenanalyse%20beton%202025.pdf?etag=b2c78395e6a49e76c9865b053ffb53d6"
)
EXTRUSION_INGOT_DELIVERY = (
    "https://epd-global.no/getfile.php/13232627-1754392724/EPDer/Byggevarer/St%C3%A5lkonstruksjoner/"
    "NEPD-11950-11864_Hydro-Aluminium-Extrusion-Ingot-Europe.pdf"
)
PRIMARY_INGOT_DELIVERY = "https://www.apt-alu-products.com/wp-content/uploads/EPD_IES-0024021.003_apt_EcoVerde_AL.pdf"
CHEMICAL_DELIVERY = "https://publications.jrc.ec.europa.eu/repository/bitstream/JRC141275/JRC141275_01.pdf"
ACID_CONCENTRATION = (
    "https://www.boliden.com/48e713/globalassets/operations/products/sulphuric-acid/sulphur-product-sheet-2018.pdf"
)
UVEK_STEEL_INVENTORIES = (
    "https://www.bafu.admin.ch/dam/en/sd-web/jJ0hrb9-EBjK/life-cycle-inventories-of-steel-and-iron-processes.pdf"
)
CO2_STORAGE_STUDY = "https://doi.org/10.1016/j.ijggc.2008.06.008"
CO2_STORAGE_INVENTORIES = (
    "https://clic.psi.ch/datasets/curated-20261109-storage-3-8/versions/1.0.0/",
    "https://clic.psi.ch/datasets/curated-20261109-storage-3-12/versions/1.0.0/",
    "UVEK 2025 carbon dioxide compression, transport and storage inventory",
)
FOREST_RESIDUE_ETHANOL = (
    "https://clic.psi.ch/datasets/ethanol-production-via-fermentation-from-forest-residue-energy-allocation-2/"
)
ORGANIC_FLOW_BATTERIES = "https://doi.org/10.1039/D4EB00027G"
INCINERATION_CAPTURE = "https://doi.org/10.1016/j.wasman.2021.04.046"
HYDROCHLORIC_ACID_DELIVERY = "https://solutions.covestro.com/fr/brands/hydrochloric-acid"
CHLOR_ALKALI = "https://www.eurochlor.org/wp-content/uploads/2024/08/Chlor_Alkali_Industry_Review_2023_2024.pdf"
CHLOR_ALKALI_CAPACITY = "https://www.chlorineindustryreview.com/competitive-supplier/"
CHLOR_ALKALI_BREF = (
    "https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2019-11/CAK_BREF_102014.pdf"
)
PVPS_INVENTORIES = "https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf"
PVPS_UPDATED = "https://doi.org/10.69766/WJTE1771"
PVPS_MOUNTING = (
    "https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Energy/IEA-PVPS_Task_12_LCI_LCA.pdf"
)
PVPS_FLUOROPOLYMERS = (
    "https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2012-LCI-Photovoltaics.pdf#page=183"
)
PVPS_CELL_INFRASTRUCTURE_AND_PASTE = (
    "https://treeze.ch/fileadmin/user_upload/downloads/PublicLCI/jungbluth-2012-LCI-Photovoltaics.pdf"
)
SWISS_CHEMICAL_INVENTORIES = (
    "https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals"
)
EC_VERSION_37 = "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/change-report_v3-7_20200918.pdf"
EC_VERSION_39 = "https://support.ecoinvent.org/hubfs/Change-Report-v3.9.pdf"
ACRYLIC_BINDER_WET_BASIS = "https://ecoquery.ecoinvent.org/3.10/EN15804/dataset/6866"
ACRYLIC_BINDER_DRY_BASIS = "https://belglas.com/wp-content/uploads/2019/01/07_buildingproducts.pdf"
DRY_CHEMICAL_BASIS = "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Fundamentals/dataqualityguideline_ecoinvent_3_20130506.pdf"
PASSENGER_ENGINE_STUDY = "https://www.empa.ch/documents/56122/458579/LCA-Mobilitaetsvergleich_Bericht.pdf"
VEHICLE_INVENTORY_STUDY = "https://zenodo.org/records/7788737"
TWO_WHEELER_MANUFACTURING = "https://esu-services.ch/fileadmin/download/leuenberger-2010-TwoWheelVehicles.pdf"
POWERTRAIN_MATERIALS = "https://doi.org/10.1021/es903729a.s001"
ORIGINAL_VEHICLE_WORKBOOKS = "https://zenodo.org/records/7769251"
ROAD_INFRASTRUCTURE_STUDY = (
    "https://downloads.ctfassets.net/4y40wxcxzkmz/5p6HLqNvy0A1ri6P2wiEl3/"
    "f4d26e0191c19967ddf5420968203be7/vehiclelca_psi_2023.pdf"
)
ROAD_WEAR_ORIGINAL_STUDY = "https://doi.org/10.1007/s11367-013-0642-9"
ROAD_WEAR_GUIDEBOOK = (
    "https://copert.emisia.com/wp-content/uploads/2025/10/1.A.3.b.vi-vii-Road-tyre-and-brake-wear-2025.pdf"
)
EUROPEAN_F_GAS_EVALUATION = "https://climate.ec.europa.eu/system/files/2022-04/f-gas_evaluation_report_en.pdf"
SWISS_ROAD_FUEL_SPECIFICATIONS = "https://www.bafu.admin.ch/de/anforderungen-an-treibstoffe-und-brennstoffe"
EUROPEAN_ROAD_FUEL_SPECIFICATIONS = (
    "https://eur-lex.europa.eu/legal-content/EN/TXT/PDF/?uri=CELEX%3A01998L0070-20231120"
)
UVEK_REFINERY_STUDY = (
    "https://esu-services.ch/fileadmin/download/publicLCI/"
    "jungbluth-2018-LCI%20for%20oil%20refinery%20processing%20and%20products.pdf"
)
GRAPHITE_STUDY_SUPPLEMENT = "https://ars.els-cdn.com/content/image/1-s2.0-S0959652622001172-mmc1.docx"
RAWCLIC_GRAPHITE_WORKBOOK = "https://zenodo.org/records/15075067/files/Graphite_LCIs_BW_Final_v1.xlsx"
RAWCLIC_IRON_WORKBOOK = "https://zenodo.org/records/15075067/files/Fe_LCIs_BW_Final_v1.xlsx"
CHINESE_PELLETIZING = "https://www.chinamet.cn/gt/cn/article/pdf/preview/10.13228/j.boyuan.issn0449-749x.20250121.pdf"
RAWCLIC_LEAD_WORKBOOK = "https://zenodo.org/records/15075067/files/Pb_LCIs_BW_Final_v2.xlsx"
RAWCLIC_NICKEL_WORKBOOK = "https://zenodo.org/records/15075067/files/Ni_LCIs_BW_Final_v2.xlsx"
BAT4EVER_WORKBOOK = "https://doi.org/10.5281/zenodo.12724732"
AMMONIUM_NITRATE_GRADE = (
    "https://www.yara.com/siteassets/investors/057-reports-and-presentations/other/2022/"
    "yara-fertilizer-industry-handbook-2022-with-notes.pdf"
)
EUROPEAN_GLYCOL_PRODUCTION = (
    "https://publications.jrc.ec.europa.eu/repository/bitstream/JRC109279/jrc109279_lvoc_bref2017%281%29.pdf"
)
SWISS_BUILDING_MATERIALS = "https://www.ecobau.ch/resources/uploads/Oekobilanzdaten/Hintergrundberichte/KBOB_BAFU_AHB_2022_Baumaterialien_v1_3.pdf"
MOBITOOL_BATTERY_INTEGRATION = (
    "https://www.bafu.admin.ch/dam/en/sd-web/Tydpxykf0LdS/report_mobitool_integration_project.pdf"
)
MODULAR_BATTERY_INVENTORY = "https://doi.org/10.1016/j.resconrec.2021.105619"
STATIONARY_BATTERY_INVENTORY = "https://doi.org/10.1021/acs.est.8b05313"
BATTERY_COPPER_FOIL = "https://www.circuitfoil.com/wp-content/uploads/2024/03/CFL-PRODUCT-CATALOGUE-Mar24-Website.pdf"
UVEK_ICT_INVENTORIES = "https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf"
REFINED_TIN_INDUSTRY = "https://www.internationaltin.org/reports/lifecycle-assessment-of-tin-production/"
BATTERY_HOUSING_STUDY = "https://doi.org/10.1016/j.jclepro.2022.132899"
BATTERY_HOUSING_SUPPLEMENT = "https://ars.els-cdn.com/content/image/1-s2.0-S0959652622024921-mmc1.docx"
CAST_INGOT_DELIVERY = (
    "https://epd-global.no/getfile.php/13225701-1743172395/EPDer/Byggevarer/St%C3%A5lkonstruksjoner/"
    "NEPD-9500-9155_Hydro-REDUXA-4.0--Foundry-Alloy-with-more-than-8-Si%281%29.pdf"
)
MEA_SPECIFICATION = "https://docs.alliancechemical.com/tds/monoethanolamine-mea"
MEA_CAPTURE_STUDY = "https://doi.org/10.1016/j.renene.2019.07.010"
CEMENT_CAPTURE_HEAT = "https://doi.org/10.1016/j.jclepro.2023.138935"
GLIDER_LIGHTWEIGHTING = "https://clic.psi.ch/datasets/glider-lightweighting/versions/1.0.1/"
ENGINE_SHREDDING = "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/5907/documentation"
LORRY_ENGINE_STUDY = "https://www.mdpi.com/2071-1050/12/13/5396"
GALLIUM_GRADES = "https://pubs.usgs.gov/myb/vol1/2022/myb1-2022-gallium.pdf"
INDIUM_PRODUCTION = "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/7894/documentation"
PLASTIC_INCINERATION = "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/28390/documentation"
INERT_LANDFILL = "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/6879"
MINERAL_WASTE_COLLECTION = "https://doi.org/10.1111/jiec.70043"
HAZARDOUS_WASTE_COLLECTION = (
    "https://esu-services.ch/fileadmin/download/publicLCI/bussa-2021-LCI%20for%20the%20gas%20distribution.pdf"
)
PVC_PROFILES = "https://pvc.org/sustainability/eco-profiles-epds/"
STATE_GRID_SERVICE_AREA = "https://obor.nea.gov.cn/v_country/getData.html?id=1094&status=2&webSiteId=2"
LIQUID_OXYGEN_DELIVERY = "https://doi.org/10.1016/j.scitotenv.2021.147401"
BULK_AIR_GAS_DELIVERY = "https://public-inspection.federalregister.gov/2018-24206.pdf"
NATURAL_GAS_HEAT = "https://www.bafu.admin.ch/dam/de/sd-web/bioW32eljH3u/report_lci_electricity_from_natural_gas.pdf"
QUICKLIME_DELIVERY = "https://eur-lex.europa.eu/legal-content/EN/TXT/PDF/?uri=CELEX%3A32017M8626"
GLASS_FIBRE_DELIVERY = "https://www.inpipe.se/wp-content/uploads/LCA-report-1043-Inpipe_MW5.pdf"
SOLID_FOSSIL_FUELS = "https://www.bafu.admin.ch/dam/de/sd-web/XVkGRavfv4GQ/report_lci_solid_fossil_fuel.pdf"
DANDONG_BORIC_ACID = "https://files.dandong.gov.cn/files/ueditor/DDHBJ/jsp/upload/file/20240723/1721700306561025842.pdf"
CHINA_SULFURIC_ACID_FREIGHT = "https://www.sciengine.com/doi/pdf/DF17EAB126094F82B696216EA677F823"
LIAONING_BORAX = "https://doi.org/10.1016/j.jclepro.2013.10.020"
RAWCLIC_BORON = "https://zenodo.org/records/15075067/files/B_LCIs_BW_Final_v1.xlsx"
LITHIUM_OXYGEN_BATTERY = "https://doi.org/10.1016/j.jclepro.2020.121339"

# National consumption weights in the UVEK 2025 RER electricity mix.
BRITISH_CONSUMPTION_SHARE = 0.0622061714944548
RUSSIAN_CONSUMPTION_SHARE = 0.252812985937558
DIESEL_NET_CALORIFIC_VALUE = 43.0
UVEK_NATURAL_GAS_MJ_PER_STANDARD_CUBIC_METER = 36 * 273.15 / 288.15
SHREDDER_GATE = DATA_DIR / "export" / "uvek_clic_2025_shredder_gate.json"
HOT_ROLLING = DATA_DIR / "export" / "uvek_clic_2025_hot_rolling.json"
PASSENGER_ENGINE = DATA_DIR / "export" / "uvek_clic_2025_passenger_engine.json"
PASSENGER_CAR_TYRE_WEAR = DATA_DIR / "export" / "uvek_clic_2025_passenger_car_tyre_wear.json"
LORRY_TYRE_WEAR = DATA_DIR / "export" / "uvek_clic_2025_lorry_tyre_wear.json"
INDIUM_GATE = DATA_DIR / "export" / "uvek_clic_2025_indium_factory_gate.json"
NMC622_GATE = DATA_DIR / "export" / "uvek_clic_2025_nmc622_factory_gate.json"
ASIAN_PRIMARY_ALUMINIUM_INGOT = DATA_DIR / "export" / "uvek_clic_2025_asian_primary_aluminium_ingot.json"


def _native(name, location, unit):
    return {"name": name, "reference product": name, "location": location, "unit": unit}


def _clic_profile_review(decision):
    return {
        "source_profile": {
            "family": UVEK_IMPORT_SOURCE.family,
            "version": UVEK_IMPORT_SOURCE.version,
            "system_model": UVEK_IMPORT_SOURCE.system_model,
        },
        "target": decision["target"],
        "conversion_factor": decision["factor"],
        "review": {
            "status": "verified",
            "reason": decision["reason"],
            "evidence": decision["evidence"],
            "source_sign": -1 if decision["factor"] < 0 else 1,
            "target_sign": 1,
        },
    }


def reviewed_grain_oriented_electrical_steel():
    """Return the public transformer study's 0.23 mm coil proxy on a kilogram basis."""
    recipe_id = "clic-grain-oriented-electrical-steel-coil-023mm"
    reason = (
        "The archived rectifier buys 947.32 kg of finished 0.23 mm grain-oriented electrical steel. "
        "That is 44% of the 2153 kg coil mass in the published UVEK 2025 reference transformer. "
        "Model its six public coil-production inputs per kilogram using exact UVEK suppliers. The "
        "reference's Norwegian metallurgical silicon uses the native plant named in the study. "
        "The published annealing electricity is 2368.3 kWh per transformer, or 1.1 kWh per kg of coil. "
        "Preserve the public model's converter steel and nominal 3% silicon proxy, hot and cold rolling, "
        "and separate electrical and thermal annealing estimates. This is a factory-gate coil proxy "
        "for the archived 3.2% silicon grade. The model has no separate coating, shielding gas or "
        "finished-coil delivery inventory. Core cutting and stacking are outside the supplier scope."
    )
    evidence = [
        "https://zenodo.org/records/24278693 (UVEK 2025 record 3485 and rectifier record 3709)",
        "https://clic.psi.ch/datasets/transformer-production-oil-immersed-25-mw/versions/1.0.0/ "
        "(X-transformer-utility L9–L14, published UVEK-based coil inputs)",
        "https://iea-pvps.org/wp-content/uploads/2026/07/IEA-PVPS-T12-33-2026-REPORT-LCI-2026.pdf#page=101 "
        "(Table 49, manufacturing proxy and Norwegian silicon)",
        "https://www.thyssenkrupp-steel.com/media/content_1/publikationen/epd/"
        "thyssenkrupp_epd_grain_oriented_electrical_steel_en_steel.pdf "
        "(European GOES process scope and production-stage climate benchmark)",
    ]
    coil_kg = 2153
    inputs = [
        {**_native(name, location, unit), "type": "technosphere", "amount": amount / coil_kg}
        for name, location, unit, amount in (
            ("Steel, converter, unalloyed, at plant", "RER", "kilogram", 2079.798),
            ("MG-silicon, at plant", "NO", "kilogram", 73.202),
            ("Hot rolling, steel", "RER", "kilogram", 2153),
            ("Sheet rolling, steel", "RER", "kilogram", 4306),
            ("Electricity, medium voltage, production ENTSO-E, at grid", "ENTSO-E", "kilowatt hour", 2368.3),
            ("Heat, natural gas, at industrial furnace 1MW", "CH", "megajoule", 9903.8),
        )
    ]
    return {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Grain-oriented electrical steel, 0.23 mm coil, at plant",
            "reference product": "grain oriented electrical steel, 0.23 mm coil",
            "location": "RER",
            "unit": "kilogram",
            "inputs": inputs,
            "rationale": reason,
            "evidence": evidence,
        },
    }


FORTUNA_LIGNITE_EVIDENCE = (
    "https://www.opengeodata.nrw.de/produkte/umwelt_klima/anlagen_abfall/bimschv/11_bimschv/ "
    "(2020 report, site 0197043, installation 1.11EG; 2016 dust split corroboration)",
    "https://unfccc.int/sites/default/files/resource/NID2026_Germany.pdf (tables 112–113)",
    "https://climate.ec.europa.eu/document/download/53018483-62b3-499e-9ab9-b4a831cc44f4_en"
    "?filename=verified_emissions_2025_en.xlsx (2024 verified emissions for DE 4100)",
    "https://www.gemis.de/de/doc/prd/%7B59590EE7-5CE7-41A5-A734-9966D1492FA3%7D.htm "
    "(Rhenish raw lignite carbon content)",
    "https://www.rheinbraun-brennstoff.de/fileadmin/user_upload/"
    "sicherheitstechnische_aspekte_bei_der_anwendung_von_kohlenstoffhaltigen_sorbentien_zur_flugstromadsorption.pdf "
    "(HOK elemental composition, table 1)",
    "https://www.umweltbundesamt.de/sites/default/files/medien/5750/publikationen/"
    "2021-04-26_texte_67-2021_quecksilberemissionen_0.pdf (section 2.7.1, furnace waste heat recovery)",
    "https://www.kuladig.de/Objektansicht/BKM-20103044 (electrified freight on the 21.5 km Hambach railway)",
    "https://doi.org/10.3390/en14133844 (supplement table S2, sorting-electricity proxy)",
)


def reviewed_flue_gas_activated_lignite():
    """Return one delivered powdered sorbent model from public furnace declarations."""
    recipe_id = "clic-powdered-activated-lignite-for-waste-flue-gas"
    reason = (
        "The reviewed CLIC waste-incineration foregrounds buy activated carbon for flue-gas cleaning. "
        "Use virgin powdered activated lignite for the same mercury and dioxin removal function in the "
        "documented semi-dry or wet systems and retain the positive kilograms. The powder represents one "
        "Northern European supply chain. Lignite comes from the UVEK European mine and travels to the "
        "furnace by electric rail. The furnace uses recovered process heat. Attribute its releases to "
        "the coke with no coproduct credit. Use 2020 oven-specific air releases on the corresponding "
        "coke output and 2024 verified fossil carbon dioxide per kg. Represent reported fluorine in "
        "gas compounds by hydrogen fluoride and reported mercury compounds by Mercury II. Add grid "
        "electricity as a proxy for finishing and road delivery in bulk to the Kolding benchmark. "
        "Cooling-system makeup and furnace-ash handling are outside the model, with their materiality "
        "screened separately. The treatment foreground retains its own pollution controls, residue fates "
        "and emissions. The approval covers flue-gas cleaning in the reviewed CLIC inventories."
    )
    evidence = [
        "https://zenodo.org/records/24278693 (published waste-incineration and capture inventories)",
        "https://doi.org/10.1016/j.wasman.2021.04.046 (Bisinella et al., section 2.2 and table 2)",
        *FORTUNA_LIGNITE_EVIDENCE,
        "https://www.gebr-pfeiffer.com/fileadmin/downloads/Generic_Press/ZKG_201403_MPS_mills_for_coal_grindingEN.pdf "
        "(table 2, grinding-electricity proxy)",
        "https://mst.dk/media/aoubvq2o/20240422-revurdering-energnist-kolding_endelig.pdf "
        "(Energnist Kolding, sections 14 and 17.6, powdered HOK and bulk truck delivery)",
        "https://www.rheinbraun-brennstoff.de/en/company/sales/ (Nordic distribution)",
        "https://www.bafu.admin.ch/dam/fr/sd-web/FGWBNRmCftJN/"
        "lea3-neubearbeitung-des-projekteslea-emissionsfaktoren-aus-der-abfallverwertung.pdf "
        "(Swiss Federal Office for the Environment, section 2.3.1, wet-scrubber application)",
        "https://routing.openstreetmap.de/routed-car/route/v1/driving/6.662416,50.988945;9.4467610,55.5113040"
        "?overview=false&alternatives=false (route estimate for the documented consumer)",
    ]
    fossil_co2 = 415_965 / 149_000
    lignite = (0.879 + fossil_co2 * 12 / 44) / 0.27
    coke_2020_kg = 145_525_000
    furnace_releases = {
        "Carbon dioxide, fossil": fossil_co2,
        "Carbon monoxide, fossil": 23_345 / coke_2020_kg,
        "Hydrochloric acid": 30_577 / coke_2020_kg,
        "Hydrogen fluoride": 612 * 20.006 / 18.998 / coke_2020_kg,
        "Mercury II": 13.5 / coke_2020_kg,
        "Nitrogen oxides": 270_062 / coke_2020_kg,
        "Sulfur dioxide": 712_326 / coke_2020_kg,
        "Dioxins, measured as 2,3,7,8-tetrachlorodibenzo-p-dioxin": 9.2036324e-7 / coke_2020_kg,
        "Particulate Matter, < 2.5 um": (3_138 + 3_106) / coke_2020_kg,
        "Particulate Matter, > 2.5 um and < 10um": (4_446 + 4_774 - 3_138 - 3_106) / coke_2020_kg,
        "Particulate Matter, > 10 um": (5_230 + 5_608 - 4_446 - 4_774) / coke_2020_kg,
    }
    return {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Powdered activated lignite, for waste flue-gas cleaning, at user",
            "reference product": "powdered activated lignite for flue-gas cleaning",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                for name, location, unit, amount in (
                    ("Lignite, at mine", "RER", "kilogram", lignite),
                    ("Transport, freight, rail, electricity only", "RER", "ton kilometer", lignite * 21.5 / 1000),
                    ("Electricity, medium voltage, at grid", "DE", "kilowatt hour", 0.06),
                    (
                        "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
                        "RER",
                        "ton kilometer",
                        0.67,
                    ),
                )
            ]
            + [
                {"name": name, "type": "biosphere", "categories": ["air"], "unit": "kilogram", "amount": amount}
                for name, amount in furnace_releases.items()
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }


def reviewed_granular_lignite():
    """Return a granular activated-lignite supply for the documented gas and liquid uses."""
    reason = (
        "The biomethane inventory buys granular activated carbon to remove hydrogen sulfide before amine "
        "scrubbing. The original workbook includes a separate potassium iodide solution and sulfur dioxide "
        "from the use stage. Use virgin granular HOK (1.25–5 mm) as a European base sorbent. The producer "
        "documents hydrogen sulfide removal with HOK in process gas and supplies the granular form from the "
        "same rotary hearth furnace as its powder. Reuse the public furnace and raw lignite model, use the "
        "published sorting electricity proxy without powder grinding, and use the existing 670 km European "
        "road delivery scenario. Keep each reported kilogram, separate iodide solution and foreground sulfur "
        "dioxide. The purchased base sorbent contains no added iodide. The two reviewed MEA capture models "
        "also buy granular activated carbon as a capture-stage consumable. Granular activated lignite is used "
        "for liquid-phase contaminant adsorption, and process guidance documents granular lignite for some "
        "amine streams. Keep the kilogram of purchased material on the stated generic basis. The original "
        "market includes other feedstocks and reactivated material. Adsorption capacity, solvent compatibility "
        "and replacement intervals remain unspecified for the individual plants."
    )
    evidence = [
        "https://zenodo.org/records/24278693 (biomethane upgrading, record 1616)",
        "https://github.com/polca/premise/blob/8a4085813b2a821db3eb741561aa612ad819ff76/"
        "premise/data/additional_inventories/lci-biogas.xlsx (Biogas rows 80, 83 and 88)",
        "https://www.rheinbraun-brennstoff.de/fileadmin/user_upload/"
        "hok_brochure_waste-gas-treatment_dina4_en_rz_web.pdf (pp. 2–3, 7–8, granular grade and process gas H2S)",
        "https://pmc.ncbi.nlm.nih.gov/articles/PMC6372171/ (separate iodide treatment of granular carbon)",
        *FORTUNA_LIGNITE_EVIDENCE,
        "https://mst.dk/media/aoubvq2o/20240422-revurdering-energnist-kolding_endelig.pdf "
        "(reference for the representative Northern European bulk delivery route)",
        "https://zenodo.org/records/24278693 (MEA capture-stage carbon in records 1613 and 1791)",
        "https://backend.orbit.dtu.dk/ws/files/256804087/Christensen_and_Bisinella_2021_CCU_Orbit.pdf "
        "(section 2.3 and Table 2, carbon consumable within the capture stage)",
        "https://ens.dk/sites/ens.dk/files/Analyser/technology_data_for_carbon_capture_transport_and_storage.pdf "
        "(section 401, activated carbon in amine capture and solvent reclamation)",
        "https://aminefiltration.com/docs/Activated%20Carbon%20Beds%20in%20Amine%20Units.pdf "
        "(pages 1–2, granular lignite for larger organic contaminants in a liquid amine stream)",
        "https://www.rheinbraun-brennstoff.de/fileadmin/user_upload/hok_broschuere_wasserreinigung_dina4_en_rz_web.pdf "
        "(granular grade and fixed-bed liquid service)",
    ]
    powder = reviewed_flue_gas_activated_lignite()["recipe"]
    # The site furnace is shared. Table S2 reports 40 kWh per tonne for sorting alone.
    inputs = [
        {**exchange, "amount": 40 / 1000} if exchange["unit"] == "kilowatt hour" else exchange
        for exchange in powder["inputs"]
    ]
    return {
        "recipe_id": "clic-granular-activated-lignite-for-biogas",
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Granular activated lignite, at user",
            "reference product": "granular activated lignite",
            "location": "RER",
            "unit": "kilogram",
            "inputs": inputs,
            "rationale": reason,
            "evidence": evidence,
        },
    }


def reviewed_farm_gasoline():
    """Return the fuel and direct emissions model for reviewed US farm machinery."""
    recipe_id = "clic-us-farm-gasoline-combustion"
    reason = (
        "The reviewed US crops record a positive energy input of petrol burned in agricultural machinery. "
        "Model one megajoule of fuel on a lower-heating-value basis using native Swiss fossil petrol and "
        "US agricultural two- and four-stroke equipment emissions. The 2020 NEI includes operation and "
        "fuel-related evaporative releases. Use the IPCC fuel carbon content and EPA's nonroad carbon dioxide "
        "convention to recover the fuel-energy basis. Balance direct carbon dioxide against other emissions. Use "
        "the EPA agricultural nitrous oxide factors. The helper models engine and fuel operation. The source "
        "includes a trailer tyre-wear proxy for a separate function. Fuel supply follows the UVEK stock. "
        "Preserve the recorded fuel energy and the foreground's separate field operations."
    )
    evidence = [
        "https://zenodo.org/records/24278693",
        "https://www.epa.gov/air-emissions-inventories/2020-nei-supporting-data-and-summaries",
        "https://www.epa.gov/system/files/documents/2023-01/NEI2020_TSD_Section4_Nonroad.pdf",
        "EPA 2020 NEI annual nonroad agriculture SCC prefixes 22600050 and 22650050, national totals.",
        "EPA 2020 NEI nonroad-by-region ZIP SHA-256 "
        "00ce3700a93ff915ce7722cf595a3b115810efe8c33e77ea617952409ed2231e.",
        "https://www.epa.gov/moves/moves-algorithms",
        "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=P10081YF.TXT",
        "EPA NR-010f, Carbon Dioxide Emission Factors, pp. 16–17, hydrocarbon correction.",
        "https://www.epa.gov/system/files/documents/2022-04/"
        "us-ghg-inventory-2022-annex-3-additional-source-or-sink-categories-part-a.pdf",
        "EPA US Greenhouse Gas Inventory annex 3, Table A-91, 2020 agricultural N2O per kg of gasoline.",
        "https://www.ipcc-nggip.iges.or.jp/public/2006gl/pdf/2_Volume2/V2_1_Ch1_Introduction.pdf",
        "IPCC Volume 2 Chapter 1, Tables 1.2 and 1.3, motor gasoline LHV and carbon per unit of energy.",
        "Exact UVEK 2025 Swiss fossil petrol at regional storage and air-emission identities.",
    ]
    # Kilograms per MJ from the public NEI and IPCC carbon-balance calculation.
    emissions = {
        "Acetaldehyde": 3.88618140626e-06,
        "Acrolein": 3.57313552813e-07,
        "Ammonia": 9.5206777787e-07,
        "Benzene": 2.3363384339e-05,
        "Benzo(a)pyrene": 5.29210823711e-09,
        "Carbon dioxide, fossil": 0.043744073914,
        "Carbon monoxide, fossil": 0.0149083977762,
        "Dinitrogen monoxide": 9.68373351715e-06,
        "Formaldehyde": 8.90379705183e-06,
        "Methane, fossil": 5.02706238806e-05,
        "NMVOC, non-methane volatile organic compounds": 0.000596494267541,
        "Nitrogen oxides": 0.000338721967096,
        "Particulate Matter, < 2.5 um": 1.38872169095e-05,
        "Particulate Matter, > 2.5 um and < 10um": 1.77780045042e-06,
        "Sulfur dioxide": 4.76631466805e-07,
    }
    return {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Petrol, burned in US agricultural machinery",
            "reference product": "petrol, burned in US agricultural machinery",
            "location": "US",
            "unit": "megajoule",
            "inputs": [
                {
                    **_native("Petrol, fossil, at regional storage", "CH", "kilogram"),
                    "type": "technosphere",
                    "amount": 1 / 44.3,
                },
                *(
                    {"name": name, "type": "biosphere", "categories": ["air"], "unit": "kilogram", "amount": amount}
                    for name, amount in emissions.items()
                ),
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }


def reviewed_ocean_liming_diesel():
    """Return the onboard spreading fuel model for the published ocean-liming inventory."""
    recipe_id = "clic-ocean-liming-auxiliary-diesel"
    reason = (
        "The ocean-liming inventory uses diesel energy to spread lime from a bulk carrier. Its sailing, "
        "ship loading and dock operations are separate. Foteinis et al. use the ship-loading energy estimate "
        "for spreading and model it as fuel combustion. Preserve the positive demand per megajoule of fuel "
        "on a lower heating value basis. Represent the spreading operation with a marine auxiliary diesel "
        "engine and use UVEK European regional diesel storage for upstream supply. The case gives no engine, "
        "fuel sulfur or bunker supply specification. The model uses a representative medium-speed Tier II "
        "engine and the IMO global marine distillate sulfur mean for 2018. It covers fuel supply and the major "
        "exhaust pollutants. The fuel supply ends at regional storage and the separate voyage retains the "
        "ship and propulsion burdens."
    )
    evidence = [
        "https://clic.psi.ch/datasets/carbon-dioxide-captured-and-stored-by-ocean-liming/versions/1.0.0/",
        "https://pure.hw.ac.uk/ws/portalfiles/portal/58441920/1_s2.0_S0959652622028955_main_1_.pdf",
        "Foteinis et al., sections 2.3 and 2.5 and table 1, diesel used to spread lime and separate bulk-carrier freight",
        "https://orca.cardiff.ac.uk/id/eprint/60899/1/2013%2520-%2520Renforth%2520etal%2520Ocean%2520Liming.pdf",
        "Renforth et al., section 3.3, 8 MJ per tonne of lime for loading and a separate vessel propulsion estimate",
        "https://doi.org/10.3389/fclim.2021.575900",
        "Caserini et al., shipboard lime discharge equipment and the bulk-carrier scenario",
        "https://wwwcdn.imo.org/localresources/en/OurWork/Environment/Documents/MEPC.376%2880%29.pdf",
        "IMO MEPC.376(80), appendix 2, marine diesel and gas oil heating value and combustion greenhouse gases",
        "https://ghgsmart.imo.org/wp-content/uploads/2023/05/Fourth-IMO-GHG-Study-2020-Full-report-and-annexes_compressed.pdf",
        "Fourth IMO Greenhouse Gas Study, table 22, global average marine diesel oil sulfur content of 0.07% in 2018",
        "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=P1014J1S.TXT",
        "US EPA Port Emissions Inventory Guidance, chapter 3, tables 3.5, 3.6 and 3.8 and equations 3.3 and 3.5",
        "Exact UVEK 2025 European diesel at regional storage and target air emissions catalog",
    ]
    fuel_mj_per_kg = 42.7
    fuel_g_per_kwh_output = 217
    fuel_mj_per_kwh_output = fuel_g_per_kwh_output / 1_000 * fuel_mj_per_kg
    sulfur_fraction = 0.0007
    pm10_g_per_kwh = 0.1545 + sulfur_fraction * fuel_g_per_kwh_output * 0.02247 * (224 / 32)
    pm25_g_per_kwh = 0.92 * pm10_g_per_kwh
    exhaust = {
        "Carbon dioxide, fossil": 3.206 / fuel_mj_per_kg,
        "Methane, fossil": 0.00005 / fuel_mj_per_kg,
        "Dinitrogen monoxide": 0.00018 / fuel_mj_per_kg,
        "Sulfur dioxide": sulfur_fraction * 0.97753 * (64 / 32) / fuel_mj_per_kg,
        **{
            name: grams_per_kwh / 1_000 / fuel_mj_per_kwh_output
            for name, grams_per_kwh in (
                ("Nitrogen oxides", 10.5),
                ("Carbon monoxide, fossil", 1.1),
                ("NMVOC, non-methane volatile organic compounds", 1.053 * 0.4),
                ("Particulate Matter, < 2.5 um", pm25_g_per_kwh),
                ("Particulate Matter, > 2.5 um and < 10um", pm10_g_per_kwh - pm25_g_per_kwh),
            )
        },
    }
    return {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Diesel, burned in marine auxiliary engine for onboard equipment",
            "reference product": "diesel, burned in marine auxiliary engine",
            "location": "RER",
            "unit": "megajoule",
            "inputs": [
                {
                    **_native("Diesel, at regional storage", "RER", "kilogram"),
                    "type": "technosphere",
                    "amount": 1 / fuel_mj_per_kg,
                },
                *(
                    {"name": name, "type": "biosphere", "categories": ["air"], "unit": "kilogram", "amount": amount}
                    for name, amount in exhaust.items()
                ),
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }


def reviewed_airport_residual_waste():
    """Return the regional mixed-waste service used by the assembled GENESIS models."""
    reason = (
        "The assembled GENESIS airport workbooks send the terminal and aircraft waste to the same European "
        "non-hazardous mixed-waste treatment market. The published CLIC inventory combines their wet masses. "
        "Keep that combined mass as a positive disposal demand. Model the market's two principal treatment routes "
        "with the public 2022 EU-27 incineration and landfill quantities, normalised over those two routes. "
        "Use UVEK municipal incineration and sanitary landfill as treatment proxies and a 10 km regional collection "
        "journey. The native models use Swiss waste composition, recovery and emissions assumptions. The EU mix "
        "uses the same observed baseline for all five scenarios. It does not model separate recycling or the "
        "original market's uncontrolled treatment and separate national freight routes."
    )
    evidence = [
        "https://zenodo.org/records/8250228",
        "GENESIS assembled Airport_use worksheets for the 2030, 2040 and 2050 scenarios",
        "https://zenodo.org/records/8155003",
        "GENESIS component Use worksheets, waste from the terminals and aircraft",
        "https://doi.org/10.1016/j.jclepro.2023.140314",
        "https://www.eea.europa.eu/en/analysis/maps-and-charts/trend-in-residual-municipal-waste",
        "https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/env_wasmun?lang=EN&unit=THS_T&geo=EU27_2020&time=2022",
        "Eurostat env_wasmun, EU27_2020, THS_T, 2022, DSP_I_RCV_E and DSP_L_OTH",
        "https://www.doka.ch/13_I_WasteTreatmentGeneral.pdf",
        "Doka, municipal waste collection, section 5 and table 5.1, generic regional collection distance",
        "https://www.doka.ch/InventoryGuidanceWasteOutputDoka2023.pdf",
        "Exact UVEK 2025 mixed municipal waste incineration, sanitary landfill and municipal collection inventories",
    ]
    incineration_kt = 59_154
    landfill_kt = 51_719
    residual_kt = incineration_kt + landfill_kt
    return {
        "target": {"recipe_ref": "clic-european-residual-municipal-waste-treatment"},
        "factor": -1,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Treatment, mixed residual municipal solid waste, European 2022 mix",
            "reference product": "mixed residual municipal solid waste treatment",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {**_native(name, "CH", unit), "type": "technosphere", "amount": amount}
                for name, unit, amount in (
                    (
                        "Disposal, municipal solid waste, 22.9% water, to municipal incineration",
                        "kilogram",
                        incineration_kt / residual_kt,
                    ),
                    (
                        "Disposal, municipal solid waste, 22.9% water, to sanitary landfill",
                        "kilogram",
                        landfill_kt / residual_kt,
                    ),
                    ("Transport, municipal waste collection, lorry 21t", "ton kilometer", 10 / 1_000),
                )
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }


def reviewed_battery_binder_rubber():
    """Return the UVEK battery binder inventory with a corrected wastewater unit."""
    recipe_id = "clic-battery-binder-emulsion-sbr"
    reason = (
        "The reviewed CLIC battery binder inventory buys one kilogram of European emulsion-polymerised "
        "styrene-butadiene rubber. The native UVEK binder uses the same monomers, a soap emulsifier, water and "
        "a persulfate initiator, and supplies the polymer before electrode preparation. Its process water and "
        "wastewater use the same numerical value in kilograms and cubic metres. The published battery "
        "inventory in Baars, Table B.33, records that wastewater as 1.8 litres. Correct the native volume to "
        "0.0018 cubic metres per kilogram and retain the native treatment path and other exchanges. The "
        "Swiss treatment service represents the modelled low-load stream. The regional factory-gate proxy "
        "keeps the native legacy energy and volatile emissions. Modern European production data describe "
        "lower air emissions and different water and steam boundaries. This approval covers this battery "
        "binder only, on the recorded kilogram of polymer basis."
    )
    evidence = [
        "https://clic.psi.ch/datasets/market-for-styrene-butadiene-rubber-sbr/versions/1.0.2/",
        "https://doi.org/10.1016/j.resconrec.2021.105619",
        "https://acs.figshare.com/articles/dataset/Additional_Emissions_and_Cost_from_Storing_Electricity_in_Stationary_Battery_Systems/7868624",
        "Schmidt et al., supporting battery inventory and exact UVEK 2025 battery binder inventory",
        "https://doi.org/10.1039/C6EE00640J",
        "https://theses.ncl.ac.uk/jspui/bitstream/10443/5954/1/BaarsJ2022.pdf",
        "Baars, Table B.33, modelled battery binder process and wastewater in litres",
        "https://bureau-industrial-transformation.jrc.ec.europa.eu/index.php/reference/production-polymers",
        "European Commission, Production of Polymers, chapter 7 and Table 7.3, emulsion process and industrial benchmark",
    ]
    return {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Styrene butadiene rubber, emulsion polymerised, battery binder, at plant",
            "reference product": "styrene butadiene rubber, battery binder",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                for name, location, unit, amount in (
                    ("Butadiene, at plant", "RER", "kilogram", 0.752),
                    ("Cyclohexane, at plant", "RER", "kilogram", 0.01),
                    ("Electricity, medium voltage, production ENTSO-E, at grid", "ENTSO-E", "kilowatt hour", 0.55),
                    ("Heat, natural gas, at boiler condensing modulating >100kW", "RER", "megajoule", 13.8),
                    ("Soap, at plant", "RER", "kilogram", 0.0273),
                    ("Sodium persulfate, at plant", "GLO", "kilogram", 0.00504),
                    ("Styrene, at plant", "RER", "kilogram", 0.251),
                    (
                        "Treatment, sewage, unpolluted, from residence, to wastewater treatment, class 2",
                        "CH",
                        "cubic meter",
                        1.8 / 1_000,
                    ),
                    ("Water, deionised, at plant", "CH", "kilogram", 1.8),
                )
            ]
            + [
                {"name": name, "type": "biosphere", "categories": categories, "unit": unit, "amount": amount}
                for name, categories, unit, amount in (
                    ("Heat, waste", ["air"], "megajoule", 15.7),
                    ("NMVOC, non-methane volatile organic compounds", ["air"], "kilogram", 0.0144),
                    ("Water", ["water"], "cubic meter", 0.2375),
                    (
                        "Water, cooling, unspecified natural origin",
                        ["natural resource", "in water"],
                        "cubic meter",
                        0.25,
                    ),
                )
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }


def reviewed_mountain_pass_electricity():
    """Return the Western U.S. medium-voltage supply for the Mountain Pass activities."""
    recipe_id = "clic-western-us-medium-voltage-electricity"
    reason = (
        "The three reviewed Mountain Pass activities buy Western U.S. grid electricity at medium voltage. "
        "Use the observed 2023 CAISO, Northwest and Southwest consumption mixes from the federal electricity "
        "baseline, weighted by regional load. These mixes include traded electricity. Use the UVEK Canadian "
        "production mix for the small British Columbia share. Use plant-classified U.S. generation to split "
        "hydropower between storage and run-of-river, with existing European technology proxies. The native "
        "generation models represent the major supplied technologies. Redistribute 3.8 percent of generation "
        "from unmatched geothermal, mixed-fuel, solar thermal and other fossil categories over the represented "
        "domestic technologies in proportion to generation. The UVEK U.S. high- and medium-voltage models supply "
        "the network overheads, direct emissions and losses once. Preserve the original positive delivered "
        "kilowatt-hours. The workbook gives no grid reference year. The geographic, technology and loss "
        "assumptions are a regional proxy for the named grid, and results remain sensitive to reservoir water use."
    )
    evidence = [
        "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx",
        "Lai et al., workbook PR2_REO_US_Mt.Pass_Bastnaesite, Western U.S. medium-voltage grid demands",
        "https://www.sec.gov/Archives/edgar/data/1489137/000095012310065239/d74323fwfwp.htm",
        "SRK Consulting, section 2.4.3, 12 kV connection and proposed cogeneration",
        "https://www.lcacommons.gov/us-electricity-baseline-2023-released",
        "https://www.lcacommons.gov/lca-collaboration/Federal_LCA_Commons/US_electricity_baseline",
        "Federal Electricity Baseline 1.2026-06.1, 2023 at-grid consumption and balancing-authority generation mixes",
        "https://www.epa.gov/egrid/detailed-data",
        "https://hydrosource.ornl.gov/data/datasets/eha-plant-2025/",
        "eGRID 2023 WECC hydro generator output and ORNL EHA plant operating modes, excluding pumped storage",
        "https://www.nws.usace.army.mil/Media/Fact-Sheets/Fact-Sheet-Article-View/Article/1568802/fact-sheet-chief-joseph-dam/",
        "https://www.water.ca.gov/About/Facilities",
        "https://engage.yubawater.org/colgate-powerhouse-infrastructure-restoration-project",
        "https://www.nrc.gov/facilities-safety/facility-finder/reactors/wash2",
        "https://www.nrc.gov/facilities-safety/facility-finder/reactors/palo1",
        "https://www.eia.gov/nuclear/state/california/",
        "Exact UVEK 2025 generation and U.S. high- and medium-voltage delivery inventories",
    ]
    canadian_share = 0.006739958697
    hydro = 0.215722114666
    storage_share = 0.5811036058076233
    biomass = 0.006032849550
    # Ratios from the biomass and waste components of the native U.S. production mix.
    wood, biogas, waste = 0.00769353198247917, 0.00219473508006473, 0.00345155865013206
    biomass_total = wood + biogas + waste
    domestic = (
        ("Electricity, from natural gas", "US", 0.330916129116),
        ("Electricity, hard coal, at power plant", "US", 0.136885607403),
        ("Electricity, at wind farm", "RER", 0.103159553079),
        ("Electricity, production mix photovoltaic, at plant", "US", 0.094480640727),
        ("Electricity, hydropower, at reservoir power plant, non alpine regions", "RER", hydro * storage_share),
        ("Electricity, hydropower, at run-of-river power plant", "RER", hydro * (1 - storage_share)),
        ("Electricity, nuclear, at power plant boiling water reactor", "US", 0.010667325434),
        ("Electricity, nuclear, at power plant pressure water reactor", "US", 0.057565342431),
        ("Electricity, nuclear, at power plant", "US", 0.000023820303),
        ("Electricity, at cogen 1MWth, wood chips, allocation exergy", "CH", biomass * wood / biomass_total),
        ("Electricity, at cogen with biogas engine, allocation exergy", "CH", biomass * biogas / biomass_total),
        ("Electricity from waste, at municipal waste incineration plant", "CH", biomass * waste / biomass_total),
        ("Electricity, oil, at power plant", "IE", 0.000052879153),
    )
    domestic_multiplier = (1 - canadian_share) / sum(amount for _, _, amount in domestic)
    # Follow the native U.S. voltage chain from delivered medium voltage to plant production.
    high_voltage = 1.00736587231101
    generation = 1.02108753803508 * high_voltage
    return {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Electricity, medium voltage, Western U.S., at grid",
            "reference product": "electricity, medium voltage",
            "location": "US-WECC",
            "unit": "kilowatt hour",
            "inputs": [
                {
                    **_native(name, location, "kilowatt hour"),
                    "type": "technosphere",
                    "amount": share * domestic_multiplier * generation,
                }
                for name, location, share in domestic
            ]
            + [
                {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                for name, location, unit, amount in (
                    ("Electricity, production mix", "CA", "kilowatt hour", canadian_share * generation),
                    ("Transmission network, electricity, high voltage", "CH", "kilometer", 6.82e-09 * high_voltage),
                    ("Transmission network, electricity, medium voltage", "CH", "kilometer", 1.86e-08),
                    ("Sulphur hexafluoride, liquid, at plant", "RER", "kilogram", 1.1169e-07),
                )
            ]
            + [
                {"name": name, "type": "biosphere", "categories": [compartment], "unit": unit, "amount": amount}
                for name, compartment, unit, amount in (
                    ("Heat, waste", "soil", "megajoule", 0.0046789 * high_voltage + 0.011879),
                    ("Heat, waste", "air", "megajoule", 0.088899 * high_voltage + 0.014519),
                    ("Dinitrogen monoxide", "air", "kilogram", 5e-06 * high_voltage),
                    ("Ozone", "air", "kilogram", 4.5e-06 * high_voltage),
                    ("Sulfur hexafluoride", "air", "kilogram", 1.1169e-07),
                )
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }


def reviewed_southwest_china_electricity():
    """Return the regional medium-voltage supply for the two Sichuan activities."""
    recipe_id = "clic-southwest-china-medium-voltage-electricity"
    reason = (
        "The two Sichuan bastnaesite activities buy medium-voltage electricity from the State Grid Southwest "
        "China Branch. Use 2023 generation by technology and measured interprovincial transfers to estimate "
        "the consumption mix for Sichuan, Chongqing and Tibet. Electricity from local generation and imports "
        "is pooled within each province; the delivered mix is weighted by provincial electricity use after "
        "exports. Use existing UVEK generation models, with the same technology proxies as in the UVEK Chinese "
        "mix, and apply UVEK's Chinese high- and medium-voltage distribution losses and overheads once. Retain "
        "the original positive kilowatt-hours. Annual pooling abstracts from dispatch, dedicated export flows "
        "and seasonal variation. The native Finnish reservoir and European run-of-river references approximate "
        "Chinese hydropower; reservoir water use and emissions are uncertain. The workbook does not specify "
        "an electricity reference year."
    )
    evidence = [
        "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx "
        "(PR1_REO_CN_Sichuan_Bastnaesite, medium-voltage demands)",
        "https://zenodo.org/records/20344652 (Xiong et al., workbooks 3 and 5, "
        "provincial generation by technology and 2023 transfers)",
        "https://support.ecoinvent.org/hubfs/Change-Report-v3.9.pdf (Table 53, Southwest grid geography)",
        "https://www.mee.gov.cn/ywdt/zbft/202601/t20260105_1139911.shtml "
        "(2023 Southwest regional electricity emissions and hydropower context)",
        "Exact UVEK 2025 generation and Chinese high- and medium-voltage delivery inventories",
    ]
    # The published province-by-technology balance groups generator subtypes by native generation model.
    generation = (
        ("Electricity, hard coal, at power plant", "CN", 0.310551003942845),
        ("Electricity, oil, at power plant", "FI", 0.000226887838779633),
        ("Electricity, from natural gas", "JP", 0.010747765614924),
        ("Electricity, at wind farm", "RER", 0.0373879834875733),
        ("Electricity, production mix photovoltaic, at plant", "CN", 0.0185579635034818),
        ("Electricity, hydropower, at pumped storage power plant", "CN", 0.000553059304165854),
        ("Electricity, hydropower, at reservoir power plant", "FI", 0.572543470004771),
        ("Electricity, hydropower, at run-of-river power plant", "RER", 0.0494247390583795),
        ("Electricity, nuclear, at power plant pressure water reactor", "CN", 7.12724507988583e-06),
    )
    high_voltage = 1.00476748161128
    generated = high_voltage * 1.0136773791741
    return {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Electricity, medium voltage, Southwest China, at grid",
            "reference product": "electricity, medium voltage",
            "location": "CN-SWG",
            "unit": "kilowatt hour",
            "inputs": [
                {
                    **_native(name, location, "kilowatt hour"),
                    "type": "technosphere",
                    "amount": share * generated,
                }
                for name, location, share in generation
            ]
            + [
                {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                for name, location, unit, amount in (
                    ("Transmission network, electricity, high voltage", "CH", "kilometer", 6.82e-09 * high_voltage),
                    ("Transmission network, electricity, medium voltage", "CH", "kilometer", 1.86e-08),
                    ("Sulphur hexafluoride, liquid, at plant", "RER", "kilogram", 1.1169e-07),
                )
            ]
            + [
                {"name": name, "type": "biosphere", "categories": [compartment], "unit": unit, "amount": amount}
                for name, compartment, unit, amount in (
                    ("Heat, waste", "soil", "megajoule", 0.0046789 * high_voltage + 0.011879),
                    ("Heat, waste", "air", "megajoule", 0.088899 * high_voltage + 0.014519),
                    ("Dinitrogen monoxide", "air", "kilogram", 5e-06 * high_voltage),
                    ("Ozone", "air", "kilogram", 4.5e-06 * high_voltage),
                    ("Sulfur hexafluoride", "air", "kilogram", 1.1169e-07),
                )
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }


def reviewed_south_american_aluminium_electricity():
    """Return the published IAI regional power mix delivered at medium voltage."""
    recipe_id = "clic-south-american-aluminium-medium-voltage"
    reason = (
        "The five South American RAWCLIC stages use the same aluminium-industry electricity proxy. "
        "The IAI 2019 report gives 80% hydro and 20% natural gas. Use the native reservoir hydropower "
        "and natural gas generation proxies in the UVEK Brazilian mix. Brazilian reservoir generation "
        "represents the regional hydro fleet, and the native Brazilian mix uses U.S. gas generation as "
        "its technology and fuel-supply proxy. Apply Brazilian high- and medium-voltage delivery losses "
        "and overheads once. Preserve each archived medium-voltage kilowatt-hour and the separate "
        "renewable procurement in the casting stage. The grid and generator inventories approximate the "
        "regional industry and use their own vintage, reservoir and natural gas supply assumptions."
    )
    evidence = [
        "https://international-aluminium.org/resources/2019-life-cycle-inventory-lci-data-and-environmental-metrics/ "
        "(2019 report, Table 2, SAM; South America product sheet, row 48)",
        "https://zenodo.org/records/15075067/files/Al_LCIs_BW_Final_v2.xlsx "
        "(PR1_Al_SAM, rows 12, 43, 74, 104 and 139)",
        "https://www.amazon-aluminium.jp/en/tucurui.html (Tucuruí supply to Albras and Alunorte)",
        "https://www.argentina.gob.ar/noticias/martinez-puso-en-marcha-obra-que-generara-un-ahorro-millonario-al-estado "
        "(Futaleufú supply to Aluar)",
        "Exact UVEK 2025 generation proxies and Brazilian high- and medium-voltage delivery inventories",
    ]
    # Scale the native high-voltage flows by demand from the medium-voltage network.
    high_voltage = 1.01440974018227
    generated = high_voltage * 1.04101990784618
    return {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Electricity, medium voltage, South American aluminium industry, at grid",
            "reference product": "electricity, medium voltage, aluminium industry",
            "location": "IAI Area, South America",
            "unit": "kilowatt hour",
            "inputs": [
                {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                for name, location, unit, amount in (
                    ("Electricity, hydropower, at reservoir power plant", "BR", "kilowatt hour", 0.8 * generated),
                    ("Electricity, from natural gas", "US", "kilowatt hour", 0.2 * generated),
                    ("Transmission network, electricity, high voltage", "CH", "kilometer", 6.82e-09 * high_voltage),
                    ("Transmission network, electricity, medium voltage", "CH", "kilometer", 1.86e-08),
                    ("Sulphur hexafluoride, liquid, at plant", "RER", "kilogram", 1.1169e-07),
                )
            ]
            + [
                {"name": name, "type": "biosphere", "categories": [compartment], "unit": unit, "amount": amount}
                for name, compartment, unit, amount in (
                    ("Heat, waste", "soil", "megajoule", 0.0046789 * high_voltage + 0.011879),
                    ("Heat, waste", "air", "megajoule", 0.088899 * high_voltage + 0.014519),
                    ("Dinitrogen monoxide", "air", "kilogram", 5e-06 * high_voltage),
                    ("Ozone", "air", "kilogram", 4.5e-06 * high_voltage),
                    ("Sulfur hexafluoride", "air", "kilogram", 1.1169e-07),
                )
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }


def reviewed_recycled_hdpe_for_lorry_battery():
    """Return a European recycled-pellet supply for the lorry starter battery."""
    recipe_id = "clic-mechanically-recycled-hdpe-pellets"
    reason = (
        "The reviewed lorry starter battery buys recycled HDPE granulate by mass. Use the surveyed "
        "Franklin Associates bale-to-flake and flake-to-pellet operations, with European utilities "
        "and disposal. Dutch collection, sorting and inbound transport are scaled to the sorted "
        "bale input and replace the U.S. resin-transport legs. Include the JRC European freight "
        "scenario for delivery of one kilogram of pellets. Use the European survey's measured tap "
        "water supply instead of treating the U.S. net water consumption as withdrawal. Represent "
        "reported effluent loads directly, with BOD5 as the oxygen-demand proxy, and use European "
        "incineration for the survey's sorting and reclamation wastes. Use named compound inputs "
        "on their active bases and native chemical proxies for the unspecified auxiliaries. "
        "The starting resin is at the recycling cut-off. No virgin HDPE production, recovery credit "
        "or battery casing fabrication is included. The archive gives no supplier, grade or route. "
        "The mix represents generic recycled pellets following the stated material choice."
    )
    evidence = [
        "https://zenodo.org/records/24278693 (lorry lead-acid battery, publication 5528)",
        "https://www.polyart.com/wp-content/uploads/2020/07/2018-APR-Recycled-Resin-Report.pdf "
        "(Franklin Associates, Table 2-5, physical reclaimer inventory)",
        "https://cedelft.eu/wp-content/uploads/sites/2/2024/10/CE_Delft_230408_OBBOTEC-SPEX_carbon_footprint_assessment_Def.pdf "
        "(CE Delft, Table 3, collection and sorting per tonne of sorted HDPE)",
        "https://nexus.openlca.org/ws/files/38593 (PRIMUS HDPE gate-to-gate, Table 1, tap water)",
        "https://publications.jrc.ec.europa.eu/repository/bitstream/JRC129008/JRC129008_01.pdf "
        "(Annex 7.2(a), European recycling disposal and granulate logistics)",
        "https://afdc.energy.gov/fuels/properties (net heating values and standard gas equivalence)",
        "Exact UVEK 2025 cut-off resin, utilities, chemicals, freight, incineration and elementary flows",
    ]
    sorted_bales = 1.192
    kg_per_batch = 1_000 * 0.45359237
    mj_per_btu = 0.00105505585262
    diesel = 0.043 * 128_488 * mj_per_btu / kg_per_batch
    gas = 168 * (128_488 / 139.30) * mj_per_btu / kg_per_batch
    propane = (0.015 + 0.14) * 84_250 * mj_per_btu / kg_per_batch
    inputs = (
        ("xx Recycling PE", "RER", "kilogram", sorted_bales),
        ("Transport, municipal waste collection, lorry 21t", "CH", "ton kilometer", 0.050 * sorted_bales),
        (
            "Transport, freight, lorry, diesel, 26t gross weight, 2020, EURO-VI, regional delivery",
            "RER",
            "ton kilometer",
            0.370 * sorted_bales + 0.0011,
        ),
        ("Electricity, low voltage, at grid", "NL", "kilowatt hour", 0.220 * sorted_bales / 3.6),
        ("Electricity, low voltage, at grid", "ENTSO-E", "kilowatt hour", (87.8 + 151) / kg_per_batch),
        ("Natural gas, burned in industrial furnace 1MW", "CH", "megajoule", gas),
        ("Diesel, burned in building machine, average", "CH", "megajoule", diesel),
        ("Propane,butane, burned in boiler condensing modulating 50kW", "CH", "megajoule", propane),
        ("Tap water, water balance according to MoeK 2013, at user", "RER", "kilogram", 1.90),
        ("Sodium hydroxide, 50% in H2O, membrane cell, at plant", "RER", "kilogram", 0.00235 * 0.50),
        ("Soap, at plant", "RER", "kilogram", 0.00199),
        ("Silicone product, at plant", "RER", "kilogram", 0.00149),
        ("Aluminium sulphate, powder, at plant", "RER", "kilogram", 0.00027),
        ("Iron (III) chloride, 40% in H2O, at plant", "CH", "kilogram", 0.0000043),
        ("Hydrogen peroxide, 50% in H2O, at plant", "RER", "kilogram", 0.000000029 * 0.35),
        ("Sodium hypochlorite, 15% in H2O, at plant", "RER", "kilogram", 0.00014 * 0.125),
        ("Chemicals inorganic, at plant", "GLO", "kilogram", 0.000047),
        ("Chemicals organic, at plant", "GLO", "kilogram", 0.0000089),
        ("Disposal, polyethylene, 0.4% water, to municipal incineration", "CH", "kilogram", 0.010 * sorted_bales),
        ("Disposal, municipal solid waste, 22.9% water, to municipal incineration", "CH", "kilogram", 0.192 + 0.0262),
        ("Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul", "RER", "ton kilometer", 0.130),
        ("Transport, freight, rail", "RER", "ton kilometer", 0.240),
        ("Transport, barge", "RER", "ton kilometer", 0.270),
    )
    effluent = (
        ("BOD5, Biological Oxygen Demand", 0.00031),
        ("COD, Chemical Oxygen Demand", 0.00054),
        ("Suspended solids, unspecified", 0.00042),
        ("Dissolved solids", 0.00010),
    )
    return {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Polyethylene, HDPE, mechanically recycled pellets, delivered",
            "reference product": "polyethylene, high density, granulate, recycled",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                for name, location, unit, amount in inputs
            ]
            + [
                {"name": name, "type": "biosphere", "categories": ["water"], "unit": "kilogram", "amount": amount}
                for name, amount in effluent
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }


def reviewed_electric_road_cable():
    """Return the exact cable mapping built from the published electric-road model."""
    source = {
        "name": "cable production, unspecified",
        "reference product": "cable, unspecified",
        "location": "GLO",
        "unit": "kilogram",
    }
    recipe_id = "clic-axqj-low-voltage-power-cable"
    reason = (
        "The electric-road inventory buys the AXQJ 1 kV power cable by kilogram. The original study lists aluminium "
        "conductors, a copper screen and polyethylene insulation. Use that material split and the published Danish "
        "cable manufacturing energy per kilogram of each material, derived from the Southwire process inventory. "
        "Use UVEK primary metals, LDPE as the insulation and sheath proxy, European electricity and Swiss industrial "
        "gas combustion on a net fuel basis. Keep the original cable mass. The estimates use the net material "
        "requirements and cover production up to the finished cable at the factory."
    )
    evidence = [
        "https://www.mdpi.com/2071-1050/10/4/1148",
        "Schulte and Ny, section 4.2 and Table 6, AXQJ 1 kV 3 × 70/21 material masses",
        "https://clic.psi.ch/datasets/cables/versions/1.0.2/",
        "https://doi.org/10.1007/s11367-013-0632-y",
        "Turconi et al., section 3.1, cable manufacturing electricity and heat",
        "https://bren.ucsb.edu/sites/default/files/2020-10/Cable_FinalReport.pdf",
        "Bumby et al., Appendix 3, metal preparation and cable extrusion; gas energy is fuel input for aluminium melting",
        "https://www.epa.gov/sites/default/files/2016-03/documents/stationaryemissions_3_2016.pdf",
        "US EPA, section 3.3, natural gas conversion from gross to net calorific value",
        "https://www.epd-global.com/getfile.php/13177346-1741651770/EPDer/Byggevarer/NEPD-9150-8703_AXQJ-Pure-3x70-21.pdf",
        "Prysmian AXQJ Pure 3x70/21, cable construction, independent of the road study's mass",
    ]
    # Schulte and Ny, Table 6, material masses per kilometre of electric road.
    aluminium, copper, polyethylene = 363, 121, 216
    cable_mass = aluminium + copper + polyethylene
    # Turconi et al., section 3.1, manufacturing electricity per kg of each material.
    electricity = aluminium * 0.458 + copper * 0.231 + polyethylene * 0.156
    # The Southwire fuel estimate uses US therms. The native furnace takes net fuel energy.
    gas = aluminium * 1.79 * 0.90
    return rule_identifier("ecoinvent-3.x-to-uvek-2025-technosphere", source), {
        "source": source,
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Power cable, aluminium conductor, copper screen, 1 kV, at plant",
            "reference product": "AXQJ low-voltage power cable",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {**_native(name, location, unit), "type": "technosphere", "amount": amount / cable_mass}
                for name, location, unit, amount in (
                    ("Aluminium, primary, at plant", "RER", "kilogram", aluminium),
                    ("Copper, primary, at refinery", "RER", "kilogram", copper),
                    ("Polyethylene, LDPE, granulate, at plant", "RER", "kilogram", polyethylene),
                    ("Electricity, medium voltage, at grid", "RER", "kilowatt hour", electricity),
                    ("Natural gas, burned in industrial furnace 1MW", "CH", "megajoule", gas),
                )
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }


def apply_electric_road_cable(resource):
    """Add the reviewed cable supplier after retiring the legacy rule."""
    rule_id, decision = reviewed_electric_road_cable()
    recipe_id = decision["target"]["recipe_ref"]
    if resource["recipes"].setdefault(recipe_id, decision["recipe"]) != decision["recipe"]:
        raise ValueError(f"CLIC recipe collision for {recipe_id}.")
    rule = {
        "id": rule_id,
        "source": decision["source"],
        "target": decision["target"],
        "conversion_factor": decision["factor"],
        "classification": "proxy",
        "confidence": 0.7,
        "mapping_method": "reviewed_clic_public_cable_materials_and_manufacturing",
        "reference_flow_sign_review": {
            "status": "unresolved",
            "reason": "Use only the verified exact-source cable decision.",
            "evidence": decision["evidence"],
            "profiles": [_clic_profile_review(decision)],
        },
        "review_ref": intern_review(resource, {"rationale": decision["reason"], "evidence": decision["evidence"]}),
    }
    existing = next((previous for previous in resource["replace"] if previous["id"] == rule_id), None)
    if existing is None:
        additions_start = next(
            (i for i, item in enumerate(resource["replace"]) if item["mapping_method"] == "reviewed_clic_supplier"),
            len(resource["replace"]),
        )
        resource["replace"].insert(additions_start, rule)
    elif rule != existing:
        raise ValueError(f"CLIC replacement collides with rule {rule_id}.")
    refresh_forward_coverage(resource)


def _passenger_brake_wear_inputs():
    """Calculate the public brake-particle composition per kilogram of TSP."""
    # EMEP/EEA 2025 update, tables 3-10 and 3-12. The PAH total covers the three quantified species.
    composition_ppm = {
        "Aluminium III": 2050,
        "Antimony ion": 10000,
        "Arsenic ion": 67.5,
        "Barium II": 38520,
        "Bromine": 40,
        "Cadmium II": 22.4,
        "Calcium II": 7700,
        "Carbon": 26100,
        "Chlorine": 1500,
        "Chromium III": 2311,
        "Cobalt II": 6.4,
        "Copper ion": 51112,
        "Iron ion": 209667,
        "Lead II": 6072,
        "Lithium I": 55.6,
        "Manganese II": 2460,
        "Molybdenum VI": 10000,
        "Nickel II": 327,
        "Nitrate": 1600,
        "Organic carbon": 107000,
        "PAH, polycyclic aromatic hydrocarbons": 0.74 + 0.42 + 0.62,
        "Potassium I": 523.5,
        "Selenium IV": 20,
        "Silicon": 67900,
        "Sodium I": 7740,
        "Strontium II": 520,
        "Sulfate": 33400,
        "Tin ion": 7000,
        "Titanium ion": 3600,
        "Vanadium V": 660,
        "Zinc II": 8676,
    }
    amounts = {name: parts_per_million / 1_000_000 for name, parts_per_million in composition_ppm.items()}
    # Table 3-7 gives cumulative PM2.5 and PM10 fractions. Use disjoint size bins.
    amounts.update(
        {
            "Particulate Matter, < 2.5 um": 0.39,
            "Particulate Matter, > 2.5 um and < 10um": 0.59,
            "Particulate Matter, > 10 um": 0.02,
            # Simons 2016, table 5 retains the original SO2 reporting convention.
            "Sulfur dioxide": 0.0356,
        }
    )
    return [
        {
            "name": name,
            "categories": ["air", "urban air close to ground"],
            "unit": "kilogram",
            "type": "biosphere",
            "amount": amount,
        }
        for name, amount in sorted(amounts.items())
    ]


def reviewed_clic_endpoints():
    """Return the selected targets, reference factors and evidence for these suppliers."""
    packed_lime_delivery_reason = (
        "Both BAT4EVER lithium hexafluorophosphate variants buy packed hydrated lime by commercial-product "
        "mass for neutralisation. The native lithium-salt inventory uses the same packed Swiss product. "
        "Its road and rail freight, divided by its incoming chemical mass, represent 100 km by road and "
        "600 km by rail. Notter et al. describe the same generic European inorganic-chemical delivery model. "
        "Use native packed lime and apply the two native European freight services to the recorded lime mass "
        "once. The archived variants have no separate freight exchanges. The model preserves the lime basis "
        "and supply boundary. The European delivery distances and modes are proxies for the unspecified "
        "routes in the Chilean and Chinese variants."
    )
    packed_lime_delivery_evidence = [
        "https://zenodo.org/records/12724733 (BAT4EVER workbook, 6.Electrolyte, rows 152 and 202)",
        "https://pstorage-acs-6854636.s3.amazonaws.com/4414579/es903729a_si_001.pdf "
        "(Notter et al., Table S10, packed hydrated lime and road and rail freight)",
        "UVEK 2025 lithium hexafluorophosphate at plant, CN, incoming chemicals and freight services",
    ]
    packed_lime_recipe = "clic-delivered-packed-hydrated-lime-for-lithium-salt"
    cerro_matoso_gas_reason = (
        "The reviewed Colombian ferronickel inventories use high-pressure natural gas as a delivered "
        "fuel input. Supply one standard cubic metre with the native Colombian production mix and "
        "the documented 83.2 km dedicated onshore route from Jobo to Cerro Matoso. Convert cubic metres "
        "to transport mass with the public ESU reference density. Use the native pipeline model for "
        "compression, leakage and infrastructure. Preserve the archived gas volume and any foreground "
        "fuel use or emissions. The national extraction mix and average pipeline model approximate the "
        "contracted fields and dedicated line. The site gas composition remains unspecified."
    )
    cerro_matoso_gas_evidence = [
        "https://zenodo.org/records/15075067/files/Ni_LCIs_BW_Final_v2.xlsx",
        "RAWCLIC nickel workbook, PR4_FeNi_CO_RKEF_Laterites, rows 12 and 25",
        "https://www.minambiente.gov.co/wp-content/uploads/2022/02/Informe-Auditoria-de-Cumplimiento-T-733-de-2017-Cerro-Matoso.pdf",
        "https://esu-services.ch/fileadmin/download/meili-2023-LCI%20for%20the%20oil%20and%20gas%20extraction.pdf",
        "ESU crude oil and natural gas extraction report, section 5.2.1, standard volume and density",
    ]
    refined_soy_oil_evidence = [
        "https://zenodo.org/records/24278693",
        "https://www.nopa.org/wp-content/uploads/2024/02/2024-US-Soy-LCA-Study_PEER-REVIEW-FINAL.pdf",
        "https://publications.anl.gov/anlpubs/2025/02/193611.pdf",
        "https://doi.org/10.1002/bbb.2348",
        "https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf",
        "https://www.ipcc-nggip.iges.or.jp/public/2006gl/pdf/2_Volume2/V2_1_Ch1_Introduction.pdf",
    ]
    refined_soy_oil_reason = (
        "The reviewed corn ethanol scenarios credit refined vegetable oil at one kilogram per kilogram "
        "of coproduct oil. Represent the displaced oil with virgin US refined soybean oil at the refinery. "
        "US soybean oil and distillers corn oil are feedstock options for renewable fuels. The credit "
        "preserves the published substitution and co-product allocation. Add the measured average refining inputs from NOPA "
        "Table 7.1 to the degummed US mill oil. Interpret the reported fuel energy as gross and convert "
        "to net energy using IPCC defaults. The native European furnaces, activated-earth proxy and "
        "average wastewater treatment approximate the processing stage. The reported crude oil mix "
        "also includes un-degummed oil. The proxy ends at the co-located refinery gate."
    )
    megajoules_per_million_btu = 1055.0559
    sorghum_feed_credit_evidence = [
        "https://zenodo.org/records/24278693",
        "https://www.nopa.org/wp-content/uploads/2020/10/NOPA-SBM-Trading-Rules_effective-October-1-2020.pdf",
        "https://www.sec.gov/Archives/edgar/data/1378684/000091205701544422/a2066153zs-4.htm",
        "https://agrocienciauruguay.uy/index.php/agrociencia/article/download/981/1684?inline=1",
        "Exact UVEK 2025 US oil-mill soybean meal reference with hulls",
    ]
    epr_evidence = [
        "https://zenodo.org/records/24278693",
        "https://doi.org/10.1177/0957650912440549",
        "UVEK 2025 regional materials and heat inventory",
    ]
    galvalume_evidence = [
        "https://zenodo.org/records/24278693",
        "https://clic.psi.ch/datasets/aluminium-zinc-silicon-coating-production-hot-dip-on-distribution-pipe/versions/1.0.0/",
        "https://clic.psi.ch/datasets/aluminium-zinc-silicon-coating-production-hot-dip-on-transmission-pipe/versions/1.0.0/",
        "https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2022-12/FMP%20BREF_Final%20Version.pdf",
    ]
    supplied_pvc = {
        "target": _native("Polyvinylchloride, at regional storage", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed EPR equipment and solvent capture construction inventories use supplied PVC. "
            "The ecoinvent release chain splits the historical PVC market into regional weighted mixes. "
            "The native supplier provides finished emulsion and suspension polymerised PVC with regional freight. "
            "Preserve total polymer mass and any transport modelled separately in the foreground. "
            "Use the native PVC type shares, sourcing and delivery assumptions."
        ),
        "evidence": [
            *epr_evidence,
            "https://doi.org/10.1038/s41467-022-31146-1",
            "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf",
        ],
    }
    european_polycarbonate = {
        "target": _native("Polycarbonate, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed EPR cabinets, switchgear, PV inverters and PV electrical installations specify European "
            "plant-gate polycarbonate. The original PV installation tables confirm the reported resin masses. "
            "The ecoinvent release chain splits this input into European country suppliers for the same resin. "
            "The native PlasticsEurope supplier represents European resin production by kilogram. Production "
            "technology shares, electricity and emissions coverage differ. Preserve total resin mass and the "
            "separately modelled foreground freight."
        ),
        "evidence": [*epr_evidence, POLYCARBONATE, PVPS_INVENTORIES, PV_ELECTRICAL_INSTALLATIONS],
    }
    epr_hdpe = {
        "target": _native("Polyethylene, HDPE, granulate, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The original EPR cabinet and medium-voltage switchgear exchanges specify factory-gate HDPE "
            "granulate. The ecoinvent release chain splits that recorded input into transport-inclusive "
            "markets with several geographical labels. The native European PlasticsEurope inventory supplies "
            "HDPE granulate by kilogram at the plant. This approximation uses the originally specified "
            "European material supply and retains the original total purchased mass and foreground freight."
        ),
        "evidence": [
            *epr_evidence,
            "https://plasticseurope.org/sustainability/circularity/life-cycle-thinking/eco-profiles-set/",
        ],
    }
    shredding = _native("Shredding, electrical and electronic scrap", "CH", "kilogram")
    shredder_gate_evidence = [
        "UVEK 2025 Swiss collection and shredding inventory",
        WEEE_STUDY,
    ]
    shredder_gate_reason = (
        "Both references supply mechanical shredding by kilogram of electrical and electronic waste. The helper "
        "keeps the UVEK plant electricity, infrastructure and direct emissions with their original uncertainty "
        "and leaves collection outside the plant gate. The Swiss plant model and its waste composition represent "
        "the same mechanical size-reduction stage."
    )
    wood_gasification = "https://doi.org/10.1039/D0SE01637C"
    forest_chip_evidence = [
        wood_gasification,
        "https://ec.europa.eu/eurostat/databrowser/view/for_remov/default/table?lang=en",
        "https://www.fao.org/4/j2132e/J2132e16.htm",
        "UVEK 2025 German and Swedish dry-mass chips from sustainable forests",
    ]
    forest_chip_reason = (
        "The wood-gasification inventories require a kilogram dry basis of chips from German and Swedish "
        "softwood and hardwood forests. Use 2019 Eurostat fuelwood removals under bark in each country and "
        "species group, converted to dry mass with FAO/IPCC basic wood densities. Spruce and beech represent "
        "the German groups, and pine and birch represent the Swedish groups. These are public proxies for the "
        "allocation, and the four native inventories represent primary chipped forest wood at the forest road. "
        "The original supplier mix and delivery after the forest road differ. Preserve the dry biomass demand "
        "and foreground carbon accounting."
    )
    # Eurostat for_remov, 2019 RW_FW under bark in thousand cubic metres, multiplied by FAO/IPCC basic density.
    fuelwood_dry_mass = [
        ("spruce", "DE", 9364.25 * 0.40),
        ("beech", "DE", 16503.37 * 0.58),
        ("pine", "SE", 2700 * 0.42),
        ("birch", "SE", 2700 * 0.51),
    ]
    total_dry_mass = sum(mass for _, _, mass in fuelwood_dry_mass)
    wastewater_gate_evidence = [
        wood_gasification,
        "https://github.com/polca/premise/blob/8a4085813b2a821db3eb741561aa612ad819ff76/"
        "premise/data/additional_inventories/lci-hydrogen-wood-gasification.xlsx",
        "https://github.com/polca/premise/blob/850286212ca71e44ebbc0c90909640a5c5db62ae/"
        "premise/data/additional_inventories/lci-synfuels-from-methanol.xlsx",
        "https://zenodo.org/records/24278693",
        "https://www.doka.ch/13_IV_WastewaterTreatment.pdf",
        "UVEK 2025 class 4 municipal wastewater treatment and separate sewer-grid inventory",
    ]
    wastewater_gate_reason = (
        "The reviewed wood-gasification and methanol inventories use generic wastewater treatment at a plant "
        "with nominal capacity of one million cubic metres per year. The native Swiss class 4 represents a "
        "comparable scale using Doka's municipal wastewater per person equivalent. Remove the separately identified "
        "deterministic "
        "UVEK sewer-grid infrastructure input to represent the treatment-plant boundary. The native utilities, "
        "sludge pathways and modelled releases remain a proxy for the generic service in the foreground. "
        "Convert negative wastewater to a positive treatment demand per cubic metre."
    )
    pig_iron_effluent_reason = (
        "The Mount Weld monazite workbook routes wastewater to the pig-iron effluent treatment model as a "
        "proxy. The native class 3 model treats the same reference effluent. Remove its separate sewer-grid "
        "infrastructure to preserve the workbook's plant-gate service. Keep the native treatment plant, "
        "utilities, sludge and modelled releases, including the overflow contributions bundled with some "
        "surface-water emissions. The native model represents Swiss treatment of the published proxy. "
        "The actual mine effluent and receiving facility are unspecified. Convert the negative cubic metres "
        "of wastewater into positive treatment demand."
    )
    pig_iron_effluent_evidence = [
        "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx "
        "(PR4_REO_AU-MY_MtWeld_Monazite, row 18)",
        "https://www.doka.ch/06_WastewaterDoka2021.pdf (Table 18.3, corresponding pig-iron effluent inventories)",
        "https://www.doka.ch/13_IV_WastewaterTreatment.pdf (sections 3.1 and 4.2, treatment and overflow boundary)",
        "Exact UVEK 2025 class 3 pig-iron effluent and separate sewer-grid inventories",
    ]
    methanol_facility = "https://clic.psi.ch/datasets/methanol-production-facility-construction/versions/1.0.0/"
    catalyst_evidence = [
        "https://zenodo.org/records/24278693",
        "https://doi.org/10.1039/C9SE00658C",
        "https://doi.org/10.1016/j.renene.2019.07.010",
        "https://doi.org/10.1021/es500191g",
        "https://doi.org/10.1002/anie.202504280",
        "Exact ecoinvent 3.12 and UVEK 2025 oxide supply inventories",
    ]
    solvent_dac = (
        "https://github.com/polca/premise/blob/f02894b4e1ac01a76196f90662e9c91a59dde7b4/"
        "premise/data/additional_inventories/lci-carbon-capture.xlsx"
    )
    sorbent_dac_construction = (
        "https://clic.psi.ch/datasets/direct-air-capture-system-sorbent-based-100ktco2/versions/1.0.0/"
    )
    sorbent_dac_study = "https://doi.org/10.1038/s41560-020-00771-9"
    dac_retirement_evidence = [
        solvent_dac,
        "https://doi.org/10.1038/s41467-022-31146-1",
        sorbent_dac_study,
    ]
    dac_construction_evidence = [
        solvent_dac,
        "https://doi.org/10.1038/s41467-022-31146-1",
    ]
    dac_landfill_evidence = [
        *dac_retirement_evidence,
        "https://www.doka.ch/13_V_building_material_disposal.pdf",
        "https://www.bafu.admin.ch/en/landfills",
    ]
    pelamis_abrasive_evidence = [
        "https://clic.psi.ch/datasets/sand-blasting/versions/1.0.0/",
        "https://doi.org/10.1007/s11367-018-1504-2",
        "Thomson et al., supplementary Table S1.5 and notes 9–10",
        "Exact UVEK 2025 sand and compressed-air inventories",
    ]
    calcination_heat_evidence = [
        "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx (PR5_REO_CN_IAC, rows 84–99)",
        "https://doi.org/10.1016/j.resconrec.2016.05.006 (Vahidi et al., Table 2, calcination heat proxy)",
        "https://www.bafu.admin.ch/dam/en/sd-web/jJ0hrb9-EBjK/life-cycle-inventories-of-steel-and-iron-processes.pdf "
        "(section 5.4.4 and Tables 9–10, native combustion boundary)",
        "https://doi.org/10.1016/j.enconman.2026.121048 (Wang et al., Eq. 1 and BFG-1 efficiency)",
    ]
    calcination_heat_reason = (
        "The rare-earth workbook buys useful heat from seven regional blast-furnace-gas references. "
        "Keep the recorded heat energy per branch. Supply one megajoule at the modelled boiler outlet "
        "with native European blast-furnace gas combustion, using Wang et al.'s 90.93% thermal efficiency "
        "on the lower-heating-value basis. The native combustion inventory treats the recovered gas as "
        "a residue and includes plant infrastructure and combustion emissions. The helper represents "
        "heat only. It uses one combustion inventory for all seven regions and does not add a power "
        "coproduct, distribution losses, a particular delivery temperature, or kiln reaction emissions."
    )
    calcination_heat_recipe = "clic-blast-furnace-gas-useful-heat"
    reviews = {
        "bp-6206d7098aaa1c8e": {
            "target": _native("Aluminium scrap, new, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "retired_recipe": "regional-freight-market-composition-7d238ff041c11ed63168",
            "reason": (
                "The Wickerts pouch and positive tab buy new production scrap by positive mass. The Ellingsen "
                "recipes use European plant-gate aluminium and model rolling separately. Use the native European "
                "uncoated process scrap inventory for the archived scrap share. Its reference is before remelting "
                "and its own road and rail freight represents delivery to the plant. Preserve the separate native "
                "primary ingot and rolling exchanges. The geography, distances and scrap allocation reflect UVEK."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (records 1174 and 1175, separate new scrap and ingot)",
                "https://doi.org/10.1021/acssuschemeng.3c00141",
                "https://media.springernature.com/original/springer-static/esm/art%3A10.1111%2Fjiec.12072/MediaObjects/"
                "44498_2014_1801016_MOESM1_ESM.pdf (Tables S14 and S16)",
                "https://www.dflca.ch/inventories/Hintergrund/Stolz_Frischknecht_2016-Oekobilanz-Aluminium-Bauprodukte_v1.0-Web.pdf"
                " (section 3.4, process scrap before remelting)",
                "Exact UVEK 2025 new production scrap reference with road and rail freight",
            ],
        },
        **{
            rule_id: {
                "target": {"recipe_ref": calcination_heat_recipe},
                "factor": 1,
                "reason": calcination_heat_reason,
                "evidence": calcination_heat_evidence,
                "recipe": {
                    "name": "Heat, recovered blast furnace gas combustion",
                    "reference product": "useful heat from blast furnace gas",
                    "location": "RER",
                    "unit": "megajoule",
                    "inputs": [
                        {
                            **_native("Blast furnace gas, burned in power plant", "RER", "megajoule"),
                            "type": "technosphere",
                            "amount": 1 / 0.9093,
                        }
                    ],
                    "rationale": calcination_heat_reason,
                    "evidence": calcination_heat_evidence,
                },
            }
            for rule_id in (
                "bp-207b8e01fe8215d9",
                "bp-6090afc7cd04780d",
                "bp-bf37a92c9bddc951",
                "bp-8d97c1ff3a07888a",
                "bp-f3dbd40614da11b9",
                "bp-b2ed5697620a295b",
                "bp-c9ba296ec8070b04",
            )
        },
        "bp-dbd744f486420f56": {
            "target": _native("Silica sand, at plant", "DE", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis inventory specifies silica sand as a jet-blasting abrasive without a special grade. "
                "The German UVEK inventory supplies dried silica sand by mass and uses the same quarrying and "
                "drying approach as the German supplier of the source market. The UVEK approximation uses "
                "one regional plant and its upstream transport in place of the global supply mix and omits finished "
                "sand delivery. Keep the abrasive mass and foreground particulate emissions."
            ),
            "evidence": pelamis_abrasive_evidence,
        },
        "bp-35f006d9a418169d": {
            "target": _native("Glass tube, borosilicate, at plant", "DE", "kilogram"),
            "factor": 1,
            "reason": (
                "The original SHIFT6m resistor contains an input of formed borosilicate glass tubing by mass "
                "and identifies the German process in its location note. The native German plant manufactures "
                "the same tube material. Use the plant-gate approximation for this recorded component input. "
                "The global source market also includes delivery. Preserve the recorded material mass and "
                "the separate resistor manufacturing and transport stages."
            ),
            "evidence": [
                "https://data.mendeley.com/datasets/w3gyzc4x5s/1 (SHIFT6m LP:Resistor process file)",
                "https://www.aramis.admin.ch/Default?DocumentID=63911&Load=true (German borosilicate glass tube)",
                "Exact UVEK 2025 German glass-tube production reference",
            ],
        },
        "bp-0f9ee5b4b2da23d7": {
            "target": _native("Flax straw scutching, long fibers", "FR", "kilogram"),
            "factor": 1,
            "reason": (
                "The two GENESIS 2050 biofibre recipes purchase generic flax fibre by mass before composite "
                "manufacture. The source producers stop at fibre extraction from retted straw. The native French "
                "inventory supplies long scutched flax fibre as the bulk reinforcement proxy on the same "
                "kilogram basis. It uses different cultivation, fibre separation and co-product modelling. "
                "Keep the positive fibre quantities and separate resins and manufacturing exchanges. The native "
                "supply ends at scutching and has no specified finished fibre delivery, yarn or fabric."
            ),
            "evidence": [
                "https://zenodo.org/records/8250228 (2050 PEMFC-bat and SOFC-bat Base workbooks, Airframe rows 44 and 56–57)",
                "https://doi.org/10.1016/j.jmapro.2023.01.068 (flax reinforcement and the distinct stages of fibre preparation)",
                "https://allianceflaxlinenhemp.eu/fr/document_resources/13/telecharger (long scutched fibre supply stage)",
                "Exact ecoinvent 3.12 cut-off market and producer boundary check and native UVEK 2025 French flax inventory",
            ],
        },
        "bp-27e0e016d220f97f": {
            "target": _native("Polymethyl methacrylate, beads, at plant", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The original SHIFT6m resistor buys polymethyl methacrylate beads as polymer feedstock. "
                "The CLIC archive links a more general polymethyl methacrylate market. Restore the documented "
                "bead form with the native European polymerisation inventory. Keep the archived mass and the "
                "foreground production assumptions. The native model ends at the resin plant and omits "
                "delivery of the finished beads."
            ),
            "evidence": [
                "https://data.mendeley.com/datasets/w3gyzc4x5s/1 (SHIFT6m LP:Resistor process file)",
                "https://data.europa.eu/data/datasets/jrc-eplca-67116372-6605-4c48-a973-e0445b81dd29 "
                "(European plant-gate polymethyl methacrylate beads)",
                "Exact UVEK 2025 European polymethyl methacrylate bead production reference",
            ],
        },
        "bp-31bf9327e3a0bc7b": {
            "target": _native(
                "Compressed air, average installation, <30kW, 8 bar gauge, at supply network", "RER", "cubic meter"
            ),
            "factor": 1,
            "reason": (
                "The Pelamis inventory specifies locally supplied jet-blasting air and uses a European average "
                "installation below 30 kW at 800 kPa gauge. The source exchange already includes the supply network "
                "despite its generation label. The selected UVEK installation supplies air at the same gauge pressure, "
                "uses the same compressor class and includes its distribution network. Keep the recorded cubic metres "
                "of supplied air. Electricity, leakage and equipment assumptions differ."
            ),
            "evidence": pelamis_abrasive_evidence,
        },
        "bp-2164b416522ac0c4": {
            "target": _native("Battery cell, NMC-622", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed CLIC reference buys finished NMC622 lithium-ion cells by mass. "
                "The source market is supplied mainly by Chinese production. The native UVEK profile also "
                "models Chinese cell assembly and includes finished-cell ocean and road delivery. Its route "
                "represents Chinese supply to Europe, and the global market instead includes other producers "
                "and also models rail and air. Keep the cell mass and the separate CLIC capacity assumption. "
                "Cell design, energy use, material supply and finished-cell freight assumptions differ."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/market-for-battery-cell-li-ion-nmc622/versions/1.0.2/",
                MOBITOOL_BATTERY_INTEGRATION,
                VEHICLE_INVENTORY_STUDY,
                "https://www.iea.org/reports/global-critical-minerals-outlook-2025/beyond-nmc-batteries-supply-chain-issues-for-emerging-battery-technologies",
                "Exact UVEK 2025 NMC-622 cell and ecoinvent 3.12 global delivered-cell market",
            ],
        },
        "bp-c729f88c8602eb96": {
            "target": {"recipe_ref": "cutoff-stock-d51d28a616ca138e3db9"},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The lithium–sulfur cell and module sorting inventories send separated aluminium out of "
                "the studied system before recycling. Both the archived and 3.12 markets link that material "
                "to the same production-only cut-off stock and also model freight. Use the already reviewed "
                "cut-off stock for these signed handovers. This retains the outgoing mass and removes the "
                "negative market freight contribution, which the source study gives no basis to claim. "
                "Keep the recorded energy used in shredding and sorting."
            ),
            "evidence": [
                *LITHIUM_SULFUR_BUS_BARS[:2],
                "https://clic.psi.ch/datasets/shredding-and-sorting-cell-for-lis-battery/",
                "https://clic.psi.ch/datasets/shredding-and-sorting-module-for-lis-battery/",
                "Verified positive production-only allocated aluminium stock in ecoinvent 3.9 and 3.12 cut-off",
            ],
        },
        "bp-ac0e66ba02739e93": {
            "target": _native("Sodium sulphate, powder, production mix, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Malaysian rare-earth solvent-extraction workbook purchases anhydrous sodium sulphate "
                "by kilogram. The current source market has a positive reference for the same dry salt. "
                "The native powder supplies that salt by mass using a European production mix. Keep the "
                "archived dose, water, other reagents and separately modelled freight. Native production "
                "and allocation differ, and the plant-gate supplier omits generic finished-product delivery."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx "
                "(PR4_REO_AU-MY_MtWeld_Monazite, row 146)",
                "Exact ecoinvent 3.12 cut-off and UVEK 2025 positive reference output checks",
            ],
        },
        "bp-7ef361e0dafa8736": {
            "target": _native("Phosphoric acid, industrial grade, 85% in H2O, at plant", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The vanadium flow battery inventory purchases industrial-grade phosphoric acid as an electrolyte "
                "additive. Both suppliers report kilograms of active H3PO4 and model wet-process acid purified "
                "by solvent extraction and supplied at 85% strength. Preserve the active acid mass. The native "
                "European plant uses its own upstream feedstock, utilities and waste treatment and omits the "
                "finished-acid delivery in the global market."
            ),
            "evidence": [
                ORGANIC_FLOW_BATTERIES,
                "https://clic.psi.ch/datasets/additive-production-h3po4-for-vrfb/",
                SWISS_CHEMICAL_INVENTORIES,
                DRY_CHEMICAL_BASIS,
                "Althaus et al., Life Cycle Inventories of Chemicals, section 63.1",
            ],
        },
        "bp-4d3399f22574aeb4": {
            "target": _native("Ammonium chloride, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Chaerhan lithium-selective adsorption inventory uses bulk ammonium chloride as a reagent "
                "and requests kilograms of the salt. The native modified Solvay process supplies that salt and "
                "matches one of the global market's production routes, which is used industrially in China. "
                "Keep the original reagent mass. The native plant uses different utilities, upstream supply and "
                "co-product allocation and omits the other production routes and finished-salt distribution."
            ),
            "evidence": [
                "https://doi.org/10.1016/j.resconrec.2022.106611",
                "https://clic.psi.ch/datasets/lithium-brine-production-from-li-ion-selective-adsorption/",
                "https://www.govinfo.gov/content/pkg/CHRG-114shrg98910/pdf/CHRG-114shrg98910.pdf",
                "Exact ecoinvent 3.12 market and UVEK 2025 modified Solvay production inventories",
            ],
        },
        "bp-e82e3e6afef57143": {
            "target": _native("Sodium chlorate, powder, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The four RAWCLIC copper anode slime inventories buy sodium chlorate powder by product mass. "
                "They give no finished-reagent freight route or supplier specification. Reuse native dry sodium "
                "chlorate as a factory-gate proxy and retain the kilograms for each allocated refining inventory. "
                "The proxy omits finished-powder distribution and uses European electricity and its own "
                "upstream supplies and waste treatment."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067 (Au, Ag, Se and Te copper anode slime sheets, row 16)",
                "https://www.nouryon.com/globalassets/inriver/resources/epd-sodium-chlorate-2023-2028.pdf (dry product)",
                "Exact UVEK 2025 plant-gate reference and existing sodium chlorate producer approval bp-5db8ba3b1a830b76",
            ],
        },
        "bp-f6c12fce58c094e9": {
            "target": _native("Heavy fuel oil, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed RAWCLIC bauxite and alumina inventories buy generic heavy fuel oil by mass "
                "after converting the reported survey fuel energy. The native European storage inventory "
                "provides petroleum heavy fuel oil with refinery supply, transport and storage. Retain the "
                "published kilograms and separate combustion, emissions and other fuels. The native regional "
                "supply represents the unspecified delivered fuel and uses its own refinery and routing."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/Al_LCIs_BW_Final_v2.xlsx",
                "https://international-aluminium.org/resources/2019-life-cycle-inventory-lci-data-and-environmental-metrics/ (regional product sheets, row 44)",
                "Exact UVEK 2025 regional-storage reference already reviewed for heavy fuel oil",
            ],
        },
        "bp-25dc5bf33df45b6a": {
            "target": _native("Hard coal, at regional storage", "AU", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Oceania bauxite mining workbook models the IAI survey's coal fuel as a mass purchase "
                "of Australian hard coal. Reuse native Australian hard coal at regional storage. It covers "
                "mine supply, transport, delivery losses and storage burdens with its own model. Keep the "
                "archived kilograms and separate fuel and emission exchanges. The survey gives no specific "
                "mine, ash, sulphur or delivery route."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/Al_LCIs_BW_Final_v2.xlsx (PR2_Al_OCA, row 12)",
                "https://international-aluminium.org/resources/2019-life-cycle-inventory-lci-data-and-environmental-metrics/ (Oceania product sheet, row 47)",
                "Exact UVEK 2025 Australian hard coal storage inventory",
            ],
        },
        "bp-a819b95a8342323b": {
            "new_source": {
                "name": "market group for electricity, medium voltage",
                "reference product": "electricity, medium voltage",
                "location": "RNA",
                "unit": "kilowatt hour",
            },
            "target": _native("Electricity, medium voltage, at grid", "RNA", "kilowatt hour"),
            "factor": 1,
            "reason": (
                "The four North American aluminium production stages buy ordinary regional electricity "
                "at medium voltage. Use native medium-voltage North American electricity at grid and keep "
                "each purchased kilowatt-hour and the separate renewable electricity in the foreground. "
                "The native grid includes generation, transformation, losses and infrastructure with its "
                "own national generation and trade assumptions."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/Al_LCIs_BW_Final_v2.xlsx (PR3_Al_NAM, rows 16, 49, 84 and 127)",
                "https://ecoquery.ecoinvent.org/3.10.1/cutoff/dataset/13759 (North American delivered medium-voltage product)",
                "Exact UVEK 2025 North American medium-voltage electricity supply at grid",
            ],
        },
        "bp-a12ce1c2b439fdbf": {
            "target": _native("Transformer, high voltage use, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The CLIC electric-road transformer set represents the published material mass with a generic "
                "transformer proxy. The native electric-road inventory uses the same historical ICT transformer "
                "production model by kilogram. Keep the published total mass and the proxy's limitations for "
                "distribution transformer design and composition. The native production link omits finished "
                "transformer delivery, which the original native electric-road model and the ecoinvent market "
                "represent separately with different freight mixes."
            ),
            "evidence": [
                "https://doi.org/10.3390/su10041148",
                "https://clic.psi.ch/datasets/transformers/versions/1.0.1/",
                "Schulte and Ny, Table 6 and the UVEK 2025 European electric-road transformer set",
            ],
        },
        "bp-112e275f32033672": {
            "target": _native("Potassium chloride, as K2O, at regional storehouse", "RER", "kilogram"),
            "factor": 0.6,
            "clear_shared_loss": True,
            "reason": (
                "The published Nafion inventory buys potassium chloride as part of a reagent proxy. "
                "The UVEK membrane model names the European regional-storehouse potassium chloride. "
                "Its reference kilogram denotes K2O equivalent for commercial potassium chloride. "
                "Map one kilogram of the purchased salt to 0.60 kilogram of that reporting basis. "
                "The UVEK inventory models bulk potash supply with its own production and freight and "
                "uses a commercial grade without reagent-specific purification."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/polymer-electrolyte-membrane-nafion-production/versions/1.0.1/",
                "https://files-faostat.fao.org/production/RFN/RFN_EN_README.pdf",
                "Exact UVEK 2025 potassium chloride product and its documented K2O-equivalent basis",
            ],
        },
        "bp-f9327a38bc510d77": {
            "target": _native("Potassium chloride, as K2O, at regional storehouse", "RER", "kilogram"),
            "factor": 0.6,
            "clear_shared_loss": True,
            "mass_basis": {
                "quantity": "kilograms of K2O equivalent in commercial potassium chloride",
                "source_mass_fraction": 0.6,
                "target_mass_fraction": 1,
                "evidence": [
                    "https://doi.org/10.1016/j.resconrec.2021.105762 (Section 2.1 and Table 1, KCl coproduct mass)",
                    "https://downloads.unido.org/ot/46/87/4687819/00001-10000_03226D-03247.en.pdf "
                    "(Table 77, 60% nominal K2O for fertilizer-grade muriate of potash)",
                    "Exact UVEK 2025 regional-storehouse KCl reference in kilograms of K2O equivalent",
                ],
            },
            "reason": (
                "The RAWCLIC Atacama workbook specifies a negative substitution for its potash coproduct "
                "and reproduces the mass in Kelly et al. Table 1. Section 2.1 identifies potassium chloride "
                "as the valuable coproduct. Use the native European commercial potassium chloride as the "
                "avoided fertilizer supply, with nominal 60% K2O equivalent per kilogram of product. Preserve "
                "the negative credit, coproduct mass basis and existing brine inventory. The archived mined "
                "potash link represents an upstream ore rather than the recorded finished KCl coproduct. "
                "The UVEK European supply includes different production and distribution to the storehouse. "
                "The reviewed case gives no specific avoided supplier or delivered grade."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx "
                "(PR2_Li2CO3_CL_Atacama_Brines rows 6 and 12, substitution note and signed exchange)",
                "https://doi.org/10.1016/j.resconrec.2021.105762 (Section 2.1 and Table 1)",
                "https://www.sec.gov/Archives/edgar/data/909037/000090903726000020/exhibit961-technicalrepo.htm "
                "(Section 15.2, Atacama's lithium brine and muriate of potash product line)",
                "https://ir.sqm.com/system/files-encrypted/nasdaq_kms/assets/2024/12/09/0-56-21/SQM-Annual_Report_2003-EN.pdf "
                "(commercial potassium chloride grades, minimum 60% K2O)",
                "Exact UVEK 2025 potassium chloride catalogue and regional-storehouse inventory",
            ],
        },
        "bp-e60ab9718aa97a3e": {
            "target": _native(
                "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul", "RER", "ton kilometer"
            ),
            "factor": 1,
            "reason": (
                "The CLIC membrane inventory records European freight by diesel lorry above 32 tonnes and "
                "specifies Euro IV. The existing European 40-tonne Euro IV model fits that vehicle weight class "
                "and emissions standard. Keep the published tonne-kilometres and separate rail freight. "
                "Use the UVEK long-haul duty cycle as the supply-freight proxy. Its load, other modelled "
                "operating conditions and upstream fleet assumptions differ from the ecoinvent freight market."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/polymer-electrolyte-membrane-nafion-production/versions/1.0.1/",
                "Exact UVEK 2025 European Mobitool 40-tonne Euro IV long-haul freight dataset",
            ],
        },
        "bp-4e3df09f8766f52a": {
            "target": _native("xx Fraction 8, from naphtha, at plant", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The European-energy SHIFT6m mainboard chip records a generic organic chemical as the substitute "
                "for its originally specified naphtha fraction 8. The native European process supplies that named "
                "fraction from molecular-sieve separation and allocates within the production process by mass. "
                "Restore the named plant-gate intermediate by kilogram. The native refinery supply, utilities "
                "and coproduct allocation follow its own inventory."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (CLIC European-energy logic chip, record 4108)",
                "https://doi.org/10.17632/w3gyzc4x5s.1",
                "Exact UVEK 2025 fraction 8 inventory and ecoinvent 3.12 cut-off source reference",
            ],
        },
        "bp-ce5ecd1ea12e4d9a": {
            "target": _native("Sodium carbonate from ammonium chloride production, at plant", "GLO", "kilogram"),
            "factor": 1,
            "reason": (
                "The BAT4EVER lithium hydroxide and carbonate plants buy the 98.8% soda ash specified in "
                "their respective columns of Kelly et al. Table 5. The two BAT4EVER cobalt sulfate routes "
                "share the sodium carbonate dose in Dai et al. Table 4, scaled by the cobalt mass fraction "
                "of the produced sulfate. The Canadian tungsten concentrate and US ammonium paratungstate "
                "routes use the sodium carbonate specified for flotation and pressure digestion by Furberg "
                "et al. The workbooks link these purchases through sodium bicarbonate supplier labels. "
                "Use native solid sodium carbonate by dry product mass and retain each published quantity. "
                "The native Hou process allocates production with ammonium chloride and ends at the factory "
                "gate. The native inventory leaves the exact assay unspecified. The spodumene concentration "
                "row combines soda ash with a dispersant and requires a separate review."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (CLIC records 3849, 3852, 3871, 3875, 4986 and 4987)",
                "https://zenodo.org/records/12724733 (BAT4EVER, 0.Li rows 35 and 135, and 0.Co rows 108 and 186)",
                "https://doi.org/10.1016/j.resconrec.2021.105762 (Kelly et al., Table 5)",
                "https://greet.anl.gov/files/update_cobalt (Dai et al., Table 4, sodium carbonate per tonne of cobalt)",
                "https://zenodo.org/records/15075067/files/W_LCIs_BW_Final_v2.xlsx (PR2_WC_US, rows 16 and 46)",
                "https://research.chalmers.se/publication/507067/file/507067_AdditionalFile_2aa9acca.pdf "
                "(Furberg et al., Tables S2, S3, S6 and S18)",
                "https://ppinds.com.au/product/sodium-carbonate/ (commercial Hou-process soda ash grade)",
                "Exact UVEK 2025 modified Solvay sodium carbonate plant-gate inventory",
            ],
        },
        "bp-c5ab702b5c32acc5": {
            "target": _native("Sodium carbonate from ammonium chloride production, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The two reviewed rare-earth separation foregrounds use purchased sodium carbonate by "
                "dry mass. The Bayan Obo source table gives the same sodium carbonate dose as the workbook "
                "row carrying the sodium bicarbonate label. The Malaysian dose reproduces the Mount Weld "
                "column in Marx et al. Table S13 using the same product-basis scale as its other reagents. "
                "Use native dry soda ash by kilogram and retain both recorded doses. The native Hou process "
                "ends at the factory gate and uses its own feedstocks, utilities and ammonium chloride "
                "coproduct allocation. This approval covers these two foregrounds."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx "
                "(PR3_REO_CN_BayanObo_Bast-Mona row 145 and PR4_REO_AU-MY_MtWeld_Monazite row 151)",
                "https://ars.els-cdn.com/content/image/1-s2.0-S0921344925005865-mmc4.xlsx "
                "(Lai et al., ProductionRoutes_Details rows 163 and 165)",
                "https://ars.els-cdn.com/content/image/1-s2.0-S0921344919305816-mmc1.xlsx "
                "(Bailey et al., R1_Solvent extraction row 14, citing Lee and Wen)",
                "https://publications.anl.gov/anlpubs/2022/12/178670.pdf "
                "(Argonne, Table 22, Bayan Obo sodium carbonate)",
                "https://acs.figshare.com/articles/6127844 (Marx et al., Table S13, Mount Weld sodium carbonate)",
                "Exact UVEK 2025 modified Solvay sodium carbonate plant-gate inventory",
            ],
        },
        "bp-3f469d7044efc437": {
            "target": _native("Alkyd paint, white, 60% in H2O, at plant", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The native UVEK 2025 lorry cabin from the same Wolff et al. study uses aqueous white "
                "alkyd paint at the same mass per kilogram of cabin to the precision of its published "
                "inventory. Apply the established vehicle foreground material proxy as a kilogram of "
                "supplied liquid paint. The proxy uses a different binder and diluent and ends at the paint "
                "plant. The conversion retains the archived amount and separate cabin manufacturing inputs. "
                "The approval covers this cabin material allowance."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (CLIC lorry cabin, record 2984)",
                "https://doi.org/10.3390/su12135396 (Wolff et al., Appendix A, Table A2)",
                "https://downloads.ctfassets.net/4y40wxcxzkmz/5p6HLqNvy0A1ri6P2wiEl3/"
                "f4d26e0191c19967ddf5420968203be7/vehiclelca_psi_2023.pdf (Annex A, vehicle paint correspondence)",
                "Exact UVEK 2025 cabin inventory and its native paint input",
            ],
        },
        "bp-1000a6cd16a9b940": {
            "target": _native("Adhesive for metals, at plant", "DE", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published fuel-cell PET film inventory uses generic adhesive for metals as a bonding proxy. "
                "The existing German UVEK plant supplies the corresponding filled liquid-epoxy adhesive. Keep the "
                "published adhesive mass and the separate PET and film-forming exchanges. The native formulation "
                "includes raw material freight and leaves finished-adhesive delivery outside its plant gate. "
                "The study and the CLIC inventory provide no measured adhesive grade for the fuel-cell film."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/polyethylene-terephthalate-adhesive-film-production-for-fuel-cells/versions/1.0.0/",
                "https://doi.org/10.1016/j.ijhydene.2023.05.255",
                "Exact ecoinvent 3.12 market and UVEK 2025 German adhesive plant",
            ],
        },
        "bp-ca080a54d1c79f8d": {
            "target": _native("Polyethylene terephthalate, granulate, amorphous, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published fuel-cell adhesive film asks for amorphous PET granulate by mass. The native "
                "European plant supplies that grade. Keep the published resin mass and the separate glue and "
                "film-forming service. The plant uses European process data, energy and raw material sourcing, "
                "with finished granulate distribution outside its boundary. The CLIC laminate is an engineering "
                "reference with no specified producer or resin sourcing region."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/polyethylene-terephthalate-adhesive-film-production-for-fuel-cells/versions/1.0.0/",
                "https://doi.org/10.1016/j.ijhydene.2023.05.255",
                "Exact UVEK 2025 amorphous PET granulate plant",
            ],
        },
        "bp-25caf9ffefc8a1ab": {
            "target": _native("Polyurethane, flexible foam, at plant", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The published CLIC bill of materials for the HDPE-lined truck hydrogen tank specifies generic "
                "flexible polyurethane foam by mass. It records the liner and carbon fibre reinforcement separately "
                "and gives no grade, density or performance requirement for the foam. The existing European UVEK plant "
                "provides finished flexible polyurethane foam made from TDI and polyols. This material supply preserves "
                "the published foam mass in the dry assembly. It represents one formulation in place of a market mix "
                "and stops at the foam plant gate, so it omits finished-foam distribution."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://clic.psi.ch/datasets/fuel-tank-compressed-hydrogen-gas-700bar-with-hdpe-liner/versions/1.0.1/",
                "CLIC 2964 dry tank and balance of plant inventory and the exact UVEK 2025 foam supplier",
            ],
        },
        "bp-1b705d854d098ad0": {
            "target": _native("Dimethyl sulfoxide, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published Toray fibre preparation model uses dimethyl sulfoxide as a spinning solvent. "
                "The separate solvent recovery inventory also buys dimethyl sulfoxide as replenishment. "
                "The native counterparts name this plant supplier for positive kilograms of the same solvent. "
                "The plant uses estimated production utilities and ends at the factory gate. Preserve each "
                "published solvent demand and keep the purchased solvent distinct from the recovery output."
            ),
            "evidence": [
                "https://doi.org/10.1016/j.jclepro.2020.123277",
                "https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf",
                "Table 35 and the exact native UVEK 2025 fibre preparation and solvent recovery inventories",
            ],
        },
        "bp-943f69ba68d96deb": {
            "target": _native("Potassium permanganate, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The fibre preparation inventory specifies potassium permanganate in the surface treatment "
                "stage. Table 35 names the native European plant for the same positive mass of the compound. "
                "The native plant uses different co-product treatment and process estimates and supplies at "
                "the factory gate. Keep the published permanganate mass and other treatment inputs."
            ),
            "evidence": [
                "https://doi.org/10.1016/j.jclepro.2020.123277",
                "https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf",
                "Table 35 and the exact native UVEK 2025 fibre preparation and permanganate inventories",
            ],
        },
        "bp-a0067903079f6814": {
            "target": _native("Ammonium bicarbonate, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The carbon fibre stabilization and washing inventory uses ammonium bicarbonate by mass. "
                "Table 35 names the native European supplier. Both references supply positive kilograms of "
                "solid ammonium bicarbonate. Keep the archived mass. The native plant uses its own utility "
                "assumptions and has limited emission and waste data. Finished reagent delivery is outside its gate."
            ),
            "evidence": [
                "https://doi.org/10.1016/j.jclepro.2020.123277",
                "https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf",
                "Table 35 and the exact native UVEK 2025 carbon fibre and ammonium bicarbonate inventories",
            ],
        },
        "bp-361861031be56877": {
            "target": _native("Aluminium sulphate, powder, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The two Chinese pigment workbooks buy powdered aluminium sulfate in two separate stages. "
                "Dai et al. identify the pigment-stage aliquots by mass and the workbooks give the powder "
                "reference for both charges. The native European plant supplies the same powder by mass. "
                "Keep the four charges separate. UVEK uses its own reagent and utility data and ends "
                "at the plant gate."
            ),
            "evidence": [
                "https://doi.org/10.1016/j.eiar.2023.107412 (Supporting Information, Table S2, aluminium sulfate)",
                "https://zenodo.org/records/15075067/files/Ti_LCIs_BW_Final_v2.xlsx "
                "(PR1_TiO2_CN_SulfateRoute rows 20 and 40; PR2_TiO2_CN_ChlorideRoute rows 21 and 42)",
                "Exact UVEK 2025 European aluminium sulphate powder, CAS 10043-01-3",
            ],
        },
        "bp-450a89c8e7098bef": {
            "target": _native("Acrylic acid, at plant", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The National Research Council of Canada reports the polyacrylic-acid antiscalant dose "
                "by mass and uses acrylic acid as its background proxy. Both reverse-osmosis foregrounds "
                "carry that same dose under an acrylic dispersion link. Restore the stated upstream "
                "proxy at the recorded mass using the native acrylic acid plant. The native supply "
                "ends at production and covers the monomer, with polymerization and commercial "
                "antiscalant formulation outside the model."
            ),
            "evidence": [
                "https://publications.gc.ca/collections/collection_2022/cnrc-nrc/NR16-399-2022-eng.pdf#page=55 "
                "(Table 6-11, acrylic acid background proxy and section 7.3.4.2)",
                "https://publications.gc.ca/collections/collection_2022/cnrc-nrc/NR16-399-2022-eng.pdf#page=68 "
                "(Table 7-9, antiscalant mass)",
                "https://zenodo.org/records/24278693 (brackish- and seawater reverse-osmosis records 2072 and 2073)",
            ],
        },
        "bp-2860f66bf905dca7": {
            "target": _native("Hard coal, at regional storage", "ZA", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The South African Mapochs workbook buys hard coal by mass for the roast-leach energy stage. "
                "Blume et al. specify South African hard coal separately from coke, natural gas and electricity. "
                "The native South African supply covers mine production and delivery to regional storage. "
                "Keep the recorded kilograms and the separate process energy and foreground releases. "
                "Native mine selection, coal grade, transport and storage follow the UVEK model."
            ),
            "evidence": [
                "https://doi.org/10.1111/jiec.13328 (Supporting Information S2, Table S2-5, row 10)",
                "https://zenodo.org/records/15075067/files/V_LCIs_BW_Final_v1.xlsx (PR4_V2O5_ZA_Mapochs, row 157)",
                "https://www.bafu.admin.ch/dam/it/sd-web/XVkGRavfv4GQ/report_lci_solid_fossil_fuel.pdf "
                "(section 3 and South African hard-coal supply)",
            ],
        },
        "bp-53c0adf7200922ad": {
            "target": _native("Silica sand, at plant", "DE", "kilogram"),
            "factor": 1,
            "reason": (
                "The Indonesian nickel oxide workbook uses its silica charge as a converter slag flux. "
                "The original study specifies solid silica and models it as 100% SiO2. The native dried "
                "silica sand supplies this bulk mineral at the plant gate. Keep the published mass; "
                "the German extraction, sizing and drying approximate the supply, and the native reference "
                "does not certify a purity grade."
            ),
            "evidence": [
                "https://www.mdpi.com/1996-1073/13/21/5664 (Tables 5 and 8, Case 2 converter flux)",
                "https://zenodo.org/records/15075067/files/Ni_LCIs_BW_Final_v2.xlsx "
                "(PR3_NiO_ID_RKEF_Laterites, row 33)",
                "Exact UVEK 2025 German silica sand, plant-gate dried SiO2 reference",
            ],
        },
        "bp-b415c79ef3395000": {
            "target": _native("Ammonium sulphate, as N, at regional storehouse", "RER", "kilogram"),
            "factor": 0.21,
            "clear_shared_loss": True,
            "mass_basis": {
                "quantity": "kilograms of nitrogen in nominal 21% ammonium sulfate",
                "source_mass_fraction": 0.21,
                "target_mass_fraction": 1,
                "evidence": [
                    "Published Australian high-pressure leach workbooks, ammonium sulfate substitution by mass",
                    "UVEK 2025 regional storehouse reference, 21.0% nitrogen by mass and output in kg N",
                ],
            },
            "reason": (
                "The two Australian high-pressure acid leaching inventories credit the same co-produced "
                "ammonium sulfate by mass after allocation between nickel and cobalt. The workbook uses "
                "a generic ammonium sulfate market for the displaced product. Match its nominal 21% "
                "fertiliser grade to the native storehouse supplier in kilograms of nitrogen. Keep the "
                "negative credit and the published allocation. The European supplier models its own "
                "production portfolio and distribution."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/Co_LCIs_BW_Final_v1.xlsx "
                "(PR5_Co_AU_HPAL_Laterites, allocation note and row 10)",
                "https://zenodo.org/records/15075067/files/Ni_LCIs_BW_Final_v2.xlsx "
                "(PR1_Ni_AU_HPAL_Laterites, allocation note and row 10)",
                "https://www.glencore.com.au/dam/jcr%3Afb205d31-58a9-4bad-88c6-c1522e2768c1/"
                "MMO%20RMI%20Public%20Due%20Diligence%20Report%202024.pdf (operation profile, saleable products)",
                "UVEK 2025 regional storehouse reference, 21.0% nitrogen by mass",
            ],
        },
        "bp-e06facfb81b2771c": {
            "target": _native(
                "Transport, freight, lorry, diesel, 40t gross weight, 2020, EURO-VI, long haul", "RER", "ton kilometer"
            ),
            "factor": 1,
            "reason": (
                "Both Australian high-pressure acid leaching workbooks buy heavy diesel road freight in "
                "tonne-kilometres, specifying a lorry above 32 tonnes and Euro VI. The native European "
                "40-tonne Euro VI diesel long-haul vehicle matches the requested size and emissions "
                "class. Keep each allocated tonne-kilometre. The workbooks give no duty cycle. The "
                "European freight cycle, payload, fuel supply and infrastructure serve as proxies."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/Co_LCIs_BW_Final_v1.xlsx (PR5_Co_AU_HPAL_Laterites, row 14)",
                "https://zenodo.org/records/15075067/files/Ni_LCIs_BW_Final_v2.xlsx (PR1_Ni_AU_HPAL_Laterites, row 14)",
                "https://zenodo.org/records/7788737 (FOEN road freight inventories and lorry duty cycles)",
            ],
        },
        "bp-7800445b89bff35e": {
            "target": _native("Hard coal, at regional storage", "IN", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Indonesian nickel pig iron inventory uses hard coal by mass for sintering fuel. "
                "The UVEK solid-fuel update uses Indian coal at regional storage as the production "
                "and storage proxy for Indonesian hard coal. Use that native unburned supply for "
                "this fuel purchase and keep the published mass, the separate blast-furnace coke and "
                "the foreground emissions. Indian mining, coal grade, delivery to storage and "
                "storage assumptions approximate the Indonesian supply."
            ),
            "evidence": [
                "https://www.mdpi.com/1996-1073/13/21/5664 (Table 8, Case 4, sintering fuel)",
                "https://zenodo.org/records/15075067/files/Ni_LCIs_BW_Final_v2.xlsx "
                "(PR5_NPI_ID_BlastSmelt_Laterite, row 23)",
                "https://www.bafu.admin.ch/dam/it/sd-web/XVkGRavfv4GQ/report_lci_solid_fossil_fuel.pdf "
                "(section 3.2.1, Indonesian origin and Indian regional storage proxy)",
            ],
        },
        "bp-06eec793f6cddf6e": {
            "target": _native("EDTA, ethylenediaminetetraacetic acid, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed Quzhou cobalt oxide and BAT4EVER cobalt carbonate inventories specify "
                "ethylenediaminetetraacetic acid by mass. Reuse the native EDTA free-acid plant and "
                "preserve the published reagent quantities. GREET reports EDTA on the Quzhou plant "
                "material balance even though its final model omits the small input. The native plant "
                "uses European production, has limited process waste and emissions data, and ends "
                "before finished-reagent distribution."
            ),
            "evidence": [
                "https://greet.anl.gov/files/update_cobalt (Dai et al., Table 5)",
                "https://zenodo.org/records/15075067/files/Co_LCIs_BW_Final_v1.xlsx (Quzhou, row 15)",
                "https://zenodo.org/records/12724732 (BAT4EVER sheet 0.Co, rows 229 and 287)",
                "Exact UVEK 2025 EDTA free-acid reference product and inventory",
            ],
        },
        "bp-f787c27b6e7dbfde": {
            "target": _native("Ammonium bicarbonate, at plant", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The reviewed cobalt and rare-earth inventories purchase ammonium bicarbonate by mass. "
                "Reuse the native European plant for the solid reagent and retain the published quantities "
                "and the separate process inputs. The native inventory uses its own production energy and "
                "has limited emission and waste data. Its plant-gate boundary omits finished-reagent "
                "distribution and represents a different supply geography."
            ),
            "evidence": [
                "https://greet.anl.gov/files/update_cobalt (Dai et al., Table 10)",
                "https://zenodo.org/records/15075067 (RAWCLIC cobalt and rare-earth workbooks)",
                "https://zenodo.org/records/12724732 (BAT4EVER inventory, sheet 0.Co)",
                "Exact UVEK 2025 ammonium bicarbonate plant and reference product",
            ],
        },
        "bp-c48d784ebf2f5852": {
            "target": _native("Acrylic acid, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published PAN polymerisation inventory uses liquid acrylic acid as a comonomer. "
                "Table 35 names the European UVEK plant supplier for the same mass of acrylic acid. "
                "The 3.12 market and UVEK plant both supply the liquid acid by positive kilogram. "
                "The native model uses its own production estimates, has limited process-emission and "
                "waste data, and ends at the plant gate. The original report accounts for generic freight "
                "separately. The approval covers this PAN inventory and preserves its recorded acid mass."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/polyacrylonitrile-production-pan-by-polymerisation/",
                "https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf",
                "Sacchi and Bauer (2024), Table 35 and the exact UVEK 2025 plant reference",
                "Read-only acrylic acid market and producer reference checks in ecoinvent 3.12 cut-off",
            ],
        },
        "bp-508c267844c98459": {
            "target": _native("Acrylonitrile from Sohio process, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The original European Wolff tyres and wheels inventory uses the native Sohio acrylonitrile "
                "dataset for its separately listed base material. Both regional suppliers to the ecoinvent "
                "market make the same monomer using the Sohio route. Keep the archived acrylonitrile mass "
                "and separate rubber input. The native European plant uses its own co-product allocation, "
                "material freight and utility inputs and omits finished monomer distribution."
            ),
            "evidence": [
                "https://doi.org/10.3390/su12135396",
                "https://clic.psi.ch/datasets/tires-and-wheels-for-lorry/",
                "Exact UVEK 2025 tyres and wheels inventory and its European acrylonitrile supplier",
            ],
        },
        "bp-08f2432b62895931": {
            "target": _native("Epoxy resin, liquid, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The traction motor inventory uses generic liquid epoxy for insulation without specifying a "
                "formulation, hardener, cure process or delivery route. The European market buys the same "
                "factory resin whose native match has already been reviewed. Use the native European at-plant "
                "industry-average liquid epoxy and keep positive kilograms per kilogram of motor. The native "
                "chemical identifier and the documented precursor family differ. For the Pelamis coating base, "
                "Table S1.6 explicitly uses one generic liquid epoxy for both molecular-weight grades and the "
                "unspecified balance. The same table uses generic liquid epoxy for the unidentified balance of "
                "the separate curing agent. Tables S1.7 and S1.8 also use a generic liquid epoxy input for the "
                "Pelamis cubicle and circuit breaker, including as a proxy for iron-filled epoxy. The native "
                "proxy keeps the demands separate. Its profile uses older upstream data and omits finished-resin "
                "distribution."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/electric-motor-production-asynchronous-traction/versions/1.0.0/",
                "https://doi.org/10.1007/s11367-026-02610-7",
                "https://plasticseurope.org/nl/themas/circulariteit/levenscyclus/eco-profiles-set/",
                "https://lca-net.com/files/Plastindustrien_LCAreport_20121008.pdf",
                "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/3008/documentation",
                PELAMIS_COATING_INVENTORY,
                "Read-only comparison of exact ecoinvent 3.12 market and producer and UVEK 2025 epoxy supply",
            ],
        },
        "bp-15038724bca1015a": {
            "target": _native("Xylene, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis coating base and curing agent specify xylene as a solvent by mass with no single-isomer "
                "specification. The native European xylene uses the same commercial aromatic streams from reformate "
                "and pyrolysis gasoline. Keep the separate xylene and ethylbenzene inputs. The native data use their "
                "own production mix and omit finished-solvent distribution. Pallas et al. specify European "
                "plant-gate xylene as the solvent in trimethylaluminium production. The native European xylene "
                "restores that boundary and retains the solvent mass."
            ),
            "evidence": [
                PELAMIS_COATING_INVENTORY,
                EPOXY_PROFILE,
                PALLAS_NANOWIRE_STUDY,
                "Exact UVEK 2025 European xylene inventory",
            ],
        },
        "bp-89b512b8a1f450ab": {
            "target": _native("1-butanol, propylene hydroformylation, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis coating base and curing agent specify normal butanol by mass. Native UVEK 1-butanol "
                "is the same straight-chain alcohol made by propylene hydroformylation, one of the routes in the "
                "global source market. The native supply uses European production and mass allocation and omits "
                "market distribution. Keep the unmodified solvent mass."
            ),
            "evidence": [
                PELAMIS_COATING_INVENTORY,
                SWISS_CHEMICAL_INVENTORIES,
                "Exact UVEK 2025 1-butanol from propylene hydroformylation",
            ],
        },
        "bp-b912ce2288d25f2a": {
            "target": _native("Ethyl benzene, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis coating base and curing agent specify liquid ethylbenzene as a separate solvent "
                "ingredient by mass. The native factory output is the same substance, made by alkylating benzene "
                "with ethylene. The native model uses its own process and energy estimates and omits the source "
                "market's finished-solvent delivery. The study provides no separate ingredient delivery route."
            ),
            "evidence": [
                PELAMIS_COATING_INVENTORY,
                SWISS_CHEMICAL_INVENTORIES,
                "Exact UVEK 2025 European liquid ethylbenzene inventory",
            ],
        },
        "bp-ee5f7ed1ceecb6c5": {
            "target": _native("Naphtha, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Table S1.6 uses general European petroleum naphtha as the proxy for the coating base's light "
                "aromatic solvent naphtha. The native European supply retains the generic liquid proxy and includes "
                "distribution to customers. Keep the positive solvent mass. The two databases use their own "
                "refinery inputs and distribution networks. The proxy does not resolve the aromatic grade."
            ),
            "evidence": [PELAMIS_COATING_INVENTORY, OIL_PRODUCT_DISTRIBUTION],
        },
        "bp-2da510ad761d877b": {
            "target": _native("Phenol, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Table S1.6 uses phenol as the inventory proxy for p-tert-butylphenol in the Pelamis curing agent. "
                "The native European phenol represents the same proxy substance and cumene oxidation route by "
                "kilogram. Keep the published proxy mass. The UVEK inventory uses its own process estimates and "
                "omits finished-phenol distribution. The match preserves the study's approximation."
            ),
            "evidence": [
                PELAMIS_COATING_INVENTORY,
                SWISS_CHEMICAL_INVENTORIES,
                "Exact UVEK 2025 European phenol from cumene",
            ],
        },
        "bp-911a6e40c2b692c1": {
            "target": _native("Ethylenediamine, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Table S1.6 uses ethylenediamine as the inventory proxy for two curing-agent ingredients. "
                "Native European ethylenediamine supplies the same liquid amine by kilogram. It uses one of "
                "the original market's production routes, based on ethylene dichloride, and ends at the factory "
                "gate. Keep the two proxy demands and the published quantities separate."
            ),
            "evidence": [
                PELAMIS_COATING_INVENTORY,
                SWISS_CHEMICAL_INVENTORIES,
                "Exact UVEK 2025 European ethylenediamine inventory",
            ],
        },
        "bp-533134d2fbe5ce77": {
            "target": _native("Ethanol from ethylene, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The curing agent uses 99.7% ethanol from ethylene hydration. The native plant uses the same "
                "solvent route and product grade, with mass allocation to ethanol and diethyl ether. The "
                "original method reports the active chemical by kilogram and accounts for water separately. "
                "Keep the active ethanol mass. The native plant uses its own inputs and omits finished-solvent delivery."
            ),
            "evidence": [
                PELAMIS_COATING_INVENTORY,
                ETHYLENE_HYDRATION_LCI,
                LEGACY_CHEMICAL_MASS_BASIS,
                "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/2111",
            ],
        },
        "bp-f295d1c41bd6881d": {
            "target": {"recipe_ref": "cutoff-stock-cc7af409886c6deb1b63"},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published hardmetal recycling inventory buys magnesium chloride recovered from titanium "
                "sponge production for tungsten solution purification. In the inspected 3.10 and 3.12 "
                "cut-off databases this market only passes through the existing production-only stock. "
                "It has no freight, processing, loss or direct environmental releases. Use the existing "
                "allocated stock representation, retaining the positive kilogram demand and the original "
                "cut-off boundary. This is the recovered salt specified by the inventory."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067",
                "W_LCIs_BW_Final_v2.xlsx, PR4_APT_Europe_Recycling, row 40",
                "https://doi.org/10.1021/acssuschemeng.2c01969",
                "https://support.ecoinvent.org/system-models",
                "Read-only inspection of the exact ecoinvent 3.10 and 3.12 cut-off stock and market",
            ],
        },
        "bp-8508a5fb9c6b0818": {
            "target": _native("Electricity, at 100MW wind farm, onshore, 2.3MW turbines", "RER", "kilowatt hour"),
            "factor": 1,
            "reason": (
                "The published lithium-sulfur storage scenario uses electricity from onshore turbines in the "
                "1–3 MW class and models the high-to-medium voltage transformation separately. The native "
                "European farm supplies electricity at the wind-farm boundary using 2.3 MW onshore turbines "
                "and includes the farm network and substation. The European wind resource and newer turbine "
                "and maintenance data are proxies for the archived German production assumptions. Preserve "
                "the recorded kilowatt hours and the separate downstream transformation."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                *LITHIUM_SULFUR_BUS_BARS[:2],
                "Wickerts et al., supporting information, Tables S31 and S39",
                "https://www.aramis.admin.ch/Default?DocumentID=73552&Load=true",
                "https://www.bundeswirtschaftsministerium.de/Redaktion/EN/Downloads/Energy/development-renewable-energy-sources-in-germany-2024.pdf?__blob=publicationFile&v=7",
            ],
        },
        "bp-7488fb680726fd1c": {
            "target": _native("Electricity, low voltage, at grid", "US", "kilowatt hour"),
            "factor": 1,
            "reason": (
                "The ten reviewed 3 kWp photovoltaic installation inventories model generic United States "
                "roof and facade systems. The electricity exchange pays for erection at the installation "
                "site. Use native 2023 United States low-voltage supply, including delivery losses and the "
                "distribution network, for that one-off use. The native average changes the generation "
                "mix and year relative to the Western Interconnection link. Keep the recorded kilowatt hours, "
                "construction freight and equipment and exclude geography-specific installations and production loads."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                PVPS_INVENTORIES,
                "IEA PVPS Task 12 report, section 3.10 and Table 51, United States country mix",
                UVEK_ELECTRICITY_MIXES,
                "https://www.epa.gov/egrid/historical-egrid-data",
            ],
        },
        "bp-0704116935e37da8": {
            "target": {"recipe_ref": "clic-swiss-ready-mix-concrete-delivery"},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The solvent capture construction inventory specifies generic normal-strength ready-mix for four "
                "components by volume. Reuse the Swiss delivered normal concrete as a proxy for those purchases. "
                "The native cement blend, grade mix and public delivery scenario represent the same construction "
                "material with different geography and sourcing. Keep the four demands on their original volume basis."
            ),
            "evidence": [
                *dac_construction_evidence,
                "UVEK 2025 normal concrete at the plant",
                SWISS_CONCRETE_DELIVERY,
            ],
        },
        "bp-f62dd92ab7b297c6": {
            "target": {"recipe_ref": "clic-swiss-ready-mix-concrete-delivery"},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The European hydrogen liquefaction plant construction inventory buys ordinary ready-mix "
                "concrete by volume, with no specified supplier or grade. The existing Swiss mix and local "
                "lorry freight cover delivered normal-strength concrete on the same cubic-metre basis. "
                "The Swiss cement mix and sourcing differ from the original global market. A Dutch ready-mix "
                "supply-chain study independently uses the same standard delivery distance."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                LIQUID_HYDROGEN_SHIP_SUPPLEMENT,
                "Wei et al., supplementary Table S38",
                SWISS_CONCRETE_DELIVERY,
                DUTCH_READY_MIX_DELIVERY,
            ],
        },
        "bp-946c9502a894e8b3": {
            "target": _native("Copper, primary, at refinery", "GLO", "kilogram"),
            "factor": 1,
            "reason": (
                "The carbon storage infrastructure inventory buys refined copper by mass. The source "
                "electrorefinery includes primary copper anode supply. The UVEK global primary copper "
                "inventory supplies the same usable metal at the refinery gate and represents its own "
                "ore supply, refining route mix and co-product allocation. Keep the original positive "
                "copper demand and the separately recorded construction materials and freight."
            ),
            "evidence": [
                "https://github.com/premise-community-scenarios/ammonia-prospective-scenarios/blob/main/inventories/lci-ammonia_39.csv",
                "https://doi.org/10.1016/j.heliyon.2024.e27547",
                "https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf",
                "Exact ecoinvent 3.12 cut-off and UVEK 2025 reference-flow review",
            ],
        },
        "bp-e25771265d4d36c5": {
            "target": _native("Polyurethane, flexible foam, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The air contact module uses generic flexible polyurethane foam by kilogram. The European "
                "native TDI and polyol process makes flexible foam. Its formulation differs from the market's "
                "mix, and its boundary ends at the producer gate. The published construction demand specifies "
                "no foam grade, supplier or delivery route. Preserve the specified mass and use the native "
                "production model without estimating finished foam freight."
            ),
            "evidence": [
                *dac_construction_evidence,
                "https://plasticseurope.org/sustainability/circularity/life-cycle-thinking/eco-profiles-set/",
                "Exact ecoinvent 3.12 flexible foam market and UVEK 2025 flexible foam production inventories",
            ],
        },
        "bp-a04e605696e65e2c": {
            "target": _native("Refractory, basic, packed, at plant", "DE", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The solvent capture inventory assigns packed basic refractory brick to the calciner and slaker. "
                "The calcium inventory uses the same packed material as a generic allowance for vacuum-furnace "
                "lining. Six CLIC ferroboron and rare-earth metal inventories also use it as an unspecified "
                "furnace-lining allowance. The native German plant makes and packs basic refractory with magnesium "
                "oxide. Preserve brick mass and the recorded residue and retirement exchanges. The native "
                "formulation and packing apply at the plant gate. These uses give no brick grade, supplier or "
                "final delivery route."
            ),
            "evidence": [
                *dac_construction_evidence,
                "https://ifglgroup.com/solution/non-ferrous/lime-kiln/",
                "https://clic.psi.ch/datasets/calcium-production-aluminothermic-reduction/versions/1.0.0/",
                "https://doi.org/10.1080/00084433.2018.1544343",
                "https://zenodo.org/records/24278693",
                "https://www.pyrometallurgy.co.za/InfaconVI/1285-Yucel.pdf",
                "Exact ecoinvent 3.12 packed basic refractory market and UVEK 2025 packed basic refractory plant",
            ],
        },
        "bp-7546b19438a70c79": {
            "target": _native("Graphite, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The CLIC ferroboron inventory specifies native graphite as a bulk carbon proxy for the combined "
                "reductant and electrode demand. Use the native European model for milled graphite, preserving the "
                "positive mass. Its mining and milling assumptions differ from the global market, and it excludes "
                "finished graphite delivery. Read-only screening found that this freight contributes materially "
                "at supplier level and has a small effect on the ferroboron inventory's background. The model "
                "uses a generic graphite supply and does not describe grade-specific electrode fabrication. "
                "The neodymium and praseodymium electrolysis inventories similarly combine the consumed carbon "
                "and their graphite pot allowance. Use the same milled graphite proxy for that bulk input. "
                "Neither inventory gives a separate fabrication workload or specifies a graphite delivery route."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://www.aramis.admin.ch/Default?DocumentID=63372&Load=true",
                "https://www.pyrometallurgy.co.za/InfaconVI/1285-Yucel.pdf",
                "https://doi.org/10.1002/adem.201901206",
                "https://doi.org/10.1016/j.jelechem.2024.118724",
                "Exact ecoinvent 3.12 market, UVEK 2025 milled graphite and read-only freight sensitivity",
            ],
        },
        "bp-785d3ed7e6f39c4f": {
            "target": _native("Boric oxide, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The ferroboron recipe explicitly uses native boric oxide as the dry boron-bearing feed. The "
                "native inventory supplies one kilogram of B2O3 and includes upstream preparation from boric "
                "acid. Preserve the positive powder mass. The native energy and emissions are estimates and "
                "several impacts differ materially from the source supply. The link ends at the factory gate. "
                "The foreground specifies no boric oxide supplier or delivery route."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://patents.google.com/patent/US7704450B2/en",
                "https://www.bafu.admin.ch/dam/fr/sd-web/kZz7icAC7FGo/bericht_r%C3%BCckgewinnung_technologiemetalle.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 boric oxide references and read-only midpoint sensitivity",
            ],
        },
        "bp-86d40fed1e499150": {
            "target": _native("Disposal, hazardous waste, 0% water, to underground deposit", "DE", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The ferroboron recipe assigns captured dry boric oxide dust to underground disposal and "
                "records spent graphite and brick separately. Both supplier models use the Herfa-Neurode salt "
                "mine. Use the native disposal service for the original dry mass as positive treatment demand. "
                "It includes packaging and mine operations and excludes collection freight. The foreground "
                "gives no collection distance. The separate freight has a small effect on the ferroboron "
                "inventory's background. This approval preserves the modelled fate. It cannot establish "
                "eligibility for disposal or verify the waste classification of a real plant. The five reviewed "
                "rare-earth metal recipes explicitly assign their dry oxide, salt and associated solid residues "
                "to the same underground treatment, with wastewater and spent furnace lining recorded separately. "
                "Use the same UVEK treatment proxy for those dry solids and keep the original masses. The model "
                "uses the German repository and has no site-specific leachate or collection inventory."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://www.doka.ch/13_III_Landfills.pdf",
                "https://reks.de/en/disposal/underground-disposal/",
                "https://clic.psi.ch/datasets/neodymium-production-molten-salt-electrolysis/versions/1.0.0/",
                "https://clic.psi.ch/datasets/praseodymium-production-molten-salt-electrolysis/",
                "Exact ecoinvent 3.12 treatment and UVEK 2025 disposal references and read-only freight sensitivity",
            ],
        },
        "bp-d8074f637b4b54f4": {
            "target": _native("Neodymium oxide, at plant", "CN", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The CLIC neodymium metal recipe linked to the Schreiber study uses separated neodymium oxide as "
                "kilograms of dry Nd2O3. The native Chinese supplier represents separated oxide from bastnasite "
                "through sulfuric acid processing. Use its output on the same oxide mass basis. It approximates "
                "mine infrastructure and chemical plant operations and uses its own waste and allocation "
                "assumptions. It replaces the source market's mix of ore and production routes and omits generic "
                "delivery. Read-only screening found substantial differences associated with oxide production."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/neodymium-production-molten-salt-electrolysis/versions/1.0.0/",
                "https://doi.org/10.1002/adem.201901206",
                "https://www.bafu.admin.ch/dam/de/sd-web/kZz7icAC7FGo/bericht_r%C3%BCckgewinnung_technologiemetalle.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 oxide inventories and read-only midpoint screening",
            ],
        },
        "bp-31f1107786ba7c47": {
            "target": _native("xx Praseodymium oxide, at plant", "CN", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed Chinese praseodymium electrolysis recipe counts kilograms of separated dry oxide "
                "and assumes Pr6O11. The native Chinese bastnasite and sulfuric-acid route supplies separated "
                "praseodymium oxide by mass. Bastnasite separation is documented to yield nominal Pr6O11, "
                "which is also sold commercially for magnetic materials. This supports the nominal oxide "
                "proxy. The native inventory gives no product assay or measured phase. Preserve the archived "
                "oxide mass and the foreground reduction and fluoride preparation. The native Chinese plant "
                "uses its own processing and allocation and omits finished-oxide delivery. Read-only screening "
                "found a small contribution from source delivery and large differences from the production model."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/praseodymium-production-molten-salt-electrolysis/versions/1.0.0/",
                "https://doi.org/10.1016/j.jelechem.2024.118724",
                "https://stacks.cdc.gov/view/cdc/236122/cdc_236122_DS1.pdf",
                "https://patents.google.com/patent/CN86105043A/en",
                "https://en.jnmkr.com/productview?edit_id=22",
                "Exact ecoinvent 3.12 and UVEK 2025 oxide inventories and read-only midpoint screening",
            ],
        },
        "bp-3c10f9aaee8ffe42": {
            "target": _native("Treatment, sewage, unpolluted, to wastewater treatment, class 3", "CH", "cubic meter"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The five reviewed rare-earth processes count deionised process water plus reaction water less "
                "water consumed by lime hydration. Their balances assign captured fluoride to solid waste and "
                "the remaining excess hydrogen fluoride to air. The issued water volume follows that balance. "
                "Use the native Swiss class 3 volume-based treatment service for this modelled water. It "
                "includes collection and treatment infrastructure and utilities under its own assumptions. "
                "The reviewed battery assembly and anode-paste inventories track the entire recorded "
                "deionised water input as a matching wastewater volume. The same native service represents "
                "collection and treatment of that nominal water volume. The link replaces the generic "
                "wastewater composition, untreated share and sewer mix. Invert the waste sign once and "
                "preserve the volume, solid residues and air releases. Actual discharge composition, "
                "residual dissolved contaminants and the receiving facility remain unspecified."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://www.doka.ch/13_IV_WastewaterTreatment.pdf",
                "CLIC archive 24278693, records 3691, 3692, 3694, 3695 and 3696, recalculated water balances",
                "CLIC archive 24278693, records 1177, 1215, 1219, 1225 and 1231, process water and wastewater balance",
                "https://clic.psi.ch/datasets/battery-cell-production-li-ion-nmc111/versions/1.0.2/",
                "https://clic.psi.ch/datasets/battery-cell-production-li-ion-nmc811/versions/1.0.2/",
                "https://clic.psi.ch/datasets/battery-cell-production-li-ion-nca/versions/1.0.2/",
                "Exact UVEK 2025 class 3 treatment reference by cubic metre",
            ],
        },
        "bp-50d00531fead75d6": {
            "target": _native("Treatment, sewage, unpolluted, to wastewater treatment, class 3", "CH", "cubic meter"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed lithium-ion cell and graphite anode inventories use deionised water for "
                "anode-paste preparation. They record the same nominal volume as wastewater for treatment. "
                "The version migration allocates part of that demand to the Quebec average treatment market. "
                "Use the native Swiss class 3 service for this branch and the RoW branch. The service covers "
                "collection and volume-dependent plant operation and uses Swiss assumptions for its network, "
                "utilities and treatment. It replaces generic average influent and untreated discharges in "
                "the market. Invert the waste sign once and preserve the combined volume and separately "
                "recorded foreground inputs and releases. The archive gives no measured effluent composition "
                "or receiving facility for these four nominal water balances."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "CLIC archive 24278693, records 1215, 1219, 1225 and 1231, process water and wastewater balance",
                "https://clic.psi.ch/datasets/anode-graphite-for-li-ion-battery/versions/1.0.1/",
                "https://clic.psi.ch/datasets/battery-cell-production-li-ion-nmc111/versions/1.0.2/",
                "https://clic.psi.ch/datasets/battery-cell-production-li-ion-nmc811/versions/1.0.2/",
                "https://clic.psi.ch/datasets/battery-cell-production-li-ion-nca/versions/1.0.2/",
                "https://www.doka.ch/13_IV_WastewaterTreatment.pdf",
                "Exact ecoinvent 3.12 cut-off and UVEK 2025 wastewater reference signs checked read-only",
            ],
        },
        "bp-56d89eddd1ac15a4": {
            "target": _native("Cobalt, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed recipes buy elemental cobalt by mass for magnet alloying, catalyst or nanotube "
                "manufacture, a smartphone audio component, or baseline cobalt chloride production. The native "
                "product is cobalt metal, CAS 7440-48-4. The recipes specify no purchased form, grade or producer. "
                "Preserve each cobalt dose and the separate manufacturing inputs. The BAT4EVER baseline retains "
                "generic cobalt supply while the study's two specific sourcing scenarios retain their own "
                "foregrounds. The older native model uses estimated primary mining and refining and ends at the "
                "plant gate. Read-only screening found small effects from finished-metal delivery and material "
                "differences across several EF 3.1 indicators. The native model omits secondary cobalt and changes "
                "the background against which the BAT4EVER supply scenarios are compared."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/permanent-magnet-production-neodymium-iron-boron-b3-grade/versions/1.0.0/",
                "https://clic.psi.ch/datasets/permanent-magnet-production-neodymium-iron-boron-a1-grade/versions/1.0.0/",
                "https://github.com/premise-community-scenarios/ammonia-prospective-scenarios (catalyst workbook row 310)",
                "https://ars.els-cdn.com/content/image/1-s2.0-S095965262031386X-mmc2.docx (Wang et al., Table S6)",
                "https://zenodo.org/records/12724733 (BAT4EVER, 0.Co rows 201–203, 243–245 and 301–303)",
                "https://data.mendeley.com/datasets/w3gyzc4x5s/1 (SHIFT6m, microphone/speaker inventory)",
                "https://github.com/nilstho/pLCA_RegAC/tree/561c6a0 (GENESIS, assembled 2040 and 2050 inventories)",
                "https://www.cobaltinstitute.org/wp-content/uploads/2025/02/Cobalt-Institute-LCA-Final-Report_v5.02_final.pdf",
                "https://pstorage-acs-6854636.s3.amazonaws.com/4309258/es103607c_si_001.pdf",
                "Exact UVEK 2025 elemental cobalt reference and read-only midpoint screening",
            ],
        },
        **{
            rule_id: {
                "target": _native("Carbon monoxide, CO, at plant", "RER", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The P204 extractant recipe buys carbon monoxide by mass. The source workbook and public "
                    "process inventory agree on this reagent purchase. Both branches of the 3.12 migration "
                    "supply the same carbon monoxide reference at the plant with no separate delivery. "
                    "The UVEK proxy uses partial oxidation of heavy heating oil and is based on a planned "
                    "European plant. The geography, feedstock and production model differ materially, including "
                    "several toxicity, energy and water indicators. Preserve the recorded mass and its separate "
                    "hydrogen and processing exchanges."
                ),
                "evidence": [
                    "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx",
                    "https://doi.org/10.1016/j.jenvman.2017.07.076",
                    "https://publications.anl.gov/anlpubs/2022/12/178670.pdf",
                    "Exact UVEK 2025 carbon monoxide reference and read-only midpoint screening",
                ],
            }
            for rule_id in ("bp-0f0a53931271cedf", "bp-e380b6fdb2ffce26")
        },
        "bp-07ddf8c234151cab": {
            "target": _native("Carbon monoxide, CO, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Wang et al. name European plant-gate carbon monoxide as the nanotube feed gas. Preserve the "
                "recorded positive gas mass. The exact source market has no separate finished-gas freight. "
                "The native process uses partial oxidation of heavy fuel oil in place of the source mix of "
                "synthesis-gas production and separation routes."
            ),
            "evidence": [
                "https://ars.els-cdn.com/content/image/1-s2.0-S095965262031386X-mmc2.docx (Wang et al., Table S6)",
                "Exact UVEK 2025 and ecoinvent 3.12 cut-off carbon monoxide references and boundaries",
            ],
        },
        "bp-df0913c9f6897c1d": {
            "target": _native("Ethoxylated alcohols, unspecified, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Wang et al. specify unspecified ethoxylated alcohols at the plant gate for the reviewed "
                "nanotube inventory. Its archive uses a European AE3 market as a proxy. The native inventory "
                "has the original unspecified plant name and combines AE3 and AE7 from three feedstock routes. "
                "Preserve the published surfactant mass. This link supplies the original unspecified mix."
            ),
            "evidence": [
                "https://ars.els-cdn.com/content/image/1-s2.0-S095965262031386X-mmc2.docx (Wang et al., Table S6)",
                "Exact native unspecified ethoxylated alcohols inventory and read-only ecoinvent 3.12 delivery screen",
            ],
        },
        "bp-77c42f7980b13c0c": {
            "target": {"recipe_ref": "clic-inert-nanotube-residue-landfill"},
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The nanotube study assigns its inert chemical residue to generic inert-material landfilling and "
                "sends hazardous solvents to a separate treatment. The archive uses a sanitary landfill proxy. "
                "Restore the published generic inert-material service at the treatment gate and preserve the "
                "waste mass as positive service demand. Use the native process-specific burdens and Swiss inert "
                "facility. Allocate the facility by its native capacity and the published bulk density for "
                "inert material. The legacy service omits waste-specific leachate emissions. The study does "
                "not give the residue composition or a measured bulk density."
            ),
            "evidence": [
                "https://ars.els-cdn.com/content/image/1-s2.0-S095965262031386X-mmc2.docx (Wang et al., Table S6)",
                "https://ecoquery.ecoinvent.org/3.10/cutoff/dataset/3682 (legacy inert material treatment boundary)",
                "https://www.doka.ch/05_InertLandfillsDoka2020.pdf (section 3.8, modelled bulk density)",
                "Exact UVEK 2025 inert material landfill operation and facility, with native facility design capacity",
            ],
            "recipe": {
                "name": "Treatment, inert nanotube-production residue, inert material landfill",
                "reference product": "inert waste",
                "location": "CH",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native("Process-specific burdens, inert material landfill", "CH", "kilogram"),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    {
                        **_native("xx Inert material landfill facility", "CH", "unit"),
                        "type": "technosphere",
                        "amount": 1 / (450_000 * 2_000),
                    },
                ],
                "rationale": (
                    "Represent one kilogram of the legacy inert landfill service used by Wang et al. Combine "
                    "native Swiss land use and operation with one facility per 450,000 cubic metres of design "
                    "capacity, at Doka's modelled 2,000 kilograms per cubic metre. The service begins at the "
                    "site and covers operation and infrastructure. The study gives no residue-specific composition."
                ),
                "evidence": [
                    "https://ars.els-cdn.com/content/image/1-s2.0-S095965262031386X-mmc2.docx (Table S6)",
                    "https://www.doka.ch/05_InertLandfillsDoka2020.pdf (inert waste bulk density)",
                    "Exact UVEK 2025 inert material landfill facility design capacity and operation",
                ],
            },
        },
        "bp-b1ea2caff41bb098": {
            "target": _native("Phosphorous chloride, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The P204 extractant recipe buys liquid phosphorus trichloride by mass. The source workbook "
                "and public process inventory agree on the reagent purchase. The UVEK plant supplies the same "
                "PCl3, CAS 7719-12-2. Its production model uses estimated European inputs and incomplete "
                "process emissions. The plant-gate proxy omits generic finished-product delivery. In the "
                "read-only screen the omitted delivery had a small effect, while some production-related "
                "toxicity and ionising radiation indicators changed materially. Keep the original mass "
                "and the separately recorded chlorine input."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx",
                "https://doi.org/10.1016/j.jenvman.2017.07.076",
                "https://publications.anl.gov/anlpubs/2022/12/178670.pdf",
                "Exact UVEK 2025 phosphorus trichloride reference and read-only midpoint screening",
            ],
        },
        "bp-e592b4af2986b53f": {
            "target": _native("Sulphur dioxide, liquid, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed wheat-straw fermentation buys liquid sulfur dioxide by mass. Both inventories supply "
                "liquid SO2 using secondary refinery sulfur. The UVEK inventory ends at the plant gate."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (wheat-straw fermentation, record 1577)",
                "Exact ecoinvent 3.12 and UVEK 2025 liquid SO2 references and delivery screening",
            ],
        },
        "bp-dc071fc3d9a52df4": {
            "target": _native("Sulphur dioxide, liquid, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The compiled sodium disulphite inventory buys undiluted liquid SO2 by mass. Both references "
                "supply the same compound, CAS 7446-09-5. The native European refinery-sulfur plant stands in "
                "for the market's dedicated and coproduct supplies. Its plant-gate boundary excludes the "
                "supplier's road distribution. Preserve the recorded kilograms, all separately inventoried "
                "freight and the process release. The foreground gives no supplier-specific delivery route. "
                "A read-only screen found the omitted market freight smaller than the retained foreground "
                "freight in all 16 EF 3.1 categories. The distribution and production burdens can still differ."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (record 1819, liquid SO2, freight and process release)",
                "https://greet.anl.gov/files/update_cobalt (section 2.7, sodium metabisulfite synthesis)",
                "https://webbook.nist.gov/cgi/cbook.cgi?ID=7446-09-5 (compound identity)",
                "Exact 3.12 and UVEK 2025 liquid SO2 references and read-only EF 3.1 freight screen",
            ],
        },
        "bp-7b9f2134fcb65b6d": {
            "target": _native("SOx retained, in lignite flue gas desulphurisation", "GLO", "kilogram"),
            "factor": 1,
            "reason": (
                "The lignite gasification and wood-capture variants use the native wet limestone scrubber per "
                "kilogram of retained SO2. Keep their archived treatment amounts and separate fuel and emission "
                "inventories. The native scrubber has its own operating assumptions and ends before gypsum "
                "disposal and purge treatment. Together these stages were below 5% of the separate fuel supply "
                "score in all 16 EF 3.1 categories for these two uses."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (records 50 and 56, distinct scrubber and fuel rows)",
                "https://www.psi.ch/sites/default/files/import/ta/PublicationTab/Bauer_2008.pdf (Table 3.8, retained SOx)",
                "Exact ecoinvent 3.12 and UVEK 2025 scrubber references and read-only waste-stage screen",
            ],
        },
        "bp-0aaf462b149fd2fc": {
            "target": _native("Magnesium sulphate, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed wheat-straw fermentation buys magnesium sulfate. The native European inventory "
                "supplies the same MgSO4 basis and ends at the plant gate."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (wheat-straw fermentation, record 1577)",
                "https://publications.jrc.ec.europa.eu/repository/bitstream/JRC104483/kj1a28349enn.pdf (Table 277)",
                "Exact ecoinvent 3.12 and UVEK 2025 MgSO4 references and delivery screening",
            ],
        },
        "bp-46185417341f0cf5": {
            "target": _native("Ammonium sulphate, as N, at regional storehouse", "RER", "kilogram"),
            "factor": 0.212,
            "clear_shared_loss": True,
            "mass_basis": {
                "quantity": "kilograms of nitrogen in dry ammonium sulfate",
                "source_mass_fraction": 0.212,
                "target_mass_fraction": 1,
                "evidence": [
                    "https://webbook.nist.gov/cgi/cbook.cgi?ID=C7783202&Mask=1",
                    "https://publications.jrc.ec.europa.eu/repository/bitstream/JRC104483/kj1a28349enn.pdf (Table 277)",
                    "Published wheat-straw fermentation exchange and exact UVEK 2025 nitrogen reference",
                ],
            },
            "reason": (
                "The reviewed wheat-straw fermentation buys dry ammonium sulfate by compound mass. The native "
                "stock supplies the same salt on its contained nitrogen basis and includes distribution."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (wheat-straw fermentation, record 1577)",
                "https://webbook.nist.gov/cgi/cbook.cgi?ID=C7783202&Mask=1",
                "Exact ecoinvent 3.12 compound reference and UVEK 2025 nitrogen reference",
            ],
        },
        "bp-6d8c7d57ece321e7": {
            "target": _native("Ammonium sulphate, as N, at regional storehouse", "RER", "kilogram"),
            "factor": 0.212,
            "clear_shared_loss": True,
            "mass_basis": {
                "quantity": "kilograms of nitrogen in dry ammonium sulfate",
                "source_mass_fraction": 0.212,
                "target_mass_fraction": 1,
                "evidence": [
                    "https://www.unido.org/publications/ot/9660800/pdf",
                    "https://webbook.nist.gov/cgi/cbook.cgi?ID=C7783202&Mask=1",
                    "RAWCLIC rare-earth workbook, PR5_REO_CN_IAC, row 11, and UVEK 2025 nitrogen reference",
                ],
            },
            "reason": (
                "The ion-adsorption clay workbook buys dry ammonium sulfate by product mass as a leaching reagent. "
                "The existing UVEK regional stock supplies the same salt by nitrogen mass. Convert kilograms "
                "of dry salt to kilograms of contained nitrogen at 21.2 percent. The native stock includes its "
                "own European production and distribution. Preserving the archived dose gives the midpoint "
                "of the earlier study on its nitrogen-labelled basis. The physical quantity in that study "
                "still needs confirmation. Leave the foreground water and released ions as recorded. The "
                "read-only comparison found differences including acidification and water indicators."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx",
                "https://doi.org/10.1016/j.resconrec.2016.05.006",
                "https://www.unido.org/publications/ot/9660800/pdf",
                "https://webbook.nist.gov/cgi/cbook.cgi?ID=C7783202&Mask=1",
                "Exact UVEK 2025 ammonium sulfate reference and read-only midpoint screening",
            ],
        },
        "bp-32760fd693baefe6": {
            "target": _native("Sulphuric acid, liquid, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed rare-earth sulfate and clay-leaching inventories purchase concentrated "
                "sulfuric acid as a reagent. The rest-of-world production branch cites the legacy "
                "chemical inventory, whose functional unit is active acid. Use the native European "
                "plant on that same basis. Its feedstock, utilities and allocation differ from the "
                "source mix. Keep water and processing in the foreground."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx",
                "https://doi.org/10.1016/j.resconrec.2016.05.006",
                "https://publications.rwth-aachen.de/record/679847/files/679847.pdf",
                "https://ecoquery.ecoinvent.org/3.10.1/cutoff/dataset/1226/export",
                "https://www.scribd.com/document/1003674374/08-Chemicals-Ecoinvent%E6%95%B0%E6%8D%AE%E5%BA%93",
                "Althaus et al., Life Cycle Inventories of Chemicals, section 83, functional unit",
                "Exact UVEK 2025 active acid reference and read-only midpoint screening",
            ],
        },
        "bp-08cf7f1f05743189": {
            "target": _native("Sulphuric acid, liquid, at plant", "RER", "kilogram"),
            "factor": 0.985,
            "clear_shared_loss": True,
            "mass_basis": {
                "quantity": "kilograms of active sulfuric acid",
                "source_mass_fraction": 0.985,
                "target_mass_fraction": 1,
                "evidence": [
                    "https://ecoquery.ecoinvent.org/3.11/cutoff/dataset/93632",
                    "Mami et al., An Environmental Life Cycle Assessment of an Industrial System, "
                    "sections 2.1–2.3, sulfuric acid product",
                    "Exact UVEK 2025 active acid reference",
                ],
            },
            "reason": (
                "The reviewed rare-earth sulfate and clay-leaching inventories buy concentrated "
                "sulfuric acid. The ecoinvent release migration assigns part of each purchase to a "
                "Tunisian plant with 98.5 percent sulfuric acid by mass. Convert that share to kilograms "
                "of active acid and use the native European plant. It uses its own feedstock and "
                "utilities and does not model the Tunisian plant's integrated steam and power recovery. "
                "The documented commercial concentration applies to the migrated supplier, while the "
                "foreground retains its separate water and processing."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx",
                "https://doi.org/10.1016/j.resconrec.2016.05.006",
                "https://ecoquery.ecoinvent.org/3.11/cutoff/dataset/93632",
                "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf",
                "Mami et al., An Environmental Life Cycle Assessment of an Industrial System, "
                "sections 2.1–2.3, sulfuric acid product",
                "Exact UVEK 2025 active acid reference and read-only midpoint screening",
            ],
        },
        "bp-5f04db1b54f11344": {
            "target": _native("Disposal, sulfidic tailings, off-site", "GLO", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed Bayan Obo sulfate recipe follows the published acid-roasting inventory, "
                "which explicitly assigns this waste mass to generic sulfidic tailings disposal. Use the "
                "native global sulfidic tailings impoundment for that modelled service. Translate the waste "
                "sign once and keep the mass and separate freight and emissions. The models use different "
                "waste composition, leaching and site assumptions. Their groundwater release profiles "
                "differ materially. The approval preserves the published choice of treatment proxy. "
                "The actual residue classification, radionuclide content and receiving facility are unspecified."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx",
                "https://publications.anl.gov/anlpubs/2022/12/178670.pdf",
                "https://www.doka.ch/InventoryGuidanceWasteOutputDoka2023.pdf",
                "https://www.doka.ch/SulfidicTailingsDisposalDoka.pdf",
                "Exact UVEK 2025 generic sulfidic tailings reference and read-only leachate review",
            ],
        },
        "bp-2d2b80140d7f768a": {
            "target": _native("Ammonia, liquid, at regional storehouse", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed foregrounds buy bulk anhydrous liquid ammonia by positive mass. "
                "The native European regional stock supplies liquid NH3, CAS 7664-41-7, and includes "
                "road and rail distribution. Its steam-reforming and oil-based production mix replaces "
                "the coal-intensive Chinese market. It uses European supply and freight assumptions. "
                "Preserve ammonia mass and separate water and processing. The solution inventory still "
                "dilutes the reagent in its own recipe. The supplier comparison found material differences "
                "in several indicators, including freshwater eutrophication and water use."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx",
                "Archived positive liquid ammonia purchases, exact UVEK 2025 NH3 reference and read-only midpoint screening",
            ],
        },
        "bp-1e5665194f1a7a40": {
            "target": _native("Pesticide unspecified, at regional storehouse", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The reviewed European crop inventories buy unspecified pesticide by mass and retain any "
                "separately described active ingredient as its own exchange. Use the native European "
                "generic pesticide supply on the same active-ingredient basis. The native model includes "
                "road and rail freight. The source uses a global supply mix with an additional "
                "1,3-dichloropropene branch and its own delivery network. Those parts together account for "
                "less than five percent of the source result in each screened EF 3.1 midpoint category. "
                "The generic production models use different background suppliers and emission assumptions."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "CLIC European wheat, corn, sugar beet and rapeseed records 1571, 1579, 1582 and 1594",
                "Exact active-ingredient references and read-only EF 3.1 supplier comparison",
            ],
        },
        "bp-b740cb9f662ab94f": {
            "target": _native("Soybean meal, at oil mill", "US", "kilogram"),
            "factor": 1 / 0.44,
            "clear_shared_loss": True,
            "mass_basis": {
                "quantity": "kilogram of crude protein",
                "source_mass_fraction": 1,
                "target_mass_fraction": 0.44,
                "evidence": sorghum_feed_credit_evidence,
            },
            "reason": (
                "The US grain-sorghum ethanol scenario credits the crude protein displaced by its "
                "distillers grains. The archived exchange already expresses that credit as kilograms "
                "of crude protein. Preserve it using the native US soybean meal at the oil mill, "
                "including hulls, with a nominal as-sold crude protein fraction of 44 percent. "
                "This is a proxy for the protein portion of the credit. The original global feed "
                "market has a different supplier mix. The replacement uses the US mill-gate boundary "
                "and makes no separate adjustment for feed energy, amino acids or delivery."
            ),
            "evidence": sorghum_feed_credit_evidence,
        },
        "bp-eac7046535697511": {
            "target": {"recipe_ref": "clic-refined-us-soybean-oil"},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": refined_soy_oil_reason,
            "evidence": refined_soy_oil_evidence,
            "recipe": {
                "name": "Refined soybean oil, at refinery",
                "reference product": "refined soybean oil",
                "location": "US",
                "unit": "kilogram",
                "inputs": [
                    {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                    for name, location, unit, amount in (
                        ("Soybean oil, at oil mill", "US", "kilogram", 1.02),
                        ("Electricity, medium voltage, at grid", "US", "kilowatt hour", 0.0609),
                        (
                            "Natural gas, burned in industrial furnace 1MWth",
                            "CH",
                            "megajoule",
                            5.57e-4 * megajoules_per_million_btu * 0.90,
                        ),
                        (
                            "Hard coal, burned in industrial furnace 1-10MW",
                            "RER",
                            "megajoule",
                            4.33e-5 * megajoules_per_million_btu * 0.95,
                        ),
                        (
                            "Light fuel oil, burned in industrial furnace 1MW, non-modulating",
                            "RER",
                            "megajoule",
                            3.99e-6 * megajoules_per_million_btu * 0.95,
                        ),
                        ("Sodium hydroxide, 50% in H2O, membrane cell, at plant", "RER", "kilogram", 0.00114),
                        ("Bentonite, at processing", "DE", "kilogram", 0.00274),
                        ("Tap water, at user", "RER", "kilogram", 0.790),
                        ("Treatment, sewage, to wastewater treatment, class 2", "CH", "cubic meter", 0.000739),
                    )
                ],
                "rationale": refined_soy_oil_reason,
                "evidence": refined_soy_oil_evidence,
            },
        },
        "bp-5a3b5a4a13938317": {
            "target": _native("Heat, from natural gas", "ENTSO-E", "megajoule"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed BAT4EVER Atacama foreground buys useful heat for lithium carbonate refining. "
                "Its published demand matches the separate RAWCLIC reconstruction of the same study, which "
                "uses a rest-of-world natural-gas heat market. Use the same existing UVEK natural-gas heat "
                "inventory already used by that reconstruction. It supplies useful heat from dedicated and "
                "cogeneration plants on a per-megajoule basis. Gas sourcing, generation shares and co-product "
                "allocation are European proxies. Keep foreground energy and emissions as recorded."
            ),
            "evidence": [
                "https://doi.org/10.1016/j.resconrec.2021.105762",
                "https://zenodo.org/records/12724732",
                "https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx",
                "Published CLIC records 3873 and 4641 and exact UVEK 2025 natural-gas heat supply",
            ],
        },
        "bp-282e917963656877": {
            "target": _native("Lanthanum oxide, at plant", "CN", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed LLZO foreground buys lanthanum oxide as a separate dry chemical precursor by "
                "kilogram. The Chinese native inventory supplies separated lanthanum oxide from the bastnasite "
                "route. Use its plant-gate output for the nominal oxide purchase and retain the explicitly "
                "recorded road and rail rows. The Chinese production and co-product allocation replace the "
                "global market's mixture of production routes and its own delivery. This scope represents the "
                "bulk precursor in the published model. It does not claim a verified specialty grade or place of supply."
            ),
            "evidence": [
                "https://ars.els-cdn.com/content/image/1-s2.0-S0959652625019572-mmc1.pdf (Zhang et al., Table S13)",
                "https://clic.psi.ch/datasets/oxide-electrolyte-production-lithium-lanthanum-zirconium-oxide-for-all-solid-state-battery/versions/1.0.0/",
                "https://pstorage-acs-6854636.s3.amazonaws.com/10355184/sc7b03484_si_001.pdf (Chinese rare-earth separation routes)",
                "Exact positive ecoinvent 3.12 and UVEK 2025 kilogram references",
            ],
        },
        "bp-a9d3eaa7a7b04898": {
            "target": _native("Lithium carbonate, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The neodymium and praseodymium recipes count dry lithium carbonate by kilogram as the "
                "reagent for fluoride make-up. UVEK supplies the same salt from a Chilean brine route. "
                "Use the recorded positive carbonate mass and keep the separately recorded fluoride "
                "preparation. The native plant uses its own utilities and waste model and ends before "
                "delivery. It replaces the global mix of brine, hard rock and recovery."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://data.epo.org/publication-server/rest/v1.2/publication-dates/2024-12-25/patents/EP4480919NWA1/document.pdf",
                "https://publications.anl.gov/anlpubs/2014/11/109509.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 lithium carbonate and read-only supplier sensitivity",
            ],
        },
        "bp-e9ef5ee03d6520f5": {
            "target": _native("Molybdenum, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The two rare-earth electrolysis recipes buy bulk elemental molybdenum for their cathode "
                "allowance. The source and native suppliers both approximate metal production with zinc "
                "metallurgy and molybdenite feed. The UVEK model substitutes concentrate inside a regional "
                "zinc supply and keeps its utility, residue and material accounting, including coproduct "
                "corrections. Its storage and freight scenario differs. This matches the selected bulk metal "
                "input and preserves its mass. Actual molybdenum refining and cathode fabrication are outside "
                "the proxy. The read-only comparison found differences in freshwater and toxicity categories "
                "at the supplier level and a small change at the recorded foreground demand."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://doi.org/10.3390/met11091494",
                "https://www.eurare.org/technologies/REE-metal-production.html",
                "https://www.imoa.info/molybdenum-media-centre/facts-and-figures.php",
                "Exact ecoinvent 3.12 and UVEK 2025 molybdenum inventories and read-only midpoint comparison",
            ],
        },
        "bp-6266394c5017e628": {
            "target": _native("Hydrogen fluoride, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The five reviewed rare-earth metal recipes use dry HF for preparing their fluoride inputs. "
                "The published model supporting the native supply makes HF from fluorspar and sulfuric acid "
                "and condenses the product after removing water from the gas. Use the native kilogram of HF "
                "and retain the separate water, heat and scrubbing exchanges. The plant model uses European "
                "utilities and estimated manufacturing emissions. Its inbound materials are included. Finished "
                "product delivery and the source mix's recovered HF are outside the native supply."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://doi.org/10.1002/adem.201901206",
                "https://doi.org/10.1016/j.mtchem.2021.100608",
                "https://treeze.ch/fileadmin/user_upload/downloads/PublicLCI/jungbluth-2012-LCI-Photovoltaics.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 active HF inventories and read-only freight sensitivity",
            ],
        },
        "bp-8ee398f404139d1f": {
            "target": _native("Chromium steel 18/8, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Both suppliers provide hot-rolled chromium steel 18/8 at the plant. The native inventory "
                "includes hot rolling and combines converter and electric steel production. Keep the three "
                "stainless steel demands at their original masses. Use the native sourcing, electricity "
                "and steelmaking mix for those construction purchases."
            ),
            "evidence": [
                *dac_construction_evidence,
                "Exact ecoinvent 3.12 and UVEK 2025 hot-rolled chromium steel 18/8 inventories",
            ],
        },
        "bp-53ed01818d3a1d05": {
            "target": _native("xx Warm impact extrusion, steel, 2 strokes", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published stir-bar inventory specifies two strokes of warm impact extrusion by kilogram "
                "of steel formed. The exact UVEK 2025 European process includes one initial warming step, "
                "two deformation strokes, compressed air, factory operation and equipment. It uses its own "
                "utility and infrastructure assumptions and legacy estimates. Keep the forming workload "
                "and the separately purchased hot-rolled stainless steel."
            ),
            "evidence": [
                "https://doi.org/10.5281/zenodo.17348137 (LCI_equipment, Table A10, rows 111 and 113)",
                "https://zenodo.org/records/24278693 (record 3999)",
                "Exact UVEK 2025 warm two-stroke forming reference and its separate warming and deformation steps",
            ],
        },
        "bp-f6f59e6dec650096": {
            "target": _native("Aluminium, secondary, from old scrap, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed capture retirement inventories record avoided remelted aluminium as a negative "
                "demand. The source remelter and UVEK old-scrap plant both have positive reference outputs of "
                "secondary aluminium. The native scrap preparation, yield, alloying and dross treatment differ. "
                "Retain the negative kilogram of recovered metal and the foreground's separate disposal services."
            ),
            "evidence": [
                *dac_retirement_evidence,
                "https://european-aluminium.eu/wp-content/uploads/2025/07/Environmental-Profile-Report_2024-V20.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 secondary aluminium reference outputs and remelter boundaries",
            ],
        },
        "bp-491823c78ac7cf2d": {
            "target": _native("Disposal, concrete, 5% water, to construction waste landfill", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed capture and storage inventories assign spent concrete to a landfill and manage "
                "ferrous reinforcement separately. The native Swiss waste-concrete landfill includes operation "
                "and infrastructure and accepts the concrete fraction. Preserve the recorded wet waste mass "
                "as a positive disposal demand. Site, moisture, collection and leachate assumptions can differ. "
                "Keep the separately reported reinforcement recycling."
            ),
            "evidence": [*dac_landfill_evidence, CO2_STORAGE_STUDY, *CO2_STORAGE_INVENTORIES],
        },
        "bp-af821ca7d28786a8": {
            "target": _native("Disposal, mineral wool, 0% water, to construction waste landfill", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The sorbent capture retirement inventory sends the stone-wool insulation to inert landfill. "
                "The native Swiss treatment covers landfilling dry mineral-wool building insulation by kilogram "
                "and models its own small attached-material fraction, facility, leachate and operation. "
                "Retain the original mass as a positive treatment demand."
            ),
            "evidence": dac_landfill_evidence,
        },
        "bp-d11cb973ed24a79a": {
            "target": _native("Disposal, building, brick, to final disposal", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The source study uses generic brick collection and disposal for the discarded refractory "
                "in this capture plant. The Swiss UVEK brick service likewise covers handling and inert landfill "
                "with its own road haul. Preserve the foreground's generic mineral-waste classification and "
                "mass. The approval applies to the published inert-brick proxy for this inventory."
            ),
            "evidence": dac_landfill_evidence,
        },
        "bp-744543ae6df95a42": {
            "target": _native("Disposal, polypropylene, 15.9% water, to municipal incineration", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The published solvent capture retirement sends its polypropylene to ordinary municipal "
                "incineration. Later ecoinvent releases use a fly-ash-extraction model on this path. The Swiss "
                "UVEK process represents incineration of the stated polypropylene waste by wet kilogram. "
                "Use its own moisture, haul, ash treatment and site assumptions. The published inventory specifies "
                "no separate haul or fly-ash recovery and retains the other material streams."
            ),
            "evidence": [
                *dac_retirement_evidence,
                "https://www.doka.ch/13_II_WasteIncineration.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 polypropylene waste treatment inventories",
            ],
        },
        "bp-eb56a1c215902bd7": {
            "target": _native("Disposal, polyurethane, 0.2% water, to municipal incineration", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The published solvent capture retirement sends its polyurethane to ordinary municipal "
                "incineration. Later ecoinvent releases model fly-ash extraction on this path. The native "
                "Swiss process supplies the same polymer treatment on the original wet-waste mass basis, "
                "using its own moisture, incoming haul, ash handling and operating assumptions. The foreground "
                "specifies no separate haul or fly-ash recovery for this waste."
            ),
            "evidence": [
                *dac_retirement_evidence,
                "https://www.doka.ch/13_II_WasteIncineration.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 polyurethane waste treatment inventories",
            ],
        },
        "bp-cdf8909801f26981": {
            "target": _native("Rock wool, packed, at plant", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The sorbent capture plant uses stone wool in its hall and collector containers. The "
                "Swiss UVEK packed rock-wool inventory includes the finishing and packaging steps linked "
                "to the base wool factory. It represents the same mineral-fibre insulation by kilogram. "
                "The binder, energy and sourcing differ, and the target ends at the factory. No installation "
                "or thermal-performance conversion is inferred from the packaging density."
            ),
            "evidence": [
                sorbent_dac_construction,
                sorbent_dac_study,
                solvent_dac,
                "Exact ecoinvent 3.12 and UVEK 2025 stone wool and packed rock wool inventories",
            ],
        },
        "bp-5b8870937f5c5812": {
            "target": _native("Polystyrene foam slab, market mix, at regional storage", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The sorbent capture plant uses a mass of perimeter insulation board in its process unit. "
                "The Swiss supplied foam slab includes expanded polystyrene granulate, board manufacture, "
                "packing and regional freight. Preserve the board mass. The native EPS grade differs in "
                "thermal conductivity and density and uses its own regional distribution. The CLIC "
                "inventory specifies no installed area or equivalent thermal resistance."
            ),
            "evidence": [
                sorbent_dac_construction,
                sorbent_dac_study,
                solvent_dac,
                "Exact ecoinvent 3.12 perimeter EPS production and UVEK 2025 EPS slab supply inventories",
            ],
        },
        "bp-0a7001a49cb20a0f": {
            "target": _native("Alkyd paint, white, 60% in solvent, at plant", "RER", "kilogram"),
            "factor": 1 / 0.6,
            "clear_shared_loss": True,
            "reason": (
                "The sorbent capture plant models white alkyd coating for collector containers in kilograms "
                "excluding solvent. The UVEK long-oil white alkyd plant inventory supplies a wet formulation "
                "with 60 percent solids by mass. Divide the original solids demand by 0.60 to preserve the "
                "coating mass. The native formulation includes its white-spirit carrier and manufacturing "
                "losses and ends at the factory. The foreground lists no separately purchased coating solvent "
                "or application emissions."
            ),
            "evidence": [
                sorbent_dac_construction,
                "https://doi.org/10.1038/s41467-022-31146-1",
                "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/18384",
                "Althaus et al., Life Cycle Inventories of Chemicals, section 8.4, tables 8.4–8.5",
                "Exact ecoinvent 3.12 and UVEK 2025 white alkyd coating inventories",
            ],
        },
        "bp-975df496dad5c2a7": {
            "target": _native("Polyurethane, rigid foam, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The source European market and UVEK plant both represent manufactured rigid polyurethane "
                "foam by kilogram. Their production inventories cover a comparable formulation and foam "
                "manufacture, with different utilities and waste treatment. The native supply ends at the "
                "plant gate. Preserve the foam mass, including the documented CLIC construction and "
                "equipment demands, and preserve any separately reported transport. There is no density, "
                "buoyancy, or insulation area conversion."
            ),
            "evidence": [
                sorbent_dac_construction,
                solvent_dac,
                "Exact ecoinvent 3.12 European rigid polyurethane foam market and UVEK 2025 complete factory inventory",
            ],
        },
        "bp-51fc380f01708bab": {
            "target": _native("Potassium hydroxide, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed liquid-solvent capture models use potassium hydroxide to replenish the "
                "alkaline capture loop. The source market and European UVEK regional supply use kilograms "
                "of active KOH. Preserve the recorded make-up and separate water inputs. The native "
                "electrolysis, energy, coproduct allocation and regional delivery differ from global "
                "production and distribution. The foregrounds specify no concentration or delivery route "
                "for the purchased reagent."
            ),
            "evidence": [
                solvent_dac,
                "https://doi.org/10.1038/s41467-022-31146-1",
                "https://doi.org/10.17226/25259",
                "https://pubdb.bfe.admin.ch/en/publication/download/2616",
                "Exact ecoinvent 3.12 and UVEK 2025 potassium hydroxide inventories and active-mass conventions",
            ],
        },
        "bp-9860f8d2b0136d04": {
            "target": _native("Facilities, chemical production", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed potassium iodide solution uses the generic chemical-factory equipment stock. "
                "The exact source market forwards two regional construction inventories measured per kilogram "
                "of equipment, and adds no freight or loss. The native European facilities inventory supplies "
                "that equipment stock on the same mass basis. It covers storage, synthesis and separation "
                "equipment using its own material and construction inputs. Preserve the recorded kilograms "
                "and the foreground's separate heat and electricity."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (potassium iodide solution, record 1617)",
                "brightpath/data/export/uvek_fuels_39_material_markets_review.json",
                "Exact ecoinvent 3.12 cut-off market and UVEK 2025 equipment-stock inventory by kilogram",
            ],
        },
        "bp-9995a288c793dd83": {
            "target": _native("Iodine", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed potassium iodide solution uses elemental iodine as a reagent. The native "
                "European reference supplies iodine as I2 by kilogram and uses the same brine-based product "
                "route. It uses its own inputs and allocation and ends at the plant gate. Keep the archived "
                "iodine mass and separate water and potassium hydroxide. The nominal solution grade has a "
                "separate material-balance question in the foreground."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (potassium iodide solution, record 1617)",
                "https://clic.psi.ch/datasets/production-of-2-wt-potassium-iodide-solution/",
                "Exact ecoinvent 3.12 cut-off iodine market and UVEK 2025 elemental iodine model",
            ],
        },
        "bp-126729272c9c1747": {
            "target": {"recipe_ref": "allocated-sewage-gas-1d89c1d0fcbab33d0a19"},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The exact Swiss positive sewage-gas branch in ecoinvent 3.12 supplies one cubic metre "
                "of allocated biogas with a self-linked production exchange only. Its existing stock "
                "helper supplies the same volume without operating inputs or emissions. The raw-sludge "
                "digestion burdens belong to the separate treatment branch. Preserve the cut-off allocation, "
                "gas volume and separate foreground purification."
            ),
            "evidence": [
                "brightpath/data/export/uvek_sewage_digestion_review.json",
                "https://zenodo.org/records/24278693 (biomethane upgrading, record 1616)",
                "Exact production-only ecoinvent 3.12 positive reference and existing UVEK stock helper",
            ],
        },
        "bp-29434b446a3eff84": {
            "target": _native("Heat from waste, at municipal waste incineration plant", "CH", "megajoule"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed CLIC capture and capture-with-storage scenarios use recovered low-temperature heat "
                "from municipal waste incineration and buy grid electricity separately. The exact Swiss source "
                "link serves heat through the municipal-incineration reuse market. The existing Swiss UVEK heat "
                "reference is an output at the incinerator and allocates the plant's burdens to waste disposal. "
                "This follows the study's waste-heat scenario. Keep the original megajoules and separate electricity "
                "and storage. The native allocation replaces the source recovered-heat market and its supplier mix. "
                "The capture scenario uses the heat at the plant without district distribution."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (waste-heat capture and storage records 1779 and 1780)",
                "https://doi.org/10.1038/s41560-020-00771-9 (low-temperature waste-heat scenario)",
                "https://climeworks.com/plant-capricorn (capture plant at the incinerator)",
                "Exact Swiss municipal-incineration heat reference and allocation in UVEK 2025",
            ],
        },
        "bp-a73848b70d94bf8a": {
            "target": _native("Chimney", "CH", "meter"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed residential boilers use a length of chimney allocated to useful heat for flue-gas "
                "evacuation. The authors' report specifically names the Swiss chimney. The matching UVEK hydrogen, "
                "synthetic natural gas and methanol boiler inventories use this same target, with the same "
                "published allocated length. Preserve the archived metres and keep each boiler and fuel separate. "
                "The Swiss chimney model uses fireclay and chromium steel and specifies a 40-year service life. "
                "The source market uses a concrete chimney with an 80-year service life. Use the authors' intended "
                "native construction inventory and preserve the foreground amortisation."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (eight residential boiler inventories with an explicit chimney input)",
                "https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf",
                "Sacchi and Bauer, sections on residential hydrogen, synthetic natural gas and methanol boilers",
                "Exact UVEK 2025 residential boiler datasets and their direct Swiss chimney link",
            ],
        },
        "bp-ff83b71c804cabb4": {
            "target": _native("Gold, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The exact ecoinvent market and the UVEK regional stock each supply one positive kilogram of "
                "refined gold. The reviewed generic purchases use the UVEK mix, which includes primary and "
                "secondary gold. The foreground with explicitly primary gold uses a separately reviewed native "
                "refinery supplier on the same mass basis."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "Exact ecoinvent 3.12 and UVEK 2025 reference outputs for refined gold",
            ],
        },
        "bp-d77606c55c3a6f4a": {
            "target": _native("xx Hot impact extrusion, steel, 1 stroke", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed flow-battery hardware inventory buys steel forming by kilogram for rods, screws "
                "and nuts. Manufacturers document hot press forming of stainless fasteners and nut blanks. The "
                "native European process represents a single hot forming stroke, including warming, deformation, "
                "heat treatment and shop services. It supplies the forming stage and keeps the foreground's separate "
                "stainless-steel stock and section rolling. The original open-die service and the native "
                "impact extrusion differ in tooling, load, heat treatment and energy. Machining, inspection and "
                "metal losses in the original service fall outside the native forming model. One stroke is a "
                "representative pass. The inventory gives no fastener dimensions, stroke count or plant route."
            ),
            "evidence": [
                "https://doi.org/10.1039/D4EB00027G",
                "https://clic.psi.ch/datasets/rods-screws-and-nuts-production-for-rfb/",
                "https://www.rs-randack.de/en/production/forging/",
                "https://mfinox.com/competenze/",
                "Exact UVEK 2025 hot steel forming service per kilogram, with a separate deformation stroke and heating",
            ],
        },
        "bp-b7a1aa51acf41a9e": {
            "target": _native("Limestone, crushed, for mill", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed liquid-solvent capture models buy crushed limestone as calcium make-up. The "
                "Swiss market carries a single producer and no final transport. The native Swiss supplier "
                "covers the matching crushed material for further processing, with its own electricity, "
                "dust and equipment assumptions. Preserve the original limestone mass without adding "
                "calcination or modelling the lime cycle a second time."
            ),
            "evidence": [
                solvent_dac,
                "https://doi.org/10.17226/25259",
                "https://www.kfn.ch/en/about-kfn/production/",
                "Exact ecoinvent 3.12 and UVEK 2025 Swiss crushed-limestone inventories",
            ],
        },
        "bp-eb7ad12f2fa498ed": {
            "target": _native(
                "Disposal, limestone residue, 5% water, to construction waste landfill", "CH", "kilogram"
            ),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed capture inventories send the calcium-rich mineral purge to Swiss inert "
                "landfill and report spent solvent as a separate hazardous waste. The native Swiss landfill "
                "models calcium-carbonate-rich mineral residue from paper production. Its reference uses "
                "a wetter waste and its site and releases differ. Use it for the expressly identified inert "
                "mineral waste only. Preserve the total wet mass and turn the negative waste flow into a "
                "positive treatment demand. Retain the separate spent-solvent treatment."
            ),
            "evidence": [
                solvent_dac,
                "https://doi.org/10.1016/j.apenergy.2022.119895",
                "https://www.doka.ch/13_III_Landfills.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 Swiss limestone-residue disposal inventories",
            ],
        },
        "bp-0b4a136d437e9565": {
            "target": _native("Hydrogen peroxide, 50% in H2O, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published cobalt acid-leaching inventory uses hydrogen peroxide as a reagent. The "
                "European market and UVEK plant both use kilograms of active hydrogen peroxide supplied "
                "in 50% aqueous solution. Keep the published dose and its separate process-water input. "
                "The native plant uses its own European production assumptions and ends at the factory gate. "
                "The published leaching inventory specifies no supplier or finished-product route."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067",
                "Co_LCIs_BW_Final_v1.xlsx, PR7_Co(OH)2_Europe_Recycling, acid leaching, row 42",
                "https://doi.org/10.1021/acssuschemeng.2c01969",
                "https://www.euzepa.eu/images/5.LCIProdDet.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 hydrogen peroxide inventories",
            ],
        },
        "bp-5df95a4dc7805fe3": {
            "target": _native("Hydrogen peroxide, 50% in H2O, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The RAWCLIC nickel sulfate and matte wastewater inventories buy hydrogen peroxide on the "
                "active-mass basis of their specified 50 percent aqueous reagent. Reuse the native plant "
                "already reviewed for the European market. The production inventory reports active peroxide "
                "and includes the carrier water. Keep the archived active mass. UVEK uses its own upstream "
                "inputs and factory-gate boundary. The original workbook gives no finished-delivery route."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/Ni_LCIs_BW_Final_v2.xlsx (PR11_NiSO4_World, rows 190 and 256)",
                "https://www.euzepa.eu/images/5.LCIProdDet.pdf (Dall’Acqua et al., hydrogen peroxide functional unit)",
                "Exact ecoinvent 3.12 peroxide market and existing medium-confidence UVEK 2025 plant-gate peroxide",
            ],
        },
        "bp-0cdecef35c6741e6": {
            "target": _native("Sodium chloride, powder, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The original SHIFT6m copper(I) chloride inventory uses sodium chloride powder as the chloride "
                "reagent. It specifies no origin, production route or narrower salt grade. The UVEK European "
                "plant supplies the same sodium chloride powder by kilogram. Maintain the recorded stoichiometric "
                "input. The native model stops at the plant gate and uses its own salt sourcing instead of the "
                "global blend of primary and recovered salt and its downstream distribution."
            ),
            "evidence": [
                "https://data.mendeley.com/datasets/w3gyzc4x5s/1",
                "lci-shift6m_20022025.zip, process 5d610b5a-4638-4d8c-844d-35dd55add521",
                "https://doi.org/10.1016/j.jclepro.2016.07.025",
                "Exact ecoinvent 3.12 and UVEK 2025 sodium chloride powder inventories",
            ],
        },
        "bp-9f742d14ef4d8ca9": {
            "target": _native("Zinc oxide, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed methanol and reverse water-gas shift inventories use generic zinc oxide by kilogram "
                "as a catalyst constituent. The European UVEK plant supplies the same oxide on that mass basis. "
                "Its production and geography differ, and the plant-gate boundary omits final market delivery. "
                "Preserve the recorded constituent mass and the original catalyst modelling limitations."
            ),
            "evidence": catalyst_evidence,
        },
        "bp-3977d3526b1a0617": {
            "target": _native("Copper oxide, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed methanol and reverse water-gas shift inventories use copper(II) oxide as a separate "
                "catalyst constituent. The European UVEK plant provides CuO by kilogram. Preserve the recorded "
                "oxide mass. The European production inventory uses its own raw material and energy inputs and "
                "ends at the plant gate. The source market also covers finished-product delivery."
            ),
            "evidence": catalyst_evidence,
        },
        "bp-1431b620acb330f7": {
            "target": _native("Aluminium oxide, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed methanol and reverse water-gas shift inventories represent their alumina constituent "
                "with generic metallurgical aluminium oxide. The native European plant supplies bulk alumina "
                "from bauxite by kilogram. Preserve the recorded grade proxy and mass. The native bauxite, energy "
                "and residue management differ, and its boundary omits delivery of finished alumina. "
                "The Pelamis circuit breaker likewise lists alumina as a material by mass with no grade or "
                "forming operation. Retain the published bulk oxide proxy."
            ),
            "evidence": [*catalyst_evidence, PELAMIS_COATING_INVENTORY],
        },
        "bp-2be1399569d5de28": {
            "target": _native("Flat glass, uncoated, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The methanol construction inventory uses uncoated flat glass as a material input by kilogram. "
                "The exact European source market passes through to European uncoated float glass without a "
                "separate finished-glass delivery exchange. Use the European UVEK float-glass plant on the "
                "same mass basis. The Pelamis cubicle uses the same uncoated glass and the Pelamis paint uses "
                "that material as its published proxy for glass flakes. Keep each original mass. Melting energy, "
                "raw materials and plant freight reflect the native model."
            ),
            "evidence": [
                methanol_facility,
                PELAMIS_COATING_INVENTORY,
                "https://www.agc-glass.eu/en/sustainability/glass-sustainable-architecture/epd-lca",
                "Exact ecoinvent 3.12 European glass market and UVEK 2025 float-glass plant inventories",
            ],
        },
        "bp-32d329d5cd56c9d8": {
            "target": _native("Chemical plant, organics", "RER", "unit"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The European methanol construction inventory includes a fraction of a generic organic chemical "
                "plant as an infrastructure proxy. Both references supply the plant's halls, buildings, production "
                "facilities and decommissioning per unit. Use the European UVEK inventory for that same proxy. "
                "Building materials and decommissioning pathways use the native assumptions. Preserve the separate "
                "equipment and material inputs and the published allocation of the plant unit."
            ),
            "evidence": [
                methanol_facility,
                "https://support.ecoinvent.org/infrastructures",
                "Exact ecoinvent 3.12 and UVEK 2025 organic chemical plant infrastructure inventories",
            ],
        },
        "bp-5b8c937d3fb21468": {
            "target": _native("Chemical plant, organics", "RER", "unit"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The CLIC inventories use fractions of the generic organic chemical plant as a capital proxy. "
                "Both branches of the global market use the same historical German plant model. The market "
                "adds no freight or losses. The native European plant covers the same halls, buildings, "
                "production facilities, land occupation and dismantling per complete plant. Preserve the "
                "recorded plant fractions and any separate foreground machinery or utilities. The native "
                "plant uses its own building supply, decommissioning and land-use assumptions."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://support.ecoinvent.org/ecoinvent-version-2",
                "https://ecoquery.ecoinvent.org/3.11/cutoff/dataset/8400/documentation",
                "Exact ecoinvent 3.12 construction suppliers and UVEK 2025 organic chemical plant inventory",
            ],
        },
        "bp-3619fd839406a61f": {
            "target": _native("Heat, at cogen with biogas engine, allocation exergy", "CH", "megajoule"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The sewage-sludge biomethane and coal-based synthetic methane delivery inventories use the "
                "same Swiss biogas-engine heat purchase at the fuelling-station boundary. This is useful heat "
                "from a gas engine that also generates electricity. The native Swiss model represents the same "
                "class of engine and heat output with its own biogas mix, allocation and emissions. Keep "
                "the recorded heat in megajoules and the separate electricity, pipeline and station inputs. "
                "This heat supplier does not replace the methane production model."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (CLIC records 1615 and 3781, same fuelling-station heat)",
                "https://doi.org/10.1039/C9SE00986H (Zhang et al., fuel use and supply boundary)",
                "https://www.aramis.admin.ch/Default?DocumentID=62237&Load=true (Stucki et al., biogas cogeneration)",
                "Exact ecoinvent 3.12 and UVEK 2025 Swiss useful-heat references",
            ],
        },
        "bp-bcce1e75e09e77c0": {
            "target": _native("Pipeline, natural gas, high pressure distribution network", "RER", "kilometer"),
            "factor": 1,
            "reason": (
                "The biomethane delivery inventory uses a share of European high-pressure gas distribution "
                "infrastructure in kilometres. The native European pipeline covers comparable steel and plastic "
                "pipe, buildings, excavation and pipe disposal for the same distribution tier. It uses its own "
                "renewal, land and decommissioning assumptions. Preserve the infrastructure share without "
                "recalculating gas transport or adding compression or delivery losses to the foreground."
            ),
            "evidence": [
                "https://www.dflca.ch/inventories/Hintergrund/Schori_2012-NaturalGas.pdf "
                "(European high-pressure distribution pipeline inventory)",
                "https://downloads.ctfassets.net/4y40wxcxzkmz/5p6HLqNvy0A1ri6P2wiEl3/"
                "f4d26e0191c19967ddf5420968203be7/vehiclelca_psi_2023.pdf "
                "(Sacchi and Bauer, European distribution-pipeline correspondence)",
                "https://zenodo.org/records/24278693 (CLIC record 1615)",
            ],
        },
        "bp-1b70797abf9bd524": {
            "target": _native("Pipeline, natural gas, high pressure distribution network", "RER", "kilometer"),
            "factor": 1,
            "reason": (
                "The European coal-based methane inventory uses the same fuelling-station delivery scenario "
                "as sewage-sludge biomethane. The original Premise Syngas workbook records a kilometre share of "
                "high-pressure natural gas distribution infrastructure. Its rest-of-world pipe supplies the "
                "same construction function as the native European pipeline used for biomethane. Use the "
                "European infrastructure for this delivery scenario and preserve the recorded kilometres. "
                "Materials, construction and disposal follow the native assumptions; keep fuel production, "
                "operating energy, station equipment and distribution losses separate."
            ),
            "evidence": [
                "https://github.com/polca/premise/blob/8a4085813b2a821db3eb741561aa612ad819ff76/"
                "premise/data/additional_inventories/lci-syngas-from-coal.xlsx (Syngas, delivery inventory)",
                "https://downloads.ctfassets.net/4y40wxcxzkmz/5p6HLqNvy0A1ri6P2wiEl3/"
                "f4d26e0191c19967ddf5420968203be7/vehiclelca_psi_2023.pdf "
                "(Sacchi and Bauer, high-pressure pipeline correspondence)",
                "https://zenodo.org/records/24278693 (CLIC record 3781)",
            ],
        },
        "bp-76d8e69be0f742aa": {
            "target": _native("Air compressor, screw-type compressor, 300 kW, at plant", "RER", "unit"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The European methanol construction inventory purchases a fraction of a 300 kW screw-type air "
                "compressor. The source market supplies that machine and the European UVEK entry inventories the "
                "same rated equipment per unit. Manufacturing, freight and waste treatment follow the native model. "
                "Keep the foreground equipment allocation without adding compressor operating energy."
            ),
            "evidence": [
                methanol_facility,
                "https://esu-services.ch/fileadmin/download/Frischknecht-2008_engineering_080314.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 screw-compressor manufacturing inventories",
            ],
        },
        "bp-3e3963da2137593c": {
            "target": _native("Heat exchanger of cogen unit 160kWe", "RER", "unit"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed Volkart capture inventories expressly allocate a fraction of a heat exchanger. "
                "The source activity's Jakobsberg installation, steel components and production effluent "
                "correspond to the native 160 kWe cogeneration heat exchanger despite the source heat-pump label. "
                "Preserve each positive equipment demand per unit. Materials supply, installation freight and "
                "water treatment follow the native model. The foreground retains the rest of the capture equipment."
            ),
            "evidence": [
                "https://doi.org/10.1016/j.ijggc.2013.03.003",
                "https://zenodo.org/records/24278693",
                "https://ecoquery.ecoinvent.org/3.6/undefined/dataset/183004",
                "https://www.ecolo.org/documents/documents_in_english/Life-cycle-analysis-PSI-05.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 Jakobsberg component inventories",
            ],
        },
        "bp-cd3e825e5c745bfd": {
            "target": {"recipe_ref": "clic-german-swedish-forest-wood-chips"},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": forest_chip_reason,
            "evidence": forest_chip_evidence,
            "recipe": {
                "name": "Wood chips, German and Swedish forest mix, measured as dry mass, at forest road",
                "reference product": "forest wood chips, measured as dry mass",
                "location": "Europe without Switzerland",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native(
                            f"Wood chips, {tree}, wet, sustainable forest management, measured as dry mass, at forest road",
                            location,
                            "kilogram",
                        ),
                        "type": "technosphere",
                        "amount": mass / total_dry_mass,
                    }
                    for tree, location, mass in fuelwood_dry_mass
                ],
                "rationale": forest_chip_reason,
                "evidence": forest_chip_evidence,
            },
        },
        "bp-14c85826881a6371": {
            "target": {"recipe_ref": "clic-municipal-wastewater-treatment-class-4-plant-gate"},
            "factor": -1,
            "clear_shared_loss": True,
            "reason": wastewater_gate_reason,
            "evidence": wastewater_gate_evidence,
            "recipe": {
                "name": "Treatment, sewage, class 4 wastewater treatment, excluding sewer grid",
                "reference product": "wastewater treatment, excluding sewer-grid infrastructure",
                "location": "CH",
                "unit": "cubic meter",
                "inputs": [
                    {
                        **_native("Treatment, sewage, to wastewater treatment, class 4", "CH", "cubic meter"),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    {**_native("Sewer grid, class 4", "CH", "kilometer"), "type": "technosphere", "amount": -2.8218e-7},
                ],
                "rationale": wastewater_gate_reason,
                "evidence": wastewater_gate_evidence,
            },
        },
        "bp-beb7fbad32b18a5f": {
            "target": {"recipe_ref": "clic-pig-iron-effluent-treatment-excluding-sewer-grid"},
            "factor": -1,
            "reason": pig_iron_effluent_reason,
            "evidence": pig_iron_effluent_evidence,
            "recipe": {
                "name": "Treatment, pig iron production effluent, class 3, excluding sewer grid",
                "reference product": "pig iron effluent treatment, excluding sewer-grid infrastructure",
                "location": "CH",
                "unit": "cubic meter",
                "inputs": [
                    {
                        **_native(
                            "Treatment, pig iron production effluent, to wastewater treatment, class 3",
                            "CH",
                            "cubic meter",
                        ),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    {**_native("Sewer grid, class 3", "CH", "kilometer"), "type": "technosphere", "amount": -2.1782e-7},
                ],
                "rationale": pig_iron_effluent_reason,
                "evidence": pig_iron_effluent_evidence,
            },
        },
        "bp-c291034cfcb83f1c": {
            "target": _native("Liquid storage tank, chemicals, organics", "CH", "unit"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed European capture, hydrogen and methanol inventories allocate fractions of the "
                "standard liquid-organics storage installation. Both ecoinvent market suppliers and the native "
                "Swiss inventory describe the same four-tank design and include construction and end-of-life "
                "treatment. Keep the foreground allocation and any separately modelled methanol freight. The "
                "Swiss model uses its own materials and installation freight and sends concrete to final "
                "disposal where the source uses recycling or sorting. The reviewed foregrounds use generic "
                "tank infrastructure and do not specify the concrete disposal route."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://doi.org/10.1016/j.ijggc.2013.03.003",
                "https://doi.org/10.1039/D0SE01637C",
                "https://www.rsc.org/suppdata/d3/ee/d3ee03875k/d3ee03875k1.pdf",
                "https://www.aramis.admin.ch/Default?DocumentID=74171&Load=true",
                "Exact ecoinvent 3.12 and UVEK 2025 storage installation inventories",
            ],
        },
        "bp-15b87e168609b72f": {
            "target": _native("Methanol, from synthetic gas, at plant", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The residential Power-to-X report names this UVEK biomass-methanol plant inventory. Both "
                "plant-gate models make methanol from Swiss wood-derived syngas using fixed-bed and fluidised-bed "
                "gasifiers. Preserve methanol mass, separate storage and truck delivery and the existing boiler "
                "exchanges. Catalyst suppliers, wastewater treatment and upstream transport use the native model."
            ),
            "evidence": [
                "https://www.aramis.admin.ch/Default?DocumentID=74171&Load=true",
                "https://clic.psi.ch/datasets/methanol-supply-produced-with-biomass/",
                "https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf",
                "Exact UVEK 2025 Swiss biomass-methanol and wood-syngas inventories",
            ],
        },
        "bp-1f0fa3bbee140c45": {
            "target": _native("Silicon carbide, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The physical-vapour-transport wafer inventory explicitly uses generic Acheson silicon carbide "
                "as a powder proxy. The UVEK process supplies primary silicon carbide from silica and carbon "
                "raw materials by kilogram. Use the European plant as the generic supply proxy in this inventory. "
                "Its plant-gate boundary omits the source market's delivery and its region differs. Keep the "
                "foreground powder demand, wafer yield and discard as published. The existing model leaves "
                "semiconductor-grade powder purification and conditioning unquantified."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://clic.psi.ch/datasets/silicon-carbide-wafer-production-physical-vapour-transport/",
                "https://doi.org/10.1111/jiec.12526",
                "UVEK 2025 European primary silicon carbide plant inventory",
            ],
        },
        "bp-5628eae0217325fa": {
            "target": _native("xx Cold impact extrusion, steel, 1 stroke", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The original laboratory milling-ball workbook specifies European cold impact extrusion "
                "with one deformation stroke. The native UVEK process supplies that same single-stroke "
                "forming service by kilogram and includes surface preparation, tempering, compressed air "
                "and factory services. The backgrounds use their own energy and factory inputs. Preserve "
                "the processed mass and the separately recorded stainless steel and wire drawing."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://doi.org/10.1016/j.jclepro.2025.147016",
                "https://zenodo.org/records/17348137",
                "LCI_equipment Table A1, row 7",
            ],
        },
        "bp-106602aad5a13592": {
            "target": _native("MG-silicon, at plant", "APAC", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The engineering silicon nitride inventory specifies metallurgical-grade silicon as a feedstock "
                "proxy to idealised nitridation. The UVEK Asia-Pacific plant supplies 99 percent metallurgical-grade "
                "silicon by kilogram. The plant geography and inbound freight differ from the global source "
                "market and omit its delivery to the consumer. Preserve the mass of the stated feedstock proxy "
                "and the foreground's ideal conversion convention. Industrial powder grade, conditioning and "
                "process yield are outside the evidence for this inventory."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://clic.psi.ch/datasets/silicon-nitride-production-for-power-modules/",
                "https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf",
                "UVEK 2025 Asia-Pacific metallurgical-grade silicon plant inventory",
            ],
        },
        "bp-4cb321111fbd1ccd": {
            "target": _native("Limestone, milled, loose, at plant", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published cobalt and tungsten effluent inventories use the European loose milled limestone "
                "supply under its older lime name. The ecoinvent release migration restores the ground limestone "
                "name. The Swiss plant supplies that material by kilogram for neutralisation. Its quarry, milling "
                "and electricity differ, and its boundary ends at the mill. The study gives no separate limestone "
                "producer or freight route. Keep the reagent mass and the modelled neutralisation unchanged."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067",
                "https://doi.org/10.1021/acssuschemeng.2c01969.s001",
                "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf",
                "https://www.kfn.ch/en/lime/ground-limestone/",
            ],
        },
        "bp-abc1d07ff55a5bbe": {
            "target": _native("Treatment, sewage, to wastewater treatment, class 3", "CH", "cubic meter"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The cobalt and tungsten foregrounds carry out industrial neutralisation, metal precipitation "
                "and sludge handling before sending the remaining liquid to an average wastewater market. "
                "The nickel-plating and surface-cleaning foregrounds pair their rinse water with a generic "
                "average wastewater demand. Plating records nickel releases and residue separately. The Swiss "
                "class 3 inventory supplies the requested average treatment per cubic metre, including sewer "
                "infrastructure, plant operation and sludge management. Its influent, receiving emissions and "
                "sludge assumptions differ from the regional market. Keep each wastewater volume and all foreground "
                "residues, releases and recorded pretreatment. The two battery links represent the modelled generic "
                "service. Actual effluent chemistry, onsite pretreatment and sewer discharge suitability remain "
                "unverified."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067",
                "https://doi.org/10.1021/acssuschemeng.2c01969",
                "https://doi.org/10.1021/acssuschemeng.2c01969.s001",
                "https://clic.psi.ch/datasets/nickel-plating/versions/1.0.1/",
                "https://clic.psi.ch/datasets/cleaning-surface-production-for-sib-battery/",
                "https://doi.org/10.1016/j.resconrec.2023.107362",
                "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx",
                "https://support.ecoinvent.org/waste-management-and-recycling",
                "https://www.doka.ch/13_IV_WastewaterTreatment.pdf",
                "UVEK 2025 class 3 sewage treatment and sewer network inventory",
            ],
        },
        "bp-15a5350bb1bcdb67": {
            "target": _native("Tap water, at user", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The two CEMCAP-based cement capture inventories buy process make-up water for a European "
                "reference plant. The existing European tap-water supply provides a kilogram of treated water "
                "at the user and includes pumping and distribution. Its Swiss and German network model uses "
                "different withdrawal and return-water assumptions from the global source market. Preserve "
                "each recorded water demand and the separately inventoried cooling-system electricity."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://doi.org/10.1016/j.jclepro.2024.141884",
                "https://www.sintef.no/globalassets/project/cemcap/2018-11-14-deliverables/d4.6-cemcap-comparative-techno-economic-analysis-of-co2-capture-in-cement-plants.pdf",
                "CEMCAP D4.6, sections 3 and 5.1, and Table 5.1",
            ],
        },
        "bp-3f7f27f1c34a2eb3": {
            "target": _native("Tap water, water balance according to MoeK 2013, at user", "DE", "kilogram"),
            "factor": 1,
            "reason": "Same treated-water kilogram with the delivered-water boundary documented for these foregrounds.",
            "evidence": [
                "https://doi.org/10.1039/D2SE00096B (section 3.1, industrial city water)",
                "https://zenodo.org/records/24278693 (German tandem-cell exchanges)",
            ],
        },
        "bp-77cba676455f2e4a": {
            "target": _native("Water treatment plant, deionisation", "CH", "unit"),
            "factor": 1,
            "reason": "One two-bed ion-exchange installation on the same positive equipment basis.",
            "evidence": [
                "https://doi.org/10.1039/D2SE00096B",
                "https://zenodo.org/records/24278693 (ultrapure-water system, record 355)",
                "Exact ecoinvent 3.12 and UVEK 2025 two-bed deionisation unit references",
            ],
        },
        "bp-e04dd26659a50b64": {
            "target": _native("Electronic component, passive, unspecified, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": "The native mix supplies the same generic passive-electronics proxy per kilogram.",
            "evidence": [
                "https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf (section 8.4.30)",
                "https://media.springernature.com/original/springer-static/esm/art%3A10.1111%2Fjiec.12072/MediaObjects/44498_2014_1801016_MOESM1_ESM.pdf (Table S38)",
                "https://zenodo.org/records/24278693 (battery component material records)",
            ],
        },
        "bp-e6188c164a47bc97": {
            "target": _native("Nylon 66, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": "Both references supply a positive kilogram of unfilled polyamide 66 resin.",
            "evidence": [
                "https://zenodo.org/records/24278693 (LiS low-voltage system, record 1190)",
                "https://plasticseurope.lca-data.com/datasetdetail/process.xhtml?uuid=35d4884b-e15d-453c-8f61-5090e273678a&version=01.00.000",
                "Exact ecoinvent 3.12 and UVEK 2025 unfilled polyamide 66 references",
            ],
        },
        "bp-8f9bd2d7bfd4ef19": {
            "new_source": {
                "name": "market for diesel, burned in diesel-electric generating set, 18.5kW",
                "reference product": "diesel, burned in diesel-electric generating set, 18.5kW",
                "location": "GLO",
                "unit": "megajoule",
            },
            "target": _native("Diesel, burned in diesel-electric generating set", "GLO", "megajoule"),
            "factor": 1,
            "reason": "Both references count positive megajoules of diesel fuel consumed in a generating set.",
            "evidence": [
                "https://doi.org/10.1016/j.resconrec.2021.105762 (Table 3)",
                "https://zenodo.org/records/24278693 (lithium hydroxide production, record 2149)",
                OIL_AND_GAS_INVENTORIES,
            ],
        },
        "bp-182cd513cb8969f1": {
            "target": _native("Tap water, water balance according to MoeK 2013, at user", "CN", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The original SHIFT6m plastic-frame and USB-cable inventories use piped tap water for named "
                "Shenzhen manufacturing sites. The Chinese UVEK dataset supplies the same kilogram of "
                "treated tap water at the user, including pumping and distribution. It uses Chinese grid "
                "electricity and national water inputs and releases with a European treatment and network "
                "proxy. The source models a wider range of technologies and assigns leakage to groundwater. "
                "Preserve the factory demand and use the native water-balance assumptions for this location. "
                "The original charger and headset inventories specify the same generic piped water without "
                "identifying their factories. Use the Chinese model as a regional proxy for those two uses. "
                "EU market surveillance identifies China as the main origin among sampled chargers, and "
                "UN Comtrade identifies China as the largest source of EU headset and earphone imports by value. "
                "The two approvals preserve their factory water quantities and leave their recorded location generic. "
                "The CLIC graphite flotation and purification inventories use treated tap water as a proxy for process "
                "make-up water at Chinese plants. Preserve those archived volumes and the separate wastewater links. "
                "The related RAWCLIC flotation and purification inventories account for direct water withdrawal."
            ),
            "evidence": [
                "https://data.mendeley.com/datasets/w3gyzc4x5s/1",
                "https://doi.org/10.54175/hsustain4010003",
                "https://swj.sz.gov.cn/sjfb/swjcsj/content/post_12568133.html",
                "https://www.aramis.admin.ch/Default?DocumentID=50673&Load=true",
                "UVEK 2025 Chinese tap-water supply at the user",
                "https://webgate.ec.europa.eu/circabc-ewpp/d/d/workspace/SpacesStore/919329f7-8976-4740-818e-0b39b1f6b6b9/download",
                "EU EMC market surveillance report, charger country of origin",
                "https://wits.worldbank.org/trade/comtrade/en/country/EUN/year/2022/tradeflow/Imports/partner/ALL/product/851830",
                "UN Comtrade, EU imports of headphones, earphones and combined microphone sets in 2022",
                GRAPHITE_STUDY_SUPPLEMENT,
                "Engels et al., supplementary tables 5 and 7",
                RAWCLIC_GRAPHITE_WORKBOOK,
            ],
        },
        "bp-68cfdf5960bfc216": {
            "target": _native("Diesel, fossil, at regional storage", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The two Chinese graphite flotation inventories specify unburned diesel as a flotation collector. "
                "The RAWCLIC mining inventory has two distinct purchases from the same diesel supplier. The iron "
                "pelletizing workbook also specifies purchased diesel by mass and records plant emissions separately. "
                "Use the native unburned fossil diesel on the original mass basis. The Swiss supply includes its own "
                "refining and storage, with regional distribution. Keep each original foreground exchange, including "
                "the separate machinery energy, releases and freight."
            ),
            "evidence": [
                GRAPHITE_STUDY_SUPPLEMENT,
                "Engels et al., supplementary tables 4 and 5",
                RAWCLIC_GRAPHITE_WORKBOOK,
                "RAWCLIC graphite workbook, PR1_NaturalGraphite_CN, rows 11, 13 and 34",
                UVEK_REFINERY_STUDY,
                "UVEK 2025 fossil diesel, Swiss regional storage",
                RAWCLIC_IRON_WORKBOOK,
                "RAWCLIC iron workbook, PR4_CrudeSteel_CN, pelletizing row 11",
            ],
        },
        "bp-30ea7348103baa01": {
            "target": _native(
                "Transport, freight, lorry, diesel, 40t gross weight, 2010, EURO-V, regional delivery",
                "RER",
                "ton kilometer",
            ),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The purified spherical graphite workbook names diesel Euro V freight above 32 tonnes. "
                "Its tonne-kilometres match the short sludge haul in the original study. The European 40 tonne "
                "regional truck supplies the same weight class, emissions standard and freight unit. The native "
                "fuel supply and duty cycle differ. Retain the recorded tonne-kilometres and separate sludge disposal."
            ),
            "evidence": [
                GRAPHITE_STUDY_SUPPLEMENT,
                "Engels et al., supplementary table 7, separate sludge haul",
                RAWCLIC_GRAPHITE_WORKBOOK,
                "RAWCLIC graphite workbook, PR1_NaturalGraphite_CN, row 76",
                "UVEK 2025 European 40 tonne diesel Euro V regional freight",
            ],
        },
        "bp-b7265ea6c7e2f583": {
            "target": _native("Transport, freight, rail, electricity only", "RER", "ton kilometer"),
            "factor": 1,
            "reason": (
                "The reviewed CLIC flow-battery housing and Swedish copper concentrate inventories specify "
                "electric rail freight. Use the existing regional European electric rail service, including "
                "locomotives, wagons, track and maintenance, and preserve the tonne-kilometres. The native "
                "fleet, geographical mix and traction electricity differ. Its electricity-only boundary "
                "omits the source model's auxiliary diesel. Retain separately recorded road freight."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/current-collector-housing-production-for-rfb/versions/1.0.0/",
                "https://clic.psi.ch/datasets/mining-and-concentration-of-copper-concentrate/versions/1.0.0/",
                "https://www.bafu.admin.ch/dam/en/sd-web/jJ0hrb9-EBjK/life-cycle-inventories-of-steel-and-iron-processes.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 European electric rail supply and infrastructure",
            ],
        },
        "bp-eb3de75033492a9e": {
            "target": _native("Natural gas, low pressure, at consumer", "DE", "megajoule"),
            "factor": 36,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed perovskite exhaust-abatement inventory buys low-pressure German natural gas. "
                "Use 36 net megajoules per recorded standard cubic metre, the heating-value convention in both "
                "gas references. The native German consumer mix includes the local network, delivery energy "
                "and leakage. Supply and network assumptions differ. Preserve the sign and the foreground's "
                "separate exhaust-treatment reference, materials, utilities and reported emissions."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/exhaust-abatement-for-perovskite/versions/1.0.0/",
                "https://doi.org/10.1039/D2SE00096B",
                "https://ecoquery.ecoinvent.org/3.10/cutoff/dataset/25861",
                "https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 German low-pressure gas reference units and net energy basis",
            ],
        },
        "bp-782c14f0ae16e98d": {
            "target": _native("Natural gas, high pressure, at consumer", "CN", "megajoule"),
            "factor": 36,
            "clear_shared_loss": True,
            "reason": (
                "The RAWCLIC graphite purification workbook purchases high pressure natural gas for drying. "
                "Convert the archived standard cubic metres at 36 net megajoules per cubic metre, the gas "
                "reference used by both supplier catalogues. The native Chinese delivery inventory includes "
                "domestic and imported gas, network delivery and losses. It keeps fuel supply separate from "
                "the foreground's drying and emissions. The original study gives a drying energy figure "
                "without specifying its calorific-value convention. The BAT4EVER carbon nanotube workbook "
                "also buys the same Chinese high pressure gas by volume and records its other energy inputs "
                "and direct emissions separately."
            ),
            "evidence": [
                GRAPHITE_STUDY_SUPPLEMENT,
                "Engels et al., supplementary table 7, drying fuel",
                RAWCLIC_GRAPHITE_WORKBOOK,
                "RAWCLIC graphite workbook, PR1_NaturalGraphite_CN, row 69",
                "https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 China high pressure gas reference units",
                BAT4EVER_WORKBOOK,
                "BAT4EVER workbook, Cathode materials row 55",
            ],
        },
        "bp-1cf8a8e7e1d1388d": {
            "target": {"recipe_ref": "clic-colombian-natural-gas-at-cerro-matoso"},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": cerro_matoso_gas_reason,
            "evidence": cerro_matoso_gas_evidence,
            "recipe": {
                "name": "Natural gas, high pressure, delivered to Cerro Matoso",
                "reference product": "natural gas, high pressure",
                "location": "CO",
                "unit": "cubic meter",
                "rationale": cerro_matoso_gas_reason,
                "evidence": cerro_matoso_gas_evidence,
                "inputs": [
                    {
                        **_native("Natural gas, at production", "CO", "cubic meter"),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    {
                        **_native("Transport, natural gas, onshore pipeline, long distance", "CO", "ton kilometer"),
                        "type": "technosphere",
                        "amount": 83.2 * 0.735 / 1000,
                    },
                ],
            },
        },
        "bp-0c3d7f0bf03b5e44": {
            "target": _native("Nitric acid, 50% in H2O, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed CLIC inventories buy standard nitric acid in aqueous solution. Both exact "
                "references count active nitric acid by kilogram. The native European plant uses ammonia "
                "oxidation, with its own ammonia supply and historical process emissions. It ends at the "
                "plant gate. Preserve the acid mass, separate water and any foreground transport and releases."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://zenodo.org/records/15075067",
                "https://zenodo.org/records/12724732",
                "https://ecoquery.ecoinvent.org/3.7.1/cutoff/dataset/22799",
                "Exact ecoinvent 3.12 and UVEK 2025 nitric acid production and active-mass references",
            ],
        },
        "bp-15fd1f39ad026cbc": {
            "target": _native("Nitric acid, 50% in H2O, at plant", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "Both references count active nitric acid by kilogram in a 50 percent aqueous solution. "
                "The native European plant covers ammonia oxidation with its own energy and emissions model. "
                "The source market includes finished-product delivery. Approved uses require a foreground review."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (reviewed European nitric acid exchanges)",
                "Exact ecoinvent 3.12 and UVEK 2025 nitric acid production and active-mass references",
            ],
        },
        "bp-365d5afb2cddee67": {
            "target": _native("Ethylene carbonate, at plant", "CN", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Both references count a positive kilogram of ethylene carbonate, CAS 96-49-1. "
                "The native production model names battery electrolyte as an intended use. It uses "
                "ethylene oxide and carbon dioxide and ends at the factory gate. The source market "
                "also includes product delivery. Approved uses require a foreground review."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (reviewed ethylene carbonate exchanges)",
                "Exact ecoinvent 3.12 and UVEK 2025 unit inventories checked read-only",
            ],
        },
        "bp-a66aa0d16a517cb0": {
            "target": _native("Nitric acid, 50% in H2O, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed graphite, nanotube, lead and nickel workbooks buy standard aqueous nitric acid. "
                "The Chinese market uses local nitric acid from ammonia oxidation. The native European "
                "plant makes the same weak acid and both references count active nitric acid. Its model uses "
                "European ammonia and historical process emissions, including nitrous oxide and nitrogen oxides. "
                "The plant-gate link omits generic acid delivery. Keep the original acid demands, separate freight "
                "and original foreground emissions."
            ),
            "evidence": [
                GRAPHITE_STUDY_SUPPLEMENT,
                RAWCLIC_GRAPHITE_WORKBOOK,
                BAT4EVER_WORKBOOK,
                RAWCLIC_LEAD_WORKBOOK,
                RAWCLIC_NICKEL_WORKBOOK,
                SWISS_CHEMICAL_INVENTORIES,
                "Althaus et al., weak nitric acid production and emissions, sections 56.6 and 56.10",
                "Verified Chinese market suppliers and exact UVEK 2025 active acid reference",
            ],
        },
        "bp-286f2b7fab755b62": {
            "target": _native("Nitric acid, 50% in H2O, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The RAWCLIC graphite purification workbook uses nitric acid for leaching and specifies the "
                "active acid reference. Both suppliers use ammonia oxidation and include nitrogen oxides and "
                "nitrous oxide. The native European plant uses different ammonia sourcing and older emissions "
                "data. It is a plant-gate proxy for the purchased acid. Retain the recorded acid mass and the "
                "separate acid freight."
            ),
            "evidence": [
                GRAPHITE_STUDY_SUPPLEMENT,
                RAWCLIC_GRAPHITE_WORKBOOK,
                "Engels et al., supplementary table 7 and RAWCLIC workbook row 72",
                SWISS_CHEMICAL_INVENTORIES,
                "Althaus et al., weak nitric acid production and emissions, sections 56.6 and 56.10",
            ],
        },
        "bp-1a8ff64b231266fb": {
            "target": _native("Heat, unspecific, in chemical plant", "RER", "megajoule"),
            "factor": 2.75,
            "clear_shared_loss": True,
            "reason": (
                "The BAT4EVER nanotube inventory buys industrial steam. The source supplier uses kilograms as "
                "an energy reference at 2.75 MJ per kilogram and includes steam-system losses upstream. Use "
                "the native European closed steam heat model on the same delivered energy basis. Fuel sourcing, "
                "the boiler mix and water modelling follow the native inventory. Keep the other utility and "
                "material purchases and direct foreground releases."
            ),
            "evidence": [
                BAT4EVER_WORKBOOK,
                "BAT4EVER workbook, Cathode materials row 57",
                "https://ecoquery.ecoinvent.org/3.9.1/cutoff/dataset/3394/impact_assessment",
                SWISS_CHEMICAL_INVENTORIES,
                "Exact source steam reference and native delivered heat reference",
            ],
        },
        "bp-472bde018c06b135": {
            "target": _native("Ammonium nitrate, as N, at regional storehouse", "RER", "kilogram"),
            "factor": 0.335,
            "mass_basis": {
                "source_mass_fraction": 0.335,
                "target_mass_fraction": 1,
                "quantity": "nitrogen",
                "evidence": [
                    AMMONIUM_NITRATE_GRADE,
                    "UVEK 2025 European ammonium nitrate reference expressed as nitrogen mass",
                ],
            },
            "clear_shared_loss": True,
            "reason": (
                "The RAWCLIC graphite mining inventory uses ammonium nitrate by product mass. The public industrial "
                "reference grade gives 33.5 percent nitrogen. The native model supplies the same compound, expressed "
                "as kilograms of nitrogen, so the conversion preserves the nitrogen content of the recorded product "
                "demand. This is a European upstream manufacturing proxy. Its feedstock and regional distribution "
                "reflect the native model and the separate mine freight remains in the foreground."
            ),
            "evidence": [
                GRAPHITE_STUDY_SUPPLEMENT,
                "Engels et al., supplementary table 4",
                RAWCLIC_GRAPHITE_WORKBOOK,
                "RAWCLIC graphite workbook, PR1_NaturalGraphite_CN, row 12",
                AMMONIUM_NITRATE_GRADE,
                "Exact ecoinvent 3.12 and UVEK 2025 reference-flow comparison",
            ],
        },
        "bp-f0abe48d8c3176d4": {
            "target": _native("Steel, converter, unalloyed, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed SHIFT6m plastic frames, direct air capture construction and carbon storage "
                "inventories use commercially supplied unalloyed steel. Both steel suppliers use a basic "
                "oxygen furnace and supply the same raw material per kilogram. The source market includes global "
                "finished-steel distribution. The native "
                "European plant-gate model uses different sourcing, energy and residue treatment. "
                "The reviewed uses specify no steel origin, delivery route or tighter alloy grade. "
                "Preserve the steel mass and the original inventories' separately recorded transport."
            ),
            "evidence": [
                "https://data.mendeley.com/datasets/w3gyzc4x5s/1",
                "https://doi.org/10.54175/hsustain4010003",
                "https://doi.org/10.1111/jiec.13119",
                solvent_dac,
                sorbent_dac_study,
                UVEK_STEEL_INVENTORIES,
                CO2_STORAGE_STUDY,
                *CO2_STORAGE_INVENTORIES,
            ],
        },
        "bp-7e5fcabe5aabe23c": {
            "target": _native("Extrusion, plastic film", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The global market supplies one kilogram of film extrusion service from regional facilities. "
                "It adds no outbound freight or direct emissions. All three regional processes already "
                "map to the same native extrusion service on the same processed-mass and finished-yield "
                "basis. Use that native service directly. It models the extrusion line, energy, processing "
                "losses, make-up resin and residue treatment with its own European supply assumptions."
            ),
            "evidence": [
                "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/3550/documentation",
                "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/5196/documentation",
                "https://data.mendeley.com/datasets/w3gyzc4x5s/1",
                "Exact ecoinvent 3.12 market and three reviewed UVEK 2025 regional correspondences",
            ],
        },
        "bp-735e189847cfb1be": {
            "target": _native("Disposal, plastics, mixture, 15.3% water, to municipal incineration", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "Weber et al. specify mixed-plastic incineration for the separated waste from the flow-battery "
                "stack, electrolyte tank and peripheral equipment in tables S33, S34 and S36. The original tank "
                "and stack models name the municipal incinerator at the treatment gate. The archived CLIC records "
                "link the same waste to a European mixed-treatment market. The native Swiss incinerator restores "
                "the specified treatment per kilogram and models ash handling and flue-gas cleaning. Its plant "
                "design and waste-composition assumptions differ. Preserve separate foreground freight and "
                "express the same waste mass as a positive UVEK treatment demand."
            ),
            "evidence": [
                "https://zenodo.org/records/10589869",
                "https://zenodo.org/records/4575234",
                "https://doi.org/10.1021/acs.est.8b02073",
                "UVEK 2025 municipal mixed-plastic waste treatment inventory",
            ],
        },
        "bp-5e4bb7a43763f0eb": {
            "target": _native("Disposal, polyvinylfluoride, 0.2% water, to municipal incineration", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The original flow-battery stack retirement inventory sends the separated polyvinylfluoride "
                "to municipal incineration at the treatment gate. The archived CLIC copy uses a Swiss waste "
                "market with collection. The native Swiss process restores the original treatment function "
                "and treats the same polymer with its own fluoro-polymer and ash-treatment assumptions. "
                "Preserve the separately recorded other waste treatments and convert the original signed "
                "kilograms of polyvinylfluoride to positive UVEK treatment demand."
            ),
            "evidence": [
                "https://zenodo.org/records/10589869",
                "https://zenodo.org/records/4575234",
                "https://doi.org/10.1021/acs.est.8b02073",
                "UVEK 2025 municipal polyvinylfluoride treatment inventory",
            ],
        },
        "bp-c4d523bcaba06d16": {
            "target": {"recipe_ref": "cutoff-stock-5d2d3e0335d9fe263a14"},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The original cut-off stack retirement inventory hands unsorted ferrous scrap to the "
                "Recycled Content cut-off stock by kilogram, at the point of separation. The archived "
                "CLIC copy records the same handoff via a market with upstream scrap transport. Reuse "
                "the approved input-free cut-off stock for this exact handoff. Preserve the negative "
                "material exchange and the separate foreground dismantling energy and waste services."
            ),
            "evidence": [
                "https://zenodo.org/records/4575234",
                "https://zenodo.org/records/10589869",
                "https://doi.org/10.1021/acs.est.8b02073",
                "Approved unsorted iron scrap cut-off stock witness for ecoinvent 3.12",
            ],
        },
        "bp-d34d680500083bd5": {
            "target": {"recipe_ref": "cutoff-stock-4ad52fbcfd6f4fb69273"},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed starter-battery and stationary-capacity inventories record signed handoffs of "
                "whole lead-acid batteries. The exact 3.12 market forwards the positive Recycled Content "
                "cut-off stock without collection, treatment or elementary flows. Use the existing input-free "
                "stock directly. Preserve the negative material exchange on the same kilogram basis. "
                "Recovery and treatment after handoff are outside this exchange."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (records 1442 and 3782)",
                "https://clic.psi.ch/datasets/auxiliary-battery-production-and-attributed-treatment-passenger-car-historical-burden-proxy/",
                "Read-only verification of the exact 3.12 cutoff market and the production-only spent lead-acid stock",
            ],
        },
        "bp-b7606642f4256898": {
            "target": _native("Disposal, plastics, mixture, 15.3% water, to municipal incineration", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The historical auxiliary battery and electric mechanical-powertrain references use mixed "
                "plastic disposal as a proxy for their modelled polymer rejects and discarded polymer parts. "
                "The companion motorcycle inventory from the same historical component model uses this "
                "mixed-plastic proxy for polyphenylene sulfide fabrication rejects. Use the existing Swiss "
                "incinerator for the documented generic waste stream. Preserve each kilogram, including "
                "separate fabrication and retirement rows, and apply the waste sign conversion once. "
                "The native plant uses mixed-plastic composition, Swiss flue-gas and residue handling, "
                "and energy recovery. This scenario replaces the rest-of-world treatment mix and omits "
                "generic incoming collection freight. The actual resin grades, waste destination and "
                "plant-specific emissions are unspecified."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (records 3641, 3782 and 3783)",
                "https://doi.org/10.1021/es903729a (Notter et al., supporting information Tables S2 and S3)",
                "https://www.bafu.admin.ch/en/plastics",
                "Exact UVEK 2025 Swiss mixed-plastic incineration inventory",
            ],
        },
        "bp-3e43100f56430f0c": {
            "target": _native("Disposal, paper, 11.2% water, to municipal incineration", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "retired_recipe": "partial-paperboard-a3ba1a38288ae446519d",
            "reason": (
                "The electrolyser power converter retirement assigns the published oil-filled transformer's "
                "paper and pressboard to the paperboard market. The signed waste mass equals the native "
                "CLIC reference transformer's paper treatment mass times the archived transformer scale. "
                "Restore the documented Swiss paper incinerator for the entire mass at the plant gate. "
                "This approval applies to the transformer paper stream and uses native moisture, energy and residue handling."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (native record 3485 and records 3709 and 3800)",
                "https://iea-pvps.org/wp-content/uploads/2026/07/IEA-PVPS-T12-33-2026-REPORT-LCI-2026.pdf#page=101 (Table 49)",
            ],
        },
        "bp-b47c8547ff19ec86": {
            "target": {"recipe_ref": "clic-unreinforced-concrete-treatment-after-removal"},
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The three electrolyser balance-of-plant inventories send already removed foundation concrete to "
                "treatment and record reinforcement separately. Use the UVEK disposal mix's crushing, rubble sorting "
                "and type B landfill services with shares normalized to one kilogram of incoming concrete. The "
                "helper includes waste transport embedded in those services and starts after deconstruction. The "
                "Swiss mix uses its own route shares, collection distances and waste treatment infrastructure."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (records 2059, 2060, 2064, 2065, 2070 and 2071)",
                "Exact UVEK 2025 Disposal, concrete, as building waste treatment branches and their reference units",
            ],
            "recipe": {
                "name": "Treatment, unreinforced concrete, after removal",
                "reference product": "treatment of unreinforced concrete after removal",
                "location": "CH",
                "unit": "kilogram",
                "inputs": [
                    {**_native(name, "CH", "kilogram"), "type": "technosphere", "amount": fraction / 1.028}
                    for name, fraction in (
                        ("Concrete rubble to concrete crusher", 0.56),
                        ("Mixed rubble to mixed rubble treatment", 0.14),
                        ("Disposal, construction waste, to final disposal type B", 0.328),
                    )
                ],
                "rationale": (
                    "Treat one kilogram of discarded concrete using the native Swiss crushing, sorting and landfill mix. "
                    "Normalize the treatment shares from the UVEK building-disposal inventory and start with removed concrete."
                ),
                "evidence": ["Exact UVEK 2025 Disposal, concrete, as building waste inventory"],
            },
        },
        "bp-ccc007a13f79d195": {
            "target": _native("Disposal, polyethylene/polypropylene products, to municipal waste incineration", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The balance-of-plant retirements separately discard polyethylene and polypropylene from water "
                "purification equipment, tanks, pumps and valves. The source service collects these products and "
                "uses a regional waste market dominated by municipal incineration. Reuse the native Swiss "
                "collection and incineration model for the archived whole polymer mass. Its delivery, polyethylene "
                "composition proxy, flue-gas treatment and energy recovery assumptions differ."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (records 2059, 2060, 2064, 2065, 2070 and 2071)",
                "Exact ecoinvent 3.9 and 3.12 European polymer collection and UVEK 2025 PE/PP incineration",
            ],
        },
        "bp-1d429dc5bcb36b3e": {
            "target": _native("Disposal, zeolite, 5% water, to construction waste landfill", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The PEM balance-of-plant retirement sends the purchased ion-exchanger zeolite mass to inert "
                "landfill. The native Swiss landfill represents the mineral zeolite matrix after catalyst metal "
                "removal. It is a representative inert-mineral treatment for this archived landfill scenario. "
                "It uses its own nominal moisture, leaching and landfill infrastructure assumptions. Retain the "
                "whole archived waste mass. The archive gives no spent-material contaminant assay."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (records 2059 and 2060)",
                "https://www.doka.ch/05_InertLandfillsDoka2020.pdf (zeolite waste composition and moisture)",
                "Exact ecoinvent 3.9 and 3.12 inert landfill and UVEK 2025 zeolite treatment",
            ],
        },
        "bp-6464c3d11092748b": {
            "target": _native("Disposal, building, reinforced concrete, to sorting plant", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The 200 kW charger retires one reinforced foundation. Its total mass matches the ABB declaration "
                "and the archived concrete and reinforcing steel purchases. Reuse the Swiss reinforced-concrete "
                "sorting route as a regional proxy. It includes dismantling, sorting, cut-off material recovery, "
                "residual landfill and road freight. The original market combines separate treatment channels and "
                "uses different route shares, collection and steel recovery assumptions. Keep the full foundation mass."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (record 1622, one reinforced foundation and separate equipment retirement)",
                "https://library.e.abb.com/public/35fb1940743f42df9cfd7bcea4c14318/Environmental%20Product%20Declaration%20%28EPD%29%20T184%20CE.pdf (page 6, foundation materials)",
                "https://www.doka.ch/13_V_building_material_disposal.pdf (section 3.4.3 and Table 3.21)",
            ],
        },
        "bp-1e68765634c13d4d": {
            "target": _native("Bitumen, at refinery", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Mont Soleil mounting inventory specifies petroleum-refinery pitch for construction. "
                "The corresponding UVEK mounting inventory uses Swiss refinery bitumen with the same recorded mass. "
                "The native refinery supplies a construction binder and uses its own crude supply and coproduct allocation."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (Mont Soleil mounting inventory, record 480)",
                "Exact UVEK 2025 Mont Soleil construction and Swiss bitumen inventories",
            ],
        },
        "bp-279a08b8bbb79729": {
            "target": _native("Disposal, building, fibre board, to final disposal", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The corresponding UVEK mounting inventory sends the same separated fibreboard mass to this "
                "final-disposal service. It includes collection and incinerates the wood and binder fractions. "
                "The archival waste quantity becomes a positive treatment demand. The native composition, "
                "incoming freight and treatment emissions differ."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (Mont Soleil mounting inventory, record 480)",
                "Exact UVEK 2025 collected fibreboard treatment and Mont Soleil construction inventories",
            ],
        },
        "bp-4d3fa86a4483592f": {
            "target": _native("Disposal, building, polyurethane foam, to final disposal", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The mounting inventory records separated polyurethane foam on the same mass basis as its "
                "native counterpart. Use the native service for collection and incineration of the foam. "
                "Preserve the waste mass as a positive treatment demand. The native truck and treatment models "
                "use Swiss assumptions and a generic polyurethane composition."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (Mont Soleil mounting inventory, record 480)",
                "Exact UVEK 2025 collected polyurethane treatment and Mont Soleil construction inventories",
            ],
        },
        "bp-4166d6c9daa85d04": {
            "target": _native("Disposal, building, polyvinylchloride products, to final disposal", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The corresponding UVEK mounting inventory sends the same discarded PVC mass to this Swiss "
                "collection and municipal incineration service. Preserve the archived PVC mass and convert "
                "the waste sign once. This restores the documented local route. It replaces the generic "
                "treatment mix, including its open burning and dumping branches."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (Mont Soleil mounting inventory, record 480)",
                "Exact UVEK 2025 collected PVC treatment and Mont Soleil construction inventories",
            ],
        },
        "bp-702ae5109b548b78": {
            "target": _native("Acrylic varnish, 87.5% in H2O, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The archived Mont Soleil inverter buys this varnish on the historical active-mass basis. "
                "The upstream version migrations retain its amount and change the provider label to "
                "53% solution. The exact UVEK Mont Soleil inverter assigns the same amount to the native "
                "supplier. Its process description bases the inventory on one kilogram of 100% varnish. "
                "Retain the archived quantity for this inverter. The native plant uses its own binder, "
                "electricity and direct inventory assumptions."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (record 464, historical provider and recorded varnish basis)",
                "Exact UVEK 2025 Mont Soleil inverter and acrylic varnish inventories",
                "Version-by-version ecoinvent 3.7 cut-off to 3.12 replay of the archived varnish exchange",
            ],
        },
        "bp-91dd24e733bdeb2c": {
            "target": _native("Glass fibre, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Li–O2 thermal-pad recipe retains the glass-fibre input in Ellingsen et al., Table S44. "
                "That table names the native European glass-fibre supplier. Preserve the glass mass and the "
                "separate ABS, filler, moulding and freight. The native process covers European fibre "
                "production and has its own materials, thermal inputs, sizing and waste model."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (record 1155)",
                "https://media.springernature.com/original/springer-static/esm/art%3A10.1111%2Fjiec.12072/"
                "MediaObjects/44498_2014_1801016_MOESM1_ESM.pdf (Table S44)",
                "Exact UVEK 2025 glass fibre inventory",
            ],
        },
        "bp-62c56bf9797d2742": {
            "target": _native("Silicon, electronic grade, at plant", "DE", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The thermal-pad recipe uses a positive mass of the electronic-grade silicon proxy named "
                "by Ellingsen et al., Table S44. The corresponding native Mont Soleil inverter also uses "
                "this supplier for its electronic-grade silicon. Preserve the recorded masses and separate "
                "pad and inverter manufacture. The German native plant supplies the same grade category "
                "using its own feedstocks, energy and allocation between coproducts. The pad's actual "
                "filler specification remains unknown."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (records 464 and 1155)",
                "https://media.springernature.com/original/springer-static/esm/art%3A10.1111%2Fjiec.12072/"
                "MediaObjects/44498_2014_1801016_MOESM1_ESM.pdf (Table S44)",
                "Exact UVEK 2025 electronic-grade silicon and Mont Soleil inverter inventories",
            ],
        },
        "bp-daa9398e0257c1a7": {
            "target": _native("Heat, heavy fuel oil, at industrial furnace 1MW", "RER", "megajoule"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed SHIFT6m memory and logic chip inventories buy non-gas process heat by megajoule. "
                "The corresponding UVEK 2025 memory and logic chip inventories use this oil-fired heat supplier. "
                "Use the same useful heat basis and preserve the archived heat and separate electricity. "
                "The native furnace has its own fuel, efficiency and emissions and omits the source market's wider "
                "regional heat mix and distribution."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (SHIFT6m integrated circuit inventories)",
                "https://data.mendeley.com/datasets/w3gyzc4x5s/1 (original SHIFT6m openLCA exchanges)",
                "Exact UVEK 2025 chip inventories and their European heavy-fuel-oil heat supplier",
            ],
        },
        "bp-a008009b852d2901": {
            "target": _native("Solvents, organic, unspecified, at plant", "GLO", "kilogram"),
            "factor": 1,
            "replace_base_target": True,
        },
        "bp-4458360e03e22566": {
            "target": _native("Heat, light fuel oil, at industrial furnace 1MW", "RER", "megajoule"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The historical dry combustion equipment inventory uses a generic non-gas manufacturing "
                "heat input alongside a separate gas-heat input. The Notter drivetrain inventory documents "
                "light fuel oil in a 1 MW industrial furnace among the manufacturing utilities. Use the "
                "native European oil-fired furnace for the recorded useful heat. Its output already "
                "accounts for conversion from fuel to heat. Preserve the recorded megajoules and separate "
                "gas heat. The native fuel, technology and furnace-gate supply replace the generic "
                "rest-of-world heat market. The archived heat source, fuel mix and delivery are unspecified."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (record 3785, non-gas manufacturing utility)",
                "https://doi.org/10.1021/es903729a (Notter et al., supplementary Table S2, manufacturing auxiliaries)",
                "Exact UVEK 2025 European useful heat from a 1 MW industrial light fuel oil furnace",
            ],
        },
        "bp-815270d3fcbfb53b": {
            "target": _native("Disposal, treatment of cables", "GLO", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The original flow-battery periphery inventory calls for mechanical treatment of separated "
                "used cables. The native service separates the same cable material per kilogram and assigns "
                "facility, grid electricity and wire-plastic treatment burdens to cable disposal. It uses a "
                "European separation model, includes handling freight and sends the insulation to Swiss "
                "incineration. The source also models other waste-plastic routes. Keep the CLIC cable mass "
                "as positive treatment demand and retain the separate electronics and ferrous scrap flows."
            ),
            "evidence": [
                "https://zenodo.org/records/10589869",
                "https://doi.org/10.1021/acs.est.8b02073",
                "UVEK 2025 global mechanical treatment of copper-containing cables inventory",
            ],
        },
        "bp-4d54ff618e5e5e23": {
            "target": _native("Electricity, medium voltage, at grid", "DE", "kilowatt hour"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed CLIC electricity inputs request the German national grid at medium voltage. "
                "Both models supply a delivered kilowatt hour with network infrastructure and losses. UVEK "
                "uses national consumption data for 2023 and supplies medium voltage by stepping down from "
                "high voltage. The ecoinvent model also includes generation connected directly at medium "
                "voltage. The approved foregrounds use grid electricity without a routing or technology "
                "requirement for the generation feeding this connection. Preserve the recorded electricity "
                "demand and the separate operations and exchanges in each foreground."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://clic.psi.ch/datasets/vanadium-electrolyte-conditioning/versions/1.0.1/",
                "https://www.aramis.admin.ch/Texte/?ProjectID=60027&Sprache=en-US",
                "UVEK 2025 German medium-voltage consumption inventory",
            ],
        },
        "bp-0e0e697c8c606fbf": {
            "target": _native(
                "Compressed air, average installation, >30kW, 8 bar gauge, at supply network",
                "RER",
                "cubic meter",
            ),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Indonesian laterite mining and concentration inventory requests industrial compressed "
                "air supplied at 800 kPa gauge. The native industrial installation supplies the same 8 bar "
                "gauge service on the same normal cubic metre basis, with the distribution network included. "
                "The source market covers several compressor classes from the same inventory lineage. "
                "The native average large installation uses European electricity and a single equipment "
                "class, with its own allocation of network losses. Apply this proxy to the original generic "
                "mining utility demand and preserve the separately reported mine operations."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067",
                "https://esu-services.ch/fileadmin/download/Frischknecht-2008_engineering_080314.pdf",
                "UVEK 2025 industrial compressed-air supply at the network",
            ],
        },
        "bp-69265956e330a058": {
            "target": _native("Hard coal briquettes, at plant", "RER", "megajoule"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The original US copper and selenium inventories purchase hard-coal briquette fuel by "
                "megajoule without specifying a delivery route or producer. The native inventory provides "
                "the same bitumen-bound briquette on the same net-energy basis. The European coal mix, "
                "production utilities and plant-gate delivery boundary differ from the cut-off market. "
                "Retain the positive fuel quantity and the foreground's own refining and emissions model."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067",
                "https://doi.org/10.1016/j.resconrec.2025.108709",
                "UVEK 2025 hard-coal briquette production inventory",
            ],
        },
        "bp-e111d67c50491e90": {
            "target": _native("Heat, natural gas, at industrial furnace 1MW", "CH", "megajoule"),
            "factor": 1,
            "reason": (
                "The CLIC spruce biochar inventory uses purchased heat for pyrolysis and accounts for drying separately. "
                "The native UVEK implementation of the same spruce biochar model uses the Swiss gas-fired industrial "
                "furnace for the same useful heat demand per kilogram of biochar. Use that existing heat supplier "
                "and preserve the recorded heat quantity, drying, electricity and cutoff treatment of the by-products. "
                "The native gas-fired furnace replaces the broader European non-gas heat mix for this model only. "
                "The fuel and supply geography can affect the heating impacts."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/biochar-from-spruce-wood-pyrolysis/",
                "https://www.psi.ch/en/media/77183/download?attachment=",
                "https://doi.org/10.1016/j.resconrec.2021.106030",
                "UVEK 2025 Biochar, from spruce wood pyrolysis, CH, and its exact industrial heat supplier",
            ],
        },
        "bp-b093a40f996187dc": {
            "target": _native("Heat, natural gas, at industrial furnace 1MW", "CH", "megajoule"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Kidd Creek cadmium and indium recovery inventories represent natural-gas process heat as "
                "a separate useful-heat supply. The operator reports using natural gas for process applications. "
                "The archived supplier models heat production at the plant without a separate distribution "
                "network. The native gas-fired industrial furnace supplies the same useful megajoules and uses "
                "Swiss fuel sourcing, efficiency and combustion assumptions in place of the regional producer mix. "
                "Preserve the two foreground energy demands and keep their coal briquettes, fuel oil and electricity separate."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067",
                "https://www.ola.org/en/legislative-business/committees/resources-development/parliament-35/transcript/committee-transcript-1992-jan-15",
                "Exact ecoinvent 3.12 Quebec industrial heat market and UVEK 2025 gas-fired industrial furnace",
            ],
        },
        "bp-a6429485fc43a215": {
            "target": _native("Heat, from natural gas", "ENTSO-E", "megajoule"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed Bisinella incineration inventories report exported heat as avoided natural-gas "
                "heat in their system-expansion scenario. Bisinella et al. analyse displacement of natural-gas "
                "heat as a distinct scenario. Use the native European natural-gas heat production mix on the "
                "same useful-energy basis and keep the negative exchanges and the separate electricity credits. "
                "Both inventories combine boilers and cogeneration at the production boundary. UVEK uses "
                "different technology shares, regional coverage, efficiencies and co-product allocation."
            ),
            "evidence": [
                "https://doi.org/10.1016/j.wasman.2021.04.046",
                "https://zenodo.org/records/24278693",
                "Exact ecoinvent 3.12 and UVEK 2025 European natural-gas heat mixes",
            ],
        },
        "bp-96a0736abf7d8584": {
            "target": _native("Heat, at cogen 1MWth, natural gas, allocation exergy", "CH", "megajoule"),
            "factor": 1,
            "reason": (
                "The paper-packaging and printed-matter inventories buy positive megajoules of Swiss natural-gas "
                "heat. The source market supplies heat from cogeneration without a separate network. The native "
                "Swiss cogeneration plant delivers useful heat at the plant on the same basis. The plant size, "
                "technology shares, fuel supply and allocation assumptions follow the native model. Keep the heat "
                "quantities and any separately recorded non-gas heat."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (SHIFT6m records 4121 and 4128, Swiss natural-gas heat purchases)",
                "Exact ecoinvent 3.12 Swiss natural-gas heat market and UVEK 2025 Swiss cogeneration heat inventory",
            ],
        },
        "bp-ae076e1077dfff2c": {
            "target": _native("Heat, from natural gas", "ENTSO-E", "megajoule"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published silica-gel recipe specifies European gas-fired dryer heat in useful megajoules. "
                "Use the native European boiler and cogeneration heat mix. Its generation shares, efficiencies "
                "and allocation differ from the source market. The study does not identify a specific dryer "
                "or gas-fired plant. Keep the delivered heat and its published range."
            ),
            "evidence": [
                "https://doi.org/10.1038/s41560-020-00771-9",
                "https://doi.org/10.26434/chemrxiv.12833747.v1",
                "https://clic.psi.ch/datasets/silica-gel-production-for-sorbent-based-direct-air-capture-system/",
                "Exact ecoinvent 3.12 and UVEK 2025 natural-gas heat references by megajoule",
            ],
        },
        "bp-2b86a55ab1009223": {
            "target": _native("Sodium silicate, furnace process, pieces, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Five reviewed CLIC mining and pigment inventories buy solid sodium silicate by kilogram. "
                "The source market supplies furnace-made solid silicate. The native European furnace pieces "
                "have a comparable dry silica-to-alkali ratio and use the same sand and soda ash route. "
                "Preserve the recorded solid mass, including separately documented purchases. Native fuel, "
                "electricity, sourcing and emissions differ, and finished-product distribution falls outside "
                "the plant-gate reference. The separate silica-gel use has a reviewed liquor basis."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (records 4780, 4967, 4970, 4982 and 4986)",
                "https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2019-11/lvic-s_bref_0907.pdf",
                "https://doc.rero.ch/record/321980/files/11367_2008_Article_BF02979498.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 furnace-produced solid sodium silicate inventories",
            ],
        },
        "bp-e88033b0975f82e3": {
            "target": _native("Concrete, sole plate and foundation, at plant", "CH", "cubic meter"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published gas-to-liquid plant construction calls for Swiss sole-plate and foundation "
                "concrete by cubic metre. The ecoinvent release migration renames that product to 30 MPa "
                "concrete. The native ready-mixed foundation concrete uses the legacy B 35/25 designation, "
                "which corresponds to C25/30. The concrete mix and delivery boundaries differ. Keep the "
                "original structural concrete volume and separate reinforcement."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/gas-to-liquid-plant-construction/versions/1.0.1/",
                "https://support.ecoinvent.org/hubfs/Change-Report-v3.9.pdf?hsLang=en",
                "https://archiv.ibk.ethz.ch/emeritus/ma/education/bachelor/Stahlbeton/unterrichtsmaterialien/SBII_Merkblatt_Prufungsvorbereitung.pdf",
                SWISS_BUILDING_MATERIALS,
            ],
        },
        "bp-4d389c0e2269e7e9": {
            "target": _native(
                "Disposal, building, bulk iron (excluding reinforcement), to sorting plant", "CH", "kilogram"
            ),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The original gas-to-liquid plant and fixed-bed reactor inventories send bulk iron excluding "
                "reinforcement to the Swiss sorting service. The native service sorts it by kilogram and "
                "includes delivery to the sorting facility. It uses Swiss equipment, electricity and freight. "
                "Convert negative waste to positive treatment and preserve any separate concrete disposal."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/gas-to-liquid-plant-construction/versions/1.0.1/",
                "https://doi.org/10.1021/es500191g.s001",
                "https://www.bafu.admin.ch/en/metals",
                "UVEK 2025 bulk-iron construction-waste sorting inventory",
            ],
        },
        "bp-35d5814b156beee8": {
            "target": _native("LCD module, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed Weber flow-battery management assembly buys an unmounted display module by mass. "
                "The native UVEK LCD module and the ecoinvent producer use the same historical 15-inch EPA "
                "module model, with glass, backlight, driver components and module assembly. The native model "
                "uses its own supply chain and excludes the source market's finished-module distribution. "
                "A read-only comparison found the omitted delivery below five percent in each screened EF 3.1 "
                "midpoint. Preserve the positive module mass, the separate controller electronics, housing and "
                "the foreground road and rail freight. The approval preserves the chosen module proxy."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/battery-management-system-assembly-for-vrfb-system/",
                "https://doi.org/10.1021/acs.est.8b02073 (Weber et al., process control system assumptions)",
                "https://19january2021snapshot.epa.gov/sites/static/files/2015-04/documents/ch2.pdf",
                "Exact ecoinvent 3.12 cut-off and UVEK 2025 LCD module reference and component boundaries",
            ],
        },
        "bp-309772879dd39d26": {
            "target": _native("Aluminium sulphate, powder, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The two reviewed heavy-mineral concentrate inventories reproduce the aluminium sulfate dose "
                "in Gediga et al., Table 2, per kilogram of concentrate. The archived exchange counts the "
                "active salt by mass. The native powder declares aluminium sulfate with CAS 10043-01-3. "
                "Use one kilogram of native anhydrous salt per kilogram of active salt. The plant-gate model "
                "uses its own process and has no solution preparation or finished-product delivery. "
                "Preserve the separate foreground water and treatment exchanges."
            ),
            "evidence": [
                "https://doi.org/10.1007/s11367-019-01619-5 (Table 2, mining inputs and concentrate output)",
                "https://publications.anl.gov/anlpubs/2021/05/167758.pdf (section 2.2, Al2(SO4)3 inventory basis)",
                "https://www.fao.org/fileadmin/user_upload/jecfa_additives/docs/Monograph1/Additive-017.pdf",
                "https://zenodo.org/records/24278693 (CLIC records 4975 and 5037)",
            ],
        },
        "bp-f23821c38567da88": {
            "target": _native("Paraffin, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed Rönnskär smelter inventories use the archived casting-wax market for a separate "
                "positive wax purchase. The original foreground explicitly represents this material using "
                "European refinery wax and paraffins. Preserve that mass proxy with the native refinery "
                "paraffin, using its own production and allocation at the plant gate. The original source "
                "contains a separate wax purchase and no specified pattern grade or delivery route."
            ),
            "evidence": [
                "https://doi.org/10.1007/s11367-021-02018-5 (SM-B, row 83, original wax proxy)",
                "https://zenodo.org/records/15075067 (RAWCLIC Rönnskär workbooks, row 98)",
                "https://zenodo.org/records/24278693 (CLIC records 4505, 4632, 4923, 4944, 4959 and 5032)",
            ],
        },
        "bp-8bbb01130472bd02": {
            "target": _native("Zeolite, powder, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published reverse water–gas shift reactor uses zeolite powder to represent its water sorbent. "
                "Table S18 specifies the European powder at the plant by kilogram. The native inventory uses "
                "the historical aggregate powder production model. It restores that material and gate after "
                "the archived exchange was linked to a delivered market. Keep the original sorbent mass, "
                "catalyst demand and lifetime basis."
            ),
            "evidence": [
                "https://doi.org/10.1021/es500191g.s001",
                "https://clic.psi.ch/datasets/fixed-bed-reactor-for-rwgs/versions/1.0.1/",
                "UVEK 2025 European zeolite powder production inventory",
            ],
        },
        "bp-56f1f68f931b8c2a": {
            "target": _native("Disposal, building, reinforced concrete, to final disposal", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The published plant retirement sends reinforced concrete to final disposal. Both systems "
                "include dismantling, transport and disposal of the mineral and steel fractions. The "
                "cut-off system assigns steel to a regional disposal mix that includes municipal "
                "incineration. The native Swiss inventory sends the fractions to construction waste "
                "landfill. Allow that regional disposal difference for this model and preserve the "
                "mass of reinforced waste as a positive treatment request."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/gas-to-liquid-plant-construction/versions/1.0.1/",
                "https://www.bafu.admin.ch/en/material-recovery-recycling",
                "UVEK 2025 reinforced-concrete final-disposal inventory",
            ],
        },
        "bp-4f69327dbf9d3e42": {
            "target": _native("Lubricating oil, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The EPR inventories' original SimaPro metadata and the published well-drilling and "
                "diesel-generator inventories identify European factory-gate lubricant. UVEK supplies "
                "liquid lubricant on that same kilogram basis. The regional ecoinvent market supplies "
                "onward freight, while the native production model uses different feedstock and utilities "
                "and has limited process-emission data. Restore the documented supply boundary and "
                "preserve the foreground's separate freight, where recorded, and waste treatment. The original "
                "inventory used for the reviewed motorcycle powertrain also specifies this factory-gate lubricant."
            ),
            "evidence": [
                *epr_evidence,
                OIL_AND_GAS_INVENTORIES,
                "Meili et al. (2021), tables 6.2, 6.3 and 9.7",
                POWERTRAIN_MATERIALS,
            ],
        },
        "bp-b4be927c8639b088": supplied_pvc,
        "bp-685b410786bd034a": supplied_pvc,
        "bp-4e46ab1a3e23dc25": european_polycarbonate,
        "bp-ff666595c742d8bf": european_polycarbonate,
        "bp-e9b2b6b6312d6dd0": european_polycarbonate,
        "bp-8b0b137161accffe": epr_hdpe,
        "bp-43885bd65975b3ae": epr_hdpe,
        "bp-95f6d31801263014": epr_hdpe,
        "bp-79d5c94884fad96e": epr_hdpe,
        "bp-6cf0d4b822fe100a": epr_hdpe,
        "bp-5d694fe15cea6b20": epr_hdpe,
        "bp-15cba0ab8cf2223b": {
            "target": _native("Polyester resin, unsaturated, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The EPR equipment records specify finished unsaturated polyester resin at the plant. The "
                "native inventory supplies the same resin by kilogram. The resin recipe, fuel mix and delivery "
                "boundary differ. The approval restores the named plant-gate supplier and retains foreground "
                "freight. Table S1.7 specifies a generic polyester input for the Pelamis cubicle, which CLIC "
                "represents with unsaturated resin. The native resin keeps the recorded material and mass. "
                "The plant-gate link omits finished-resin delivery."
            ),
            "evidence": [*epr_evidence, PELAMIS_COATING_INVENTORY],
        },
        "bp-9411900911982127": {
            "target": _native("Polymethyl methacrylate, beads, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The archived EPR cabinet and medium-voltage switchgear require PMMA beads by mass and name "
                "the exact UVEK product. The ecoinvent 3.12 activity supplies factory-gate PMMA through "
                "polymerisation without specifying its form. The native inventory provides the bead form "
                "requested by these foregrounds. The supply mix and process data vintage differ."
            ),
            "evidence": epr_evidence,
        },
        "bp-18eeff78cb669d0c": {
            "target": _native("Epoxy resin insulator (SiO2), at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The high-voltage switchgear requires the named finished silica-filled epoxy insulator at "
                "the plant. The native inventory includes resin and silica sand and supplies the physical "
                "insulator by kilogram. Native production estimates and distribution differ from the "
                "ecoinvent market. Retain the original material quantity and the independent freight."
            ),
            "evidence": epr_evidence,
        },
        "bp-31d7335a1d0c9bda": {
            "target": _native("Sulphur hexafluoride, liquid, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed high-voltage switchgear specifies liquid sulphur hexafluoride at the plant. "
                "The native model supplies the same product for switchgear by kilogram. Production and "
                "distribution assumptions differ. Keep the original positive supply, separate freight "
                "and the independently modelled foreground release to outdoor air. Tables S1.7 and S1.8 "
                "list the insulating compound in the Pelamis cubicle and breaker. For these two material "
                "purchases, preserve the SF6 mass and use the native plant-gate supply. It omits market delivery."
            ),
            "evidence": [
                *epr_evidence,
                "https://www.epa.gov/eps-partnership/sulfur-hexafluoride-sf6-basics",
                PELAMIS_COATING_INVENTORY,
            ],
        },
        "bp-898be691cfdfaa80": {
            "target": _native("Structural timber, average glue mix, at plant", "RER", "cubic meter"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The archived equipment models use a timber input by volume, with historic SimaPro labels "
                "for dried sawn wood. The current structural timber model covers dry softwood, processing "
                "and adhesives. Both the exact source and native structural timber supply finished material "
                "by cubic metre at the plant. The native glue recipe and energy supplies differ. Retain the "
                "separate foreground freight and the dry structural timber function."
            ),
            "evidence": epr_evidence,
        },
        "bp-be14d433dc614a89": {
            "target": _native("Sanitary ceramics, at regional storage", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed EPR inventories name the UVEK regional-storage sanitary ceramics supplier. "
                "Both references supply finished fired clay-based ceramics by kilogram. The UVEK data "
                "represent production from one producer and a shorter distribution boundary. Keep the "
                "original material proxy and independent foreground freight. The Pelamis transformer also "
                "uses sanitary ceramics as an explicit proxy for porcelain. The native supply preserves "
                "that proxy and its mass."
            ),
            "evidence": [*epr_evidence, PELAMIS_COATING_INVENTORY],
        },
        "bp-9ee5114f42cb94ba": {
            "target": _native(
                "xx Heat, natural gas, allocation exergy, at micro gas turbine 100kWe", "CH", "megajoule"
            ),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published inventory requests heat, and both the exact cut-off activity and UVEK supplier "
                "deliver one megajoule of useful heat from a Swiss 100 kWe natural-gas microturbine model with "
                "exergy allocation. Fuel supply, maintenance and used-oil handling differ. Use the heat output "
                "on the original quantity basis and retain the other energy and material exchanges."
            ),
            "evidence": epr_evidence,
        },
        "bp-9ff26f9cc56aec97": {
            "target": _native("Zinc, primary, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The archived European zinc chloride synthesis consumes metallic zinc as a reagent, "
                "accounts for freight by rail and lorry separately and specifies no overseas origin or zinc grade. "
                "The native European regional supply provides refined primary zinc by the same positive kilogram. "
                "The global market and European supply differ in metal sourcing, refining, allocation and "
                "finished-product freight, including the market's ocean leg. For this synthesis, use the native "
                "regional supply and retain the foreground rail, lorry and chemical reaction exchanges. "
                "The offshore crude oil platform bill of materials explicitly specifies this native zinc "
                "supply for cathodic protection. The photovoltaic electrical installation inventories also specify "
                "this native supply for metallic zinc in the electrical components. Preserve the positive kilogram "
                "demand and separate freight in these inventories. Table S1.7 specifies zinc metal by mass for "
                "the Pelamis cubicle. Use the European primary metal supply for that input. The foreground "
                "gives no required grade, recycling content or supplier location."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://doi.org/10.1039/D4EB00027G",
                UVEK_ICT_INVENTORIES,
                OIL_AND_GAS_INVENTORIES,
                "Meili et al. (2021), offshore crude oil platform bill of materials, table 6.4",
                PV_ELECTRICAL_INSTALLATIONS,
                "Jungbluth et al. (2012), photovoltaic electrical installations, tables 11.30 and 11.31",
                PELAMIS_COATING_INVENTORY,
            ],
        },
        "bp-4b1d84179efa58e8": {
            "target": shredding,
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "Both references supply collection freight and mechanical shredding for a kilogram of waste electrical "
                "and electronic equipment. The native Swiss inventory already includes road and rail transfer and the "
                "shredding service. Use its positive treatment service for the negative waste reference. Collection "
                "distances, electricity and vintage reflect the Swiss take-back system."
            ),
            "evidence": shredder_gate_evidence,
        },
        "bp-f743734fc76a50a2": {
            "target": {"recipe_ref": "clic-weee-shredder-gate"},
            "factor": -1,
            "reason": shredder_gate_reason,
            "evidence": shredder_gate_evidence,
            "recipe": {
                "name": "Shredding, electrical and electronic scrap, at plant gate",
                "reference product": "electrical and electronic waste shredding service",
                "location": "CH",
                "unit": "kilogram",
                "inputs": json.loads(SHREDDER_GATE.read_bytes())["inputs"],
                "rationale": shredder_gate_reason,
                "evidence": shredder_gate_evidence,
            },
        },
        "bp-ab9ef0df411ba0fe": {
            "target": _native("Diesel, burned in agricultural machine", "CH", "kilogram"),
            "factor": 1 / DIESEL_NET_CALORIFIC_VALUE,
            "clear_shared_loss": True,
            "reason": (
                "Both supply diesel combustion in agricultural machinery with fuel supply, machine use and exhaust "
                "emissions. The source counts fuel energy input and the target counts fuel mass. The IPCC default net "
                "calorific value of 43 MJ per kg converts the physical basis. The native model uses European machinery "
                "and Swiss fuel supply. Fleet, infrastructure and emission-factor assumptions differ."
            ),
            "evidence": [
                "UVEK 2025 agricultural machine combustion inventory",
                IPCC_DIESEL,
            ],
        },
        "bp-c4e4184b24112209": {
            "target": _native("Aluminium alloy, AlMg3, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "In the published PSI glider lightweighting model this exchange represents the mass of bulk "
                "automotive aluminium that replaces steel. The original study uses this native aluminium-magnesium "
                "alloy as its UVEK proxy. The coefficient preserves a kilogram of alloy stock. The native stock "
                "uses a different alloy chemistry, production mix and plant-gate delivery boundary."
            ),
            "evidence": [VEHICLE_INVENTORY_STUDY, GLIDER_LIGHTWEIGHTING],
        },
        "bp-bdf3ceb8feaee3b9": {
            "target": _native(
                "Disposal, internal combustion engine, for passenger car",
                "RER",
                "kilogram",
            ),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "Both treat a kilogram of an already removed passenger-car engine with the same reference vehicle "
                "and mechanical shredding stage. The native treatment accounts for shredding, recovered material "
                "at cut-off and residue disposal. For the reviewed European vehicles the native regulated Swiss "
                "incineration route represents treatment of the separated plastics and residue. The source uses "
                "a global disposal mix that includes landfill and unmanaged routes. The conversion preserves the "
                "mass accepted for treatment and converts the negative waste exchange to a positive service."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 shredding inventory comparison",
                ENGINE_SHREDDING,
                PASSENGER_ENGINE_STUDY,
                VEHICLE_INVENTORY_STUDY,
            ],
        },
        "bp-11eb77f35655db2a": {
            "target": _native("Disposal, Li-ions batteries, mixed technology", "GLO", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "Both accept a kilogram of spent lithium-ion battery packs and account for collection and mixed "
                "hydrometallurgical and pyrometallurgical treatment. The original PSI passenger-car study selects "
                "this native UVEK treatment for the same service. UVEK uses road collection, its own treatment "
                "mix and residue routes, and hands off recoverable nonferrous material where the source includes "
                "separate further refining. The reviewed scope is the vehicle's disposal demand. One kilogram "
                "of discarded pack becomes one kilogram of positive treatment service."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 collection and treatment inventory comparison",
                VEHICLE_INVENTORY_STUDY,
            ],
        },
        "bp-1240bf1e5820731a": {
            "target": _native("Copper, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "These battery-tab and current-collector foregrounds use the copper as conductive stock and model "
                "sheet rolling separately. The same UVEK components use refined primary copper for that input. "
                "The native stock inventory supplies refined copper with freight, including that primary route "
                "in its supply mix. Refining, secondary content and shipping geography differ from the source "
                "anode market. The reviewed foregrounds already specify the conversion from copper stock to "
                "the finished part. The substitution is specific to that fabrication use."
            ),
            "evidence": [
                "UVEK 2025 tab, current-collector and regional copper-stock inventories",
                MODULAR_BATTERY_INVENTORY,
                STATIONARY_BATTERY_INVENTORY,
                BATTERY_COPPER_FOIL,
            ],
        },
        "bp-3c4fc855bcc17210": {
            "target": _native("Tin, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Both suppliers provide a kilogram of metallic tin with delivery. The UVEK inventory includes "
                "mine and smelter inputs and road and ocean freight to European regional stock. The PSI vehicle "
                "study selects this native inventory for the same global tin market, and UVEK uses it as metallic "
                "tin in electronics manufacturing. The native production inventory uses older estimates and "
                "does not specify a purity grade. Its regional storage and freight model differ from the "
                "ecoinvent global supply mix."
            ),
            "evidence": [
                VEHICLE_INVENTORY_STUDY,
                UVEK_ICT_INVENTORIES,
                REFINED_TIN_INDUSTRY,
            ],
        },
        "bp-82cb48b8f46820d5": {
            "target": _native("Synthetic rubber, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Both source producers and the native inventory supply vulcanised technical EPDM by kilogram. "
                "The battery cabinet uses a rubber seal and carries separate cabinet freight. The original European "
                "truck study uses the same EPDM for the transmission and suspension. The native factory-gate rubber "
                "represents those inputs. The source market includes finished rubber freight. Native material and "
                "delivery assumptions differ. Preserve the CLIC suspension quantity. The Pelamis cubicle "
                "explicitly uses EPDM and Table S1.7 supplies its mass. The native technical EPDM retains that "
                "input with updated production assumptions and factory-gate coverage."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 inventory comparison",
                BATTERY_HOUSING_STUDY,
                BATTERY_HOUSING_SUPPLEMENT,
                ORIGINAL_VEHICLE_WORKBOOKS,
                LORRY_ENGINE_STUDY,
                PELAMIS_COATING_INVENTORY,
            ],
        },
        "bp-50840fb5920cae64": {
            "target": _native("Brass, at plant", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis cubicle and breaker inventories specify brass without a tighter grade. The source "
                "producer and native Swiss model represent the same nominal copper-zinc alloy. Preserve the bulk "
                "metal mass. The native stock uses older production estimates and omits final market delivery."
            ),
            "evidence": [PELAMIS_COATING_INVENTORY, SWISS_CHEMICAL_INVENTORIES],
        },
        "bp-9429160da219bcf2": {
            "target": _native("Bronze, at plant", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis breaker specifies bronze by mass. The native Swiss model represents the same nominal "
                "copper-tin alloy as the source producers. Keep the bronze quantity separate from copper and brass. "
                "The native alloy stock uses older production estimates and ends at the factory gate."
            ),
            "evidence": [PELAMIS_COATING_INVENTORY, SWISS_CHEMICAL_INVENTORIES],
        },
        "bp-eed639d4072e4e54": {
            "target": _native("Polycarbonate, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis cubicle and breaker buy bulk polycarbonate. Table S1.8 uses that same resin as "
                "its proxy for the glass-fibre-filled part. Keep the archived demands separate and retain this "
                "published approximation. The native industry-average resin uses European production and "
                "omits finished-product distribution."
            ),
            "evidence": [PELAMIS_COATING_INVENTORY, EPOXY_PROFILE],
        },
        "bp-1d02d57e06e24b45": {
            "target": _native("Nylon 6, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis breaker study uses PA6 as a bulk-resin proxy for PA11. The native European PA6 "
                "keeps that explicit approximation and its mass. The Pelamis platform directly specifies the "
                "same PA6 by mass in Table S1.1. The sodium-ion cell container specifies European PA6 as "
                "the sealing material by mass. Keep the polymer mass and the separately recorded container "
                "freight. The native industry-average production uses older upstream data and ends at the "
                "factory gate, omitting delivery of the resin."
            ),
            "evidence": [
                PELAMIS_COATING_INVENTORY,
                EPOXY_PROFILE,
                "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx",
                "Zhang et al., inventory_chemical sheet, rows 114–126",
            ],
        },
        "bp-3f0c7b40c4645ba2": {
            "target": _native("Nylon 66, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis breaker specifies PA66 by mass. The native European inventory supplies the same "
                "polymer with its own industry-average raw-material and energy estimates. The plant-gate link "
                "omits finished-resin delivery."
            ),
            "evidence": [PELAMIS_COATING_INVENTORY, EPOXY_PROFILE],
        },
        "bp-a51655f7a16cfaa3": {
            "target": _native("Alkyd paint, white, 60% in H2O, at plant", "RER", "kilogram"),
            "factor": 1 / 0.60,
            "mass_basis": {
                "source_mass_fraction": 1,
                "target_mass_fraction": 0.60,
                "evidence": [
                    "Althaus et al., water-reducible alkyd paint formulation in Table 8.7",
                    SWISS_CHEMICAL_INVENTORIES,
                    "https://ecoquery.ecoinvent.org/3.11/EN15804/dataset/18598",
                ],
            },
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis cubicle uses the published water-reducible white alkyd paint proxy. Its ecoinvent "
                "reference excludes carrier water. The native inventory supplies wet paint. The original "
                "formulation in Table 8.7 gives 60% solids by mass. Divide dry paint kilograms by 0.60 to keep "
                "the same paint solids and include the associated carrier in the native inventory. The plant "
                "link omits finished-paint delivery."
            ),
            "evidence": [
                PELAMIS_COATING_INVENTORY,
                SWISS_CHEMICAL_INVENTORIES,
                "https://ecoquery.ecoinvent.org/3.11/EN15804/dataset/18598",
            ],
        },
        "bp-18d0fd79bfe6791b": {
            "target": _native("Tetrafluoroethylene, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Table S1.8 uses bulk tetrafluoroethylene as the inventory proxy for PTFE in the Pelamis "
                "circuit breaker. The native TFE inventory uses the same fluorinated precursor route "
                "and the historical European PTFE estimation model. The model documents an aggregate "
                "estimate based on fluorochemical production and provides no separate polymerisation "
                "or component-forming operation. Preserve the archived proxy and mass. The native "
                "plant link uses its own emission estimates and omits market delivery."
            ),
            "evidence": [PELAMIS_COATING_INVENTORY, PVPS_FLUOROPOLYMERS, SWISS_CHEMICAL_INVENTORIES],
        },
        "bp-25c33488414236c6": {
            "target": _native(
                "Glass fibre reinforced plastic, polyamide, injection moulding, at plant", "RER", "kilogram"
            ),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Table S1.1 represents the Pelamis platform's glass-reinforced plastic with finished "
                "injection-moulded glass-filled polyamide. The native European inventory includes glass-filled "
                "polyamide and injection moulding, supplying the same completed composite by mass. Keep the "
                "published composite proxy and mass. The native service uses its own moulding and production "
                "assumptions and ends at the factory gate."
            ),
            "evidence": [
                PELAMIS_CORRECTION,
                "Read-only comparison of the ecoinvent 3.12 and UVEK 2025 glass-filled polyamide inventories",
            ],
        },
        "bp-3a72ce530c16c83b": {
            "target": _native("Sand, market mix, at regional storage", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis platform specifies ordinary sand by mass as ballast in the tubes. The native "
                "regional storage inventory delivers bulk quarried sand with distribution. It represents "
                "Swiss extraction and freight in place of the broader source market. The study gives no "
                "ballast particle specification, quarry or route. Preserve the ballast mass and the "
                "separate sand-blasting service."
            ),
            "evidence": [
                PELAMIS_CORRECTION,
                "https://pmc.ncbi.nlm.nih.gov/articles/PMC6383585/",
                "https://www.dflca.ch/inventories/Baumaterial/treeze_2017-Hintergrundbericht_Baumaterialien_v1.0.pdf",
            ],
        },
        "bp-bcbdba04b76114f4": {
            "target": _native("Wire drawing, steel", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis manufacturing inventory lists drawing of steel wire by kilogram processed. "
                "The two inventories use the same wire-drawing model lineage, with steel for process "
                "losses. The native European service uses its own electricity supply, acids and waste "
                "treatment. Preserve the processing demand and the separately inventoried steel stock."
            ),
            "evidence": [
                PELAMIS_CORRECTION,
                "Read-only comparison of the ecoinvent 3.12 and UVEK 2025 wire-drawing services",
            ],
        },
        "bp-a495345865fe3041": {
            "target": _native(
                "Transport, freight, lorry, diesel, 26t gross weight, 2002, EURO-III, long haul",
                "RER",
                "ton kilometer",
            ),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis inventory uses Euro III diesel freight in the 16 to 32 tonne gross-weight "
                "class for components and the completed power-conversion modules. The native European "
                "26 tonne long-haul service is within that class and supplies the same loaded tonne-kilometre. "
                "The native vehicle uses its own payload, utilization, wear and fuel assumptions. Keep "
                "the archived road freight and the separate sea transport."
            ),
            "evidence": PELAMIS_ROAD_EVIDENCE,
        },
        "bp-dae24a490baa894c": {
            "target": _native(
                "Transport, freight, lorry, diesel, 7.5t gross weight, 2002, EURO-III, long haul",
                "RER",
                "ton kilometer",
            ),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis inventory uses Euro III diesel freight in the 3.5 to 7.5 tonne gross-weight "
                "class for deliveries to Methil. The published erratum confirms that the input cargo "
                "masses in Table S1.3 are tonnes. The native 7.5 tonne long-haul vehicle supplies the same "
                "cargo tonne-kilometre. It uses its own loading, empty running, wear and fuel assumptions. "
                "Keep the archived transport quantity."
            ),
            "evidence": PELAMIS_ROAD_EVIDENCE,
        },
        "bp-688374518770ccba": {
            "target": _native("Ceramic tiles, at regional storage", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published lorry exhaust uses ceramic tile as its mass proxy for the ceramic input. Its companion "
                "UVEK edition specifies the Swiss regional stock of oxidic ceramic tiles. Keep that proxy and the signed "
                "kilograms. The native mix, glazing and Swiss transport assumptions differ from the global market."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 inventory comparison",
                ORIGINAL_VEHICLE_WORKBOOKS,
                LORRY_ENGINE_STUDY,
                SWISS_BUILDING_MATERIALS,
            ],
        },
        "bp-1979ee200d36825e": {
            "target": _native("Platinum, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The original lorry exhaust requires platinum metal by kilogram and its UVEK companion uses this European "
                "regional stock. The native stock contains primary platinum from South Africa and Russia and secondary "
                "platinum from Europe. It uses air freight to represent delivery. Supply shares, recovery allocation and "
                "freight mode differ from the global market."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 inventory comparison",
                ORIGINAL_VEHICLE_WORKBOOKS,
                LORRY_ENGINE_STUDY,
            ],
        },
        "bp-263c185cdbca7a8c": {
            "target": _native("Chromium steel 18/8, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Both inventories supply hot-rolled 18/8 chromium steel by kilogram and include the rolling operation. "
                "The source market buys directly from hot-rolling producers. The native European plant uses "
                "converter and electric steelmaking, with different production geography and shares. Keep the "
                "signed kilograms, formulas and uncertainty."
            ),
            "evidence": ["Exact ecoinvent 3.12 and UVEK 2025 inventory comparison"],
        },
        "bp-9f7197c47047750a": {
            "target": _native("Heat, unspecific, in chemical plant", "RER", "megajoule"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed capture inventories use this local steam market for solvent regeneration. The "
                "reviewed bromine, ethylene bromide and iodine inventories buy chemical-process steam as energy. "
                "The market supplies local production without a separate distribution stage. UVEK supplies a "
                "positive megajoule of usable steam heat at the chemical plant and models a closed steam system. "
                "Fuel mixes and steam-generator water makeup and discharge differ. Preserve the recorded heat "
                "demand and any process water modelled by the foreground. The two solid-sorbent direct air "
                "capture variants use low-temperature heat for desorption. The FOEN residential power-to-X "
                "study also uses European chemical-industry steam for the same sorbent capture process. "
                "Keep each CLIC variant's published heat demand and separate electricity, capture and storage inputs."
            ),
            "evidence": [
                "Published CLIC cement carbon-capture inventory for subsequent reuse",
                "Exact ecoinvent 3.12 and UVEK 2025 chemical heat inventory comparison",
                MEA_CAPTURE_STUDY,
                CEMENT_CAPTURE_HEAT,
                INCINERATION_CAPTURE,
                PVPS_INVENTORIES,
                "https://doi.org/10.1038/s41467-022-31146-1",
                "https://doi.org/10.1038/s41560-020-00771-9",
                "https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf",
                "Sacchi and Bauer, section 3.1.1, steam for solid-sorbent direct air capture",
            ],
        },
        "bp-e1fa2902468e8014": {
            "target": _native("Heat, unspecific, in chemical plant", "RER", "megajoule"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed cement-capture inventories use steam as indirect heat for solvent regeneration. "
                "They model process water separately or describe water reuse. UVEK supplies a megajoule of steam "
                "heat at the chemical plant using a closed steam system. Its fuel and electricity mix and steam "
                "generator water balance differ. One megajoule of demand keeps its sign and amount, and the "
                "foreground keeps its process water model. This approval covers only the reviewed heat uses."
            ),
            "evidence": [
                "Published CLIC cement carbon-capture inventories for reuse, fuel and storage",
                "Exact ecoinvent 3.12 and UVEK 2025 chemical heat inventory comparison",
                MEA_CAPTURE_STUDY,
                CEMENT_CAPTURE_HEAT,
            ],
        },
        "bp-ba6386674e23d513": {
            "target": _native("Ethylene, average, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published ethylene bromide inventory specifies average European plant-gate ethylene by "
                "mass. The ecoinvent migration splits that earlier European supply by geography, leaving one "
                "Russian steam-cracking leg outside the current review. For this foreground only, the native "
                "European steam-cracker inventory represents that ethylene feedstock and preserves the signed "
                "kilograms. Feedstock and coproduct allocation vary by the producer region."
            ),
            "evidence": [
                PVPS_INVENTORIES,
                EPOXY_PROFILE,
                "CLIC published ethylene bromide inventory in Zenodo archive 24278693",
                "Exact ecoinvent migration and UVEK 2025 European average steam-cracker inventory",
            ],
        },
        "bp-46a8f88f9ecae2d1": {
            "target": _native("Heat, unspecific, in chemical plant", "RER", "megajoule"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed methanol purification inventories buy steam heat to separate crude methanol and water. "
                "UVEK supplies the same heat service per megajoule, with a European fuel mix and closed-loop steam. "
                "The production inventories use different make-up water and discharge assumptions. Preserve the "
                "recorded steam energy and the crude methanol and construction inputs."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://doi.org/10.1039/C9SE00658C",
                "https://doi.org/10.3390/pr10081535",
                "Exact ecoinvent 3.12 and UVEK 2025 chemical-plant steam heat inventories",
            ],
        },
        "bp-1104956dff1c701e": {
            "target": _native("Nickel, 99.5%, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The EPR equipment inventories name the native bulk nickel and account for equipment freight "
                "separately. The three BAT4EVER tab inventories use the same generic refined nickel by kilogram "
                "and keep sheet rolling as a separate operation. Their published workbook specifies no tighter "
                "purity limit. The native historical Class I plant-gate model substitutes its own nickel "
                "production mix, coproduct allocation and stated grade for the current market with delivery. "
                "Keep the nickel mass and rolling inputs. The historical model limits comparisons of nickel "
                "production and can materially affect the tab results. "
                "The methanation catalyst uses generic refined nickel in a material proxy alongside AlMg3. "
                "The Li-O2 pack inventory uses refined nickel in its nominal Ni80Cr20 heater proxy. The sodium-ion "
                "nickel-plating inventory buys generic refined nickel and records plating utilities, effluent and "
                "nickel emissions separately. The DFN lead-frame inventory uses refined nickel as a proxy for "
                "the measured elemental nickel content of the package. Preserve those mass demands and keep "
                "the other archived material and processing assumptions."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 metallic nickel inventory comparison",
                "https://clic.psi.ch/datasets/pressure-vessel-with-internals-epr/versions/1.0.1/",
                "https://clic.psi.ch/datasets/switchgear-hv/versions/1.0.1/",
                "https://clic.psi.ch/datasets/switchgear-hv-2/versions/1.0.1/",
                "https://doi.org/10.1177/0957650912440549",
                "https://doi.org/10.5281/zenodo.12724732",
                "https://doi.org/10.1016/j.jclepro.2024.144645",
                "https://www.ametek-ct.com/-/media/ametekct/pdf/technical-literature/high-purity-nickel-strip-brochure-datasheet.pdf",
                "https://clic.psi.ch/datasets/production-of-nickel-based-catalyst-for-methanation/",
                "https://clic.psi.ch/datasets/pack-packaging-for-li-o2-battery/",
                "https://clic.psi.ch/datasets/nickel-plating/",
                "https://doi.org/10.1016/j.resconrec.2023.107362",
                "https://doi.org/10.3390/su16020901",
            ],
        },
        "bp-7c580ffe9daa9693": {
            "target": _native("Kraft paper, unbleached, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "These EPR transformer and switchgear inventories explicitly name the native unbleached kraft "
                "paper and record road and rail freight separately. The source market supplies unbleached kraft paper "
                "and adds delivery to the mill output. The native inventory covers a European integrated kraft mill, "
                "with its own wood sourcing, energy and freight into the mill. The direct link retains the foreground's "
                "equipment transport and its bulk kraft paper proxy for insulation. The Pelamis transformer also "
                "uses unbleached kraft paper for insulation. Preserve the recorded mass and use the native mill, "
                "which omits finished-paper delivery."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 unbleached kraft paper inventory comparison",
                "https://clic.psi.ch/datasets/transformer-12kv/",
                "https://clic.psi.ch/datasets/transformer-12kv-2/",
                "https://clic.psi.ch/datasets/transformer-500mv/",
                "https://clic.psi.ch/datasets/transformer-500mv-2/",
                "https://clic.psi.ch/datasets/switchgear-hv/",
                "https://clic.psi.ch/datasets/switchgear-hv-2/",
                "https://doi.org/10.1177/0957650912440549",
                PELAMIS_COATING_INVENTORY,
            ],
        },
        "bp-710d08d7eb18d132": {
            "target": _native("Methyl ester, from biogenic oils, mix, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pelamis transformer study uses a generic vegetable-oil methyl ester as its transformer-fluid "
                "proxy, with no specified ester grade or feedstock. UVEK's European supply provides an unblended "
                "methyl ester mix by mass, made from rapeseed, palm, soybean and used cooking oils. The exact 3.12 "
                "market includes the same feedstock classes. The proportions, sourcing and distribution differ. "
                "Use the ester supply as a material and keep the archived kilograms. The substitution retains the "
                "study's proxy for transformer fluid and adds no fuel-use stage."
            ),
            "evidence": [
                PELAMIS_COATING_INVENTORY,
                OIL_PRODUCT_DISTRIBUTION,
                "Read-only comparison of exact ecoinvent 3.12 and UVEK 2025 methyl ester supplies",
            ],
        },
        "bp-17683008f289d944": {
            "target": _native("Electricity, medium voltage, at grid", "ENTSO-E", "kilowatt hour"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed European transformer inventories buy delivered medium-voltage manufacturing "
                "electricity from the former continental European UCTE area. The current UVEK ENTSO-E "
                "grid provides the same kilowatt-hour at medium voltage, including transformation, "
                "network losses and infrastructure. It covers the main continental suppliers and extends "
                "to other European members. Its consumption year, country mix and trade treatment differ. "
                "The scope is the regional manufacturing electricity in these two transformer models."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 regional medium-voltage grid comparison",
                "https://clic.psi.ch/datasets/transformer-12kv-2/versions/1.0.1/",
                "https://clic.psi.ch/datasets/transformer-500mv-2/versions/1.0.1/",
                EUROPEAN_ELECTRICITY,
                "https://www.aramis.admin.ch/Texte/?ProjectID=60027&Sprache=en-US",
            ],
        },
        "bp-17d4104946dac764": {
            "target": _native("Electricity, low voltage, at grid", "RER", "kilowatt hour"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The six reviewed CLIC foregrounds buy generic delivered European low-voltage electricity. "
                "The native European consumption grid includes the UK and covers the principal source countries, "
                "with its own grid losses, infrastructure, country coverage and generation mix."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (six reviewed generic European low-voltage power uses)",
                "Exact ecoinvent 3.12 and UVEK 2025 voltage, grid boundary and country coverage",
                EUROPEAN_ELECTRICITY,
            ],
        },
        "bp-15ac7ca5b873233d": {
            "target": _native("Diesel, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The reviewed wheat-straw supply inventory buys generic European diesel by mass. The native "
                "regional-storage inventory supplies delivered diesel and includes European blending and distribution."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (wheat-straw supply, record 1576)",
                "Exact ecoinvent 3.12 European diesel group and UVEK 2025 diesel at regional storage",
            ],
        },
        "bp-52d86cc45d442181": {
            "target": _native("Electricity, low voltage, at grid", "ENTSO-E", "kilowatt hour"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed gallium-arsenide photovoltaic foregrounds use delivered low-voltage electricity "
                "from the former continental European UCTE area. The UVEK ENTSO-E grid covers the main "
                "continental suppliers and retains voltage conversion, distribution and network losses. "
                "Its broader country coverage, generation year and trade assumptions differ. The approval "
                "applies to the documented continental electricity in these foregrounds."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 regional low-voltage grid comparison",
                "https://doi.org/10.1007/s11367-020-01791-z",
                "https://clic.psi.ch/datasets/7n-gallium-production/",
                EUROPEAN_ELECTRICITY,
            ],
        },
        "bp-9e802861048fdfa7": {
            "target": _native(
                "Compressed air, optimised installation, <30kW, 10 bar gauge, at supply network",
                "RER",
                "cubic meter",
            ),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed carbon-fibre exhaust-treatment inventory uses a cubic metre of 10 bar gauge "
                "compressed air at the point of use. The source market combines small compressor systems "
                "with on-site distribution. UVEK represents the same pressure and delivered volume with "
                "an optimised small installation that includes the compressor, pipe network and losses. "
                "The compressor efficiency, electricity and leakage assumptions differ."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 compressed-air generation and distribution comparison",
                "https://clic.psi.ch/datasets/carbon-fiber-production-exhaust-gas-treatment-2/versions/1.0.0/",
                "https://doi.org/10.1016/j.jclepro.2020.123277",
            ],
        },
        "bp-ac8f167084257737": {
            "target": _native(
                "Compressed air, optimised installation, <30kW, 10 bar gauge, at supply network",
                "RER",
                "cubic meter",
            ),
            "factor": 1,
            "reason": (
                "The reviewed tungsten carbide and BAT4EVER extractant inventories specify a delivered "
                "compressed-air utility in cubic metres. The archived 1000 kPa gauge market combines small "
                "compressor installations with distribution. The native 10 bar gauge installation supplies "
                "the same service and includes the compressor, pipes and network losses. The studies give "
                "no compressor configuration or measured volume reference conditions. Keep the archived "
                "volumes on the shared inventory lineage's volume convention. The European optimised "
                "installation has different electricity, compressor efficiency and leakage assumptions."
            ),
            "evidence": [
                "https://zenodo.org/records/12724733 (BAT4EVER workbook, 0.Ni, rows 68 and 104)",
                "https://zenodo.org/records/15075067/files/W_LCIs_BW_Final_v2.xlsx (PR1_WC_CN, row 64)",
                "https://doi.org/10.1021/acssuschemeng.1c01286 (Figure 8, tungsten carbide utility volume)",
                "https://esu-services.ch/fileadmin/download/Frischknecht-2008_engineering_080314.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 10 bar gauge compressed-air supply network inventories",
            ],
        },
        "bp-35e8d84ba4ab0fe1": {
            "target": _native(
                "Compressed air, average installation, >30kW, 8 bar gauge, at supply network",
                "RER",
                "cubic meter",
            ),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed European oxidised-scrap and emulsion polymerisation inventories use 8 bar gauge "
                "compressed air as a plant utility. The native European industrial installation supplies the "
                "same volume and pressure at the user, with compression, distribution and losses. The market "
                "mixes compressor sizes and efficiencies. UVEK uses a large average installation with its own "
                "electricity and leakage assumptions. This is the installation specified in the polymer study."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 compressed-air generation and distribution comparison",
                "https://doi.org/10.1016/j.resconrec.2025.108709",
                PVPS_CELL_INFRASTRUCTURE_AND_PASTE,
                "Jungbluth et al. (2012), table 15.15",
            ],
        },
        "bp-cdc60d1e6f41ac5f": {
            "target": _native(
                "Concrete, exacting, with de-icing salt contact, at plant",
                "CH",
                "cubic meter",
            ),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The roadside-barrier study reports concrete and steel separately. Its archived concrete input is "
                "specified for de-icing salt contact and the version migration carries it to Swiss 37 MPa civil "
                "engineering concrete. The native Swiss ready-mix uses the documented frost and de-icing-resistant B45/35 "
                "formulation, with comparable structural strength and unreinforced volume. The native recipe uses "
                "Portland cement and models production at the plant, while the Swiss market includes other binder recipes "
                "and delivery. The offshore crude oil platform bill of materials also specifies the native concrete "
                "and accounts for bulk freight separately. Keep the concrete volume in both reviewed inventories."
            ),
            "evidence": [
                "https://doi.org/10.3390/su10041148",
                "https://clic.psi.ch/datasets/semi-rigid-roadside-barriers/versions/1.0.2/",
                "https://www.bafu.admin.ch/dam/bafu/fr/dokumente/naturgefahren/fachinfo-daten/inventar_erdbebensicherheitderbundesbautenvorgehenstufe3.pdf.download.pdf/inventaire_de_lasecuriteparasismiquedesouvragesdelaconfederation.pdf",
                "Exact Swiss concrete product and scope comparison in ecoinvent 3.12 and UVEK 2025",
                OIL_AND_GAS_INVENTORIES,
                "Meili et al. (2021), offshore crude oil platform bill of materials, table 6.4",
            ],
        },
        "bp-f9dec7c786e7bec7": {
            "target": _native(
                "Treatment, lorry production effluent, to wastewater treatment, class 1",
                "CH",
                "cubic meter",
            ),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "This European lorry assembly inventory requests Swiss municipal treatment of lorry factory effluent per "
                "cubic metre. The native inventory represents the same waste stream and large municipal treatment "
                "facility and adds sewer infrastructure. The assembly model has no separate sewer service or dedicated "
                "effluent transport, so the native collection scope is acceptable for this foreground. The operating "
                "assumptions and emission model differ. Negative effluent demand becomes positive demand for the native "
                "treatment service."
            ),
            "evidence": [
                "https://doi.org/10.1021/acs.est.0c07773",
                "https://clic.psi.ch/datasets/assembly-operation-for-lorry/",
                "https://ecoquery.ecoinvent.org/3.10.1/cutoff/dataset/1365/documentation",
                "Exact ecoinvent 3.12 and UVEK 2025 lorry-factory effluent treatment comparison",
            ],
        },
        "bp-4e5a480b93f7b82c": {
            "target": _native("xx Isohexane, at plant", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The reviewed Nordelöf inverter workbook recommends isohexane by mass as the proxy for its "
                "conformal coating's isoparaffin. Native plant-gate isohexane preserves this branched C6 solvent "
                "proxy and the positive kilogram. The UVEK CAS and synonym disagree about the isomer. Commercial "
                "isohexane includes both methylpentane isomers, and the workbook specifies no isomer purity. "
                "The native European plant uses its own manufacture and omits finished-solvent delivery. "
                "The delivery screen for the archived inverter supports this boundary difference. Preserve the "
                "separate coating ingredients and the recorded use-stage assumptions."
            ),
            "evidence": [
                "https://cpmdatabase.cpm.chalmers.se/Scripts/sheet.asp?ActId=JT-2017-06-26-43 (Summary row 54)",
                "https://clic.psi.ch/datasets/power-electronics-for-lorry/",
                "https://d1io3yog0oux5.cloudfront.net/trecora/files/pages/locations/hydrocarbon-silsbee/"
                "products/SDS_EU_Isohexane.pdf (section 3, branched hexane isomers in commercial isohexane)",
                "https://webbook.nist.gov/cgi/cbook.cgi?ID=C96140 (3-methylpentane identity)",
                "https://www.osha.gov/chemicaldata/70 (2-methylpentane identity)",
                "Read-only EF 3.1 delivery screen for the archived inverter and exact UVEK 2025 isohexane",
            ],
        },
        "bp-7deb6e9c067dacdd": {
            "target": _native("xx Nylon 6, glass-filled, at plant", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The Nordelöf inverter workbook and model report specify glass-filled nylon 6 for the "
                "plastic inserts. The CLIC row sources glass-filled nylon 66. Use the native European "
                "glass-filled nylon 6 on the purchased mass basis for this record. The native resin "
                "represents a European industry eco-profile and omits finished-product market delivery. "
                "The delivery screen for the archived inverter supports this boundary difference. The exact "
                "compound specification and finished insert manufacturing remain as represented in the foreground."
            ),
            "evidence": [
                "https://cpmdatabase.cpm.chalmers.se/Scripts/sheet.asp?ActId=JT-2017-06-26-43 (Summary row 66)",
                "https://cpmdatabase.cpm.chalmers.se/DataReferences/LCI%20model%20report%20inverter%20unit%20v1.01_Final.pdf "
                "(sections 4.2.6 and 5.3.1, glass-filled nylon 6)",
                "https://clic.psi.ch/datasets/power-electronics-for-lorry/",
                "Exact UVEK 2025 European glass-filled polyamide 6 eco-profile",
                "Read-only EF 3.1 delivery screen for the archived inverter",
            ],
        },
        "bp-c1a555a5e0f3b686": {
            "target": _native(
                "xx Compressed air, average installation, <30kW, 12 bar gauge, at supply network",
                "RER",
                "cubic meter",
            ),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The perovskite compressed-air inventory uses one cubic metre of a 12 bar gauge proxy for the original 14 "
                "bar, low-efficiency service. The source market combines average and optimised small installations and "
                "includes on-site distribution. The native average small installation supplies 12 bar gauge air at the "
                "user in the same volume convention, with compressor, network and losses. The native efficiency and "
                "leakage assumptions differ. The link preserves the foreground output and its existing 12 bar background "
                "proxy."
            ),
            "evidence": [
                "https://doi.org/10.1039/D2SE00096B",
                "https://clic.psi.ch/datasets/air-compressor-activity-for-perovskite/versions/1.0.1/",
                "https://esu-services.ch/fileadmin/download/Frischknecht-2008_engineering_080314.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 compressor and distribution comparison",
            ],
        },
        "bp-d8873da67e5c7974": {
            "target": _native(
                "Disposal, concrete, 5% water, to construction waste landfill",
                "CH",
                "kilogram",
            ),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "All three EPR decommissioning inventories explicitly name the native predecessor for disposal of "
                "discarded concrete in inert landfill. Their separate freight includes a road leg of approximately 20 "
                "tonne-kilometres per tonne of discarded concrete, consistent across the three scenarios. The UVEK "
                "concrete-specific landfill preserves the landfill service without adding another collection leg. The "
                "source market includes its own collection and uses different landfill operation and emissions. The "
                "scoped substitution retains the foreground freight and transforms the negative concrete waste quantity "
                "to positive treatment demand on the same mass basis."
            ),
            "evidence": [
                "https://doi.org/10.1177/0957650912440549",
                "https://clic.psi.ch/datasets/epr-decommissioning/",
                "https://clic.psi.ch/datasets/epr-decommissioning-2/",
                "https://clic.psi.ch/datasets/epr-decommissioning-3/",
                "Exact UVEK 2025 construction waste landfill and exact ecoinvent 3.12 waste-concrete market comparison",
            ],
        },
        "bp-667e1179d41e1bd5": {
            "target": _native(
                "Treatment, sewage, from residence, to wastewater treatment, class 2",
                "CH",
                "cubic meter",
            ),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The photovoltaic inventories in this scope explicitly use Swiss residential sewage treatment at a "
                "class 2 plant as their proxy for panel-cleaning wastewater. Intermediate ecoinvent migrations merge "
                "this historical service into a generic Swiss wastewater label. The native inventory restores "
                "residential treatment at the stated facility class and includes sewers, representing positive "
                "treatment demand for the same cubic metres. The native sewage composition, operating model and sludge "
                "handling differ from the generic successor."
            ),
            "evidence": [
                "https://iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf",
                "https://clic.psi.ch/datasets/electricity-production-photovoltaic-residential-153/",
                "https://www.doka.ch/13_IV_WastewaterTreatment.pdf",
                "https://downloads.ctfassets.net/4y40wxcxzkmz/5p6HLqNvy0A1ri6P2wiEl3/f4d26e0191c19967ddf5420968203be7/vehiclelca_psi_2023.pdf",
                "Exact archived residential treatment, exact ecoinvent 3.12 successor, and native UVEK 2025 class 2 inventories",
            ],
        },
        "bp-0fd81f6dcf2471cd": {
            "target": _native(
                "Electricity, hydropower, at run-of-river power plant",
                "CH",
                "kilowatt hour",
            ),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Both inventories supply electricity at Swiss run-of-river generators. The native average combines "
                "run-of-river facilities with and without a small reservoir, leaving grid delivery outside the unit. "
                "Plant selection, water use, operating estimates and infrastructure inventories differ."
            ),
            "evidence": [
                "https://iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf",
                "https://esu-services.ch/fileadmin/download/publicLCI/flury-2012-hydroelectric-power-generation.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 Swiss run-of-river generator inventories",
            ],
        },
        "bp-efbb41b821c6445a": {
            "target": _native("Sodium phosphate, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The two pipe-coating inventories dissolve trisodium phosphate as one active component of their cleaner. "
                "The native trisodium phosphate ortho-liquor reports kilograms of the active Na3PO4 substance, the same "
                "basis as the source product. Use the native plant model for the dissolved active ingredient. It "
                "uses its own synthesis and allocation and omits finished-product delivery. The phosphate mass and "
                "foreground water balance stay in the archived recipe without counting the full solution mass."
            ),
            "evidence": [
                *galvalume_evidence,
                "https://www.scribd.com/document/710045756/Vdocuments-mx-12-Detergents",
                "Zah and Hischier (2007), detergent ingredients, sodium phosphate ortho-liquor",
                "Exact active-substance basis in the historical manufacturer and native target metadata",
            ],
        },
        "bp-7fe8308839f735bb": {
            "target": _native("Natural gas, high pressure, at consumer", "Europe without Switzerland", "megajoule"),
            "factor": UVEK_NATURAL_GAS_MJ_PER_STANDARD_CUBIC_METER,
            "clear_shared_loss": True,
            "reason": (
                "The published pipe-coating inventories buy high-pressure natural gas as an upstream fuel supply and record "
                "coating-furnace combustion separately. The native high-pressure consumer mix covers the same geographic "
                "scope and includes supply, compression, pipe infrastructure and leakage. Convert the source volume at "
                "15 degrees Celsius to the native normal condition at zero degrees Celsius, then use the native net "
                "calorific value. The conversion retains the archived volume basis and the separate combustion model. "
                "The native trade, compression and leakage assumptions differ."
            ),
            "evidence": [
                *galvalume_evidence,
                "https://support.ecoinvent.org/fuels",
                "https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf",
                "Exact UVEK 2025 high-pressure regional delivered gas and its normal volume convention",
            ],
        },
        "bp-b043b36bd61e9dec": {
            "target": _native("Electricity, medium voltage, certified electricity, at grid", "CH", "kilowatt hour"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The three RAWCLIC European aluminium inventories specify Swiss certified renewable electricity "
                "at medium voltage. The native Swiss grid inventory supplies certified renewable electricity at "
                "the same voltage and accounts for transformation, network and losses. The 2019 native supply "
                "and 2023 source supply use different generation shares and imports. Keep the original "
                "kilowatt-hours of certified electricity and the separate ordinary grid demand."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/Al_LCIs_BW_Final_v2.xlsx",
                "https://doi.org/10.1016/j.resconrec.2025.108709",
                "RAWCLIC aluminium workbook, PR4_Al_EUR rows 17, 49 and 138",
                "Exact ecoinvent 3.12 and UVEK 2025 certified Swiss electricity inventories and network inputs",
            ],
        },
        "bp-6d3c19294fda3c9d": {
            "target": _native("Gravel, crushed, market mix, at regional storage", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The GENESIS airport models use a delivered Swiss crushed-gravel proxy for the foundation under the "
                "runway, apron and taxiway. The native Swiss mix includes crushed gravel supply and freight to "
                "regional storage. It uses different freight assumptions, including barge transport. The recorded "
                "kilograms, compaction and excavation elsewhere in the foreground stay on the original basis."
            ),
            "evidence": [
                "https://doi.org/10.1016/j.jclepro.2023.140314",
                "https://zenodo.org/records/8250228",
                "GENESIS assembled Airport_construction worksheet, rows 147, 166 and 185",
                "Exact Swiss crushed gravel market and native regional-storage inventory with freight",
            ],
        },
        "bp-1fb529c7535e435f": {
            "target": _native("Building, multi-storey", "RER", "cubic meter"),
            "factor": 1,
            "reason": (
                "The reviewed hydrogen pipe construction foregrounds use the European multi-storey concrete building "
                "as a manufacturing infrastructure proxy, per cubic metre. The native UVEK inventory retains the "
                "same building design and accounts for construction and end-of-life with different material suppliers "
                "and waste routes."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (pipeline construction records 2035 and 2038)",
                "Exact ecoinvent 3.12 and UVEK 2025 European multi-storey building reference inventories",
            ],
        },
        "bp-1a960033d07f1ebd": {
            "target": _native("Building, multi-storey", "RER", "cubic meter"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The GENESIS airport models apply the generic multi-storey building proxy to portions of landside "
                "buildings, terminals and hangars. Both background inventories derive from the same two historic "
                "concrete building models and include construction materials and building end-of-life. The European "
                "native inventory uses its own material, disposal and electricity suppliers. Keep the published "
                "cubic metres of building, the foreground lifetime scaling, and the separate airport operations."
            ),
            "evidence": [
                "https://doi.org/10.1016/j.jclepro.2023.140314",
                "https://zenodo.org/records/8250228",
                "GENESIS assembled Airport_construction worksheet, rows 43, 102 and 117",
                "Kellenberger et al., Life Cycle Inventories of Building Products, section 3.3.1",
                "Exact ecoinvent 3.12 building market and both producer inventories, and native UVEK 2025 building",
            ],
        },
        "bp-8be1ae15c0ed8dc7": {
            "target": _native("Disposal, construction waste, to final disposal type B", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The GENESIS airport models send bulk mineral demolition material from runway, apron and taxiway "
                "replacement to inert landfill. The native Swiss construction-waste service includes collection "
                "by lorry and disposal of mineral demolition waste in a type B landfill. The backgrounds use "
                "different transport and landfill assumptions. Treat the recorded negative kilograms as positive "
                "disposal demand and keep demolition and excavation separate."
            ),
            "evidence": [
                "https://doi.org/10.1016/j.jclepro.2023.140314",
                "https://zenodo.org/records/8250228",
                "GENESIS assembled Airport_decommission worksheet, rows 28, 41 and 54",
                "https://www.bafu.admin.ch/fr/materiaux-mineraux-de-deconstruction",
                "Exact Swiss inert-material landfill market and UVEK 2025 type B construction waste service",
            ],
        },
        "bp-6afe4bb773072edc": {
            "target": _native("Precast concrete, standard concrete, at plant", "CH", "cubic meter"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The GENESIS airport parking and helipad inventories specify factory-made concrete slabs. "
                "The source slab uses normal-strength concrete and includes reinforcing steel. The native Swiss "
                "standard precast model includes concrete mixing, formwork, casting, curing and reinforcement. "
                "Its product range, reinforcement and mix differ from the slab model. Keep the cubic metres of "
                "precast elements and the original replacement schedule."
            ),
            "evidence": [
                "https://zenodo.org/records/8250228",
                "GENESIS assembled Airport_construction worksheet, rows 57 and 131",
                "https://www.dflca.ch/inventories/Baumaterial/treeze_2016-Oekobilanz_Betonfertigteile_v1.0.pdf",
                "Exact ecoinvent 3.12 concrete slab market and producer, and native UVEK standard precast inventory",
            ],
        },
        "bp-9b230ca5dd510978": {
            "target": _native("Concrete, exacting, at plant", "CH", "cubic meter"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The GENESIS airport runway, apron and taxiway models specify poured medium-strength concrete. "
                "The native ready-mix inventory uses the B 60/50 grade associated with C 45/55 in the ecoinvent "
                "release documentation. This falls within the stated medium-strength range. The Swiss plant mix "
                "uses its own cement and additives and ends at the plant gate. Keep the cubic metres of concrete, "
                "the separately modelled reinforcing steel and the original replacement schedule."
            ),
            "evidence": [
                "https://zenodo.org/records/8250228",
                "GENESIS assembled Airport_construction worksheet, rows 145, 164 and 183",
                "https://support.ecoinvent.org/building-and-construction",
                "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Fundamentals/change_report_v3_6_20190912.pdf",
                "Exact native UVEK 2025 ready-mix inventory with B 60/50 grade in the product metadata",
            ],
        },
        "bp-454d0d8023d948c5": {
            "target": _native("Diesel, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The GENESIS 2030 airport operation model buys delivered diesel by mass for ground operations. "
                "The native European mix includes storage and distribution to the consumer. It uses its own "
                "refinery, biodiesel blending and freight assumptions. Keep the fuel-supply boundary, the original "
                "kilograms and the separate construction machinery fuel use."
            ),
            "evidence": [
                "https://zenodo.org/records/8250228",
                "GENESIS assembled short-term conventional Airport_use worksheet, row 14",
                "Exact ecoinvent 3.12 diesel group and native UVEK 2025 European diesel distribution inventory",
            ],
        },
        "bp-efc6be17bdeb9fc2": {
            "target": _native("Disposal, sulfidic tailings, off-site", "GLO", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The generic RAWCLIC zinc concentrate inventory requests disposal of wet sulfidic tailings. "
                "The original market passes the recorded mass through to surface impoundment. The native global "
                "model represents that disposal service on the same 30 percent water basis and includes groundwater "
                "leaching and land occupation. It pools several sulfide ores and uses older global hydrology and "
                "leaching assumptions. Those differences can materially change the toxicity results. The approved "
                "inventory has no specific mine or impoundment conditions. Preserve the reported waste mass as "
                "positive treatment demand."
            ),
            "evidence": [
                "https://zenodo.org/records/15075067/files/Zn_LCIs_BW_Final_v2.xlsx",
                "RAWCLIC zinc workbook, PR4_Zn_RoW row 11",
                "https://www.doka.ch/SulfidicTailingsDisposalDoka.pdf",
                "https://www.doka.ch/SulfidicTailingsLCITurner2019.pdf",
                "https://support.ecoinvent.org/metals",
                "Exact ecoinvent 3.12 zinc–lead impoundment and UVEK 2025 wet sulfide-tailings disposal inventory",
            ],
        },
        "bp-6cada1fa986bcf8b": {
            "target": _native("Natural gas, high pressure, at consumer", "CH", "megajoule"),
            "factor": UVEK_NATURAL_GAS_MJ_PER_STANDARD_CUBIC_METER,
            "clear_shared_loss": True,
            "reason": (
                "Both inventories supply high-pressure natural gas to Swiss customers and model imports, "
                "network infrastructure, compression and leakage. Convert the 15 degree Celsius standard volume "
                "to the UVEK normal volume at zero degrees Celsius and use the native net calorific value "
                "of 36 megajoules per normal cubic metre. This expresses the supplied gas in the native unit "
                "without adding combustion or fuelling-station operation. Use the native sourcing and loss model."
            ),
            "evidence": [
                "https://support.ecoinvent.org/fuels",
                "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/3053/documentation",
                "https://esu-services.ch/fileadmin/download/publicLCI/meili-2022-LCI%20for%20the%20oil%20and%20gas%20extraction.pdf",
                "https://iea.blob.core.windows.net/assets/ab4b8b34-0e5e-47eb-b903-5d7fc2cf9289/MGS_instructions_2026.pdf",
                "Exact UVEK 2025 Swiss high-pressure natural gas inventory, including the native calorific value",
            ],
        },
        "bp-ffaef0670fe0ba5c": {
            "target": _native("Natural gas, high pressure, at consumer", "PL", "megajoule"),
            "factor": 36,
            "clear_shared_loss": True,
            "reason": (
                "The Głogów shaft furnace buys gas as a fuel input by volume and separately records purchased heat. "
                "Use the native high-pressure supply delivered to Polish industrial customers. Preserve the archived "
                "fuel energy by using 36 net megajoules per archived standard cubic metre. This link supplies gas "
                "up to the industrial network connection. Imports, compression and leakage use the native supply "
                "model. The study uses 2012 furnace data and the gas supply uses a later trade mix."
            ),
            "evidence": [
                "https://doi.org/10.1111/jiec.12369",
                "https://zenodo.org/records/15075067/files/Cu_LCIs_BW_Final_v2.xlsx",
                "https://support.ecoinvent.org/fuels",
                "https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf",
                "Kulczycka et al., Table S3 and exact UVEK 2025 Polish high-pressure gas at the customer",
            ],
        },
        "bp-4e6019819b258601": {
            "target": _native("Natural gas, high pressure, at consumer", "RoW", "megajoule"),
            "factor": UVEK_NATURAL_GAS_MJ_PER_STANDARD_CUBIC_METER,
            "clear_shared_loss": True,
            "reason": (
                "The original synthetic-diamond recipe uses natural gas as methane feedstock by volume. The archived "
                "input is a standard cubic metre at 15 degrees Celsius. The native RoW high-pressure supply also ends "
                "at the customer and uses a net calorific value of 36 megajoules per normal cubic metre at zero degrees "
                "Celsius. Adjust the volume to the native normal condition at the common reference pressure, then "
                "express the same gas quantity as megajoules of gas supplied. The link preserves feedstock accounting "
                "and uses the native import mix, leakage and compression assumptions."
            ),
            "evidence": [
                "https://doi.org/10.1007/s11367-020-01791-z",
                "Pallas et al. (2020), electronic supplement S6, synthetic diamond production",
                "https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf",
                "https://iea.blob.core.windows.net/assets/2f200ac2-0d34-4fc9-84df-d4659a61d1f5/Documentation_MGDS.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 high-pressure gas reference conditions and supply inventories",
            ],
        },
        "bp-cf83bb724223e5b7": {
            "target": _native("Hydrogen, cracking, APME, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The original 7N arsenic and synthetic diamond foreground inventories in Pallas et al., supplement S6, "
                "explicitly use European cracking-derived hydrogen per kilogram. CLIC copies link the hydrogen mass to "
                "the generic European market for low-pressure gas and carry older comments referring to liquid "
                "hydrogen. The native APME cracking hydrogen restores the study-specific supplier choice. The UVEK data "
                "vintage and waste modelling differ from the ecoinvent market, which combines several routes. "
                "Supplement S4 specifies the same cracking supplier for the hydrogen carrier in the MOVPE stage. "
                "Keep the separate gas demand."
            ),
            "evidence": [
                "Pallas et al. (2020), electronic supplement S6, 7N arsenic and synthetic diamond production",
                "https://doi.org/10.1007/s11367-020-01791-z",
                "https://clic.psi.ch/datasets/7n-arsenic-production/versions/1.0.0/",
                "https://clic.psi.ch/datasets/synthetic-diamond-production/",
                "Exact ecoinvent 3.12 and UVEK 2025 hydrogen references",
            ],
        },
        "bp-0bbfeb07da304c0c": {
            "target": _native("Hydrogen fluoride, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The sodium-ion R-132b and sodium hexafluorophosphate inventories model purchased hydrogen "
                "fluoride as a reagent by mass. The original workbook lists R-132b process water separately "
                "and explicitly names the hydrogen fluoride market for the salt. Its inherited lithium-salt "
                "recipe counts hydrogen fluoride at the plant on the same basis. The BAT4EVER fluorination "
                "workbook calculates the demand from the molecular mass of HF and its reaction yield. "
                "Use the native active-mass HF supply for these foregrounds and retain their recorded reagent "
                "amounts and separate water, freight and waste flows. The native model uses primary European "
                "fluorspar production, its own utilities and treatment, and ends at the factory gate. The "
                "model represents the reagent mass and does not establish the assay of any particular bath."
            ),
            "evidence": [
                "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx "
                "(Zhang et al., inventory_chemical, rows 34–44 and 98–113)",
                "https://doi.org/10.1021/es4037786 (Li et al., supporting information, Table S13)",
                "https://zenodo.org/records/12724732 (BAT4EVER sheet 0.Precursors, rows 339–343)",
                "https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2012-LCI-Photovoltaics.pdf "
                "(hydrogen fluoride production, section 15.1)",
                "https://zenodo.org/records/24278693 (CLIC records 1330, 1331 and 3834)",
            ],
        },
        "bp-d3f9737d70620971": {
            "target": _native("Trichloroethylene, at plant", "WEU", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The R-132b workbook buys trichloroethylene as a chemical feedstock by mass. The native Western "
                "European plant supplies the same chemical. Keep the recorded kilograms, the separate HF and "
                "ultrapure water, and the reaction and waste treatment in the foreground. The native plant uses "
                "its own manufacturing model and omits distribution from the global market."
            ),
            "evidence": [
                "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx "
                "(Zhang et al., inventory_chemical, rows 34–44)",
                "https://zenodo.org/records/24278693 (CLIC record 1330)",
                "Exact UVEK 2025 Western European plant-gate trichloroethylene reference",
            ],
        },
        "bp-7a19b8bce18972c5": {
            "target": _native("Water, ultrapure, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The R-132b workbook records ultrapure process water separately from the purchased reagents. "
                "Use the native ultrapure water plant on the same kilogram basis. The native plant's water "
                "conditioning, electricity supply and treatment waste differ. Preserve the recorded distinct "
                "water input, with no additional bath water or disposal inferred."
            ),
            "evidence": [
                "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx "
                "(Zhang et al., inventory_chemical, rows 35–44)",
                "https://zenodo.org/records/24278693 (CLIC record 1330)",
                "Exact UVEK 2025 ultrapure water reference",
            ],
        },
        "bp-1f54d92b26da6fa2": {
            "target": {"recipe_ref": packed_lime_recipe},
            "factor": 1,
            "reason": packed_lime_delivery_reason,
            "evidence": packed_lime_delivery_evidence,
            "recipe": {
                "name": "Lime, hydrated, packed, delivered for lithium salt production",
                "reference product": "packed hydrated lime, delivered",
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                    for name, location, unit, amount in (
                        ("Lime, hydrated, packed, at plant", "CH", "kilogram", 1),
                        ("Transport, freight, lorry, fleet average", "RER", "ton kilometer", 100 / 1_000),
                        ("Transport, freight, rail", "RER", "ton kilometer", 600 / 1_000),
                    )
                ],
                "rationale": packed_lime_delivery_reason,
                "evidence": packed_lime_delivery_evidence,
            },
        },
        "bp-855426f2360906db": {
            "target": _native("Phosphorous pentachloride, at plant", "CN", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The sodium hexafluorophosphate workbook buys phosphorus pentachloride on the same mass basis "
                "as the lithium hexafluorophosphate inventory it adapts. The earlier inventory specifies Chinese "
                "plant-gate supply. Use the native Chinese plant as a proxy for the published global market. "
                "Preserve the reagent mass and the separately modelled freight and phosphorus trichloride. "
                "The native production route and allocation represent the UVEK model and exclude final delivery."
            ),
            "evidence": [
                "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx "
                "(Zhang et al., inventory_chemical, rows 98–113)",
                "https://doi.org/10.1021/es4037786 (Li et al., supporting information, Table S13)",
                "https://zenodo.org/records/24278693 (CLIC record 1331)",
                "Exact UVEK 2025 Chinese phosphorus pentachloride reference",
            ],
        },
        "bp-321a41e197ed39c4": {
            "target": _native("Hydrogen fluoride, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Pallas et al., supplement S4, specify a plant-gate kilogram of hydrogen fluoride for "
                "epitaxial lift-off. Both production models count active HF and use fluorspar and sulphuric "
                "acid. The UVEK model uses its own upstream suppliers, energy and emissions. Preserve the "
                "archived active-HF demand and the separate solvents. The link covers chemical production "
                "and makes no assumption about the concentration of the etching bath."
            ),
            "evidence": [
                PALLAS_NANOWIRE_STUDY,
                "https://repository.rit.edu/theses/9877/",
                "https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2012-LCI-Photovoltaics.pdf",
            ],
        },
        "bp-30dfbbea482cac51": {
            "target": _native("Photovoltaic cell, single-Si, at plant", "RER", "square meter"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pallas supplement uses monocrystalline silicon cell manufacturing as the generic "
                "cell model for this tandem installation. The native European inventory supplies finished "
                "monocrystalline cells by square metre. Retain the input area and the separate nanowire, "
                "mounting and electrical installation demands. The native model uses its own wafer inputs "
                "and cell processing and omits finished-cell delivery."
            ),
            "evidence": [
                PALLAS_NANOWIRE_STUDY,
                PVPS_INVENTORIES,
                "Exact ecoinvent 3.12 and UVEK 2025 monocrystalline cell inventories",
            ],
        },
        "bp-e172491d6da0b115": {
            "target": _native(
                "Disposal, polyethylene/polypropylene products, to municipal waste incineration",
                "CH",
                "kilogram",
            ),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed pipeline retirement inventories send a separately weighed fraction of removed HDPE "
                "to treatment. German mixed-plastic treatment is dominated by incineration and also includes landfill "
                "and open-burning branches. The public PE gas-pipe scenario supports collected incineration for the "
                "thermal disposal branch. UVEK provides polyethylene incineration and road delivery to the plant. "
                "The native Swiss logistics, incinerator model, trace moisture and waste-treatment mix differ. "
                "The link preserves the pipeline's specified discarded mass and converts negative waste demand "
                "to positive treatment demand."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 German plastics and UVEK 2025 polyethylene treatment inventories",
                "https://clic.psi.ch/datasets/treatment-of-hydrogen-distribution-pipeline/",
                "https://doi.org/10.1016/j.apenergy.2022.120097",
                "https://www.teppfa.eu/wp-content/uploads/GD01_PE-gas-system_EPD_2019-DEC.pdf",
            ],
        },
        "bp-f1bc637c4fcf6060": {
            "target": _native("Water, deionised, at plant", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The European source market passes through ion-exchange deionised water in kilograms without a separate "
                "delivery leg. The native Swiss plant supplies deionised water from a European tap-water input and uses "
                "its own resin regeneration and treatment assumptions. Its electricity demand and operating location "
                "differ. The link preserves the deionised water output and uses the complete native water inventory."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 deionised water production and market inventories",
                "https://data.probas.umweltbundesamt.de/datasetdetail/process.xhtml?lang=de&uuid=b7ff4dbf-b686-5cc2-bd64-450576051cd9&version=02.00.000",
                "https://support.ecoinvent.org/water-supply",
            ],
        },
        "bp-92c2120012f2e193": {
            "target": _native("Acetone, liquid, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The optical lithography and epitaxial lift-off inventories in Pallas et al. specify European "
                "liquid acetone production by kilogram as a cleaning solvent. The published CLIC copies link "
                "the solvent to the European market. Restore the documented plant-gate basis using native "
                "liquid acetone and retain the recorded kilograms and separate isopropanol. The native process "
                "uses its own feedstocks and allocation and omits the finished-solvent market distribution."
            ),
            "evidence": [
                "https://doi.org/10.1007/s11367-020-01791-z",
                "https://zenodo.org/records/24278693",
                "Exact ecoinvent 3.12 liquid acetone market and UVEK 2025 liquid acetone inventory",
            ],
        },
        "bp-ca3e3a0e72f84388": {
            "target": _native("Gold, from combined gold-silver production, at refinery", "PE", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The Pallas electroplating inventory uses refined gold from the combined gold-silver mine and "
                "refinery identified in the original study. The rest-of-world source retains the historical "
                "Peruvian open-pit model. Use the native Peruvian co-product inventory for the same refinery-gate "
                "gold mass. UVEK applies its own electricity, upstream material supply, tailings and co-product "
                "accounting. The conversion preserves the separate electroplating inputs and emissions."
            ),
            "evidence": [
                "https://doi.org/10.1007/s11367-020-01791-z",
                "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/change_report_v3_6_20190912.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 combined Peruvian gold-silver inventories",
            ],
        },
        "bp-603ffa52668e2ab6": {
            "target": _native("Water, deionised, at plant", "CH", "kilogram"),
            "factor": 1,
            "reason": (
                "The reviewed lithium-sulfur and silica-gel inventories use kilograms of deionised process water. "
                "The source market supplies ion-exchange water without separate delivery. UVEK's Swiss treatment "
                "supplies the same water output, with European feed water and its own regeneration, electricity "
                "and water accounting. The lithium-sulfur scopes use the archived European operating scenario. "
                "The silica-gel study specifies European deionised water for dilution and washing. Preserve the "
                "recorded water mass and the separate process and effluent exchanges. The five reviewed "
                "rare-earth metal recipes use the same mass basis for process water without specifying a higher "
                "purity grade. Reuse the existing Swiss supply. Preserve their separate process exchanges."
            ),
            "evidence": [
                "https://doi.org/10.1021/acssuschemeng.3c00141.s001",
                "https://doi.org/10.1038/s41560-020-00771-9",
                "https://doi.org/10.26434/chemrxiv.12833747.v1",
                "https://zenodo.org/records/24278693",
                "https://doi.org/10.1002/adem.201901206",
                "Exact ecoinvent 3.12 and UVEK 2025 deionised water production and market inventories",
            ],
        },
        "bp-8d83e6b7c6fd6e59": {
            "target": _native("Sheet rolling, aluminium", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed foil, end plate, lithium–oxygen terminal and battery-tab inventories buy aluminium "
                "separately and use a generic sheet-rolling service. The global market supplies hot and cold rolling "
                "without a separate delivery leg. UVEK supplies the same kilogram of rolling service at a European "
                "mill, including process energy, equipment and replacement metal for processing losses. The mill "
                "models scrap, make-up metal and energy differently. Keep the separate metal inputs, copper "
                "rolling and freight wherever the foreground records them."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 aluminium sheet-rolling inventory comparison",
                "https://doi.org/10.1021/acssuschemeng.3c00141",
                "https://clic.psi.ch/datasets/aluminium-foil-production-for-lis-battery/",
                "https://doi.org/10.1039/D4EB00027G",
                "https://clic.psi.ch/datasets/end-plate-production-for-rfb/",
                LITHIUM_OXYGEN_BATTERY,
                "https://clic.psi.ch/datasets/terminals-production-for-li-o2-battery/",
                "https://doi.org/10.1016/j.resconrec.2021.105619",
                "https://clic.psi.ch/datasets/tab-aluminum/",
                "https://clic.psi.ch/datasets/tab-aluminum-2/",
            ],
        },
        "bp-f0ba995aa8a02a6e": {
            "target": _native("Aluminium, primary, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The two archived aluminium-tab inventories buy a kilogram of primary ingot as feed for the "
                "wrought-alloy market and purchase sheet rolling and casting infrastructure separately. The exact "
                "source activity passes through primary ingot without a separate delivery or forming service. "
                "UVEK supplies primary cast ingot at the plant. Its source study covers generic ingots for rolling, "
                "extrusion and remelting. Retain the foreground forming and infrastructure demands. The native "
                "model uses a European cast house and different electricity and material supply. The foregrounds "
                "specify no alloy grade."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 primary aluminium ingot inventory comparison",
                "European Aluminium Association (2013), Environmental Profile Report, section 3.1.4",
                "https://european-aluminium.eu/wp-content/uploads/2022/10/"
                "environmental-profile-report-for-the-european-aluminium-industry.pdf",
                "https://doi.org/10.1016/j.resconrec.2021.105619",
                "https://clic.psi.ch/datasets/tab-aluminum/",
                "https://clic.psi.ch/datasets/tab-aluminum-2/",
            ],
        },
        "bp-6db51cce596a9ea3": {
            "target": _native("Plastics processing factory", "RER", "unit"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The three reviewed lithium–sulfur battery busbar inventories allocate a fraction of a generic "
                "plastics processing factory. The source market buys a complete facility from European and "
                "rest-of-world suppliers. UVEK uses the same generic facility type, with a production hall, "
                "multistorey building, industrial machinery and internal roads. The native European "
                "construction and machinery inventories replace the global mix. Retain the foreground's "
                "facility fraction separately from its material and processing demands."
            ),
            "evidence": [
                *LITHIUM_SULFUR_BUS_BARS,
                "Exact ecoinvent 3.12 and UVEK 2025 plastics processing factory inventories",
                "Published CLIC aluminium, bimetallic and copper Li–S busbar inventories in Zenodo 24278693",
            ],
        },
        "bp-2ff13efabe033fe6": {
            "target": _native("Aluminium alloy, AlMg3, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The European lithium–oxygen battery inventory buys AlMg3 alloy by mass for an oxygen tank. "
                "UVEK supplies the named aluminium-magnesium alloy by kilogram. The direct link covers alloy "
                "stock and retains the separate tank manufacturing electricity. The native plant uses its own "
                "metal supply and alloying model and omits the global market distribution. The foreground "
                "specifies no manufacturer, route or special stock treatment. The methanation catalyst "
                "foreground also explicitly selects AlMg3 as its bulk material proxy, alongside a separate "
                "refined nickel input. The native stock retains that alloy choice and the recorded mass. "
                "The published model supplies no catalyst manufacturing or finished catalyst transport. "
                "The European hydrogen liquefaction plant and cryogenic tank inventories also buy the named "
                "AlMg3 alloy by mass. Use the same native alloy stock and keep the separately modelled tank "
                "manufacturing inputs and metal retirement exchanges as distinct links."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/oxygen-tank-production-for-li-o2-battery/",
                LITHIUM_OXYGEN_BATTERY,
                "https://gleich.de/en/products/en-aw-5754/",
                "UVEK 2025 European AlMg3 alloy inventory",
                "https://clic.psi.ch/datasets/production-of-nickel-based-catalyst-for-methanation/",
                "https://zenodo.org/records/24278693",
                LIQUID_HYDROGEN_SHIP_SUPPLEMENT,
                "Wei et al., supplementary Tables S30 and S38",
            ],
        },
        "bp-3048233792ab5feb": {
            "target": _native("Transport, freight, rail", "RER", "ton kilometer"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The BAT4EVER baseline copper-current-collector workbook models generic rail freight with an "
                "independent road leg and gives no country or traction requirement. Use the native European "
                "diesel and electric freight mix as a proxy for ordinary commercial rail. It covers wagons, "
                "locomotives, track and traction. Keep the original tonne-kilometres and the separate road leg. "
                "The global mix also has a steam component and weights regional traction differently."
            ),
            "evidence": [
                "https://zenodo.org/records/12724732",
                "https://doi.org/10.1016/j.jclepro.2024.144645",
                "https://www.iea.org/reports/the-future-of-rail",
                "https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Mobility/544-LCI-Rail-Transport-Services-v2.0.pdf",
            ],
        },
        "bp-95e12ca391bcfe93": {
            "target": _native("Transport, freight, lorry, fleet average", "RER", "ton kilometer"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Both suppliers cover general diesel lorry freight per tonne-kilometre, including vehicle, road "
                "and fuel. The native European fleet is a geographic proxy with different weight classes, emission "
                "standards and delivery cycles. These differences are within the approved service scope. Preserve "
                "the freight work and apply the reviewed native fleet directly."
            ),
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 diesel lorry freight inventories",
                "https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Mobility/544-LCI-Road-NonRoad-Transport-Services-v2.0.pdf",
            ],
        },
        "bp-612859ed6ea4236c": {
            "target": _native("Resistor, SMD type, surface mounting, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The CLIC monitoring-board inventory uses a generic whole-component manufacturing proxy for "
                "the fitted surface-mount resistor and jumper cohort. The native global surface-mount resistor "
                "supplies that manufacturing proxy per kilogram at the factory. Keep the published cohort mass. "
                "The native component retains its own material composition and processing. It omits the generic "
                "market's post-factory distribution. The approval follows the CLIC manufacturing approximation "
                "and covers this cohort only."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/resistor-assembly-production-battery-monitoring-board-128-resistors/",
                "https://zenodo.org/records/24278693",
                UVEK_ICT_INVENTORIES,
            ],
        },
        "bp-99faa5629490252a": {
            "target": _native("Printed wiring board, surface mounted, unspec., Pb free, at plant", "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The pantograph control box and BAT4EVER charger both use a generic populated, lead-free "
                "surface-mount board as part of the equipment bill of materials. The native global assembly "
                "includes the board, mounted components, lead-free soldering and manufacturing scrap. Keep "
                "the published board mass. The component mix and inbound logistics follow the native model. "
                "Neither use specifies a separate finished-board distribution route."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://zenodo.org/records/12724732",
                "https://clic.psi.ch/datasets/pantograph-contact-dome-and-support-production-charging-station/",
                UVEK_ICT_INVENTORIES,
            ],
        },
        "bp-382c78d4731734d5": {
            "target": _native("Cable, three-conductor cable, at plant", "GLO", "meter"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "BAT4EVER converts its charger cable mass to metres using a generic three-conductor cable proxy. "
                "The native low-voltage copper-and-polyethylene cable has the mass per metre assumed in the "
                "published workbook. Keep the specified metres and represented mass. The material supply and "
                "cable manufacture follow the native model, with no separate finished-cable delivery. This "
                "approval is for the workbook proxy and charger only."
            ),
            "evidence": [
                "https://zenodo.org/records/12724732",
                "https://zenodo.org/records/24278693",
                "UVEK 2025 low-voltage three-conductor cable inventory and its documented mass per metre",
            ],
        },
        "bp-4b0a37360c755ca6": {
            "target": _native("Bitumen sealing, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The two carbon storage inventories specify bitumen sealing for the pipeline and account "
                "for construction freight separately. Use the same native bitumen sealing that supplies "
                "the equivalent UVEK 2025 storage scenario. Keep the published kilograms and separate freight. "
                "The native model supplies the membrane at the factory, with its own raw-material freight. "
                "It omits the generic finished-membrane distribution of the source market."
            ),
            "evidence": [CO2_STORAGE_STUDY, *CO2_STORAGE_INVENTORIES],
        },
        "bp-9e162973b5043f13": {
            "target": _native("Transport, transoceanic tanker", "OCE", "ton kilometer"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published forest-residue ethanol inventory specifies sea freight by tanker and lists its "
                "inland modes separately. The native transoceanic tanker includes heavy fuel oil, ship provision "
                "and maintenance, port operation and dismantling. Preserve all published tanker tonne-kilometres. "
                "Load, bunker emissions, return legs and fleet age follow the UVEK model."
            ),
            "evidence": [FOREST_RESIDUE_ETHANOL, "UVEK 2025 transoceanic tanker freight inventory"],
        },
        "bp-990118d97dcc927d": {
            "target": _native("Transport, transoceanic tanker", "OCE", "ton kilometer"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed methanol route buys generic bulk-liquid tanker freight and models methanol "
                "evaporation in the foreground. The UVEK ocean tanker includes bunker fuel, ship provision, "
                "port operation and retirement. Preserve the published tonne-kilometres and evaporation. "
                "The UVEK vessel size, loading, fuel emissions and port model provide a generic proxy for "
                "the route. Cargo-specific equipment remains outside the native model."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/transport-freight-sea-methanol-100-km-route/versions/1.0.0/",
                "https://doi.org/10.1016/j.ijhydene.2024.07.165",
                "https://methanol.org/uploads/publications/methanol-safe-handling-manual-5th-edition.pdf",
                "UVEK 2025 transoceanic tanker freight inventory",
            ],
        },
        "bp-6accb469572a8963": {
            "target": _native("Formaldehyde, production mix, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The CLIC dioxolane inventory retains the original study's active formaldehyde mass and "
                "separate dilution water. Table S14 names this European formaldehyde inventory. "
                "Use the existing UVEK reference, which allocates part of production to exported steam. "
                "The native plant uses its own European production mix and omits final delivery."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (record 1164)",
                "https://ars.els-cdn.com/content/image/1-s2.0-S0378775317300368-mmc1.docx (Table S14)",
                "Exact UVEK 2025 formaldehyde inventory",
            ],
        },
        "bp-58981d0406fe685b": {
            "target": _native(
                "Disposal, solvents mixture, 16.5% water, to hazardous waste incineration", "CH", "kilogram"
            ),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed Pluronic P123 recipe sends the documented mass of organic process residue "
                "to spent solvent incineration. Use the existing Swiss hazardous incinerator by kilogram "
                "of waste and convert the sign once. Keep the archived waste mass. The wet generic residue "
                "model and its flue-gas and energy assumptions replace the source treatment mix. "
                "The native service begins at the plant gate and omits generic collection."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (record 1166)",
                "https://acs.figshare.com/articles/journal_contribution/23531017 (Table S14 and section S3.5.1)",
                "Exact UVEK 2025 hazardous solvent incineration inventory",
            ],
        },
        "bp-673f74a028de0137": {
            "target": _native("Formaldehyde, production mix, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The paraformaldehyde and N-vinylpyrrolidone inventories use formaldehyde as a chemical reagent "
                "on an active-mass basis. Paraformaldehyde carries deionised water as a separate input. The "
                "native European chemical inventory counts kilograms of active formaldehyde and models the "
                "Silver and Formox routes with allocation to exported steam. Keep the recorded reagent mass and "
                "separate water. The native model includes raw-material freight and uses its own production mix "
                "at the plant gate. Neither foreground specifies a finished-chemical delivery route."
            ),
            "evidence": [
                "https://clic.psi.ch/datasets/paraformaldehyde-production-for-rfb/versions/1.0.0/",
                "https://doi.org/10.1039/D4EB00027G",
                "https://doi.org/10.5281/zenodo.12724732",
                "https://clic.psi.ch/datasets/n-vinylpyrrolidone-production/versions/1.0.0/",
                "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/19035/documentation",
                SWISS_CHEMICAL_INVENTORIES,
                "UVEK 2025 formaldehyde chemical output and Althaus et al., section 39.6",
            ],
        },
        "bp-e69da1d0d93a9f73": {
            "target": _native("Liquefied petroleum gas, at service station", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed European vehicles buy commercial autogas as a positive mass input and model "
                "fuel use and exhaust separately. UVEK supplies a refinery propane–butane mix through "
                "regional distribution and the service station, with Swiss and European refinery sources. "
                "Preserve the original fuel kilograms and vehicle operation. The historical Swiss supply mix "
                "and station infrastructure replace the regional market's sourcing, import mix and delivery."
            ),
            "evidence": [
                "https://github.com/romainsacchi/carculator_bus",
                "https://github.com/romainsacchi/carculator_truck",
                "https://www.avenergysuisse.ch/de/mobilitaet/treibstoffe/gas",
                "https://pubdb.bfe.admin.ch/de/publication/download/11459",
                "UVEK 2025 Swiss LPG inventory at the service station",
            ],
        },
        "bp-10b3c68ea03a4684": {
            "target": _native("Dolomite, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed forest-residue ethanol inventory specifies European dolomite without a supplier, "
                "formulation or dedicated shipping route. The native European quarry and milling inventory "
                "supplies the same carbonate mineral per kilogram. Keep the material and separately modelled "
                "foreground freight. The UVEK factory-gate supply omits the market's generic delivery."
            ),
            "evidence": [FOREST_RESIDUE_ETHANOL, "UVEK 2025 milled dolomite inventory"],
        },
        "bp-5943576bea71c0de": {
            "target": _native("Dolomite, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The five reviewed European forest-biomass Fischer-Tropsch inventories purchase ordinary "
                "dolomite separately from silica sand. VTT uses uncalcined dolomite as the corresponding "
                "bed material in comparable biomass gasification tests. The native European quarry and mill "
                "supply the same raw carbonate mineral by kilogram. Both production models use limestone "
                "quarrying as an approximation. Preserve the original mineral mass, separate silica sand and "
                "other input demands. The native plant gate omits generic finished delivery. The CLIC records "
                "give no supplier, particle specification or delivery route."
            ),
            "evidence": [
                "https://doi.org/10.1002/bbb.2395",
                "https://clic.psi.ch/datasets/kerosene-production-via-fischer-tropsch-from-forest-residues-energy-allocation/",
                "https://redifuel.eu/wp-content/uploads/2020/05/REDIFUEL_D4.3_Report-on-the-results-of-the-validation-test-runs_FINAL_webversion.pdf",
                "https://www.nordkalk.com/wp-content/uploads/2025/02/Nordkalk-Myanit-2025.pdf",
                "https://md.umwelt.info/dataset/probas-uba/483f2137-ac6e-5d6a-97a1-f2dd9dd1d592",
                "UVEK 2025 milled dolomite inventory",
            ],
        },
        "bp-46b87a43a45c92f8": {
            "target": _native("Synthetic gas plant", "CH", "unit"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The five reviewed forest-biomass Fischer-Tropsch inventories record a fractional plant unit "
                "for biomass gasification infrastructure. Both market suppliers and the native Swiss plant "
                "use the same published reference design and lifetime. The native inventory covers construction "
                "and end of life, with its own material supply, construction freight and waste treatment. "
                "Keep the recorded share of one plant and the separate foreground operating inputs."
            ),
            "evidence": [
                "https://doi.org/10.1002/bbb.2395",
                "https://clic.psi.ch/datasets/kerosene-production-via-fischer-tropsch-from-forest-residues-energy-allocation/",
                "https://pubdb.bfe.admin.ch/en/publication/download/2616",
                "Jungbluth et al., Life Cycle Inventories of Bioenergy, section 18.4.5, Synthetic gas plant",
                "UVEK 2025 Swiss synthetic gas plant inventory",
            ],
        },
        "bp-521cdbc6ec8f1e0d": {
            "target": _native("Industrial furnace, 1MW, natural gas", "RER", "unit"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The five reviewed forest-biomass Fischer-Tropsch inventories specify a fractional equipment "
                "unit for industrial gas furnace construction. The ecoinvent dataset describes a lower nominal "
                "rating and uses industrial oil furnace construction as its capital proxy. FOEN identifies "
                "the native gas furnace as the update to the corresponding historical infrastructure model. "
                "The native inventory uses gas-specific manufacturing data with its own freight and disposal. "
                "The gas input in that inventory is for manufacturing. The foreground specifies no furnace "
                "rating, so keep its recorded equipment share without scaling by power."
            ),
            "evidence": [
                "https://doi.org/10.1002/bbb.2395",
                "https://clic.psi.ch/datasets/kerosene-production-via-fischer-tropsch-from-forest-residues-energy-allocation/versions/1.0.1/",
                "https://www.bafu.admin.ch/dam/en/sd-web/nvfAUu7H1nBr/life-cycle-inventories-of-heating.pdf",
                "FOEN Life Cycle Inventories for Heating Systems, section 2.1.1.1 and table 7",
            ],
        },
        "bp-22fb05598c337210": {
            "target": _native("Spruce wood, chipping and drying", "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The three reviewed Fischer-Tropsch inventories specify dry chips from non-residual forest "
                "wood. They give no supplier, wood species or drying route. The native inventory supplies dry "
                "chips from German spruce timber using Swiss delivery and preprocessing. Its timber input and "
                "dried output use a dry-mass basis, and it includes chipping, drying and rail delivery. "
                "This represents purpose-supplied forest wood in place of the original European market for "
                "allocated wood-processing co-products. The upstream forestry allocation, carbon uptake, "
                "drying energy and delivery differ. Keep the foreground dry-mass demand and biogenic flows."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://doi.org/10.1002/bbb.2395",
                "https://www.psi.ch/en/media/77183/download?attachment=",
                "https://clic.psi.ch/datasets/spruce-wood-chips-drying/versions/1.0.1/",
                "UVEK 2025 dry spruce chips and German dry-mass timber inventories",
            ],
        },
        "bp-5d7b1c068590069e": {
            "target": _native("Disposal, copper, 0% water, to municipal incineration", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The storage inventories and the reviewed whole-plant sorbent capture retirement use municipal "
                "incineration for copper from retired equipment. The copper-specific UVEK inventory models "
                "plant operation, ash handling and leaching. The source transfers recovered copper to input-free "
                "cut-off stock. The native inventory covers disposal and residue handling. Preserve the waste "
                "kilograms as a positive UVEK treatment demand and keep the other end-of-life exchanges."
            ),
            "evidence": [
                CO2_STORAGE_STUDY,
                *CO2_STORAGE_INVENTORIES,
                "https://www.lcaforum.ch/inventories/Hintergrund/Doka_2013-ecoinvent_MSWI_updateLCI.pdf",
                "https://clic.psi.ch/datasets/treatment-of-direct-air-capture-system-sorbent-based-100ktco2/versions/1.0.0/",
                "https://doi.org/10.1038/s41467-022-31146-1",
            ],
        },
        "bp-be182e9d014bc190": {
            "target": _native("Disposal, polyethylene, 0.4% water, to municipal incineration", "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed storage projections and PV inverter inventories send polyethylene to Swiss municipal "
                "incineration. The inverter study specifies this exact native polyethylene treatment for its packaging "
                "film. Preserve the waste mass as a positive plant-gate disposal demand. Native freight covers residues "
                "and auxiliary inputs. The incinerator uses its own flue-gas, energy and ash-treatment model."
            ),
            "evidence": [
                CO2_STORAGE_STUDY,
                *CO2_STORAGE_INVENTORIES,
                PVPS_INVENTORIES,
                "https://www.doka.ch/13_V_building_material_disposal.pdf",
            ],
        },
    }
    direct_reviews = (
        (
            "bp-f757d6fac62c8228",
            _native("Electricity, low voltage, at grid", "CN", "kilowatt hour"),
            "Both inventories supply a delivered kilowatt hour from the Chinese low-voltage grid. The native network "
            "retains the supply and voltage-conversion stages. Generation mix, trade years, network losses and "
            "emissions differ between the grid models.",
        ),
        (
            "bp-eb04730488ad462a",
            _native("Copper, at regional storage", "RER", "kilogram"),
            "Both inventories supply delivered bulk copper by kilogram. The native stockist includes imported "
            "primary copper, secondary cathode copper and freight. Its German-based sourcing and vintage are a "
            "proxy for global bulk cathode copper, with differences in allocation and producer shares.",
        ),
        (
            "bp-18e8ed0207bbd5f8",
            _native("Tap water, at user", "RER", "kilogram"),
            "Both inventories supply treated tap water at the user and include pumping and distribution. The "
            "native European utility uses Swiss and German operating models. Its network losses, recirculation "
            "and regional sourcing differ.",
        ),
        (
            "bp-ff69d56618594d0b",
            _native(
                "Transport, freight, lorry, diesel, 26t gross weight, 2020, EURO-VI, long haul",
                "RER",
                "ton kilometer",
            ),
            "Both inventories supply European EURO VI diesel lorry freight within the specified medium-heavy "
            "weight class, with vehicle, road and maintenance. The native long-haul model uses different load, "
            "fuel and driving assumptions.",
        ),
        (
            "bp-5f15e57a25891a07",
            _native("Transport, freight, lorry, fleet average", "RER", "ton kilometer"),
            "Both inventories supply general European diesel lorry freight with a fleet mix. Vehicle class, "
            "emissions-standard weights and duty cycles differ by model.",
        ),
        (
            "bp-7b0f21cdcfdbf2d9",
            _native("Transport, freight, rail", "RER", "ton kilometer"),
            "Both inventories supply European electric and diesel freight rail, with tracks, rolling stock and "
            "maintenance. Country, traction, energy-use and infrastructure allocation assumptions differ.",
        ),
    )
    for rule_id, target, reason in direct_reviews:
        reviews[rule_id] = {
            "target": target,
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": ["Exact ecoinvent 3.12 and UVEK 2025 inventory comparison"],
        }

    replacement_reviews = (
        (
            "bp-f7dd94e542cba21d",
            _native("Heat, from natural gas", "ENTSO-E", "megajoule"),
            True,
            "Both supply useful heat from natural gas at the heat-source gate. Both include dedicated heat and "
            "cogeneration, and neither includes a separate district network. The native European mix is a proxy "
            "for the rest-of-world market. Its regional gas supply, plant types, shares and allocation differ.",
        ),
        (
            "bp-9ef9955adff89a69",
            _native("Polyvinylchloride, at regional storage", "RER", "kilogram"),
            True,
            "Both supply a delivered kilogram of European PVC resin and combine suspension and emulsion "
            "production. The native regional stockist includes the associated road and rail freight. "
            "The polymerisation shares, manufacturing vintages and freight assumptions differ.",
        ),
        (
            "bp-ee0bc21b39a02d99",
            _native("Electricity, medium voltage, at grid", "CN", "kilowatt hour"),
            True,
            "Both deliver a kilowatt hour on the Chinese medium-voltage grid, including conversion and "
            "network losses. The native Chinese national mix covers the State Grid service area and the "
            "rest of the country. Generation, imported power and network losses differ. This geographic "
            "proxy covers the multi-region State Grid aggregate.",
        ),
        (
            "bp-e4e35c0ff2032249",
            _native("Heat, from natural gas", "ENTSO-E", "megajoule"),
            True,
            "Both supply a megajoule of useful heat from natural gas at the heat source. The native ENTSO-E mix "
            "includes heat from gas cogeneration and dedicated heat plants. The source market combines several "
            "cogeneration and furnace designs without a separate distribution service. The native region, "
            "technology shares, exergy allocation and vintages differ.",
        ),
        (
            "bp-f97a0081ce812346",
            _native(
                "Transport, freight, lorry, diesel, 7.5t gross weight, 2006, EURO-IV, regional delivery",
                "RER",
                "ton kilometer",
            ),
            True,
            "Both supply a cargo tonne-kilometre of European road freight for a diesel Euro IV lorry in "
            "the 3.5 to 7.5 tonne class. The native 7.5 tonne regional vehicle includes fuel, road, "
            "vehicle and wear. Payload, duty cycle and operating assumptions differ.",
        ),
        (
            "bp-f241a5dace8f37bc",
            _native(
                "Transport, freight, lorry, diesel, 26t gross weight, 2020, EURO-VI, long haul",
                "RER",
                "ton kilometer",
            ),
            True,
            "Both supply a cargo tonne-kilometre of freight by European diesel Euro VI lorry in the "
            "16 to 32 tonne class. The native 26 tonne vehicle represents the source's 28 tonne vehicle "
            "and includes fuel, road, vehicle and wear. Payload, long-haul duty cycle and maintenance differ.",
        ),
        (
            "bp-f524afd2a04b330b",
            _native("Gallium, semiconductor-grade, at regional storage", "RER", "kilogram"),
            True,
            "Both supply a delivered kilogram of semiconductor-grade gallium. The native stockist uses the "
            "already reviewed 6N production inventory and adds freight. Its European air and road distribution "
            "represents the global market with a different transport mix. This link covers the generic "
            "semiconductor grade at 6N purity.",
        ),
        (
            "bp-3dbe33dd04cf2be1",
            _native("Methanol, at regional storage", "CH", "kilogram"),
            True,
            "Both supply a delivered kilogram of methanol made by steam reforming natural gas. The native "
            "stockist models chemical storage and road, rail, barge and tanker freight. It uses a Swiss "
            "destination, North African feedstock and a maritime leg as a regional proxy for the source's "
            "European natural-gas production and distribution.",
        ),
        (
            "bp-745c517f85a78ba7",
            _native(
                "Natural gas, from medium pressure network (0.1-1 bar), at service station",
                "CH",
                "kilogram",
            ),
            True,
            "Both supply a kilogram of compressed natural gas for vehicles at the filling station. Both "
            "include pipeline gas supply, station infrastructure, compression electricity and gas losses. "
            "The native Swiss station represents the global service with Swiss gas sourcing, grid and station "
            "operating assumptions.",
        ),
        (
            "bp-d927cae0a698b9b7",
            _native(
                "Transport, freight, rail, electricity with shunting",
                "CH",
                "ton kilometer",
            ),
            True,
            "Both supply Swiss rail freight per tonne-kilometre with traction, rolling stock, track and "
            "maintenance. The native Swiss average covers electric line haul and diesel shunting using "
            "SBB operating data. It represents a nationally electrified network with some diesel operations "
            "and uses its own fuel, traction and infrastructure allocation assumptions.",
        ),
        (
            "bp-0011da9202e829d4",
            _native("Steel, electric, un- and low-alloyed, at plant", "RER", "kilogram"),
            True,
            "Both supply scrap-based electric-arc furnace steel by kilogram at the plant before hot rolling. "
            "The native European inventory represents unalloyed and low-alloy grades together. Its electricity "
            "region, alloy addition and residue treatment assumptions differ.",
        ),
        (
            "bp-41c3959ef9f65d3c",
            _native(
                "Transport, freight, lorry, diesel, 40t gross weight, 2020, EURO-VI, long haul",
                "RER",
                "ton kilometer",
            ),
            True,
            "The source market passes through European Euro VI diesel freight by lorry above 32 tonnes gross "
            "weight. The native European 40-tonne service preserves the emissions class and cargo tonne-kilometre "
            "basis, including fuel, road, vehicle and wear. Payload and duty cycles differ.",
        ),
        (
            "bp-f7cc2346dd145561",
            _native(
                "Heat, natural gas, at boiler condensing modulating >100kW",
                "RER",
                "megajoule",
            ),
            True,
            "Both supply heat at a modulating natural-gas condensing boiler above 100 kW per megajoule of "
            "heat at the boiler outlet. The native European module accounts for the conversion from gas input "
            "to heat and uses a 300 kW Swiss combustion inventory. Gas supply, fuel pressure, auxiliary "
            "electricity and efficiency assumptions differ.",
        ),
        (
            "bp-49ee68bac97a1faf",
            _native("Transport, freight, rail, diesel", "US", "ton kilometer"),
            False,
            "The US market passes through diesel freight rail. Both inventories supply the same transport mode "
            "and include diesel operation, railway track and rolling stock. The native US entry uses European "
            "railway assumptions for traction, infrastructure and maintenance.",
        ),
        (
            "bp-7ca3587cbfe4ce9b",
            _native("Reinforcing steel, at regional storage", "CH", "kilogram"),
            False,
            "Both inventories deliver rolled reinforcing steel by kilogram. The Swiss storage inventory includes "
            "domestic electric and imported European converter and electric production, hot rolling, and land "
            "freight to storage. It represents delivered reinforcing steel with Swiss and European sourcing and "
            "shorter overland routes in place of the global market's regional and intercontinental mix.",
        ),
        (
            "bp-72de3c98e6b45c2b",
            _native("Electricity, medium voltage, at grid", "SE", "kilowatt hour"),
            False,
            "Both inventories deliver medium-voltage electricity in Sweden. The native Swedish supply mix "
            "includes electricity from municipal waste combustion and uses its own voltage transformation, losses "
            "and network model. The assignment of waste generation to a voltage and the generation year differ.",
        ),
        (
            "bp-c5da611e48004186",
            _native("Electricity, low voltage, at grid", "GB", "kilowatt hour"),
            False,
            "Both inventories deliver low-voltage electricity in Great Britain. The native British supply mix "
            "includes photovoltaic generation and applies its own transformation, distribution and loss model. "
            "The voltage assignment of distributed photovoltaic generation and the generation year differ.",
        ),
        (
            "bp-45c9f9c3254ce0de",
            _native("Electricity, medium voltage, at grid", "AU", "kilowatt hour"),
            True,
            "Both inventories deliver medium-voltage electricity in Australia with voltage conversion, network "
            "infrastructure and losses. The native national mix uses different observation years and geographic "
            "generation proxies.",
        ),
        (
            "bp-cf67164527222e3d",
            _native(
                "Transport, freight, lorry, diesel, 40t gross weight, 2002, EURO-III, long haul",
                "RER",
                "ton kilometer",
            ),
            False,
            "The source market passes through freight from a 40-tonne Euro III diesel lorry. The native European "
            "long-haul service retains the vehicle and emissions classes, cargo tonne-kilometre, diesel operation, "
            "road and vehicle infrastructure and wear. The duty cycle, fuel supply, payload and road and "
            "vehicle maintenance assumptions differ from the rest-of-world market.",
        ),
        (
            "bp-714b90acb435b476",
            _native("Sand, market mix, at regional storage", "CH", "kilogram"),
            True,
            "Both deliver Swiss quarried sand by kilogram, with domestic gravel-and-sand production and freight. "
            "The native storage inventory uses its own quarry allocation, transport modes, distances and fleet. "
            "The product requires no separate quarry or market delivery input.",
        ),
        (
            "bp-94e99d669f988a94",
            _native("Kerosene, at regional storage", "RER", "kilogram"),
            True,
            "Both inventories deliver petroleum kerosene per kilogram and include refinery supply, storage, "
            "distribution and wastewater treatment. The European supply uses its own refinery allocation, "
            "losses, infrastructure, utilities and freight mix. The source market includes an ocean freight "
            "leg; the native distribution uses overland and inland water transport. The link preserves the "
            "delivered fuel mass interface, with differences in the geography and crude supply of the refinery mix.",
        ),
        (
            "bp-246ded4942525493",
            _native("Light fuel oil, at regional storage", "RER", "kilogram"),
            True,
            "Both deliver petroleum light fuel oil by kilogram from the refinery to consumers. The native inventory "
            "includes storage and distribution, a European refinery mix, and different freight modes and distances.",
        ),
        (
            "bp-b80976e787fd9cd2",
            _native("Injection moulding", "RER", "kilogram"),
            True,
            "The source market combines regional injection moulding services without separate product freight. "
            "The native module supplies the same conversion service per kilogram, with energy, auxiliary materials, "
            "packaging and waste treatment. The customer supplies the main resin separately. Utilities and process "
            "losses reflect the European plant model.",
        ),
        (
            "bp-452d8a3ac0cdfae0",
            _native(
                "Electricity, at cogen 1MWe lean burn, allocation exergy",
                "RER",
                "kilowatt hour",
            ),
            True,
            "Both supply electricity at the generator from a 1 MWe lean-burn natural gas cogeneration unit and "
            "allocate joint operation by exergy. The European model uses its own fuel pressure, emissions and "
            "allocation of plant components instead of the rest-of-world supply mix.",
        ),
        (
            "bp-0ca8243428726044",
            _native("Heat, at cogen 1MWe lean burn, allocation exergy", "RER", "megajoule"),
            True,
            "Both supply useful heat at the gate of a 1 MWe lean-burn natural gas cogeneration unit and allocate "
            "joint operation by exergy. The European plant model uses its own gas, equipment allocation and "
            "combustion assumptions.",
        ),
        (
            "bp-3957e7cc9358ee62",
            _native("Lead, at regional storage", "RER", "kilogram"),
            True,
            "Both supply a kilogram of refined bulk lead from primary and secondary production with outward freight. "
            "The native European stockist includes road, rail and ocean transport. Its source shares, storage "
            "destination and freight mix represent a regional proxy for the global delivered lead market.",
        ),
        (
            "bp-4844549cc0c07d18",
            _native("Epoxy resin, liquid, at plant", "RER", "kilogram"),
            False,
            "Both supply European liquid bisphenol A epoxy base resin per kilogram at the factory gate. The "
            "Plastics Europe eco-profile identifies the same precursor family and the native dataset applies "
            "an industry-average inventory with different formulation detail, sourcing and vintage.",
        ),
        (
            "bp-2d4ca917d5aa5740",
            _native(
                "Transport, freight, lorry, diesel, 18t gross weight, 2006, EURO-IV, long haul",
                "RER",
                "ton kilometer",
            ),
            False,
            "Both supply European cargo tonne-kilometres by medium-heavy Euro IV diesel lorry. The source uses a "
            "16-tonne representative vehicle. The native 18-tonne long-haul vehicle is the nearest model in the "
            "same emissions class and uses its own payload, duty cycle and road allocation.",
        ),
        (
            "bp-680d5747b3574082",
            _native(
                "Transport, freight, rail, diesel, without particle filter",
                "CH",
                "ton kilometer",
            ),
            False,
            "Both supply cargo tonne-kilometres by diesel rail with rolling stock, track and maintenance. The "
            "native railway uses Austrian traction consumption as its diesel proxy, with Swiss fuel supply and "
            "track assumptions. Its exhaust model and freight operation differ from the European average.",
        ),
    )
    for rule_id, target, clear_shared_loss, reason in replacement_reviews:
        reviews[rule_id] = {
            "target": target,
            "factor": 1,
            "clear_shared_loss": clear_shared_loss,
            "reason": reason,
            "evidence": ["Exact ecoinvent 3.12 and UVEK 2025 inventory comparison"],
        }
    reviews["bp-4844549cc0c07d18"]["evidence"].append(EPOXY_PROFILE)
    reviews["bp-d927cae0a698b9b7"]["evidence"].append(SWISS_RAIL)
    reviews["bp-f524afd2a04b330b"]["evidence"].append(GALLIUM_GRADES)
    reviews["bp-9ef9955adff89a69"]["evidence"].append(PVC_PROFILES)
    reviews["bp-ee0bc21b39a02d99"]["evidence"].append(STATE_GRID_SERVICE_AREA)
    reviews["bp-4a7e42807ddffd8a"] = {
        "target": _native("Heat, from natural gas", "ENTSO-E", "megajoule"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "Both regional mixes supply a megajoule of useful heat from natural gas at the heat-source gate, "
            "combining cogeneration and dedicated production without a separate heat distribution service. "
            "Use the native European mix with its own gas supply, generation shares and co-product allocation. "
            "Country coverage and the treatment of British generation differ."
        ),
        "evidence": [
            "Exact ecoinvent 3.12 and UVEK 2025 inventory comparison",
            NATURAL_GAS_HEAT,
        ],
    }

    regional_lorry = "Transport, freight, lorry, diesel, 26t gross weight, 2020, EURO-VI, regional delivery"
    long_haul_lorry = "Transport, freight, lorry, diesel, 40t gross weight, fleet average, long haul"
    delivered_materials = (
        (
            "bp-2db59faccae4349c",
            "clic-delivered-liquid-oxygen",
            "oxygen, liquid",
            "Oxygen, liquid, at plant",
            "RER",
            "a European customer",
            "RER",
            [(long_haul_lorry, "RER", 84.4)],
            (LIQUID_OXYGEN_DELIVERY,),
            "The native producer uses cryogenic air separation. A measured Polish bulk liquid oxygen delivery "
            "distance serves as the European proxy, using native heavy road freight for the tanker. The road "
            "vehicle, freight mix and separation allocation differ.",
        ),
        (
            "bp-bb4f40528bc8819a",
            "clic-delivered-packed-quicklime",
            "quicklime, milled, packed",
            "Quicklime, milled, packed, at plant",
            "CH",
            "a European customer",
            "RER",
            [(regional_lorry, "RER", 200)],
            (QUICKLIME_DELIVERY,),
            "The native producer supplies milled and packed calcium oxide from Switzerland. The road-only "
            "scenario uses the representative plant-to-customer distance from observed lime deliveries in "
            "Germany and Czechia. The source market includes additional modes.",
        ),
        (
            "bp-412f090ea47af121",
            "clic-delivered-european-liquid-nitrogen",
            "nitrogen, liquid",
            "Nitrogen, liquid, at plant",
            "RER",
            "a European customer",
            "RER",
            [(long_haul_lorry, "RER", 84.4)],
            (LIQUID_OXYGEN_DELIVERY, BULK_AIR_GAS_DELIVERY),
            "The native plant supplies liquid nitrogen from cryogenic air separation. Bulk liquid nitrogen "
            "and oxygen use the same cryogenic tanker delivery mode. The measured Polish liquid oxygen route "
            "serves as the European road-distance proxy. Use the native heavy freight service for the tanker. "
            "Rail share, separation allocation and tanker-specific burdens differ or are unreported.",
        ),
        (
            "bp-4c36ad8aa71acca8",
            "clic-delivered-european-ammonium-carbonate",
            "ammonium carbonate",
            "Ammonium carbonate, at plant",
            "RER",
            "a European customer",
            "RER",
            [
                (
                    "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
                    "RER",
                    130,
                ),
                ("Transport, freight, rail", "RER", 240),
                ("Transport, barge", "RER", 270),
            ],
            (EUROPEAN_FREIGHT,),
            "Both producers supply anhydrous ammonium carbonate flakes by kilogram. Use the European Product "
            "Environmental Footprint supplier-to-factory scenario for road, rail and barge delivery once. "
            "The native plant and freight datasets use their own energy, operating and routing assumptions.",
        ),
        (
            "bp-0028acc612584b3f",
            "clic-delivered-glass-fibre",
            "glass fibre",
            "Glass fibre, at plant",
            "RER",
            "a European customer",
            "RER",
            [
                (long_haul_lorry, "RER", 1823),
                ("Transport, transoceanic freight ship", "OCE", 155),
            ],
            (GLASS_FIBRE_DELIVERY,),
            "The native European producer models fibreglass production. A documented German-to-Swedish "
            "supplier route for glass fibre used in composites represents delivery. The native ocean freight "
            "service is a proxy for the short sea leg. Electricity, sourcing and global distribution differ.",
        ),
        (
            "bp-39c85a579d30850c",
            "clic-delivered-packed-quicklime-salar-del-carmen",
            "quicklime, milled, packed",
            "Quicklime, milled, packed, at plant",
            "CH",
            "the Chilean lithium chemical plant",
            "CL",
            [
                (
                    "Transport, freight, lorry, diesel, 40t gross weight, fleet average, regional delivery",
                    "RER",
                    20 * 1.609344,
                )
            ],
            (
                "https://publications.anl.gov/anlpubs/2014/11/109509.pdf",
                "https://www.sec.gov/Archives/edgar/data/909037/000110465923049091/tm2311827d1_ex96-1.htm",
                "https://doi.org/10.1016/j.resconrec.2025.108709",
            ),
            "The reviewed battery-grade lithium hydroxide inventory specifies packed milled calcium oxide. "
            "The native plant supplies that grade and its packaging. Argonne Table 7 reports the road distance "
            "for quicklime supplied to the adjacent Chilean carbonate plant, which represents delivery to the "
            "hydroxide plant at the same site. The native kiln and truck model use Swiss and European data, "
            "and the local delivery replaces the wider rest-of-world freight mix.",
        ),
        (
            "bp-ad7ab151d7c7bcdf",
            "clic-delivered-liquid-co2-for-suppression",
            "liquid carbon dioxide",
            "Carbon dioxide liquid, at plant",
            "RER",
            "equipment filling",
            "RER",
            [(long_haul_lorry, "RER", 200)],
            (
                "https://doi.org/10.1021/acssuschemeng.3c00141",
                "https://clic.psi.ch/datasets/fire-suppression-system-production-for-lis-battery/versions/1.0.0/",
                "https://www.ikaros.it/liquifiedco2/",
                "https://www.frontiersin.org/journals/energy-research/articles/10.3389/fenrg.2021.639943/full",
            ),
            "The reviewed fire-suppression inventory purchases liquid CO2 and accounts for the steel hardware "
            "separately. The native inventory provides recovered and liquefied CO2 per kilogram. A published "
            "regional CO2 road-delivery scenario represents bulk supply to the equipment filler. Native heavy "
            "freight approximates a tanker; recovery, rail share and delivery conditions of the original "
            "market differ. The recipe stops at delivery of the fluid.",
        ),
        (
            "bp-223d9568d3992201",
            "clic-delivered-semiconductor-grade-cadmium",
            "semiconductor-grade cadmium",
            "Cadmium, semiconductor-grade, at plant",
            "US",
            "camera semiconductor production",
            "GLO",
            [
                (
                    "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
                    "RER",
                    1000,
                ),
                ("Transport, transoceanic container ship", "OCE", 18000),
            ],
            (
                "https://doi.org/10.54175/hsustain4010003",
                "https://data.mendeley.com/datasets/w3gyzc4x5s/1",
                EUROPEAN_FREIGHT,
            ),
            "Both reviewed camera semiconductor proxies specify semiconductor-grade metallic cadmium by mass. "
            "The native refinery supplies the same material. The source market includes overseas container "
            "delivery; the destination of the refined metal is unreported. The European Product Environmental "
            "Footprint international supplier-to-factory road and sea scenario represents this delivery. The "
            "route is a screening assumption. The refinery vintage, regional legs and producer mix differ.",
        ),
    )
    for (
        rule_id,
        recipe_id,
        product,
        producer,
        location,
        destination,
        market,
        freight,
        references,
        scope,
    ) in delivered_materials:
        reason = f"The helper supplies a delivered kilogram of {product}. {scope}"
        evidence = [
            "Exact ecoinvent 3.12 and UVEK 2025 inventory comparison",
            *references,
        ]
        reviews[rule_id] = {
            "target": {"recipe_ref": recipe_id},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": evidence,
            "recipe": {
                "name": f"{product.capitalize()}, delivered to {destination}",
                "reference product": product,
                "location": market,
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native(producer, location, "kilogram"),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    *[
                        {
                            **_native(name, region, "ton kilometer"),
                            "type": "technosphere",
                            "amount": distance / 1000,
                        }
                        for name, region, distance in freight
                    ],
                ],
                "rationale": reason,
                "evidence": evidence,
            },
        }

    inert_treatment = "Disposal, inert waste, 5% water, to construction waste landfill"
    for rule_id, treatment, source, scope in (
        (
            "bp-716cb871b297caa5",
            "Disposal, plastics, mixture, 15.3% water, to municipal incineration",
            PLASTIC_INCINERATION,
            "Both treat mixed plastic waste of the same moisture class at a Swiss municipal incinerator. "
            "The native inventory starts at the treatment gate and includes flue-gas treatment and ash disposal. "
            "The source includes fly-ash extraction and assigns the treatment exchanges to the waste reference. "
            "The native ash recovery and operating assumptions differ.",
        ),
        (
            "bp-044d46746cc73c41",
            inert_treatment,
            INERT_LANDFILL,
            "Both treat one wet kilogram of already generated inert mineral building waste in a dedicated "
            "landfill. The native Swiss inventory includes landfill infrastructure and operation. Its moisture "
            "assumption and model for leachate emissions differ.",
        ),
    ):
        reviews[rule_id] = {
            "target": _native(treatment, "CH", "kilogram"),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": f"{scope} Map the negative waste reference to the positive treatment service.",
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 treatment inventory comparison",
                source,
            ],
        }

    for rule_id, recipe_id, product, treatment, distance, source, scope in (
        (
            "bp-0930282b4ba7e381",
            "clic-inert-mineral-waste-collection-and-landfill",
            "inert waste, for final disposal",
            inert_treatment,
            40,
            MINERAL_WASTE_COLLECTION,
            "A Czech industrial waste scenario provides the default road distance to landfill for mineral "
            "waste. The Swiss landfill and the European route represent the rest-of-world market.",
        ),
        (
            "bp-e0c46eb6a6d0891b",
            "clic-hazardous-waste-collection-and-incineration",
            "hazardous waste, for incineration",
            "Disposal, hazardous waste, 25% water, to hazardous waste incineration",
            100,
            HAZARDOUS_WASTE_COLLECTION,
            "The native treatment covers hazardous-waste incineration and residue disposal. The public "
            "European hazardous-oil transport scenario represents road collection to the specialised "
            "incinerator. The native Swiss facility, freight modes and distances differ.",
        ),
    ):
        reason = (
            f"The helper preserves treatment and collection of a wet kilogram of {product}. {scope} "
            "Map the negative waste reference to the positive collection and treatment service."
        )
        evidence = ["UVEK 2025 waste treatment and road freight inventories", source]
        reviews[rule_id] = {
            "target": {"recipe_ref": recipe_id},
            "factor": -1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": evidence,
            "recipe": {
                "name": f"{product.capitalize()}, with road collection",
                "reference product": product,
                "location": "CH",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native(treatment, "CH", "kilogram"),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    {
                        **_native(regional_lorry, "RER", "ton kilometer"),
                        "type": "technosphere",
                        "amount": distance / 1000,
                    },
                ],
                "rationale": reason,
                "evidence": evidence,
            },
        }

    for rule_id, fuel in (
        ("bp-841f2bab300d95cf", "Heavy fuel oil"),
        ("bp-8c1b13cbbd14174e", "Kerosene"),
        ("bp-7e6f4062c7e8b87c", "Light fuel oil"),
    ):
        reviews[rule_id] = {
            "target": _native(f"{fuel}, at regional storage", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                f"Both supply a kilogram of petroleum {fuel.lower()} to European consumers. The native inventory "
                "includes refinery supply, storage, transport and storage wastewater treatment. The native "
                "European region serves as a proxy for Europe outside Switzerland, with differences in refinery "
                "sourcing, fuel losses and the distribution modes."
            ),
            "evidence": ["Exact ecoinvent 3.12 and UVEK 2025 refinery and distribution inventory comparison"],
        }

    recipe_id = "clic-indium-at-factory-gate"
    reason = (
        "Both supply one kilogram of 5N primary indium recovered from hydrometallurgical zinc residues. "
        "The helper uses the native European production inventory at the factory gate. It removes the "
        "outbound air and road freight for the finished metal and keeps the native residue, acid, electricity, "
        "infrastructure and elementary flows. The inventories use their own sourcing and yield assumptions."
    )
    evidence = ["UVEK 2025 European primary indium inventory", INDIUM_PRODUCTION]
    reviews["bp-6ac6d9e46e4add00"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Indium, 5N, at factory gate",
            "reference product": "indium",
            "location": "RER",
            "unit": "kilogram",
            "inputs": json.loads(INDIUM_GATE.read_bytes())["inputs"],
            "rationale": reason,
            "evidence": evidence,
        },
    }

    recipe_id = "clic-nmc622-cell-at-factory-gate"
    reason = (
        "The reviewed CLIC wrapper requires one kilogram of finished NMC622 cells at the Chinese factory gate. "
        "The helper retains the native UVEK NMC622 cell inventory's Chinese assembly electricity, components, "
        "plant services and elementary flow. It omits the two separately modelled road and ocean legs for finished "
        "cell delivery. Upstream materials retain native sourcing and freight. The native pouch container, "
        "process utilities and waste-heat model differ from the prismatic source. Preserve the finished-cell mass."
    )
    evidence = [
        "https://clic.psi.ch/datasets/battery-cell-production-li-ion-nmc622/versions/1.0.2/",
        "https://doi.org/10.1016/j.resconrec.2021.105619",
        "https://doi.org/10.1021/acs.est.8b05313",
        MOBITOOL_BATTERY_INTEGRATION,
        "Exact UVEK 2025 Chinese NMC-622 cell inventory and its separately modelled finished-cell freight",
    ]
    reviews["bp-ea388fef0102af73"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Battery cell, NMC-622, at factory gate",
            "reference product": "battery cell, Li-ion, NMC622",
            "location": "CN",
            "unit": "kilogram",
            "inputs": json.loads(NMC622_GATE.read_bytes())["inputs"],
            "rationale": reason,
            "evidence": evidence,
        },
    }

    recipe_id = "clic-delivered-european-merchant-hydrogen"
    evidence = [
        "https://zenodo.org/records/24278693",
        "https://doi.org/10.1039/C9SE00658C",
        "https://github.com/polca/premise/blob/850286212ca71e44ebbc0c90909640a5c5db62ae/"
        "premise/data/additional_inventories/lci-synfuels-from-methanol.xlsx",
        "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/Change%20Report%20v3.10%20-%2020231214.pdf",
        "https://doi.org/10.1039/D0SE00222D",
        "https://doi.org/10.1007/s11573-025-01229-8",
        "UVEK 2025 European 40-tonne regional diesel lorry inventory and its documented 8.83-tonne reference load",
    ]
    reason = (
        "The reviewed methanol-based fuel inventories purchase generic merchant hydrogen as a reagent. The historical "
        "liquid label was replaced by the 200-bar gaseous merchant product in ecoinvent 3.10. The helper uses "
        "native 25-bar natural-gas steam reforming, public 20-to-200-bar compression electricity as a proxy "
        "for the native inlet pressure, and a published 200-bar regional trailer scenario. The road model "
        "represents both trips per net payload, using the native lorry at its reference load. The helper uses "
        "a single regional road scenario for the European market, which also includes rail. It represents "
        "delivery before unloading or customer-side conditioning, with no separate compressor or trailer "
        "fabrication inventory. Preserve the original hydrogen mass and any separately modelled process energy."
    )
    reviews["bp-8dd9eafe3bba7d6f"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Hydrogen, gaseous, 200 bar, delivered to a European customer",
            "reference product": "hydrogen, gaseous, medium pressure, merchant",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {
                    **_native("Hydrogen production, steam methane reforming of natural gas, 25 bar", "CH", "kilogram"),
                    "type": "technosphere",
                    "amount": 1,
                },
                {
                    **_native("Electricity, medium voltage, at grid", "RER", "kilowatt hour"),
                    "type": "technosphere",
                    # Schmid and Deden, appendix A.1, compression and loading.
                    "amount": 1.27,
                },
                {
                    **_native(
                        "Transport, freight, lorry, diesel, 40t gross weight, 2020, EURO-VI, regional delivery",
                        "RER",
                        "ton kilometer",
                    ),
                    "type": "technosphere",
                    # Native load times total vehicle kilometres per kilogram delivered.
                    "amount": 8.83 * (2 * 100 / 300),
                },
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }
    reviews["bp-80f398e38b650c04"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The published P204 workbook buys generic merchant hydrogen by kilogram for synthesis and "
            "hydrogenation. Ecoinvent 3.10 identifies its 200-bar gas market as the successor to the "
            "historical liquid-labelled market used in the original study. Reuse the reviewed European "
            "merchant hydrogen model on the same positive mass basis, including production, compression "
            "and delivery. The workbook names no supplier. The released UVEK proxy uses a Swiss reformer, "
            "European compression electricity and regional road delivery. These replace the original "
            "generic supplier's production and transport mix and are not a specific Chinese supply route. "
            "Keep the separate Chinese process electricity at the amount and unit in the published workbook."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (record 4828, publication 7029)",
            "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx "
            "(PR3_REO_CN_BayanObo_Bast-Mona, rows 192 and 198)",
            "https://ars.els-cdn.com/content/image/1-s2.0-S0301479717307685-mmc1.docx (Vahidi and Zhao, Table S3)",
            "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/Change%20Report%20v3.10%20-%2020231214.pdf "
            "(section 4.2)",
            "https://publications.anl.gov/anlpubs/2022/12/178670.pdf (section 6.4, P204 reaction description)",
            "Reviewed UVEK 2025 European 200-bar merchant hydrogen recipe",
        ],
    }

    residential_evidence = [
        "https://zenodo.org/records/24278693 (records 2075–2081)",
        "https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf "
        "(section 4.1 and residential end-use inventory tables)",
    ]
    residential_hydrogen = (
        "Hydrogen supply, distributed by pipeline, produced by Electrolysis, PEM using electricity from grid"
    )
    for rule_id in ("bp-2932a5080192215e", "bp-6850bc6a799c3090", "bp-a8488ea5d0629086"):
        reviews[rule_id] = {
            "target": _native(residential_hydrogen, "CH", "kilogram"),
            "factor": 1,
            "replace_base_target": True,
            "reason": "The reviewed residential inventories specify Swiss grid-powered PEM hydrogen delivered by pipeline.",
            "evidence": residential_evidence,
        }
    for rule_id in ("bp-2149df101fadeeb2", "bp-ef0d29b6fa71b9c8"):
        reviews[rule_id] = {
            "target": _native(
                "Disposal, used mineral oil, 10% water, to hazardous waste incineration", "CH", "kilogram"
            ),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": (
                "The Sacchi and Bauer residential CHP heat and electricity inventories send spent lubricating oil "
                "to the Swiss hazardous-waste incinerator for used mineral oil. Both exact native CHP counterparts "
                "link to that UVEK service. The oil purchase and retirement masses match in each archive record, "
                "and the retired mass matches the native incineration demand within rounding. Map the generic waste "
                "market exchange to the documented treatment once per kilogram. The source has a negative waste "
                "reference. The target has a positive treatment reference. Preserve the archived mass and the "
                "separate lubricating oil input. The documented incineration fate replaces the regional waste-market mix."
            ),
            "evidence": residential_evidence,
        }

    production, compression, delivery = reviews["bp-8dd9eafe3bba7d6f"]["recipe"]["inputs"]
    reason = (
        "The archived US tungsten carbide powder inventory purchases medium-pressure merchant hydrogen by "
        "kilogram. Deliver the gas at 200 bar using the native Swiss 25-bar reformer as a production proxy, "
        "the published compression and regional tube-trailer scenario, and the native US grid for compression. "
        "Natural-gas reforming and steel tube trailers are established US supply options. The published scenario "
        "compresses from 20 bar and models a 100 km outbound trip and an empty return. It represents one "
        "regional delivery scenario. The European truck, Swiss reformer, single production route and road-only "
        "delivery differ from the US source market's production and transport mix. The proxy ends before "
        "unloading and excludes dedicated compressor and tube-trailer manufacture."
    )
    evidence = [
        "https://zenodo.org/records/24278693 (record 4988, US tungsten carbide powder)",
        "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/Change%20Report%20v3.10%20-%2020231214.pdf",
        "https://www.energy.gov/cmei/fuels/hydrogen-production-natural-gas-reforming",
        "https://www.energy.gov/cmei/fuels/hydrogen-tube-trailers",
        "https://link.springer.com/article/10.1007/s11573-025-01229-8 (Appendix A.1)",
        "Exact UVEK 2025 Swiss reforming, US medium-voltage electricity and regional freight inventories",
    ]
    recipe_id = "clic-delivered-us-merchant-hydrogen"
    reviews["bp-08fa908acee56c09"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Hydrogen, gaseous, 200 bar, delivered to a US customer",
            "reference product": "hydrogen, gaseous, medium pressure, merchant",
            "location": "US",
            "unit": "kilogram",
            "inputs": [production, {**compression, "location": "US"}, delivery],
            "rationale": reason,
            "evidence": evidence,
        },
    }

    recipe_id = "clic-swiss-ready-mix-concrete-delivery"
    evidence = [
        "UVEK 2025 Swiss ready-mix density and heavy lorry freight",
        SWISS_CONCRETE_DELIVERY,
    ]
    reason = (
        "Both deliver one cubic metre of Swiss normal-strength ready-mix concrete. The helper uses the native "
        "Swiss normal concrete at the plant and adds the Swiss Federal Roads Office's standard 20 km of road "
        "freight at the native mix's density. The native Portland-cement mix represents a range of ordinary "
        "strength grades. Cement composition, strength-grade shares and transport mode differ."
    )
    reviews["bp-67e316270a112622"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Swiss normal-strength ready-mix concrete, delivered",
            "reference product": "concrete, normal strength",
            "location": "CH",
            "unit": "cubic meter",
            "inputs": [
                {
                    **_native("Concrete, normal, at plant", "CH", "cubic meter"),
                    "type": "technosphere",
                    "amount": 1,
                },
                {
                    **_native(
                        "Transport, freight, lorry, 32t-40t gross weight, fleet average",
                        "CH",
                        "ton kilometer",
                    ),
                    "type": "technosphere",
                    # Native concrete weighs 2.38 tonnes per cubic metre.
                    "amount": 2.38 * 20,
                },
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }

    aluminium_markets = (
        (
            "bp-edf1518533a281df",
            "clic-delivered-cast-aluminium",
            "aluminium, cast alloy",
            "Aluminium, production mix, cast alloy, at plant",
            CAST_INGOT_DELIVERY,
            "Transport, freight, lorry, diesel, 40t gross weight, 2020, EURO-VI, long haul",
            650,
            1396,
            "The native production mix includes primary metal and metal from new and old scrap. "
            "Hydro's European foundry-alloy delivery scenario represents transport to an industrial user. "
            "The UVEK producer mix and the European road and sea routes represent the global market "
            "with different sourcing, recycled content, vessel size and delivery distances.",
        ),
        (
            "bp-2bab3a3e3d0b3ad7",
            "clic-delivered-wrought-aluminium",
            "aluminium, wrought alloy",
            "Aluminium, production mix, wrought alloy, at plant",
            EXTRUSION_INGOT_DELIVERY,
            "Transport, freight, lorry, diesel, 40t gross weight, 2010, EURO-V, long haul",
            511,
            519,
            "The native wrought alloy combines primary aluminium with metal from new and old scrap. "
            "Hydro's European extrusion-ingot delivery scenario represents the global finished-ingot freight. "
            "Ingot sourcing, recycling allocation, freight mode and vessel size differ.",
        ),
        (
            "bp-875a13c9939e13a7",
            "clic-delivered-european-primary-aluminium-ingot",
            "aluminium, primary, ingot",
            "Aluminium, primary, at plant",
            PRIMARY_INGOT_DELIVERY,
            "Transport, freight, lorry, diesel, 26t gross weight, 2020, EURO-VI, long haul",
            273,
            2294,
            "The native primary route includes smelting and ingot casting. A European extrusion plant's "
            "published primary-ingot routes represent freight to a downstream user. The UVEK production "
            "region, sourcing and electricity assumptions differ from the original import mix.",
        ),
    )
    for (
        rule_id,
        recipe_id,
        product,
        producer,
        reference,
        truck,
        truck_km,
        ship_km,
        scope,
    ) in aluminium_markets:
        reason = f"Both supply a delivered kilogram of {product} before downstream forming. {scope}"
        evidence = [
            "UVEK 2025 European ingot production and freight inventories",
            reference,
        ]
        reviews[rule_id] = {
            "target": {"recipe_ref": recipe_id},
            "factor": 1,
            "reason": reason,
            "evidence": evidence,
            "recipe": {
                "name": f"{product.capitalize()}, delivered to a European customer",
                "reference product": product,
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native(producer, "RER", "kilogram"),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    {
                        **_native(truck, "RER", "ton kilometer"),
                        "type": "technosphere",
                        "amount": truck_km / 1000,
                    },
                    {
                        **_native(
                            "Transport, transoceanic freight ship",
                            "OCE",
                            "ton kilometer",
                        ),
                        "type": "technosphere",
                        "amount": ship_km / 1000,
                    },
                ],
                "rationale": reason,
                "evidence": evidence,
            },
        }

    chemical_markets = (
        (
            "bp-a50439c1a11df652",
            "clic-delivered-european-monoethanolamine",
            "monoethanolamine",
            ("Monoethanolamine, at plant", "RER"),
            0.995,
            "The reviewed European cement-capture inventories use monoethanolamine as active solvent makeup. "
            "The native process makes the same chemical from ethylene oxide and ammonia. The source and "
            "native models use different production mixes and allocation. Freight covers commercial "
            "technical-grade monoethanolamine at 99.5% assay.",
            [MEA_SPECIFICATION, MEA_CAPTURE_STUDY],
        ),
        (
            "bp-7740a48a01851669",
            "clic-delivered-european-sulfuric-acid",
            "sulfuric acid",
            ("Sulphuric acid, liquid, at plant", "RER"),
            0.98,
            "The native European inventory supplies acid on a pure-mass basis. Its feedstock and allocation model "
            "differs from the source market's portfolio. Freight covers a concentrated 98% industrial solution.",
            [ACID_CONCENTRATION],
        ),
        (
            "bp-298d4a1db293e750",
            "clic-delivered-european-caustic-soda",
            "sodium hydroxide, without water, in 50% solution state",
            ("Sodium hydroxide, 50% in H2O, membrane cell, at plant", "RER"),
            0.5,
            "Both inventories count a kilogram of active caustic soda supplied as a 50% solution. The native "
            "membrane cell represents the dominant European chlor-alkali technology. The allocation, other "
            "cell technologies and operating vintages differ. Freight covers both the solute and its water.",
            [CHLOR_ALKALI, DRY_CHEMICAL_BASIS],
        ),
        (
            "bp-3643250abdbf0263",
            "clic-delivered-european-ferric-chloride",
            "ferric chloride, active mass in 40% solution",
            ("Iron (III) chloride, 40% in H2O, at plant", "CH"),
            0.4,
            "The reviewed Northern European wet flue-gas treatment inventories buy ferric chloride as active "
            "FeCl3 in a 40% solution. The exact Swiss inventory reports an active kilogram and includes the "
            "water for the solution. It represents a historical Swiss production mix using scrap iron and chlorine. "
            "Freight carries the full solution mass.",
            [
                "https://doi.org/10.1016/j.wasman.2021.04.046",
                "Althaus et al., Life Cycle Inventories of Chemicals, chapter 45, tables 45.2 and 45.7",
                DRY_CHEMICAL_BASIS,
            ],
        ),
    )
    for (
        rule_id,
        recipe_id,
        product,
        (producer, producer_location),
        concentration,
        scope,
        references,
    ) in chemical_markets:
        reason = (
            f"{scope} The helper buys native production once and uses the European Commission Joint Research "
            "Centre's road and rail scenario for delivery to the user."
        )
        evidence = [
            "UVEK 2025 chemical production and freight inventories",
            CHEMICAL_DELIVERY,
            *references,
        ]
        # JRC table 5, per declared kilogram of active substance.
        freight = (
            (
                "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
                100,
            ),
            ("Transport, freight, rail", 600),
        )
        reviews[rule_id] = {
            "target": {"recipe_ref": recipe_id},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": evidence,
            "recipe": {
                "name": f"{product.capitalize()}, delivered",
                "reference product": product,
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native(producer, producer_location, "kilogram"),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    *(
                        {
                            **_native(name, "RER", "ton kilometer"),
                            "type": "technosphere",
                            "amount": distance / (1000 * concentration),
                        }
                        for name, distance in freight
                    ),
                ],
                "rationale": reason,
                "evidence": evidence,
            },
        }

    european_caustic_soda = reviews["bp-298d4a1db293e750"]
    for rule_id in ("bp-c7663e128351eb8f", "bp-d7d358d48a007a28"):
        reviews[rule_id] = {
            **european_caustic_soda,
            "reason": (
                "The reviewed European EDTA disodium salt, forest-residue ethanol and incinerator carbon-capture "
                "inventories originally use a generic global caustic soda supply. Later ecoinvent releases split "
                "it into regional markets. Represent industrial procurement for these European scenarios with the "
                "existing UVEK delivered European caustic soda helper. Preserve the total active caustic soda mass, "
                "including the original EDTA batch basis. The helper carries 50% solution and uses European "
                "membrane-cell production and European road and rail freight. The original regional production "
                "and delivery mix is replaced by this procurement scenario."
            ),
            "evidence": [
                *european_caustic_soda["evidence"],
                ORGANIC_FLOW_BATTERIES,
                FOREST_RESIDUE_ETHANOL,
                INCINERATION_CAPTURE,
                "https://www.rsc.org/suppdata/d4/eb/d4eb00027g/d4eb00027g3.pdf",
            ],
        }

    reviews["bp-7694b6f0ead2001f"] = {
        "target": _native("Iron-nickel-chromium alloy, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed GENESIS auxiliary power units buy positive kilograms of generic iron-nickel-chromium "
            "alloy for manufacture. The source producers and native plant make this stock by electric-arc "
            "processing of iron scrap, ferrochromium and nickel. Use the native European plant-gate alloy. "
            "Retain the component's positive alloy demand and separate operations. The native charge, electricity, "
            "residue treatment and finished-alloy delivery boundary differ."
        ),
        "evidence": [
            "https://doi.org/10.1016/j.jclepro.2023.140314",
            "https://zenodo.org/records/8250228",
            "Exact UVEK 2025 iron-nickel-chromium alloy and read-only comparison of the active source producers",
        ],
    }

    reviews["bp-fb36b57c4751ac7d"] = {
        "target": _native("Wafer, fabricated, for integrated circuit, logic type, at plant", "GLO", "square meter"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The original SHIFT6m foregrounds use positive square metres of fabricated wafer in specifically named "
            "logic or memory integrated circuits. UVEK supplies the fabricated wafer at the plant gate and covers "
            "its substrate, wafer processing, utilities and residues. Apply the reviewed logic and memory endpoints "
            "to the corresponding foregrounds and keep the recorded area and separate package assembly. Use the "
            "native inventory's fabrication and waste treatment. Finished wafer delivery falls outside the native plant."
        ),
        "evidence": [
            "https://doi.org/10.54175/hsustain4010003",
            "https://doi.org/10.17632/w3gyzc4x5s.1",
            "Exact UVEK 2025 logic and memory fabricated wafer inventories and read-only source delivery sensitivity",
        ],
    }

    borate_acid_reason = (
        "The two Liaoning boric-acid inventories buy sulfuric acid on a pure-acid mass basis. The native "
        "European plant supplies the same acid and uses its own feedstocks and co-product allocation. A Dandong "
        "boric-acid plant reports purchased 92.5% acid delivered by road. A Chinese industrial inventory uses "
        "200 km for purchased sulfuric acid delivery. Use that regional road scenario for the full solution "
        "mass, with native European heavy diesel freight as a tanker proxy. The CLIC inventories give no "
        "specific supplier, route or delivery distance. Maintain the foreground acid demand and chemistry."
    )
    borate_acid_evidence = [
        "https://zenodo.org/records/15075067/files/B_LCIs_BW_Final_v1.xlsx",
        DANDONG_BORIC_ACID,
        CHINA_SULFURIC_ACID_FREIGHT,
        "UVEK 2025 European sulfuric acid and heavy diesel road freight inventories",
    ]
    reviews["bp-f538bbeedc48b671"] = {
        "target": {"recipe_ref": "cutoff-stock-25e08207ecf10a8e5a62"},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The exact ecoinvent 3.12 market passes through its allocated raw waste-oil stock. "
            "Reuse that production-only stock for the CLIC refinery, which tracks its road and sea "
            "freight, steam, acid and alkali separately. The public JRC waste-oil scenario also starts "
            "with recovered oil before transport and refining. Preserve the reported mass of raw oil "
            "and the foreground treatment and transport services."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (record 1590, raw oil purchase, separate freight and refining)",
            "https://doi.org/10.2790/658143 (JRC section 6.13 and Tables 157, 229 and 230)",
            "Exact ecoinvent 3.12 market reference and previously reviewed production-only waste-oil stock",
        ],
    }
    reviews["bp-6fb142ff07a96aed"] = {
        "target": _native("Sodium methoxide, at plant", "GLO", "kilogram"),
        "factor": 1,
        "reason": (
            "Reuse the native sodium methoxide for positive kilogram purchases in the two CLIC biodiesel "
            "and two electrolyte synthesis inventories. The biodiesel quantities match the JRC active catalyst "
            "coefficients. The electrolyte recipes name the same substance, and the BAT4EVER workbook records "
            "the same mass as the archive. Keep the substance mass and all separate solvent demands. The "
            "native plant supplies sodium methoxide allocated from joint borohydride production and ends at "
            "the plant gate. The global market also draws on dedicated production and includes final delivery."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (records 1157, 1597, 1602 and 3928)",
            "https://doi.org/10.2790/658143 (JRC Tables 158 and 223, active biodiesel catalyst coefficients)",
            "https://doi.org/10.1021/acssuschemeng.3c00141 (electrolyte precursor inventory)",
            "https://zenodo.org/records/12724733 (BAT4EVER workbook, 6.Electrolyte row 97)",
            "Exact ecoinvent 3.12 sodium methoxide market and UVEK 2025 sodium methoxide product references",
        ],
    }
    reviews["bp-7532c17fac15ff33"] = {
        "target": {"recipe_ref": "clic-sulfuric-acid-delivery-liaoning-borates"},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": borate_acid_reason,
        "evidence": borate_acid_evidence,
        "recipe": {
            "name": "Sulfuric acid, delivered to a Liaoning borate plant",
            "reference product": "sulfuric acid",
            "location": "CN",
            "unit": "kilogram",
            "inputs": [
                {
                    **_native("Sulphuric acid, liquid, at plant", "RER", "kilogram"),
                    "type": "technosphere",
                    "amount": 1,
                },
                {
                    **_native(
                        "Transport, freight, lorry, diesel, 40t gross weight, fleet average, long haul",
                        "RER",
                        "ton kilometer",
                    ),
                    "type": "technosphere",
                    "amount": 200 / (1000 * 0.925),
                },
            ],
            "rationale": borate_acid_reason,
            "evidence": borate_acid_evidence,
        },
    }

    acid_reason = (
        "Both references supply hydrochloric acid by kilogram of active HCl in a 30% aqueous solution. The native "
        "European production mix uses Mannheim and direct synthesis, with different treatment of industrial by-production. "
        "Use the European Product Environmental Footprint road, rail and barge scenario to deliver the full solution mass. "
        "This keeps the active chemical amount and includes the water once in transport. Exact grades, routes and shares vary."
    )
    european_factory_freight = (
        (
            "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
            130,
        ),
        ("Transport, freight, rail", 240),
        ("Transport, barge", 270),
    )

    incineration_study = "https://doi.org/10.1016/j.wasman.2021.04.046"
    incineration_bat = (
        "https://publications.jrc.ec.europa.eu/repository/bitstream/JRC118637/jrc118637_wi_bref_2019_published.pdf"
    )
    scrubbing_reagents = (
        (
            "bp-fa07d813e79d8e37",
            "clic-delivered-packed-hydrated-lime-for-incineration",
            "Hydrated lime for semi-dry scrubbing, delivered",
            "hydrated lime reagent, equivalent to 91% commercial product",
            "Lime, hydrated, packed, at plant",
            0.91 / 0.978,
            ((regional_lorry, 200),),
            (
                QUICKLIME_DELIVERY,
                "https://www.kfn.ch/en/lime/white-hydrated-lime/",
                "https://www.kfn.ch/fileadmin/Dateiliste/7_Downloads/Technische_Merkblaetter/nekapur2_F.pdf",
            ),
            "The semi-dry incineration foregrounds buy packed calcium hydroxide on a commercial-product mass "
            "basis. Use the native packed Swiss supply with the manufacturer's documented 97.8% grade as a "
            "proxy for the native product. Supply the same active calcium hydroxide per kilogram of the "
            "study's 91% reagent. Apply the representative central European road delivery to the supplied mass.",
        ),
        (
            "bp-9c5fc38656c5bb31",
            "clic-delivered-limestone-for-wet-incineration-scrubbing",
            "Ground limestone for wet scrubbing, delivered",
            "calcium carbonate reagent for wet scrubbing",
            "Limestone, milled, loose, at plant",
            1,
            european_factory_freight,
            (
                EUROPEAN_FREIGHT,
                "https://www.kfn.ch/fileadmin/Dateiliste/7_Downloads/Technische_Merkblaetter/nekafill15_E.pdf",
                "https://www.gr.ch/DE/institutionen/verwaltung/ekud/anu/ANU-Dokumente/ANU-402-13d_Abwasserreinigungsanlagen.pdf",
            ),
            "The wet incineration foregrounds buy a 95% calcium carbonate neutralising reagent. The cited "
            "Swiss mill supplies a fine 94.6% carbonate grade used in flue-gas treatment. Keep one kilogram "
            "of commercial dry ground mineral and use a European delivery scenario. The resulting model "
            "uses ground limestone production instead of precipitation. This approximation covers wet "
            "scrubbing only and retains the foreground's recorded scrubber operations and residues.",
        ),
    )
    for rule_id, recipe_id, name, product, producer, supply_mass, freight, references, reason in scrubbing_reagents:
        evidence = [incineration_study, incineration_bat, *references]
        reviews[rule_id] = {
            "target": {"recipe_ref": recipe_id},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": evidence,
            "recipe": {
                "name": name,
                "reference product": product,
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {**_native(producer, "CH", "kilogram"), "type": "technosphere", "amount": supply_mass},
                    *(
                        {
                            **_native(vehicle, "RER", "ton kilometer"),
                            "type": "technosphere",
                            "amount": supply_mass * distance / 1000,
                        }
                        for vehicle, distance in freight
                    ),
                ],
                "rationale": reason,
                "evidence": evidence,
            },
        }
    european_factory_markets = (
        (
            "bp-97562a7b00a80fa8",
            "clic-delivered-sbr-latex-binder",
            "styrene-butadiene latex, dry-solids equivalent",
            "Latex, at plant",
            0.46,
            "a European battery material factory",
            "The reviewed sodium-ion binder uses a dry-solids-equivalent proxy for emulsion-polymerised "
            "styrene-butadiene rubber. The native European latex plant and the source producer both use the "
            "APME styrene-butadiene dispersion model. Keep one nominal kilogram of that plant supply per "
            "kilogram of modelled dry solids. A commercial battery binder specifies 46 percent total solids. "
            "Use this concentration only to estimate the mass transported on the public European supplier-to-factory "
            "road, rail and barge scenario. The route and grade are proxies. Keep the foreground binder recipe "
            "and the separately modelled electrode mixing water.",
            (
                "https://zenodo.org/records/24278693 (record 1315, reviewed dry-solids-equivalent latex purchase)",
                "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx "
                "(inventory_chemical rows 59–65)",
                "https://www.synthomer.com/Media/tds/LITEX%20LB%20420.pdf (46 percent total solids)",
                "Read-only EF 3.1 screening of finished latex freight identified material effects in four categories.",
            ),
        ),
        (
            "bp-91b9cff76b3562bb",
            "clic-delivered-european-hydrochloric-acid",
            "hydrochloric acid, without water, in 30% solution state",
            "Hydrochloric acid, 30% in H2O, at plant",
            0.30,
            "a European customer",
            acid_reason,
            (UVEK_STEEL_INVENTORIES, HYDROCHLORIC_ACID_DELIVERY),
        ),
        (
            "bp-3e953694d9531d69",
            "clic-delivered-european-phenolic-resin",
            "phenolic resin",
            "Phenolic resin, at plant",
            1,
            "a European customer",
            "Both European producers supply a kilogram of phenol-formaldehyde resin. The native plant includes "
            "freight for its own inventory. Add the standard European supplier-to-factory road, rail and barge "
            "scenario for delivery of the finished resin. Processing energy, emissions and route assumptions differ.",
            (
                ORIGINAL_VEHICLE_WORKBOOKS,
                "https://epra.eu/en/phenolic-resin/background/",
            ),
        ),
        (
            "bp-94f9ffb79fa50fa3",
            "clic-delivered-european-ethylene-glycol",
            "ethylene glycol",
            "Ethylene glycol, at plant",
            1,
            "a European customer",
            "Both European inventories supply a kilogram of monoethylene glycol made by hydration of ethylene oxide. "
            "The native plant uses its own integrated petrochemical production and co-product allocation. "
            "Use the European supplier-to-factory road, rail and barge scenario for the finished product.",
            (ORIGINAL_VEHICLE_WORKBOOKS, EUROPEAN_GLYCOL_PRODUCTION),
        ),
        (
            "bp-327049f7209cfad5",
            "clic-delivered-european-diethylene-glycol",
            "diethylene glycol",
            "Diethylene glycol, at plant",
            1,
            "a European customer",
            "Both European inventories supply the diethylene glycol co-product of ethylene oxide hydration. "
            "Preserve the kilogram of diethylene glycol and use the European supplier-to-factory road, rail "
            "and inland-waterway scenario for finished-product delivery. Plant data, allocation and routes differ.",
            (EUROPEAN_GLYCOL_PRODUCTION,),
        ),
        (
            "bp-90d9ae3ee389f465",
            "clic-delivered-cast-iron-for-lorry-components",
            "cast iron",
            "Cast iron, at plant",
            1,
            "a European factory",
            "The reviewed gearbox, suspension and methanol construction inventories purchase cast iron by mass. "
            "Use European UVEK cast iron and the existing European supplier-to-factory road, rail and barge "
            "scenario. Preserve the material mass and separately modelled part fabrication. Energy, scrap mix "
            "and freight differ from the source global market.",
            (ORIGINAL_VEHICLE_WORKBOOKS, LORRY_ENGINE_STUDY, methanol_facility),
        ),
    )
    for (
        rule_id,
        recipe_id,
        product,
        plant,
        concentration,
        destination,
        reason,
        references,
    ) in european_factory_markets:
        evidence = [
            "Exact ecoinvent 3.12 and UVEK 2025 inventory comparison",
            *references,
            EUROPEAN_FREIGHT,
        ]
        reviews[rule_id] = {
            "target": {"recipe_ref": recipe_id},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": evidence,
            "recipe": {
                "name": f"{plant.removesuffix(', at plant')}, delivered to {destination}",
                "reference product": product,
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native(plant, "RER", "kilogram"),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    *(
                        {
                            **_native(name, "RER", "ton kilometer"),
                            "type": "technosphere",
                            "amount": distance / (1000 * concentration),
                        }
                        for name, distance in european_factory_freight
                    ),
                ],
                "rationale": reason,
                "evidence": evidence,
            },
        }
    reviews["bp-c63a1747fd444679"] = {
        "target": _native("Carboxymethyl cellulose, powder, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The sodium-ion binder uses dry carboxymethyl cellulose powder by kilogram. UVEK supplies the same "
            "powder, CAS 9000-11-7. The original binder workbook gives no specific grade, supplier or delivery "
            "route. Read-only screening found finished-market freight below five percent in all sixteen "
            "EF 3.1 categories. The native European plant uses legacy manufacturing data and ends at the "
            "factory gate. Preserve the dry powder amount and the separate styrene-butadiene and water inputs."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (record 1315)",
            "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx (inventory_chemical row 63)",
            "Exact UVEK 2025 powder, CAS 9000-11-7, and read-only source freight screening",
        ],
    }
    reviews["bp-f67674df84fdfefc"] = {
        "target": _native("xx Benzaldehyde, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The hard-carbon workbook purchases benzaldehyde as a reagent, separately from the petroleum pitch. "
            "The native European plant supplies benzaldehyde, CAS 100-52-7, from benzal chloride. It includes its "
            "own raw-material freight, stoichiometric model, literature energy and estimated process emissions. "
            "It ends at the factory gate. Read-only screening found finished-market freight below five percent "
            "in all sixteen EF 3.1 categories. Preserve the reagent mass and the separate pitch and acid purchases."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (record 1318)",
            "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx "
            "(inventory_chemical rows 15–16)",
            "Exact UVEK 2025 benzaldehyde, CAS 100-52-7, and read-only source freight screening",
        ],
    }
    fossil_road_fuels = (
        (
            "bp-565489cccf0b67ff",
            "Diesel, fossil, at regional storage",
            "Both activities deliver fossil road diesel by kilogram and include depot and retail distribution. "
            "The Swiss and EU road-fuel grades have the same sulfur limit. The native Swiss stock includes "
            "Swiss and other European refinery supply. Its crude mix, refinery allocation and distribution "
            "differ from the source European market. Keep the foreground fuel demand and its separate fossil "
            "tailpipe emissions.",
        ),
        (
            "bp-ec3106bc66684767",
            "Petrol, fossil, at regional storage",
            "Both activities deliver fossil road petrol by kilogram and include depot and retail distribution. "
            "The Swiss and EU road-fuel grades have the same sulfur limit. The native Swiss stock includes Swiss "
            "and other European refinery supply and fossil MTBE. Its additive mix, refinery allocation and "
            "distribution differ from the source European market. Keep the foreground fuel demand and its "
            "separate fossil tailpipe emissions.",
        ),
    )
    for rule_id, target, reason in fossil_road_fuels:
        reviews[rule_id] = {
            "target": _native(target, "CH", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": [
                "Exact ecoinvent 3.12 and UVEK 2025 inventory comparison",
                SWISS_ROAD_FUEL_SPECIFICATIONS,
                EUROPEAN_ROAD_FUEL_SPECIFICATIONS,
                UVEK_REFINERY_STUDY,
            ],
        }
    recipe_id = "clic-delivered-european-refrigerant-r134a"
    reason = (
        "The foreground buys R134a by kilogram for European passenger cars or buses and models its air releases "
        "separately. The source market buys virgin refrigerant and a reclaimed cut-off co-product. The recovered "
        "product carries no processing exchanges. Represent the virgin portion with native European R134a, apply "
        "the European Commission's one-percent reclaimed share of 2019 European supply, and transport the full "
        "supplied kilogram using the European supplier-to-factory scenario. The share is an all-use European "
        "estimate with incomplete 2019 reporting. Production mixes and freight differ from the global market."
    )
    evidence = [
        "Exact ecoinvent 3.12 and UVEK 2025 inventory comparison",
        EUROPEAN_F_GAS_EVALUATION,
        ROAD_INFRASTRUCTURE_STUDY,
        EUROPEAN_FREIGHT,
    ]
    reviews["bp-6e0cbc978287095d"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Refrigerant R134a, delivered to European passenger vehicles",
            "reference product": "tetrafluoroethane, R134a",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {
                    **_native("Refrigerant R134a, at plant", "RER", "kilogram"),
                    "type": "technosphere",
                    "amount": 0.99,
                },
                {
                    "recipe": "recovered-r134a-cutoff",
                    "amount": 0.01,
                    "zero_burden_supplier": {
                        "rule_id": "bp-124e980f40fa1d5f",
                        "source_profile": {
                            "family": "ecoinvent",
                            "version": "3.12",
                            "system_model": "cutoff",
                        },
                        "profile_review_sha256": "8b82fe8d77024b80f319a8374b42813b1689f4b58eb1e92878c1af5393aa02bb",
                    },
                },
                *(
                    {
                        **_native(name, "RER", "ton kilometer"),
                        "type": "technosphere",
                        "amount": distance / 1000,
                    }
                    for name, distance in european_factory_freight
                ),
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }
    recipe_id = "clic-road-construction-and-removal"
    reason = (
        "The passenger-car and bus inventories buy road provision and road operation separately. The source road "
        "includes construction, renewal and removal per metre-year. The native Road and Disposal, road inventories "
        "together cover those stages on the same basis. Keep the foreground road demand and its separate maintenance "
        "exchange. The native model uses Swiss network construction and European removal. It accounts for material "
        "recovery and disposal differently and leaves out expenditures for recycling excavated material."
    )
    evidence = [
        "Exact ecoinvent 3.12 and UVEK 2025 inventory comparison",
        ROAD_INFRASTRUCTURE_STUDY,
    ]
    reviews["bp-f3e2b8a4dc2df13f"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Road construction, renewal and removal for passenger vehicles",
            "reference product": "road",
            "location": "RER",
            "unit": "meter-year",
            "inputs": [
                {
                    **_native("Road", "CH", "meter-year"),
                    "type": "technosphere",
                    "amount": 1,
                },
                {
                    **_native("Disposal, road", "RER", "meter-year"),
                    "type": "technosphere",
                    "amount": 1,
                },
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }
    recipe_id = "clic-passenger-car-tyre-wear-chromium-iii"
    reason = (
        "The signed foreground exchange is one kilogram of passenger-car tyre abrasion. The native European "
        "inventory and the European source treatment use the same particle-size profile and comparable pollutant "
        "releases. Keep the native UVEK inventory and use chromium(III) in the three native compartments, preserving "
        "native chromium mass and uncertainty. The published wear study reports total chromium. Its oxidation "
        "state follows the source's documented modelling convention. Carbon reporting follows UVEK, and the "
        "rest-of-world source treatment has a different arsenic estimate."
    )
    evidence = [
        "UVEK 2025 European passenger-car tyre wear inventory",
        ROAD_WEAR_ORIGINAL_STUDY,
        "https://support.ecoinvent.org/hubfs/Change-Report-v3.9.pdf?hsLang=en",
        ROAD_INFRASTRUCTURE_STUDY,
    ]
    reviews["bp-a5a942eb1f77463a"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": -1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Tyre wear emissions, passenger car, chromium(III)",
            "reference product": "passenger-car tyre wear emissions treatment",
            "location": "RER",
            "unit": "kilogram",
            "inputs": json.loads(PASSENGER_CAR_TYRE_WEAR.read_bytes())["inputs"],
            "rationale": reason,
            "evidence": evidence,
        },
    }
    recipe_id = "clic-passenger-car-brake-wear-emep"
    reason = (
        "The signed exchange represents a kilogram of primary airborne passenger-car brake wear. The helper "
        "uses the public EMEP/EEA guidebook's non-overlapping particle classes and mean composition, including "
        "its antimony and carbon estimates. Published sulfur dioxide reporting is retained, and chromium uses "
        "the trivalent model convention. The measured particle composition varies with brake material. The "
        "guidebook does not establish chromium speciation or a common uncertainty distribution. Keep the "
        "original abrasion quantity and the separately modelled road and tyre wear."
    )
    evidence = [
        ROAD_WEAR_GUIDEBOOK,
        ROAD_WEAR_ORIGINAL_STUDY,
        "Exact ecoinvent 3.12 and UVEK 2025 inventory comparison",
    ]
    reviews["bp-c80ed69558d40dae"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": -1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Brake wear emissions, passenger car, EMEP composition",
            "reference product": "passenger-car brake wear emissions treatment",
            "location": "RER",
            "unit": "kilogram",
            "inputs": _passenger_brake_wear_inputs(),
            "rationale": reason,
            "evidence": evidence,
        },
    }
    reviews["bp-34ba86add143613d"] = {
        **reviews["bp-f3e2b8a4dc2df13f"],
        "reason": (
            "The reviewed Swiss two-wheeler inventories buy road construction per metre-year and contain "
            "no separate road removal. The exact Swiss source includes renewal and treatment of discarded "
            "road material. Reuse the native Swiss Road and European Disposal, road helper. It includes "
            "renewal, excavation and removal haulage, with different recycling and waste treatment "
            "conventions. Keep the recorded road length-time and independent road maintenance, where modelled."
        ),
        "evidence": [
            ROAD_INFRASTRUCTURE_STUDY,
            "Sacchi and Bauer (2023), section II.C.2, road demand",
            "Exact Swiss ecoinvent 3.12 and UVEK 2025 road inventories",
        ],
    }
    wear_use_evidence = [
        ROAD_INFRASTRUCTURE_STUDY,
        "Sacchi and Bauer (2023), table 16, passenger-car particle composition for cars and two-wheelers",
        "https://carculator.readthedocs.io/en/latest/modeling.html#abrasion-emissions",
    ]
    reviews["bp-eeab173462697d8e"] = {
        **reviews["bp-a5a942eb1f77463a"],
        "reason": (
            "The reviewed passenger-car and two-wheeler inventories use the European passenger-car "
            "tyre-wear profile for particle composition. Reuse the approved UVEK-based profile with "
            "chromium(III) in the original compartments. Preserve each foreground's own wear mass per "
            "vehicle-kilometre and convert negative wear mass to positive demand for treatment."
        ),
        "evidence": [*wear_use_evidence, ROAD_WEAR_ORIGINAL_STUDY, "Exact UVEK 2025 European tyre-wear inventory"],
    }
    reviews["bp-e4846f25fbe74153"] = {
        **reviews["bp-c80ed69558d40dae"],
        "reason": (
            "The reviewed passenger-car and two-wheeler inventories use the European passenger-car "
            "brake-wear profile for the composition of primary airborne brake wear. Reuse the approved "
            "public EMEP/EEA profile on the same mass basis. Preserve the caller's travel and brake-wear "
            "amounts and separate road and tyre wear. Convert negative wear mass to positive treatment demand."
        ),
        "evidence": [*wear_use_evidence, ROAD_WEAR_GUIDEBOOK, ROAD_WEAR_ORIGINAL_STUDY],
    }
    recipe_id = "clic-lorry-tyre-wear-chromium-iii"
    reason = (
        "The reviewed bus and lorry exchanges represent kilograms of heavy-vehicle tyre abrasion. The exact "
        "source and native UVEK profiles have the same pollutant quantities on this basis. Keep the native "
        "amounts and uncertainty and model chromium as chromium(III) in the original air, soil and groundwater "
        "compartments. The published composition evidence reports total chromium. The trivalent form follows "
        "the source inventory convention."
    )
    evidence = [
        "Exact ecoinvent 3.12 and UVEK 2025 European lorry tyre wear inventory comparison",
        ROAD_WEAR_GUIDEBOOK,
        "https://support.ecoinvent.org/hubfs/Change-Report-v3.9.pdf?hsLang=en",
    ]
    reviews["bp-ea86145d413de309"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": -1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Tyre wear emissions, lorry, chromium(III)",
            "reference product": "heavy-vehicle tyre wear emissions treatment",
            "location": "RER",
            "unit": "kilogram",
            "inputs": json.loads(LORRY_TYRE_WEAR.read_bytes())["inputs"],
            "rationale": reason,
            "evidence": evidence,
        },
    }
    recipe_id = "clic-lorry-brake-wear-emep"
    reason = (
        "The reviewed bus and lorry exchanges represent kilograms of primary airborne heavy-vehicle brake "
        "wear. Per kilogram, use the EMEP/EEA non-overlapping brake particle classes and published brake dust "
        "composition, plus the published sulfur dioxide reporting proxy. Keep the general-air compartment and "
        "the heavy-vehicle pollutant set. Chromium uses the trivalent inventory convention. Heavy-vehicle "
        "brake materials vary. The original foreground quantities retain each vehicle's mass and driving effects."
    )
    evidence = [
        ROAD_WEAR_GUIDEBOOK,
        ROAD_WEAR_ORIGINAL_STUDY,
        "Exact ecoinvent 3.12 and UVEK 2025 inventory comparison",
    ]
    reviews["bp-35217cf5e68b84a0"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": -1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Brake wear emissions, lorry, EMEP composition",
            "reference product": "heavy-vehicle brake wear emissions treatment",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {**exchange, "categories": ["air"]}
                for exchange in _passenger_brake_wear_inputs()
                if exchange["name"] not in ("Carbon", "Organic carbon", "Lithium I")
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }
    recipe_id = "clic-passenger-car-engine-at-factory-gate"
    reason = (
        "Both supply one kilogram of passenger-car combustion engine at the factory gate. The helper starts with "
        "the native Golf-based engine inventory. It removes whole-engine disposal and a separate rolling input "
        "already included in the low-alloy steel. It supplies assembly electricity from the native lorry-engine "
        "proxy and adds the combustion portion of native metalworking heat per kilogram of metal input. "
        "The European materials, utility models and factory assumptions represent a proxy for global production."
    )
    evidence = [
        "UVEK 2025 vehicle engine and metalworking inventories",
        PASSENGER_ENGINE_STUDY,
        LORRY_ENGINE_STUDY,
    ]
    reviews["bp-2ed6cc51f1fdfc80"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Internal combustion engine, passenger car, at factory gate",
            "reference product": "internal combustion engine, passenger car",
            "location": "RER",
            "unit": "kilogram",
            "inputs": json.loads(PASSENGER_ENGINE.read_bytes())["inputs"],
            "rationale": reason,
            "evidence": evidence,
        },
    }

    recipe_id = "clic-delivered-passenger-car-nmc622-battery"
    reason = (
        "The helper supplies a delivered kilogram of complete NMC622 passenger-car traction battery. The "
        "PSI vehicle model and native UVEK passenger cars use 60% cells and 40% balance of plant, including "
        "enclosure, controls, cooling and assembly. The delivered scenario uses PSI's China-to-Europe road "
        "and container route. It counts the matching top-level freight already present in both UVEK modules "
        "toward that route and adds the balance once. Upstream material freight remains included. The regional "
        "route and native manufacturing and utility models represent the reviewed European passenger-car uses."
    )
    evidence = [
        "UVEK 2025 NMC-622 cell, battery balance of plant, passenger car and freight inventories",
        MOBITOOL_BATTERY_INTEGRATION,
        VEHICLE_INVENTORY_STUDY,
    ]
    # PSI report I.C.10 and III.D.1, and the exact UVEK cell and BoP inventories.
    battery_road_km, battery_sea_km = 1_000, 15_900
    embedded_road_km, embedded_sea_km = 160, 4_900
    pack_components = (("Battery cell, NMC-622", 0.6), ("Battery BoP", 0.4))
    pack_freight = (
        (
            "Transport, freight, lorry, 16t-32t gross weight, fleet average",
            "RER",
            (battery_road_km - embedded_road_km) / 1_000,
        ),
        ("Transport, transoceanic container ship", "OCE", (battery_sea_km - embedded_sea_km) / 1_000),
    )
    reviews["bp-8c81d7f44cf4e235"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Battery, lithium-ion, NMC622, passenger car, delivered",
            "reference product": "battery, Li-ion, NMC622, rechargeable",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {
                    **_native(name, "GLO", "kilogram"),
                    "type": "technosphere",
                    "amount": amount,
                }
                for name, amount in pack_components
            ]
            + [
                {
                    **_native(name, location, "ton kilometer"),
                    "type": "technosphere",
                    "amount": amount,
                }
                for name, location, amount in pack_freight
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }

    lfp_pack_cell_share, lfp_pack_bop_share = 0.8, 0.2
    lfp_recipe_id = "clic-delivered-lfp-static-capacity-pack"
    lfp_reason = (
        "The static capacity mix requests a complete LFP pack with a nominal capacity of 116.8 Wh/kg. "
        "The native UVEK vehicle inventories use the PSI LFP design, with cells and battery balance of plant "
        "at 80 and 20 percent by mass and a nominal capacity of 120 Wh/kg. Preserve the archived pack kilograms "
        "and capacity allocation. The native cell and pack designs and utility use approximate the archived pack. "
        "Use PSI's China-to-Europe delivery scenario for the European and Swiss uses of this mix. "
        "Count finished freight already present in the native balance of plant toward the same route. "
        "Retain the separate spent-pack treatment recorded by CLIC."
    )
    lfp_evidence = [
        "https://zenodo.org/records/24278693 (record 3640, LFP capacity share and pack mass)",
        VEHICLE_INVENTORY_STUDY + " (PSI vehicle report, Table 19 and section I.C.10)",
        MOBITOOL_BATTERY_INTEGRATION,
        "Exact UVEK 2025 LFP cell, battery balance of plant, and medium and large LFP passenger cars",
    ]
    reviews["bp-4b5ffb9631a00fd6"] = {
        "target": {"recipe_ref": lfp_recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": lfp_reason,
        "evidence": lfp_evidence,
        "recipe": {
            "name": "Battery, lithium-ion, LFP, traction pack, delivered",
            "reference product": "battery, Li-ion, LFP, rechargeable",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {**_native(name, "GLO", "kilogram"), "type": "technosphere", "amount": amount}
                for name, amount in (("Battery cell, LFP", lfp_pack_cell_share), ("Battery BoP", lfp_pack_bop_share))
            ]
            + [
                {**_native(name, location, "ton kilometer"), "type": "technosphere", "amount": amount}
                for name, location, amount in (
                    (
                        "Transport, freight, lorry, 16t-32t gross weight, fleet average",
                        "RER",
                        (battery_road_km - lfp_pack_bop_share * embedded_road_km) / 1_000,
                    ),
                    (
                        "Transport, transoceanic container ship",
                        "OCE",
                        (battery_sea_km - lfp_pack_bop_share * embedded_sea_km) / 1_000,
                    ),
                )
            ],
            "rationale": lfp_reason,
            "evidence": lfp_evidence,
        },
    }

    # Worldsteel 2026, 2025 crude output and exports of ingots and semi-finished material.
    exported_share = 71.2 / 1848.9
    converter_share = 69.4 / (69.4 + 30.3)
    cast_steel_markets = (
        (
            "bp-9caeb1b3bd66b612",
            "steel, low-alloyed",
            "clic-delivered-cast-low-alloy-steel",
            (
                ("Steel, converter, low-alloyed, at plant", converter_share),
                ("Steel, electric, un- and low-alloyed, at plant", 1 - converter_share),
            ),
            12206,
            "Worldsteel's global oxygen and electric furnace shares approximate the grade's mix. The native electric "
            "route uses European scrap and electricity. The JRC hot-rolled coil import distance approximates the "
            "sea journey for the pre-rolling stock.",
        ),
        (
            "bp-4529f104ab14ba19",
            "steel, chromium steel 18/8",
            "clic-delivered-cast-chromium-steel-18-8",
            (("Steel, electric, chromium steel 18/8, at plant", 1),),
            18550,
            "The native electric furnace supplies the same 18/8 grade from European scrap and electricity. The JRC "
            "stainless steel import distance approximates the sea journey for the pre-rolling stock.",
        ),
    )
    for (
        rule_id,
        product,
        recipe_id,
        producers,
        ocean_distance,
        scope,
    ) in cast_steel_markets:
        reason = (
            f"Both markets supply a delivered kilogram of {product} before rolling. {scope} "
            "The European supplier-to-factory scenario provides road, rail and barge freight. The ocean allowance "
            "uses global semi-finished export tonnage divided by crude output as a proxy for the shipped share. "
            "Exports include overland trade and the scenario uses European import distances."
        )
        evidence = [
            "UVEK 2025 pre-rolling steel and freight inventories",
            WORLD_STEEL,
            EUROPEAN_FREIGHT,
            STEEL_DELIVERY,
        ]
        freight = (
            (
                "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
                "RER",
                130,
            ),
            ("Transport, freight, rail", "RER", 240),
            ("Transport, barge", "RER", 270),
            (
                "Transport, transoceanic freight ship",
                "OCE",
                exported_share * ocean_distance,
            ),
        )
        reviews[rule_id] = {
            "target": {"recipe_ref": recipe_id},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": evidence,
            "recipe": {
                "name": f"Cast {product}, delivered, public freight scenario",
                "reference product": product,
                "location": "GLO",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native(name, "RER", "kilogram"),
                        "type": "technosphere",
                        "amount": share,
                    }
                    for name, share in producers
                ]
                + [
                    {
                        **_native(name, location, "ton kilometer"),
                        "type": "technosphere",
                        "amount": distance / 1000,
                    }
                    for name, location, distance in freight
                ],
                "rationale": reason,
                "evidence": evidence,
            },
        }

    recipe_id = "clic-delivered-tin-plated-18-8-sheet"
    # Nominal 2 mm thickness and the manufacturer's density for grade 304 in kg/m³.
    stock_mass = 0.002 * 7900
    reason = (
        "The reviewed phone shielding model uses a delivered square metre of 2 mm tin-plated 18/8 chromium "
        "steel sheet. The helper uses one sheet area of native tin plating and calculates the bare sheet mass "
        "from the nominal thickness and published 304 steel density. The sheet inventory includes rolling. "
        "The public regional steel transport scenario represents delivery to the shielding supplier. "
        "The foreground retains its separate finished shielding transport. The native recycling, plant "
        "location and transport mix differ from the global market."
    )
    evidence = [
        "Exact UVEK 2025 uncoated 18/8 steel sheet, tin plating and freight inventories",
        "https://otke-cdn.outokumpu.com/-/media/files/products/core/outokumpu-core-range-datasheet.pdf"
        "?modified=20221122121748&revision=f7b9e135-3cda-4a66-a99c-cf9de462e819",
        EUROPEAN_FREIGHT,
        "https://doi.org/10.54175/hsustain4010003",
    ]
    freight = (
        (
            "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
            130,
        ),
        ("Transport, freight, rail", 240),
        ("Transport, barge", 270),
    )
    reviews["bp-d7e693a511856ab5"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Tin-plated 18/8 chromium steel sheet, 2 mm, delivered",
            "reference product": "tin plated chromium steel sheet, 2 mm",
            "location": "GLO",
            "unit": "square meter",
            "inputs": [
                {
                    **_native(
                        "Chromium steel sheet 18/8, recycling share 2000 (37% Rec.)",
                        "CH",
                        "kilogram",
                    ),
                    "type": "technosphere",
                    "amount": stock_mass,
                },
                {
                    **_native("Tin plating, pieces", "RER", "square meter"),
                    "type": "technosphere",
                    "amount": 1,
                },
            ]
            + [
                {
                    **_native(name, "RER", "ton kilometer"),
                    "type": "technosphere",
                    "amount": stock_mass * distance / 1000,
                }
                for name, distance in freight
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }

    recipe_id = "clic-asian-primary-aluminium-ingot"
    reason = (
        "The two reviewed battery collector inventories buy factory-gate primary aluminium ingot by mass. "
        "Use UVEK smelting and casting with the 2019 International Aluminium Institute Other Asia electricity "
        "mix for electrolysis. The reported region excludes China and the Gulf Cooperation Council. Native Indian "
        "hard-coal power and European reservoir hydropower represent the two generation technologies. "
        "Keep the native grid losses and casting electricity. Normalize the smelter freshwater amounts to "
        "cubic metres per kilogram and use the published global smelter scenario's inert waste amount. "
        "The remaining UVEK production, emissions, input freight and waste models use European assumptions. "
        "The foregrounds retain their ingot demand and separate foil manufacturing."
    )
    evidence = [
        "https://zenodo.org/records/24278693",
        "https://doi.org/10.1021/acs.est.8b05313",
        "https://international-aluminium.org/resources/2019-life-cycle-inventory-lci-data-and-environmental-metrics/",
        "https://www.niti.gov.in/node/2168",
        "https://www.dflca.ch/inventories/Hintergrund/Stolz_Frischknecht_2016-Oekobilanz-Aluminium-Bauprodukte_v1.0-Web.pdf",
        "https://nachhaltigwirtschaften.at/resources/iea_pdf/reports/iea_pvps_task12_report_2015_lca_of_future_pv_electricity_production.pdf",
        "Exact UVEK 2025 primary smelting, casting, generation and voltage transformation inventories",
    ]
    reviews["bp-cbe4882cc31a8fc2"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Primary aluminium ingot with Other Asia smelter electricity, at plant",
            "reference product": "aluminium, primary, ingot",
            "location": "IAI Area, Asia, without China and GCC",
            "unit": "kilogram",
            "inputs": json.loads(ASIAN_PRIMARY_ALUMINIUM_INGOT.read_bytes())["inputs"],
            "rationale": reason,
            "evidence": evidence,
        },
    }

    recipe_id = "clic-hot-rolling-with-global-electricity"
    reason = (
        "The source market supplies the service of hot rolling steel per kilogram, with the main steel feedstock "
        "supplied separately. The helper retains the native rolling plant, fuels, ancillary steel for losses, "
        "packaging, wastes and emissions. The native medium-voltage electricity requirement uses the UVEK global "
        "consumption mix for the worldwide service. The plant technology and heat use remain European proxies."
    )
    evidence = ["UVEK 2025 native steel hot rolling inventory and global medium-voltage consumption mix"]
    reviews["bp-994b29a3344cd4b0"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Hot rolling, steel, with global electricity",
            "reference product": "hot rolling, steel",
            "location": "GLO",
            "unit": "kilogram",
            "inputs": json.loads(HOT_ROLLING.read_bytes())["inputs"],
            "rationale": reason,
            "evidence": evidence,
        },
    }

    recipe_id = "trucks-312-delivered-138223cb80deb0c1"
    reason = (
        "Both inventories supply European polycarbonate granulate to a downstream user by kilogram. The helper "
        "buys the native European polycarbonate production once and adds the Joint Research Centre's European "
        "supplier-to-factory scenario for polymer granulate using native truck, rail and barge services. "
        "The production mix, freight distances, fleets and uncertainty follow the target model and public scenario."
    )
    evidence = [
        "UVEK 2025 European polycarbonate and freight inventories",
        POLYCARBONATE,
        POLYMER_DELIVERY,
    ]
    # JRC Plastics LCA method, section 4.4.7.4. Convert distance for one kilogram to tonne-kilometres.
    freight_by_km = (
        (
            "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
            130,
        ),
        ("Transport, freight, rail", 240),
        ("Transport, barge", 270),
    )
    reviews["bp-138223cb80deb0c1"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "reason": reason,
        "evidence": evidence,
        "replace_recipe": True,
        "recipe": {
            "name": "Polycarbonate granulate, delivered, European supplier-to-factory scenario",
            "reference product": "polycarbonate",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {
                    **_native("Polycarbonate, at plant", "RER", "kilogram"),
                    "type": "technosphere",
                    "amount": 1,
                },
                *(
                    {
                        **_native(name, "RER", "ton kilometer"),
                        "type": "technosphere",
                        "amount": distance / 1000,
                    }
                    for name, distance in freight_by_km
                ),
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }

    recipe_id = "clic-delivered-abs-granulate-europe"
    reason = (
        "The three lithium–sulfur battery busbars purchase generic ABS for insulation. The study uses a European "
        "production electricity scenario and gives no specific resin supplier. The helper links one kilogram of the "
        "native European ABS granulate and includes finished-resin delivery. It uses the JRC European ABS case "
        "study's domestic and imported shares and the corresponding truck, rail, barge and container freight. "
        "The native European resin inventory also represents imported resin production. Keep the foreground's "
        "material and facility demands separately."
    )
    evidence = [
        *LITHIUM_SULFUR_BUS_BARS,
        "JRC comparative plastics LCA case studies, section 10.4.2.4 and table 10.5",
        ABS_DELIVERY,
        POLYMER_DELIVERY,
        "UVEK 2025 European ABS and road, rail, inland waterway and container freight inventories",
    ]
    # JRC case study delivery assumptions per kilogram of ABS granulate.
    imported_share = 0.25
    domestic_share = 1 - imported_share
    freight = (
        (
            "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
            "RER",
            domestic_share * 130 + imported_share * 1000,
        ),
        ("Transport, freight, rail", "RER", domestic_share * 240),
        ("Transport, barge", "RER", domestic_share * 270),
        ("Transport, transoceanic container ship", "OCE", imported_share * 14964),
    )
    reviews["bp-e1c5c137f358792d"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "ABS granulate, delivered to a European factory",
            "reference product": "acrylonitrile-butadiene-styrene copolymer",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {
                    **_native("Acrylonitrile-butadiene-styrene copolymer, ABS, at plant", "RER", "kilogram"),
                    "type": "technosphere",
                    "amount": 1,
                },
                *(
                    {
                        **_native(name, region, "ton kilometer"),
                        "type": "technosphere",
                        "amount": distance / 1000,
                    }
                    for name, region, distance in freight
                ),
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }

    recipe_id = "clic-delivered-sorted-copper-scrap"
    reason = (
        "The bimetallic and copper busbars purchase sorted, pressed copper scrap as a positive material "
        "input alongside cathode copper and separate metalworking. Reuse the approved production-only "
        "cut-off stock to keep the scrap's allocated boundary. Add the supplier-to-factory road distance "
        "from the Altech copper pipe declaration, which reports a manufacturer's delivery distance for "
        "externally sourced copper scrap. Use the native European articulated lorry fleet in regional duty. "
        "This local European delivery represents the study's European scenario and replaces the global "
        "distribution mix. It adds no scrap refining or avoided metal production."
    )
    evidence = [
        *LITHIUM_SULFUR_BUS_BARS,
        "Published CLIC bimetallic and copper Li–S busbars in Zenodo 24278693",
        "Altech copper pipe environmental product declaration, A2 Table 4, supplier-specific activity data",
        COPPER_SCRAP_DELIVERY,
        COPPER_ENVIRONMENTAL_FOOTPRINT_RULES,
        "Exact UVEK 2025 European 40-tonne regional freight and reviewed copper cut-off stock",
    ]
    reviews["bp-cd8dc6a127ecae94"] = {
        "target": {"recipe_ref": recipe_id},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": reason,
        "evidence": evidence,
        "recipe": {
            "name": "Sorted, pressed copper scrap, delivered to a European factory",
            "reference product": "copper scrap, sorted, pressed",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {
                    "recipe": "cutoff-stock-f7f6921e17b3a8acac22",
                    "amount": 1,
                    "zero_burden_supplier": {
                        "rule_id": "bp-cd0e2e0252556e0e",
                        "source_profile": {
                            "family": "ecoinvent",
                            "version": "3.12",
                            "system_model": "cutoff",
                        },
                        "profile_review_sha256": "8867a1b7d8da2f70174785f15ec222bcd7db9927d198187e601bae845b5e48a7",
                    },
                },
                {
                    **_native(
                        "Transport, freight, lorry, diesel, 40t gross weight, fleet average, regional delivery",
                        "RER",
                        "ton kilometer",
                    ),
                    "type": "technosphere",
                    "amount": 43 / 1000,
                },
            ],
            "rationale": reason,
            "evidence": evidence,
        },
    }

    british_share = BRITISH_CONSUMPTION_SHARE / (1 - RUSSIAN_CONSUMPTION_SHARE)
    for rule_id, voltage in (
        ("bp-f5891204a3feaf32", "low"),
        ("bp-49b843b95c0c6223", "medium"),
        ("bp-aa17e516d5f814ea", "high"),
    ):
        recipe_id = f"clic-european-{voltage}-voltage-electricity"
        product = f"electricity, {voltage} voltage"
        evidence = [
            "UVEK 2025 RER, ENTSO-E and GB domestic consumption inventories",
            EUROPEAN_ELECTRICITY,
        ]
        reason = (
            f"Both supply delivered {voltage}-voltage electricity by kilowatt hour for European consumers. "
            "The helper combines the native ENTSO-E and Great Britain grids at the same voltage. The UVEK RER "
            "consumption weights are renormalized after removing the direct Russian grid contribution. "
            "Country coverage, generation vintages and the treatment of losses and distributed generation differ."
        )
        reviews[rule_id] = {
            "target": {"recipe_ref": recipe_id},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": evidence,
            "recipe": {
                "name": f"European {voltage}-voltage electricity, delivered, excluding Russian national grid",
                "reference product": product,
                "location": "RER",
                "unit": "kilowatt hour",
                "inputs": [
                    {
                        **_native(
                            f"Electricity, {voltage} voltage, at grid",
                            location,
                            "kilowatt hour",
                        ),
                        "type": "technosphere",
                        "amount": amount,
                    }
                    for location, amount in (
                        ("ENTSO-E", 1 - british_share),
                        ("GB", british_share),
                    )
                ],
                "rationale": reason,
                "evidence": evidence,
            },
        }
    reviews["bp-4389bb6ee9ab35e9"] = {
        "target": {"recipe_ref": "clic-european-medium-voltage-electricity"},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "Both deliver a kilowatt hour at medium voltage across Europe. The existing UVEK-based helper "
            "retains Great Britain and excludes direct Russian national supply. Its native ENTSO-E mix includes "
            "about two percent direct Swiss supply after weighting. That small geographic approximation and the "
            "different generation vintages, network losses and country coverage are retained."
        ),
        "evidence": reviews["bp-49b843b95c0c6223"]["evidence"],
    }
    reviews.update(
        {
            "bp-ed9567d915d3e1af": {
                "target": _native("Petroleum coke, at refinery", "RER", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The RAWCLIC calcined-coke inventory specifies uncalcined petroleum coke by mass as a carbon-bearing "
                    "feedstock and gives no narrower input grade. UVEK supplies unburned refinery petroleum coke on the "
                    "same mass basis. Keep the documented feedstock quantity, the foreground calcination and its other "
                    "exchanges. The European refinery inventory models its own crude supply and co-product allocation. "
                    "Its refinery-gate boundary omits the finished-coke freight in the original global market and the "
                    "foreground gives no particular delivery route. This proxy covers the generic feedstock in this "
                    "inventory. The separate graphite study specifies a selected anisotropic needle-coke precursor."
                ),
                "evidence": [
                    "https://zenodo.org/records/24278693",
                    "https://doi.org/10.1016/j.resconrec.2025.108709",
                    "https://zenodo.org/records/15075067/files/Graphite_LCIs_BW_Final_v1.xlsx",
                    UVEK_REFINERY_STUDY,
                    "UVEK 2025 European refinery-gate petroleum coke inventory",
                ],
            },
            "bp-a92eaaaf7a8ca28e": {
                "target": _native("Iron ore, 46% Fe, at mine", "GLO", "kilogram"),
                "factor": 1,
                "reason": (
                    "Both reviewed RAWCLIC concentration inventories use unbeneficiated 46% Fe ore by mass, "
                    "with concentration energy and tailings already in the foreground. The native global mine "
                    "supplies ore at the stated grade before enrichment. The FOEN inventory report describes "
                    "enrichment at the mine. Use the mine-gate ore for these concentration models without "
                    "assigning a separate market haul. The original global market includes delivery. The two "
                    "foregrounds specify no mine, separate delivery route or freight basis. Native mine operation "
                    "and dust estimates follow the UVEK model. Keep the recorded ore demand and concentration stage."
                ),
                "evidence": [
                    "https://zenodo.org/records/24278693",
                    "https://zenodo.org/records/15075067/files/Fe_LCIs_BW_Final_v1.xlsx",
                    UVEK_STEEL_INVENTORIES,
                    "UVEK 2025 global raw iron ore mining inventory",
                ],
            },
            "bp-0d8a6f1f99941aa5": {
                "target": _native("Hard coal supply mix", "CN", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "These Chinese graphite concentration and borate inventories use hard coal as thermal fuel and "
                    "record direct operation separately. The native Chinese supply mix includes domestic production, "
                    "imports, bulk transport, handling and losses up to regional supply. Keep the signed mass of "
                    "coal and the foreground combustion modelling. Trade years, coal mix, haul modes, storage "
                    "and loss assumptions differ. The FOEN/ZHAW supply model represents steam coal. The approval "
                    "covers the reviewed thermal uses. The Chinese iron pelletizing workbook also buys unburned coal "
                    "and records plant emissions. Chinese plant documentation shows kiln firing with pulverized coal."
                ),
                "evidence": [
                    "https://zenodo.org/records/24278693",
                    "https://doi.org/10.1016/j.jclepro.2022.130474",
                    "https://zenodo.org/records/15075067/files/B_LCIs_BW_Final_v1.xlsx",
                    "https://doi.org/10.1016/j.jclepro.2013.10.020",
                    DANDONG_BORIC_ACID,
                    SOLID_FOSSIL_FUELS,
                    "UVEK 2025 Chinese hard coal supply inventory",
                    RAWCLIC_IRON_WORKBOOK,
                    "RAWCLIC iron workbook, PR4_CrudeSteel_CN, pelletizing row 10",
                    CHINESE_PELLETIZING,
                ],
            },
            "bp-6e6dd9c98a58356d": {
                "target": _native("Limestone, crushed, washed", "CH", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The Liaoning borax route uses crushed washed limestone before calcination for process carbon "
                    "dioxide. The UVEK quarry prepares the same calcium-carbonate rock and documents its suitability "
                    "as kiln feed. Keep the recorded rock mass and the foreground's processing and emissions. "
                    "The native supply uses Swiss quarry power and equipment. Dandong documents limestone extraction "
                    "in the borate-producing region, and the foreground gives no specific quarry or trip. The "
                    "native quarry-gate proxy omits the market's finished-rock distribution."
                ),
                "evidence": [
                    RAWCLIC_BORON,
                    LIAONING_BORAX,
                    "https://www.kfn.ch/en/about-kfn/production/",
                    "https://files.dandong.gov.cn/files/ueditor/ZRZYJ/jsp/upload/file/20221226/1672017306717034756.pdf",
                    "UVEK 2025 Swiss crushed and washed limestone inventory",
                ],
            },
            "bp-e1e1fd1c04f327da": {
                "target": _native("Sodium carbonate from ammonium chloride production, at plant", "GLO", "kilogram"),
                "factor": 1,
                "reason": (
                    "The Liaoning borax route uses sodium carbonate in the carbon dioxide–soda process. The "
                    "Australian spodumene inventory uses it in wet ore concentration, where soda ash controls "
                    "flotation pH. The native solid sodium carbonate supplies the reagent in both aqueous "
                    "applications. Bulk density and granule grade do not determine its dissolved function. "
                    "Keep the sodium carbonate mass and the respective foreground chemistry. The native Hou "
                    "model includes ammonium chloride allocation and European inputs. Its factory-gate boundary "
                    "omits final densification and delivery from the original market. Neither inventory "
                    "specifies a soda-ash supplier or delivery route."
                ),
                "evidence": [
                    RAWCLIC_BORON,
                    LIAONING_BORAX,
                    "https://castjournals.cast.org.cn/joweb/yky/CN/1147999676000891435",
                    "https://www.solvay.com/en/brands/chemical-categories/soda-ash/applications",
                    "https://img2.gtimg.com/finance/hs/pdf/2014/04/26/63923719.PDF",
                    "https://www.epa.wa.gov.au/sites/default/files/Referral_Documentation/Appendix%20E%20-%20Material%20Characterisation%20Studies.pdf",
                    "https://doi.org/10.1016/j.mineng.2018.06.002",
                    "UVEK 2025 modified Solvay sodium carbonate inventory",
                ],
            },
            "bp-89484aa3a547e45c": {
                "target": _native("Transport, transoceanic freight ship", "OCE", "ton kilometer"),
                "factor": 1,
                "reason": (
                    "The reviewed CLIC uses specify transoceanic dry-bulk cargo carriage by tonne-kilometre. "
                    "The native UVEK freight ship is a dry-bulk carrier using heavy fuel oil and includes "
                    "vessel operation, vessel and port infrastructure, and end of life. It uses a larger "
                    "reference ship and its own load and emission assumptions. Keep the recorded tonne-kilometres "
                    "and the separately modelled road freight and onboard operations."
                ),
                "evidence": [
                    "https://zenodo.org/records/24278693",
                    "https://doi.org/10.1016/j.jclepro.2022.133309",
                    "https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Mobility/544-LCI-Water-Transport-Services-v2.0.pdf",
                ],
            },
            "bp-7002e6264367bba3": {
                "target": _native(
                    "Transport, freight, lorry, diesel, 26t gross weight, 2006, EURO-IV, regional delivery",
                    "RER",
                    "ton kilometer",
                ),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "These photovoltaic electrical installations specify European 16–32 tonne Euro IV lorry freight "
                    "alongside independent rail freight. The larger Swiss installation inventories use the documented "
                    "60 km scenario including disposal. The 3 kWp inventory records its own road freight demand. "
                    "Keep each recorded tonne-kilometre quantity and use the native Euro IV 26 tonne regional lorry "
                    "with its vehicle, fuel, road, wear, load and duty-cycle assumptions."
                ),
                "evidence": [
                    "https://zenodo.org/records/24278693",
                    "https://iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf",
                    PV_ELECTRICAL_INSTALLATIONS,
                    "https://clic.psi.ch/datasets/photovoltaics-electric-installation-for-3kwp-module-at-building/versions/1.0.0/",
                    "https://www.bafu.admin.ch/dam/it/sd-web/t4ePrWF0xz9r/BAFU20XY%20LCI%20Data%20Quality%20Requirements%20DQRv2.1%20.pdf",
                    "UVEK 2025 European 26 tonne Euro IV regional freight inventory",
                ],
            },
            "bp-79d515ca38792132": {
                "target": _native(
                    "Transport, freight, lorry, 3.5t gross weight, fleet average",
                    "RER",
                    "ton kilometer",
                ),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The reviewed Swiss photovoltaic construction inventories specify 100 km of light commercial "
                    "vehicle transport to site. Use the native 3.5 tonne freight fleet with Swiss fleet weights and "
                    "retain the published tonne-kilometres. It includes vehicle and road life cycles and diesel "
                    "operation. The original European supplier also represents petrol vehicles. Native loads and duty "
                    "cycles differ."
                ),
                "evidence": [
                    "https://zenodo.org/records/24278693",
                    PVPS_INVENTORIES,
                    PVPS_MOUNTING,
                    "https://www.bafu.admin.ch/dam/it/sd-web/t4ePrWF0xz9r/BAFU20XY%20LCI%20Data%20Quality%20Requirements%20DQRv2.1%20.pdf",
                    "UVEK 2025 3.5 tonne European freight fleet inventory with Swiss fleet weights",
                ],
            },
            "bp-dc7ba6c9f2564285": {
                "target": _native("Ethylene oxide, at plant", "RER", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The battery foreground uses one kilogram of ethylene oxide as its ideal addition-polymer mass basis. "
                    "Both suppliers provide ethylene oxide made by oxidation of ethylene. Keep its plant-gate chemical "
                    "function and the specified quantity. The foreground gives no monomer grade or sourcing requirement. Use "
                    "European plant production as a proxy for the source market and retain native utilities and carbon "
                    "dioxide modelling. This approval covers the feedstock only."
                ),
                "evidence": [
                    "https://zenodo.org/records/24278693",
                    "https://publications.jrc.ec.europa.eu/repository/bitstream/JRC109279/jrc109279_lvoc_bref2017%281%29.pdf",
                    "UVEK 2025 ethylene oxide production inventory",
                ],
            },
            "bp-808b2ad4fb7fd8be": {
                "target": _native("Stibnite ore, 70% stibnite, at mine", "CN", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The CLIC oxidation process already expresses the input as kilograms of concentrate at 70% stibnite. The "
                    "native Chinese mine gate includes mining and beneficiation and supplies that stated grade. Keep the "
                    "recorded concentrate demand. Freight remains in the separate delivered market. Mine operation, tailings "
                    "treatment and electricity follow the native model."
                ),
                "evidence": [
                    "https://zenodo.org/records/24278693",
                    "https://clic.psi.ch/datasets/diantimony-trioxide-production-stibnite-oxidation-and-revolatilisation/versions/1.0.0/",
                    "https://doi.org/10.1007/s11367-015-0999-z",
                    "UVEK 2025 Chinese beneficiated stibnite inventory",
                ],
            },
            "bp-76fe8c58029110f6": {
                "target": _native("Natural gas, low pressure, at consumer", "RoW", "megajoule"),
                "factor": 36,
                "clear_shared_loss": True,
                "reason": (
                    "Both syngas inventories explicitly use 36 MJ for each cubic metre of incoming gas. Preserve that "
                    "foreground energy basis in the native low-pressure gas supply at the consumer. Both provision services "
                    "include upstream gas and low-pressure distribution. Trade mix, leakage, infrastructure and pressure "
                    "reduction follow the native model. The gas remains an unburned feedstock."
                ),
                "evidence": [
                    "https://zenodo.org/records/24278693",
                    "https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf",
                    "UVEK 2025 rest-of-world low-pressure natural gas inventory",
                ],
            },
            "bp-638ccd91797ca3d4": {
                "target": _native("Lithium, at plant", "GLO", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The foil inventory purchases one kilogram of net lithium metal per kilogram of foil and returns offcuts "
                    "internally. Both suppliers produce lithium metal by lithium chloride electrolysis. Keep the net metal "
                    "demand and the separate rolling activity. The feedstock, electricity and joint-production allocation "
                    "follow the native plant model."
                ),
                "evidence": [
                    "https://zenodo.org/records/24278693",
                    "https://doi.org/10.1021/acssuschemeng.3c00141",
                    "UVEK 2025 lithium metal from lithium chloride electrolysis inventory",
                ],
            },
        }
    )
    lithium_oxygen_workbook = (
        "https://ars.els-cdn.com/content/image/1-s2.0-S095965262031386X-mmc2.docx (Wang et al., Tables S4, S7 and S8)"
    )
    genesis_battery_workbooks = "https://github.com/nilstho/pLCA_RegAC/tree/561c6a0 (assembled battery inventories)"
    for rule_id, name, region, unit, reason, evidence in (
        (
            "bp-b34986b27d859725",
            "xx Ethylene glycol dimethyl ether, at plant",
            "RER",
            "kilogram",
            "The cell study uses European ethylene glycol dimethyl ether as its tetraglyme solvent proxy. "
            "The aircraft workbook uses the same proxy for the electrolyte. Restore the documented monoglyme "
            "plant model at the recorded mass. The native product is the modelled proxy, and its boundary ends "
            "before the archived global market's finished-solvent distribution.",
            [lithium_oxygen_workbook, genesis_battery_workbooks, "https://doi.org/10.1016/j.jclepro.2020.121339"],
        ),
        (
            "bp-a25414f665167027",
            "Lithium, at plant",
            "GLO",
            "kilogram",
            "The protected anode and aircraft battery recipes specify elemental lithium by mass. The two "
            "SHIFT6m camera recipes use the same generic metal. Use native lithium metal from lithium chloride "
            "electrolysis and preserve the doses, with separate forming and treatment where specified. "
            "Production, allocation and electricity follow the native model. Separate finished-metal delivery "
            "was below five percent in each screened EF 3.1 category.",
            [lithium_oxygen_workbook, genesis_battery_workbooks, "https://data.mendeley.com/datasets/w3gyzc4x5s/1"],
        ),
        (
            "bp-a0e1fb8e9d6f6146",
            "Tetraethylorthosilicat",
            "RER",
            "kilogram",
            "The protected lithium anode recipe specifies tetraethyl orthosilicate for the protective film. "
            "The native plant supplies this precursor by mass. Retain the tetraethyl orthosilicate quantity, "
            "separate extrusion and surface processing, and the published foreground freight. The plant model "
            "uses its own precursor production route and ends before the background market's delivery.",
            [lithium_oxygen_workbook],
        ),
        (
            "bp-345cb199eea27b3e",
            "Lithium chloride, at plant",
            "GLO",
            "kilogram",
            "The cell and aircraft salt recipes buy lithium chloride as a precursor to lithium perchlorate. "
            "Wang et al. identify its provider as lithium chloride. The published masses give equal mole "
            "counts for lithium chloride and sodium perchlorate on the dry salt basis. The native process "
            "supplies lithium chloride by mass. Preserve the amounts and separate salt production. Native "
            "feedstocks and plant operation differ from the market mix. Finished lithium chloride delivery "
            "was below five percent in each screened EF 3.1 category.",
            [lithium_oxygen_workbook, genesis_battery_workbooks],
        ),
        (
            "bp-775f06316be9f220",
            "Sodium perchlorate, at plant",
            "GLO",
            "kilogram",
            "The cell and aircraft salt recipes specify dry sodium perchlorate as a precursor to lithium "
            "perchlorate. Use the native sodium perchlorate plant and preserve the mass. Its model uses its "
            "own feedstock and electricity and ends at the plant. Finished sodium perchlorate delivery was "
            "below five percent in each screened EF 3.1 category.",
            [lithium_oxygen_workbook, genesis_battery_workbooks],
        ),
        (
            "bp-8fa566fae67d3289",
            "xxx Electricity, high voltage, production UCTE, at grid",
            "UCTE",
            "kilowatt hour",
            "Wang et al. name the historical UCTE production mix delivered at high voltage for the salt "
            "inventory. The native UCTE reference includes that production mix, transmission and losses. "
            "Use its 2008 annual production mix at the archived kilowatt-hour amount, which already reflects "
            "the published energy conversion. This is the study's historical European grid assumption.",
            [lithium_oxygen_workbook, "UVEK 2025 historical UCTE production and high-voltage transmission"],
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, region, unit),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": [*evidence, "Exact ecoinvent 3.12 and native UVEK 2025 supplier references"],
        }
    separator_workbook = "https://doi.org/10.1021/es4037786.s002 (Li et al., Table S15)"
    reviews.update(
        {
            "bp-3d4f6646db9a7399": {
                "target": _native("Acetone, liquid, at plant", "RER", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The lithium-sulfur and lithium-ion separator inventories specify liquid acetone by mass. "
                    "Keep each study's solvent dose and separate releases using the native European acetone plant. "
                    "Its regional production and allocation model ends before finished-solvent delivery."
                ),
                "evidence": [
                    "https://doi.org/10.1021/acssuschemeng.4c01782.s001 (Wickerts et al., corrected Table S18)",
                    "https://ars.els-cdn.com/content/image/1-s2.0-S0921344921002287-mmc2.xlsx "
                    "(Crenna et al., separator input tables)",
                    "Exact ecoinvent 3.12 and native UVEK 2025 liquid acetone references",
                ],
            },
            "bp-14552642b34ae381": {
                "target": _native("Fleece, polyethylene, at plant", "RER", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The corrected Wickerts separator inventory purchases formed polyethylene fleece in addition "
                    "to its bulk resins. Use the native polyethylene fleece by mass. Its model includes substrate "
                    "and manufacturing, with European supply at the plant gate. Keep the independently specified "
                    "resin purchases and the original fleece mass."
                ),
                "evidence": [
                    "https://doi.org/10.1021/acssuschemeng.4c01782.s001 (Wickerts et al., corrected Table S18)",
                    "Exact ecoinvent 3.12 and native UVEK 2025 polyethylene fleece references",
                ],
            },
            "bp-72fb38e6bd3897dc": {
                "target": _native("Hexafluorethane, at plant", "GLO", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "Li et al. specify global plant-gate hexafluoroethane in the original separator inventory. "
                    "The related lithium-sulfur and lithium-ion separator recipes retain this named material by "
                    "mass. Use the native global plant and preserve the recorded doses. Its production and "
                    "coproduct allocation follow the native model, which ends before finished-product delivery."
                ),
                "evidence": [
                    separator_workbook,
                    "https://doi.org/10.1021/acssuschemeng.4c01782.s001 (Wickerts et al., corrected Table S18)",
                    "https://ars.els-cdn.com/content/image/1-s2.0-S0921344921002287-mmc2.xlsx "
                    "(Crenna et al., separator input tables)",
                    "Exact ecoinvent 3.12 and native UVEK 2025 hexafluoroethane references",
                ],
            },
            "bp-846abb13f3a26fe7": {
                "target": _native(
                    "Disposal, residues, shredder fraction from manual dismantling, in MSWI", "CH", "kilogram"
                ),
                "factor": -1,
                "reason": (
                    "The lithium-oxygen separator study uses the named Swiss municipal-incineration dataset as "
                    "its proxy for manufacturing residue. Restore that model for the recorded residue mass and "
                    "represent disposal as positive demand. The native model uses shredder residue composition "
                    "and stabilizes its treatment residues for landfill. The newer ecoinvent treatment includes "
                    "fly ash extraction and a separate material recovery path."
                ),
                "evidence": [
                    separator_workbook,
                    "https://clic.psi.ch/datasets/separator-manufacturing-for-li-o2-battery/versions/1.0.0/",
                    "Exact Swiss UVEK 2025 municipal-incineration inventory and ecoinvent 3.9–3.12 treatment route",
                ],
            },
        }
    )
    for rule_id in ("bp-500df45ef781bb58", "bp-d1fcee46665a3300"):
        reviews[rule_id] = {
            "target": _native("Phthalic anhydride, at plant", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The reviewed lithium-sulfur and lithium-ion separators specify phthalic anhydride by mass. "
                "The ecoinvent route splits the earlier purchase into two regional branches. Use the native "
                "European phthalic anhydride inventory for both branches and preserve their total mass. "
                "The historical separator model uses phthalic anhydride as a proxy for dibutyl phthalate. "
                "The native model uses European xylene and its own plant utilities. Its boundary ends before "
                "the markets' finished delivery."
            ),
            "evidence": [
                separator_workbook,
                "https://doi.org/10.1021/es903729a.s001 (Notter et al., separator inventory and proxy note)",
                "https://doi.org/10.1021/acssuschemeng.4c01782.s001 (Wickerts et al., corrected Table S18)",
                "https://ars.els-cdn.com/content/image/1-s2.0-S0921344921002287-mmc2.xlsx "
                "(Crenna et al., separator input tables)",
                "Exact ecoinvent 3.12 and native UVEK 2025 phthalic anhydride references",
            ],
        }
    home_storage_inventory = (
        "https://ars.els-cdn.com/content/image/1-s2.0-S0959652622024921-mmc1.docx "
        "(Jasper et al., charger, inverter and battery module inventories)"
    )
    reviews.update(
        {
            "bp-9631689d95e48031": {
                "target": _native("Capacitor, electrolyte type, > 2cm height, at plant", "GLO", "kilogram"),
                "factor": 1,
                "reason": (
                    "The home-storage charger, inverter and battery module inventories select the electrolytic "
                    "capacitor over two centimetres in height. The native global inventory covers the same "
                    "2–8 cm capacitor class by mass. Preserve the recorded mass and separate freight. The native "
                    "materials and production-effort models end at the plant gate."
                ),
                "evidence": [home_storage_inventory, UVEK_ICT_INVENTORIES],
            },
            "bp-6a28470ccbdeb181": {
                "target": _native(
                    "Printed wiring board, through-hole, lead-containing surface, at plant", "GLO", "square meter"
                ),
                "factor": 1,
                "reason": (
                    "The home-storage component inventories buy lead-finished through-hole printed wiring board "
                    "by area and count selected electronic components separately. The native inventory supplies "
                    "bare two-layer FR-4 board with the specified lead-containing finish for through-hole "
                    "mounting. Keep the board area and separate component demands and freight. The native model "
                    "ends at the plant gate."
                ),
                "evidence": [home_storage_inventory, UVEK_ICT_INVENTORIES],
            },
            "bp-f0e4cb1e4047a1ca": {
                "target": _native("Cable, data cable in infrastructure, at plant", "GLO", "meter"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The monitoring interface and SHIFT6m battery supplier specify the generic infrastructure "
                    "data cable by metre. Reuse the native finished data cable at its plant gate, preserving "
                    "the recorded length. UVEK uses its own metallic and fibre cable mix. Keep the separate "
                    "sensor cable and separately modelled freight. The link does not model additional generic "
                    "market delivery to the purchaser."
                ),
                "evidence": [
                    "https://doi.org/10.1021/acs.est.8b02073 (supporting information, Table S25)",
                    "https://doi.org/10.17632/w3gyzc4x5s.1 (SHIFT6m battery supplier)",
                    UVEK_ICT_INVENTORIES,
                ],
            },
            "bp-9a89a1def5ba6bba": {
                "new_source": {
                    "name": "market for cable, unspecified",
                    "reference product": "cable, unspecified",
                    "location": "GLO",
                    "unit": "kilogram",
                },
                "target": _native("Cable, three-conductor cable, at plant", "GLO", "meter"),
                "factor": 1 / 1.04,
                "reason": (
                    "The home-storage component inventories specify generic cable by mass and give no "
                    "conductor gauge or connector specification. Use native low-voltage copper cable with "
                    "polyethylene insulation as a manufacturing proxy. Its reference weighs 1.04 kg per metre. "
                    "Convert the recorded cable mass using that native mass per metre and keep the separate "
                    "freight. The proxy uses different conductor and insulation proportions and describes "
                    "production at the plant gate."
                ),
                "evidence": [home_storage_inventory, UVEK_ICT_INVENTORIES, "UVEK 2025 cable reference mass per metre"],
            },
        }
    )
    for rule_id, name, unit, reason in (
        (
            "bp-caa0d550d47e54ec",
            "Inductor, ring core choke type, at plant",
            "kilogram",
            "The home-storage charger and inverter specify ring-core choke inductors by mass. The native model "
            "supplies the same component class with its own core materials, wire and production effort. Keep the "
            "reported mass and the separate other-inductor and freight demands.",
        ),
        (
            "bp-14d8fca280d9c0bb",
            "Capacitor, film, through-hole mounting, at plant",
            "kilogram",
            "The charger and inverter specify through-hole film capacitors separately from their electrolytic "
            "capacitors. The native model supplies this film capacitor class at the plant gate. Keep the reported "
            "mass and separate board, electrolytic capacitor and freight demands.",
        ),
        (
            "bp-6616982eceb98971",
            "Fan, at plant",
            "kilogram",
            "The charger and inverter use a desktop power-supply fan as their cooling-fan proxy. The native fan "
            "models the same desktop component class by mass. Retain the reported fan mass and the separate "
            "transport exchanges. The plant model uses its own materials and manufacturing boundary.",
        ),
        (
            "bp-6fd62020eca3508d",
            "Switch, toggle type, at plant",
            "kilogram",
            "The home-storage system controller uses the toggle switch reference by mass. The native supplier "
            "models the same switch class including the contacts and housing. Preserve the reported mass. "
            "The native inventory uses its own component materials and ends at the plant gate.",
        ),
        (
            "bp-306e342d86e38934",
            "Power supply unit, at plant",
            "unit",
            "The home-storage system controller uses a desktop computer power supply unit as its proxy. The "
            "native model supplies a whole desktop power converter with its board, case, fan and connections. "
            "Keep the recorded fraction of a unit. The native design and plant-gate boundary differ from "
            "the delivered market.",
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, "GLO", unit),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": [home_storage_inventory, UVEK_ICT_INVENTORIES],
        }
    dac_polypropylene = {
        "target": _native("Polypropylene, granulate, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The capture air contact module specifies generic polypropylene granulate from a global market. "
            "The ecoinvent release chain splits that purchase into seven regional suppliers for the same resin. "
            "Use the native European polypropylene granulate and preserve the original total resin mass. "
            "This supplies resin at the plant gate. Regional production mixes and finished-resin delivery in the "
            "source markets differ. The construction inventory specifies no particular producer, resin grade or "
            "delivery route. The Pelamis cubicle also uses generic polypropylene by mass. It provides no "
            "specific grade or resin supplier. Combine the regional successors in the same native resin supply "
            "and retain the total mass."
        ),
        "evidence": [
            *dac_construction_evidence,
            "https://plasticseurope.org/sustainability/circularity/life-cycle-thinking/eco-profiles-set/",
            "Exact ecoinvent 3.12 polypropylene markets and UVEK 2025 European polypropylene granulate inventory",
            PELAMIS_COATING_INVENTORY,
        ],
    }
    for rule_id in (
        "bp-2e95468160171f94",
        "bp-28feeb139604cb8e",
        "bp-441edc9ec2eb8247",
        "bp-5cefe08656dc1f08",
        "bp-c7a321dfc3d7235c",
        "bp-509f9817c34db38d",
        "bp-35a32a80b9b0f7f2",
    ):
        reviews[rule_id] = dac_polypropylene
    reviews["bp-28feeb139604cb8e"] = {
        **dac_polypropylene,
        "reason": (
            dac_polypropylene["reason"]
            + " The BAT4EVER charger workbook likewise specifies generic global polypropylene granulate. "
            "The CLIC version uses the rest-of-world link for that same material. The European production "
            "inventory supplies a kilogram of this bulk resin. Keep the charger bill of materials and its "
            "published loss allowance. The regional plant-gate model uses its own feedstock sourcing and "
            "omits the generic finished-resin distribution."
        ),
        "evidence": [*dac_polypropylene["evidence"], "https://zenodo.org/records/12724732"],
    }
    storage_polyethylene = {
        "target": _native("Polyethylene, LDPE, granulate, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The storage scenarios specify low-density polyethylene for compressor and pipeline construction. "
            "Use the same native European LDPE stock as the UVEK storage inventory. Earlier global purchases "
            "split across several regional sources during ecoinvent migration. Keep their combined polymer mass "
            "and the separately inventoried construction freight. The native granulate uses European feedstock "
            "supply and production, and omits generic finished-resin distribution."
        ),
        "evidence": [CO2_STORAGE_STUDY, *CO2_STORAGE_INVENTORIES, EPOXY_PROFILE],
    }
    for rule_id in (
        "bp-34edf668d9203c6d",
        "bp-a4bc31958488c3a2",
        "bp-c0d7c6c294f74d24",
        "bp-dc15e7975dcb2364",
        "bp-e6c0494c59f30a9a",
    ):
        reviews[rule_id] = storage_polyethylene
    for rule_id, target, location, unit, factor, reason, evidence in (
        (
            "bp-1386bf062baff22f",
            "Packaging, corrugated board, mixed fibre, single wall, at plant",
            "RER",
            "kilogram",
            1,
            "The published PV inventories specify mixed-fibre single-wall corrugated board as packaging. "
            "Use the native packaging inventory made from that grade and preserve the recorded packaging mass "
            "and separate freight. It includes box conversion. The successor market includes a broader box mix "
            "and delivery of finished boxes, whereas the study specifies supply at the plant.",
            (PVPS_INVENTORIES, PVPS_MOUNTING),
        ),
        (
            "bp-f81d1bb7e5bd73d9",
            "Disposal, packaging cardboard, 19.6% water, to municipal incineration",
            "CH",
            "kilogram",
            -1,
            "The published PV mounting and inverter inventories send packaging cardboard to Swiss municipal "
            "incineration and explicitly name the native treatment reference. The ecoinvent route migrates to a "
            "fly-ash extraction variant. UVEK applies its own moisture, combustion and ash treatment models. "
            "Retain the published wet waste mass and convert the signed output to positive disposal demand.",
            (PVPS_INVENTORIES, PVPS_MOUNTING),
        ),
        (
            "bp-692c847ae507b0de",
            "Disposal, building, polyethylene/polypropylene products, to final disposal",
            "CH",
            "kilogram",
            -1,
            "The published PV mounting inventories explicitly select this Swiss final-disposal service for PE "
            "and PP parts. Source and native reference documentation define the kilogram as discarded PE/PP "
            "product before treatment. The moisture assumptions of the downstream treatment exchanges differ. "
            "The native wrapper includes the waste journey and municipal incineration. Preserve the discarded "
            "product mass and express it as a positive disposal demand.",
            (PVPS_INVENTORIES, PVPS_MOUNTING, "https://www.doka.ch/13_V_building_material_disposal.pdf"),
        ),
        (
            "bp-f0e5477f0ab1a422",
            "Folding boxboard, FBB, at plant",
            "RER",
            "kilogram",
            1,
            "The four published inverter inventories explicitly specify plant-gate folding boxboard as a "
            "packaging material. Their adapted market link supplies a converted carton. Restore the original "
            "board grade and plant boundary for these uses, retaining the kilograms of packaging and the "
            "inverters' reported freight and disposal exchanges.",
            (PVPS_INVENTORIES,),
        ),
        (
            "bp-e3fed10e5cfb35ce",
            "Treatment, sewage, unpolluted, to wastewater treatment, class 3",
            "CH",
            "cubic meter",
            -1,
            "The reviewed inverter, CdTe laminate, emulsion polymerisation and polyvinylbutyral inventories "
            "explicitly select unpolluted wastewater treatment in a Swiss class 3 plant. The native service "
            "includes a shared sewer network. The reviewed inventories model no separate sewer construction. "
            "Preserve the wastewater volume as positive treatment demand.",
            (PVPS_INVENTORIES, PVPS_CELL_INFRASTRUCTURE_AND_PASTE, "Jungbluth et al. (2012), tables 15.15 and 15.20"),
        ),
        (
            "bp-10fe25549a9e81db",
            "Tin, at regional storage",
            "RER",
            "kilogram",
            1,
            "The reviewed PV inverters, laminates and panels specify generic tin at European regional "
            "storage. The adapted ecoinvent link uses a refined-tin plant with a specific smelting route. "
            "The native supplier restores the study's metal and regional storage boundary. Its smelter and "
            "freight models differ and the native record reports substantial inventory uncertainty. "
            "Preserve each tin demand as recorded, including the separately reported uses in tandem panels.",
            (PVPS_INVENTORIES,),
        ),
        (
            "bp-2a2c48b3e3925513",
            "Transistor, SMD type, surface mounting, at plant",
            "GLO",
            "kilogram",
            1,
            "The published inverter inventories distinguish the surface-mounted transistor from the unspecified "
            "transistor. The native supplier is the specified SMD type by mass. It returns to the study's "
            "plant-gate boundary. The generic successor market adds inbound road and rail for finished "
            "components. The study accounts for freight separately and keeps the two transistor types separate.",
            (PVPS_INVENTORIES, UVEK_ICT_INVENTORIES),
        ),
        (
            "bp-c9306b1b2db40dd6",
            "Capacitor, electrolyte type, > 2cm height, at plant",
            "GLO",
            "kilogram",
            1,
            "The inverter inventories specify plant-gate electrolytic capacitors over 2 cm high separately "
            "from smaller components. Use the native 2–8 cm product identified by the study. Native materials "
            "and production energy have their own vintage and supply mix. Preserve the mass of each size class.",
            (PVPS_INVENTORIES, UVEK_ICT_INVENTORIES),
        ),
    ):
        reviews[rule_id] = {
            "target": _native(target, location, unit),
            "factor": factor,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": [*evidence, "Exact UVEK 2025 supplier and CLIC archive 24278693"],
        }

    for rule_id in ("bp-f9e1a731d4292455", "bp-7b1b827b1f323dc2", "bp-ad645069e9f31caa"):
        reviews[rule_id] = {
            "target": _native("Polyurethane, flexible foam, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published integrated slanted-roof inventory uses generic flexible polyurethane foam by "
                "mass. The ecoinvent route expands the older input by chemistry and density. The native "
                "supplier restores the specified flexible foam production stage with its TDI and polyol "
                "formulation. The foreground gives no required density, specific chemistry or foam volume. "
                "Preserve the combined kilograms and the separate freight and other mounting materials."
            ),
            "evidence": [PVPS_INVENTORIES, PVPS_MOUNTING, "Exact UVEK 2025 flexible polyurethane foam inventory"],
        }
    reviews["bp-a5b388c79ed5bcac"] = {
        "target": _native("Water, ultrapure, at plant", "GLO", "kilogram"),
        "factor": 1,
        "reason": (
            "The reviewed CLIC chemical and metal inventories use ultrapure water as a positive process material. "
            "The BAT4EVER lithium acetate workbook calculates the same water dose in all three scenarios and "
            "changes the background location for the high case. The two OLED chemical recipes buy water before "
            "the device fabrication stage. The blast-furnace and tungsten carbide workbooks list a separate "
            "ultrapure water purchase with the other plant commodities. Use the native ultrapure water plant "
            "per kilogram for these generic material demands and retain any separate water and utilities. "
            "UVEK uses its own deionisation infrastructure and European electricity proxy, with lower "
            "electricity and a simpler treatment model than the source market's producer. Specific "
            "purification systems and geographically disaggregated board manufacturing need separate review."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (records 3836, 4055, 4059, 4582 and 4983)",
            "https://zenodo.org/records/12724733 (0.Precursors, water dose rows 22, 393 and 418)",
            "https://zenodo.org/records/15075067/files/Fe_LCIs_BW_Final_v1.xlsx (PR3_Steel_CN_Shandong row 37)",
            "https://zenodo.org/records/15075067/files/W_LCIs_BW_Final_v2.xlsx (PR1_WC_CN row 60)",
            "Exact ecoinvent 3.12 and UVEK 2025 ultrapure water references and production scopes checked read-only.",
        ],
    }
    reviews["bp-501714855d082f7e"] = {
        "target": _native("Sodium sulphate, powder, production mix, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The BAT4EVER baseline and low nickel acetate scenarios model a co-product credit for dry sodium "
            "sulfate. Their workbook identifies the by-product and uses the molecular mass of Na2SO4. "
            "Use the European UVEK powder mix as the displaced supply, including both Mannheim process "
            "production and natural extraction. Both references count kilograms of dry salt, so the original "
            "negative amount is preserved. The UVEK model uses its own allocation, process inputs and "
            "production shares and ends before final delivery. The omitted delivery is material in some "
            "impact categories. The high scenario refers to a different regional market."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (records 3824 and 3843, negative sodium sulfate by-product)",
            "https://zenodo.org/records/12724733 (0.Precursors rows 118 and 549)",
            "Exact ecoinvent 3.12 European anhydrous sulfate and UVEK 2025 dry European mix checked read-only.",
            "Read-only EF 3.1 screen of market delivery and UVEK alternatives.",
        ],
    }
    reviews["bp-13fe1162d0e820bf"] = {
        "target": _native("Acetic acid, 98% in H2O, at plant", "RER", "kilogram"),
        "factor": 1,
        "reason": (
            "The reviewed BAT4EVER acetate syntheses count active acetic acid from the molecular mass of the "
            "reagent. The original workbook names the water-free basis in the 98% commercial solution. The "
            "archived ecoinvent 3.12 market link keeps that basis and the native European carbonylation inventory "
            "also counts active kilograms. Preserve the recorded mass and separate inputs. The native supply "
            "uses European plant-gate production in place of the global mix and finished acid distribution. "
            "The distribution difference is material for marine and terrestrial eutrophication and land use "
            "in the supplier screen. The acetate scenario variants record the same acid input."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (BAT4EVER acetate synthesis exchanges)",
            "https://zenodo.org/records/12724733 (0.Precursors, active acid rows 21, 138, 163, 188, 392, 417, 522, 572)",
            SWISS_CHEMICAL_INVENTORIES,
            "Exact ecoinvent 3.12 cut-off and UVEK 2025 suppliers checked read-only, including EF 3.1 delivery screening.",
        ],
    }
    for rule_id in ("bp-1001fdf1a6a2bcf1", "bp-389dc186ea4ec558"):
        reviews[rule_id] = {
            "target": _native("Acetic acid, 98% in H2O, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The published silicon wafer and polyvinylfluoride dispersion inventories specify acetic acid "
                "at the plant in its commercial 98% grade. The original documentation defines the reference "
                "kilogram by moles of active acid. Both later methanol-carbonylation variants count active "
                "mass. Use the native European methanol-carbonylation inventory, which has different process "
                "energy and by-product handling. Preserve total acid kilograms and separate foreground water."
            ),
            "evidence": [PVPS_INVENTORIES, PVPS_FLUOROPOLYMERS, SWISS_CHEMICAL_INVENTORIES],
        }
    for rule_id, target, location, factor, reason, evidence in (
        (
            "bp-a3cee31e768c9cf2",
            "Solar glass, low-iron, at regional storage",
            "RER",
            1,
            "The reviewed PV laminates and panels use the original low-iron solar glass proxy at regional "
            "storage. UVEK includes its distribution scenario and estimates low-iron glass with uncoated "
            "flat glass and adjusted raw material transport. This restores the study's glass proxy and its "
            "supply boundary. The native import mix is an approximation and no optical performance adjustment "
            "is needed for the recorded kilograms.",
            (PVPS_INVENTORIES, PVPS_FLUOROPOLYMERS),
        ),
        (
            "bp-7274189a0c647a23",
            "Diode, unspecified, at plant",
            "GLO",
            1,
            "The reviewed PV laminates and panels specify a generic diode at the plant. The tandem panel "
            "identifies a bypass diode. The archived LED successor alone does not represent this use. Restore "
            "the generic diode proxy specified by the study. The native portfolio includes ordinary diodes "
            "and LEDs as a modelling average. Preserve the specified diode mass and separate transport.",
            (PVPS_INVENTORIES, UVEK_ICT_INVENTORIES),
        ),
        (
            "bp-58ec471826046b03",
            "Disposal, polyvinylfluoride, 0.2% water, to municipal incineration",
            "CH",
            -1,
            "The original PV inventories specify incineration of polyvinylfluoride film using the exact native "
            "Swiss treatment. The ecoinvent successor models fly-ash extraction and a different treatment of "
            "the resulting residues. The study specifies municipal incineration of this polymer without a "
            "separate ash-recovery requirement. Preserve the waste mass as positive treatment demand.",
            (PVPS_INVENTORIES, PVPS_FLUOROPOLYMERS),
        ),
        (
            "bp-011b0c14ef8a369d",
            "Titanium dioxide, production mix, at plant",
            "RER",
            1,
            "The published PVF film inventory specifies European titanium dioxide production at the plant "
            "and lists its own freight. The native production mix includes the sulfate and chloride routes "
            "with its own equal-share production assumptions. Restore this pigment proxy by kilogram. The "
            "later ecoinvent market includes a different production mix and extra finished-product delivery.",
            (PVPS_FLUOROPOLYMERS,),
        ),
    ):
        reviews[rule_id] = {
            "target": _native(target, location, "kilogram"),
            "factor": factor,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": [*evidence, "Exact UVEK 2025 supplier and CLIC archive 24278693"],
        }

    reviews["bp-c97e0ad679099caa"] = {
        "target": _native("Titanium dioxide, production mix, at plant", "RER", "kilogram"),
        "factor": 1,
        "reason": (
            "The SHIFT6m surface-mount capacitor files specify European bulk titanium dioxide. Both "
            "recorded branches supply the same material. UVEK table 8.4-17 uses its European plant-gate "
            "production mix for the same application. Keep the combined mass. The native sulfate and "
            "chloride production mix uses its own shares and ends before finished-material delivery."
        ),
        "evidence": [
            "https://data.mendeley.com/datasets/w3gyzc4x5s/1",
            "https://doi.org/10.54175/hsustain4010003",
            "UVEK ICT inventories, table 8.4-17",
            UVEK_ICT_INVENTORIES,
        ],
    }

    manganese_basis_evidence = [
        "https://zenodo.org/records/12724733 (BAT4EVER workbook, 0.Precursors, rows 150–164)",
        "https://pubchem.ncbi.nlm.nih.gov/compound/73965 (manganese hydroxide)",
        "https://pubchem.ncbi.nlm.nih.gov/compound/10154174 (manganese sesquioxide)",
        "Exact UVEK 2025 Chinese manganese sesquioxide plant inventory",
    ]
    manganese_source_fraction = 54.938 / 88.953
    manganese_target_fraction = 2 * 54.938 / 157.874
    reviews["bp-12872d805d95ab97"] = {
        "target": _native("Manganese oxide (Mn2O3), at plant", "CN", "kilogram"),
        "factor": manganese_source_fraction / manganese_target_fraction,
        "clear_shared_loss": True,
        "mass_basis": {
            "quantity": "contained manganese represented by the archived reagent proxy",
            "source_mass_fraction": manganese_source_fraction,
            "target_mass_fraction": manganese_target_fraction,
            "evidence": manganese_basis_evidence,
        },
        "reason": (
            "The BAT4EVER acetate workbook models manganese hydroxide as the reacting reagent and uses a "
            "manganese dioxide inventory proxy. Its formula and molar mass confirm the hydroxide dose basis. "
            "Use native manganese sesquioxide as the background production proxy for the same contained manganese. "
            "The sesquioxide has a different oxidation state and Chinese production assumptions. The foreground "
            "still models the hydroxide reaction and keeps the recorded acid, water and utilities. The native "
            "supplier ends at the factory gate. This scope covers the workbook's proxy use."
        ),
        "evidence": manganese_basis_evidence,
    }

    tantalum_capacitor_evidence = [
        "https://data.mendeley.com/datasets/w3gyzc4x5s/1",
        "Hischier et al., Life Cycle Inventories of Electric and Electronic Equipment, Tables 6.7 and 6.11",
        "UVEK ICT inventories, Table 8.4-19",
        UVEK_ICT_INVENTORIES,
    ]
    for rule_id, name, location, reason in (
        (
            "bp-82ca8cadae025cdb",
            "Epoxy resin, liquid, at plant",
            "RER",
            "The six reviewed SHIFT6m tantalum capacitor models buy generic liquid epoxy by mass. "
            "The published UVEK capacitor model uses the European plant-gate resin for the same purpose. "
            "Keep the combined resin mass and the separate fabrication and capacitor transport. "
            "UVEK uses its own resin production estimate and ends before finished-resin delivery.",
        ),
        (
            "bp-3373d44a210b5187",
            "Pig iron, at plant",
            "GLO",
            "The reviewed capacitor models use pig iron as the inventory proxy for iron in the component. "
            "The UVEK through-hole capacitor uses global plant-gate pig iron for the same input. "
            "Keep the mass across both regional branches. UVEK uses its own blast-furnace production, "
            "ore freight and allocation, up to the point of production.",
        ),
        (
            "bp-6853e731d5c35586",
            "Pig iron, at plant",
            "GLO",
            "Both archived pig-iron branches represent the iron content in the same capacitor models. "
            "Use the global plant-gate blast-furnace proxy specified in the UVEK capacitor recipe. "
            "Preserve both original quantities and the separate component delivery. The native supplier "
            "ends before shipment of finished pig iron.",
        ),
        (
            "bp-9cd16b2738739a5e",
            "Manganese, at regional storage",
            "RER",
            "The original tantalum capacitor model uses the contained metal as its proxy for manganese dioxide. "
            "UVEK uses the same metallic manganese proxy in its through-hole capacitor recipe. "
            "The older supplier is intended for specialty manganese applications and uses rough European "
            "primary metal estimates. Keep the reported metal mass without converting it to oxide mass.",
        ),
        (
            "bp-b71da2d46fa8d8de",
            "Tantalum, powder, capacitor-grade, at regional storage",
            "GLO",
            "The original and native capacitor recipes use capacitor-grade tantalum powder. "
            "The native global regional-storage inventory supplies the same grade for portable electronics "
            "and represents primary production from tantalite and pegmatite ore. The production route, feedstock "
            "mix and transport assumptions differ. Keep the powder mass and separate capacitor fabrication. "
            "The three reviewed rare-earth calcium reduction inventories also model their tantalum vessel with "
            "this powder grade as bulk material. Preserve that mass and keep vessel forming as a separate "
            "operation. The native link provides no finished crucible or verified lifetime.",
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, location, "kilogram"),
            "factor": 1,
            "reason": reason,
            "evidence": tantalum_capacitor_evidence,
        }
    reviews["bp-3373d44a210b5187"]["retired_recipe"] = "trucks-312-delivered-3373d44a210b5187"

    for rule_id, name, unit, reason, supporting_source in (
        *(
            (
                rule_id,
                "Hard coal coke, at plant",
                "megajoule",
                "The four original metallurgical-silicon inventories request solid hard-coal coke as a carbon "
                "reductant on an energy basis. Later ecoinvent versions divide the generic coke link by market. "
                "The native hard-coal coke plant restores the original technology and preserves total megajoules "
                "of unburned material. Production, allocation and finished-coke delivery differ from the "
                "successor markets. The foreground retains its furnace emissions and separate petroleum coke.",
                UVEK_STEEL_INVENTORIES,
            )
            for rule_id in ("bp-529dc0b438712e04", "bp-22b9b77eb907753e")
        ),
        (
            "bp-9914e977f4d6e7d2",
            "Graphite, at plant",
            "kilogram",
            "The original silicon models use milled graphite as a mass proxy for their electrode input. Their "
            "published UVEK counterparts use the same plant-gate graphite proxy. The native inventory does "
            "not include an explicit graphite resource withdrawal. The mapping restores the study's proxy "
            "and retains the electrode demand without assuming a separate graphitisation process.",
            PVPS_UPDATED,
        ),
        (
            "bp-8bd0de0ccb4876c7",
            "Petroleum coke, at refinery",
            "kilogram",
            "The original silicon inventories use refinery-gate petroleum coke as a separate solid reductant. "
            "The native refinery produces that material by kilogram and represents a European refinery mix "
            "with its own coproduct allocation. The foreground retains its separate hard-coal coke, "
            "process emissions and all recorded reductant quantities.",
            UVEK_REFINERY_STUDY,
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, "RER", unit),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": [
                PVPS_INVENTORIES,
                PVPS_UPDATED,
                supporting_source,
                "Published UVEK 2025 metallurgical-silicon counterparts in CLIC archive 24278693",
            ],
        }

    reviews["bp-949eece289308a22"] = {
        "target": _native("Electricity, at cogen 1MWe lean burn, allocation exergy", "RER", "kilowatt hour"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The European polysilicon study specifies electricity from a natural-gas lean-burn cogeneration unit "
            "rated at 1 MW electrical, with exergy allocation. The native European inventory restores the named "
            "generator and measures electricity at the plant in kilowatt hours. Gas supply and operating data "
            "differ. The separate regional grid and heat demands stay with their original functions."
        ),
        "evidence": [
            PVPS_INVENTORIES,
            "https://esu-services.ch/fileadmin/download/dones-2003-Ecoinvent_2000_PSI_Final_Report_to_BFE.pdf",
            "Exact UVEK 2025 European lean-burn generator and CLIC archive 24278693, original Table 7",
        ],
    }
    reviews["bp-33cdedc674c8f78b"] = {
        "target": _native("Helium, at plant", "GLO", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "Table 10 specifies plant-gate helium as an inert gas for multicrystalline silicon casting and "
            "accounts for transport separately. The native global plant supplies helium from natural-gas "
            "separation by kilogram. The source market adds customer delivery and uses a different production "
            "mix. The native plant includes upstream freight and restores the study's gate, leaving the "
            "foreground freight and helium demand intact."
        ),
        "evidence": [PVPS_INVENTORIES, "Exact UVEK 2025 helium inventory and CLIC archive 24278693, original Table 10"],
    }
    reviews["bp-a8fd6844bc744f35"] = {
        "target": _native(
            "Disposal, waste, Si waferprod., inorg, 9.4% water, to residual material landfill", "CH", "kilogram"
        ),
        "factor": -1,
        "clear_shared_loss": True,
        "reason": (
            "The Czochralski silicon, crystalline-silicon cell and CIS laminate inventories specify the original "
            "Swiss residual-material landfill for inorganic wafer-production waste. The native treatment accepts "
            "that same waste category by wet "
            "kilogram and restores the original model with 9.4 percent water. The successor uses a broader "
            "regional landfill scenario with different composition and emissions. The foreground keeps its "
            "municipal wastewater treatment separately, and the negative waste flow becomes positive disposal demand."
        ),
        "evidence": [
            PVPS_INVENTORIES,
            "https://www.doka.ch/13_V_building_material_disposal.pdf",
            "Exact UVEK 2025 wafer-production waste inventory and CLIC archive 24278693, Tables 9, 16, 17 and 27",
        ],
    }

    reviews["bp-63feb1a58a3e75b7"] = {
        "target": _native("Acrylic binder, 34% in H2O, at plant", "RER", "kilogram"),
        "factor": 0.54,
        "reason": (
            "The CLIC Chinese wafer fabrication inventory records the whole acrylic dispersion at 54 percent solids. "
            "The native counterpart uses the European acrylic binder supplier on an active-mass basis. Convert "
            "each kilogram of dispersion to 0.54 kilograms of active binder. The native production and water "
            "accounting differ and its plant gate omits final distribution."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC wafer fabrication, record 335)",
            "UVEK 2025 Single-Si wafer, photovoltaics, at plant, CN and its acrylic binder supplier",
            ACRYLIC_BINDER_WET_BASIS,
            ACRYLIC_BINDER_DRY_BASIS,
        ],
    }

    reviews["bp-3061ee8db0089307"] = {
        "target": _native("Disposal, expanded polystyrene, 5% water, to municipal incineration", "CH", "kilogram"),
        "factor": -1,
        "reason": (
            "The wafer-cleaning inventory sends its discarded expanded polystyrene packaging to municipal "
            "incineration. The discarded mass matches the incoming foam slab. Use the native Swiss service "
            "for expanded polystyrene at the treatment gate. The original and native references count "
            "as-discarded kilograms. The native service uses its own moisture, energy and residue treatment "
            "assumptions. Preserve the discarded mass and convert it to positive treatment demand."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC wafer cleaning, record 338)",
            "Exact ecoinvent 3.12 and UVEK 2025 polystyrene foam and municipal incineration inventories",
        ],
    }
    reviews["bp-a565c3865fb33f66"] = {
        "target": _native("EUR-flat pallet", "RER", "unit"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The perovskite module wrapper specifies a European flat pallet for packaging by item. The "
            "native inventory supplies the same pallet by item. The source market adds final distribution "
            "and the native production assumptions differ. Preserve the pallet fraction and the separate "
            "corrugated box without imposing another reuse or lifetime factor."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC photovoltaic panel installation, record 351)",
            "Exact ecoinvent 3.12 and UVEK 2025 European flat pallet reference flows",
        ],
    }

    for rule_id, name, location, unit, factor, reason, evidence in (
        (
            "bp-4b5463088eceb034",
            "Acrylic binder, 34% in H2O, at plant",
            "RER",
            "kilogram",
            0.54,
            "The original wafer inventories select the European plant-gate acrylic binder. The later ecoinvent "
            "supplier counts the entire dispersion with 54 percent binder by mass. The native inventory and the "
            "earlier ecoinvent supplier count active binder. Keep the binder solids from the wet demand. The "
            "native production estimates and water accounting follow the original study's supplier.",
            [PVPS_INVENTORIES, EC_VERSION_39, ACRYLIC_BINDER_WET_BASIS, ACRYLIC_BINDER_DRY_BASIS],
        ),
        (
            "bp-1bfce495104ca961",
            "Chemicals organic, at plant",
            "GLO",
            "kilogram",
            1,
            "The CdTe laminate, metallization paste and emulsion polymerisation models name the native "
            "plant-gate organic chemicals proxy for unspecified auxiliaries or an organic carrier. Restore "
            "that proxy by kilogram. Its basket averages twenty high-volume organic chemicals. The later "
            "ecoinvent proxy uses a different set of basic precursors and materials. The original aggregate "
            "exchanges specify no individual chemical or concentration. Pallas et al. use the same generic "
            "organic production category as the published burden proxy for their separately identified "
            "diethyl zinc input to MOVPE. Keep the proxy mass and the generic chemical basket.",
            [
                PVPS_INVENTORIES,
                PVPS_CELL_INFRASTRUCTURE_AND_PASTE,
                "IEA PVPS 2020, Table 26a, Jungbluth et al. 2012, Table 7.7, and the published UVEK 2025 paste models",
                "Jungbluth et al. (2012), table 15.15, organic auxiliaries for emulsion polymerisation",
                PALLAS_NANOWIRE_STUDY,
            ],
        ),
        (
            "bp-e1f8de5b5a35b0d1",
            "Silver, at regional storage",
            "RER",
            "kilogram",
            1,
            "The front and back silver metallization pastes specify silver from European regional storage "
            "as the metal input. The native regional mix restores the study's supply by kilogram. The "
            "upstream mining, secondary refining and freight shares differ from the later global market. "
            "The link keeps the paste formulation and its own delivery legs.",
            [
                PVPS_CELL_INFRASTRUCTURE_AND_PASTE,
                "https://clic.psi.ch/datasets/metallization-paste-production-front-side-photovoltaic-supply-chain/",
                "https://clic.psi.ch/datasets/metallization-paste-production-back-side-photovoltaic-supply-chain/",
            ],
        ),
        (
            "bp-bbcbc1adafb9d5eb",
            "Brick, at plant",
            "RER",
            "kilogram",
            1,
            "The original photovoltaic cell factory specifies a standard fired clay brick by mass. The "
            "native European brick plant restores the supplier named in the study. Its kiln fuel mix and "
            "production assumptions differ. The factory keeps its reported construction freight and "
            "separate end-of-life brick sorting.",
            [
                PVPS_CELL_INFRASTRUCTURE_AND_PASTE,
                "https://clic.psi.ch/datasets/photovoltaic-cell-factory-construction-photovoltaic-supply-chain/",
                "Jungbluth et al. 2012, Table 7.6, and the UVEK 2025 fired clay brick inventory",
            ],
        ),
        (
            "bp-1824e49db175bc6e",
            "Disposal, building, reinforcement steel, to sorting plant",
            "CH",
            "kilogram",
            -1,
            "The photovoltaic cell factory inventories explicitly use Swiss construction-waste sorting for "
            "reinforcement steel. The native inventory restores the named operation and includes transport to "
            "the sorting plant. The factory's separate freight serves the construction inputs. Convert the "
            "signed waste mass to positive sorting demand and retain the separate brick and concrete treatment.",
            [
                PVPS_CELL_INFRASTRUCTURE_AND_PASTE,
                "https://clic.psi.ch/datasets/photovoltaic-cell-factory-construction-photovoltaic-supply-chain/",
                "Jungbluth et al. 2012, Table 7.6, and the UVEK 2025 reinforcement-steel sorting inventory",
            ],
        ),
        (
            "bp-1dcdeeb013b32a77",
            "Chemicals inorganic, at plant",
            "GLO",
            "kilogram",
            1,
            "The CdTe laminate models name the original native proxy for unspecified inorganic manufacturing "
            "auxiliaries. Preserve the mass assigned to that group of chemicals and restore the original "
            "plant-gate average. Its ammonium salt components use a nitrogen basis, which changes the "
            "relative coverage of the proxy compared with the later ecoinvent average. The foreground "
            "still records named reagents separately.",
            [PVPS_INVENTORIES, "IEA PVPS 2020, Table 26, and the UVEK 2025 generic inorganic chemicals inventory"],
        ),
        (
            "bp-ebd7c279dbf36002",
            "Cadmium sulphide, semiconductor-grade, at plant",
            "US",
            "kilogram",
            1,
            "The Series 4 CdTe laminate models specify semiconductor-grade CdS by mass. The native US "
            "inventory supplies high-purity cadmium sulphide suitable for thin-film solar cells. It includes "
            "production from its cadmium precursor and retains the study's separate cadmium telluride and "
            "foreground emissions.",
            [PVPS_INVENTORIES, "IEA PVPS 2020, Table 26, and the UVEK 2025 semiconductor-grade CdS inventory"],
        ),
        (
            "bp-4b44c923668b502f",
            "xx Heat, natural gas, at boiler modulating >100kW",
            "RER",
            "megajoule",
            1,
            "The US CdTe laminate inventories link to useful heat from a European modulating natural-gas "
            "boiler above 100 kW as a proxy. The UVEK useful-heat inventory includes combustion in the same "
            "capacity class and converts fuel energy to heat with its own efficiency. Preserve the declared "
            "megajoules of useful heat and the foreground's separate electricity demand.",
            [
                PVPS_INVENTORIES,
                "https://clic.psi.ch/datasets/photovoltaic-laminate-cdte-first-solar-series-6-at-plant/versions/1.0.2/",
                "UVEK 2025 European modulating boiler and useful heat inventories",
            ],
        ),
        (
            "bp-514e743104a28b8f",
            "Phosphoryl chloride, at plant",
            "RER",
            "kilogram",
            1,
            "The crystalline-silicon cell models specify POCl3 as a diffusion reagent by mass. Both production "
            "inventories make phosphoryl chloride by oxidation of phosphorus trichloride. Restore the named "
            "European plant-gate supplier. The native feedstock transport and plant energy estimates differ.",
            [PVPS_INVENTORIES, "IEA PVPS 2020, Tables 16–17, and the UVEK 2025 phosphoryl chloride inventory"],
        ),
        (
            "bp-e3a420c9df6e4b09",
            "Refrigerant R134a, at plant",
            "RER",
            "kilogram",
            1,
            "The crystalline-silicon cell models specify virgin R134a at the European plant. The native "
            "supplier represents the same fluorochemical and manufacturing stage by mass. Production emissions "
            "of the refrigerant and intermediate gases differ. The link restores the named supplier without "
            "changing any foreground refrigerant demand or release.",
            [PVPS_INVENTORIES, "IEA PVPS 2020, Tables 16–17, and the UVEK 2025 R134a production mix"],
        ),
        (
            "bp-6afde20af2d21a7d",
            "Treatment, PV cell production effluent, to wastewater treatment, class 3",
            "CH",
            "cubic meter",
            -1,
            "The crystalline-silicon cell models explicitly request Swiss class 3 municipal treatment of "
            "photovoltaic cell effluent. The native service includes a municipal sewer grid. These foregrounds "
            "have no separate sewer input. The native plant has its own wastewater composition, sludge and "
            "operating assumptions. Convert the signed effluent volume to positive treatment demand.",
            [
                PVPS_INVENTORIES,
                "https://www.doka.ch/13_IV_WastewaterTreatment.pdf",
                "IEA PVPS 2020, Tables 16–17, CLIC archive 24278693, and the UVEK 2025 PV effluent inventory",
            ],
        ),
        (
            "bp-995a85c7009a9601",
            "Calcium chloride, CaCl2, at regional storage",
            "CH",
            "kilogram",
            1,
            "The multicrystalline cell models specify solid calcium chloride by mass at regional storage. "
            "The native Swiss store supplies the named salt from European Solvay plants with bulk road and rail "
            "delivery. The producer mix, allocation and distribution differ from the ecoinvent European market. "
            "The original calcium chloride demand and the foreground freight remain recorded separately.",
            [
                PVPS_INVENTORIES,
                PVPS_UPDATED,
                "https://ecoquery.ecoinvent.org/3.11/EN15804/dataset/18965",
                "Published CLIC multicrystalline cell inventories and the UVEK 2025 calcium chloride store",
            ],
        ),
        (
            "bp-afbae319611f36db",
            "Phosphoric acid, fertiliser grade, 70% in H2O, at plant",
            "GLO",
            "kilogram",
            1,
            "The multicrystalline cell models specify the native plant-gate dihydrate-process acid mix. "
            "The acid is supplied commercially in solution and the reference kilogram counts active H3PO4. "
            "The later ecoinvent market counts active acid and includes delivery. Restore the specified native "
            "plant-gate supply and preserve the foreground freight. Production geography and estimates differ.",
            [
                PVPS_INVENTORIES,
                PVPS_UPDATED,
                SWISS_CHEMICAL_INVENTORIES,
                "Althaus et al. 2007, section 63.5 and Table 63.9, and CLIC archive 24278693",
            ],
        ),
        (
            "bp-737435bee6abb0c8",
            "Ammonium sulphate, as N, at regional storehouse",
            "RER",
            "kilogram",
            1,
            "The four archived multicrystalline cell exchanges retain the study's dose in kilograms of "
            "nitrogen in ammonium sulphate under a supplier measured in kilograms of the whole salt. "
            "The published UVEK counterparts confirm the nitrogen amount and the exact regional store. "
            "Restore the documented foreground quantity basis and keep the recorded nitrogen dose. "
            "The native store uses its own production allocation and delivery scenario.",
            [
                PVPS_INVENTORIES,
                PVPS_UPDATED,
                EC_VERSION_37,
                "Published CLIC multicrystalline inventories and UVEK counterparts in archive 24278693",
            ],
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, location, unit),
            "factor": factor,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": evidence,
        }

    chlorine_cell_capacity = (("membrane", 669), ("diaphragm", 127), ("mercury", 172))
    # Euro Chlor reports installed capacity in tenths of a percent.
    covered_capacity = sum(capacity for _, capacity in chlorine_cell_capacity)
    liquid_chlorine_recipe = "clic-liquid-chlorine-europe-2016"
    chlorine_reason = (
        "The reviewed European bromine and iodine inventories use a kilogram of liquid chlorine at the plant "
        "as an oxidation reagent. The native liquid chlorine inventory is based on a mainly mercury-cell mix. "
        "Use Euro Chlor's 2016 installed capacities as a proxy for the study period's production shares, "
        "normalised across the three electrolysis technologies available in UVEK. Retain UVEK's liquefaction "
        "electricity and associated waste heat. The resulting plant-gate supplier has no finished chlorine "
        "distribution. Actual supplier shares, plant vintage and coproduct allocation may differ."
    )
    chlorine_evidence = [
        PVPS_INVENTORIES,
        "CLIC published bromine and iodine inventories in Zenodo archive 24278693",
        CHLOR_ALKALI_CAPACITY,
        CHLOR_ALKALI_BREF,
        "UVEK 2025 European liquid chlorine and individual chlor-alkali production inventories",
    ]
    reviews["bp-953aa38e10c2ba69"] = {
        "target": {"recipe_ref": liquid_chlorine_recipe},
        "factor": 1,
        "reason": chlorine_reason,
        "evidence": chlorine_evidence,
        "recipe": {
            "name": "Chlorine, liquid, at plant, European 2016 capacity mix",
            "reference product": "chlorine, liquid",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {
                    **_native(f"Chlorine, gaseous, {cell} cell, at plant", "RER", "kilogram"),
                    "type": "technosphere",
                    "amount": capacity / covered_capacity,
                }
                for cell, capacity in chlorine_cell_capacity
            ]
            + [
                {
                    **_native("Electricity, medium voltage, production ENTSO-E, at grid", "ENTSO-E", "kilowatt hour"),
                    "type": "technosphere",
                    "amount": 0.07,
                },
                {
                    "name": "Heat, waste",
                    "categories": ["air", "urban air close to ground"],
                    "unit": "megajoule",
                    "type": "biosphere",
                    "amount": 0.252,
                },
            ],
            "rationale": chlorine_reason,
            "evidence": chlorine_evidence,
        },
    }
    reviews["bp-3080b1f0605165b9"] = {
        "target": {"recipe_ref": liquid_chlorine_recipe},
        "recipe": reviews["bp-953aa38e10c2ba69"]["recipe"],
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "Use the existing European liquid chlorine model for the named bulk purchases in power plants, "
            "chemical production and aluminium refining. Preserve each positive kilogram of liquefied chlorine. "
            "The native process coefficients and the 2016 capacity mix represent production and liquefaction. "
            "The model ends at the plant gate. Finished chlorine delivery contributed at most 10% in every "
            "screened EF 3.1 category. Cell technologies, electricity and coproduct allocation affect results. "
            "The reverse-osmosis disinfection doses and two electronics material proxies require separate "
            "evidence on chemical form."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (archived liquid chlorine purchases and foreground scope)",
            "https://eurochlor.org/app/uploads/2021/11/Euro-Chlor-Industry-Review-2020-2021.pdf",
            CHLOR_ALKALI_BREF,
            "Exact ecoinvent 3.12 European market and UVEK 2025 chlor-alkali and liquefaction inventories",
        ],
    }
    for rule_id in ("bp-dfa75efead55c5e9", "bp-bc0dfe3eb0c23828"):
        reviews[rule_id] = {
            "target": {"recipe_ref": liquid_chlorine_recipe},
            "recipe": reviews["bp-953aa38e10c2ba69"]["recipe"],
            "factor": 1,
            "reason": (
                "The reviewed extractant, cobalt chloride, lithium salt and aluminium ingot inventories specify "
                "bulk liquid chlorine by mass. Use the existing European chlor-alkali capacity mix with native "
                "liquefaction. The foregrounds give no chlorine supplier or separate transport scenario. "
                "Preserve the total chlorine dose through the version split. A read-only screen found less "
                "than 5% contribution from final delivery in each EF 3.1 category for the rest-of-world market "
                "and for the combined legacy purchase after migration. The standalone US market has a higher "
                "delivery contribution. The plant-gate model uses its own cell technologies, electricity and "
                "co-product allocation, and omits final delivery."
            ),
            "evidence": [
                "https://ars.els-cdn.com/content/image/1-s2.0-S0301479717307685-mmc1.docx (Vahidi and Zhao, Table S3)",
                "https://zenodo.org/records/12724733 (BAT4EVER, 0.Co rows 203, 245 and 303 and 6.Electrolyte row 91)",
                "https://zenodo.org/records/15075067/files/Al_LCIs_BW_Final_v2.xlsx (PR6_Al_GCC row 77 and PR8_Al_OAS row 104)",
                "https://international-aluminium.org/wp-content/uploads/2021/08/CF-Good-Guidance-v1-2018.pdf (Annex A)",
                CHLOR_ALKALI_CAPACITY,
                "Exact UVEK 2025 chlorine production and read-only ecoinvent 3.12 delivery screening",
            ],
        }
    for rule_id in ("bp-2a4d8986abf3b9c0", "bp-0774c830cebfd0aa"):
        reviews[rule_id] = {
            "target": {"recipe_ref": liquid_chlorine_recipe},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The gallium chloride study buys generic liquid chlorine at the plant and uses continental "
                "European electricity for the reaction. The archived liquid chlorine producer splits into "
                "two regional producers during migration. Use the existing 2016 European chlor-alkali and "
                "liquefaction model for both as a procurement proxy and preserve their combined chlorine mass. "
                "The scenario uses European cell weights and electricity in place of the split background "
                "supplies. The study names no chlorine supplier, cell mix or delivery route. Keep its reaction "
                "electricity separate from chlorine liquefaction."
            ),
            "evidence": [
                "https://doi.org/10.1007/s11367-020-01791-z",
                "https://clic.psi.ch/datasets/gallium-chloride-production/versions/1.0.0/",
                "https://eurochlor.org/app/uploads/2021/11/Euro-Chlor-Industry-Review-2020-2021.pdf",
                CHLOR_ALKALI_BREF,
                "Exact ecoinvent 3.12 liquid chlorine processes and previously verified UVEK 2025 recipe inputs",
            ],
        }
    well_materials = (
        (
            "bp-1fb80e50b9bf1b78",
            "Portland cement, strength class Z 52.5, at plant",
            "CH",
            "The borehole inventory specifies Swiss 52.5 Portland cement.",
        ),
        (
            "bp-bf25b1ee28b51441",
            "Barite, at plant",
            "RER",
            "The native European plant supplies processed barium sulfate for the drilling-mud weighting input.",
        ),
        (
            "bp-5ceacf15388a9200",
            "Bentonite, at processing",
            "DE",
            "The documented German supplier covers the processed bentonite input to the drilling mud.",
        ),
        (
            "bp-476511d499d06401",
            "Lignite, at mine",
            "RER",
            "The published bill of materials uses unburned European lignite as a drilling additive.",
        ),
    )
    for rule_id, target_name, region, material_reason in well_materials:
        reason = (
            f"{material_reason} Tables 6.2 and 6.3 name the native supplier and record bulk drilling freight "
            "separately. Restore the study's original material supply and retain its quantities and freight. "
            "The native inventories use their own production mixes, utilities and modelling assumptions."
        )
        reviews[rule_id] = {
            "target": _native(target_name, region, "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": [
                OIL_AND_GAS_INVENTORIES,
                "Meili et al. (2021), onshore and offshore drilling inventories, tables 6.2 and 6.3",
                "Exact UVEK 2025 suppliers named in the two published drilling inventories",
            ],
        }

    for rule_id, target_name, reference_difference in (
        (
            "bp-1d21220403ae07ee",
            "Chemicals inorganic, at plant",
            "The native proxy records some salt quantities on a nutrient mass basis.",
        ),
        (
            "bp-cc620f28c2eab956",
            "Chemicals organic, at plant",
            "The later basic-precursor market samples a different set of chemicals.",
        ),
    ):
        reviews[rule_id] = {
            "target": _native(target_name, "GLO", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The original study names this plant-gate average-chemical proxy for the reviewed wells and "
                "country-level oil and gas production inventories. Restore that supplier and retain the "
                f"original kilogram quantities and separate freight. {reference_difference}"
            ),
            "evidence": [
                OIL_AND_GAS_INVENTORIES,
                "Meili et al. (2021), tables 6.2 and 6.3 and the 16 country production inventories",
                "Exact UVEK 2025 average-chemical reference",
            ],
        }

    reviews["bp-a0ab98820bad5589"] = {
        "target": _native("Low active radioactive waste", "CH", "cubic meter"),
        "factor": -1,
        "clear_shared_loss": True,
        "reason": (
            "The country production inventories use the study's Swiss low-activity waste disposal proxy "
            "for mineral scale deposited in extraction equipment. The native inventory models preliminary "
            "surface or trench disposal without leakage. The later global market mainly models interim "
            "storage and adds other routes. Restore the original disposal proxy and convert the negative "
            "waste volume into positive treatment demand without changing its magnitude."
        ),
        "evidence": [
            OIL_AND_GAS_INVENTORIES,
            "Meili et al. (2021), section 11.1 and the 16 country production inventories",
            "Exact UVEK 2025 Swiss low-activity waste disposal inventory",
        ],
    }

    reviews["bp-23f3941f20bd917d"] = {
        "target": _native("Pipeline, crude oil, onshore", "RER", "kilometer"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The 16 original onshore crude oil inventories specify this native European pipeline construction "
            "proxy by positive kilometre. The study uses construction per unit length and models oil "
            "transport and operation separately. Restore the original proxy on the reported length basis. "
            "The native inventory represents onshore crude oil pipe materials and installation with its own "
            "design and construction assumptions."
        ),
        "evidence": [
            OIL_AND_GAS_INVENTORIES,
            "Meili et al. (2021), pipeline infrastructure and the 16 country production tables",
            "Exact UVEK 2025 European onshore crude oil pipeline construction inventory",
        ],
    }

    reviews["bp-385650baf6c0e83b"] = {
        "target": _native("Diesel, at regional storage", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The study specifies diesel at European regional storage by kilogram; both reviewed generator "
            "variants retain this fuel demand. The native distribution includes a biodiesel blend and its "
            "own refinery and transport mixes. Retain the foreground fuel mass and combustion emissions "
            "on their original basis, including the extraction variant's separately accounted pollutants."
        ),
        "evidence": [
            OIL_AND_GAS_INVENTORIES,
            "Meili et al. (2021), sections 9.3.1 and 9.3.2 and table 9.7",
            "Exact UVEK 2025 European diesel distribution reference",
        ],
    }

    for rule_id, location, country in (
        ("bp-c5787d3324b33a1c", "DE", "German"),
        ("bp-9ad9f4f342f15f12", "JP", "Japanese"),
        ("bp-21a8cdffff013d1f", "ES", "Spanish"),
    ):
        reviews[rule_id] = {
            "target": _native("Electricity, low voltage, at grid", location, "kilowatt hour"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed photovoltaic inventories specify electricity for mounting and erecting the "
                f"installation from the {country} low-voltage grid. The native 2023 national consumption mix "
                "delivers a kilowatt hour with a distribution network and losses. UVEK models the supply as "
                "a step down from medium voltage. The ecoinvent market also represents some generation "
                "directly at low voltage. The foreground uses ordinary grid power at the point of consumption. "
                "Keep its recorded electricity demand and use the native grid mix and network model."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                PVPS_INVENTORIES,
                PV_ELECTRICAL_INSTALLATIONS,
                "Jungbluth et al. (2012), chapters 12 and 13, PV installation electricity",
                UVEK_ELECTRICITY_MIXES,
            ],
        }

    lng_evidence = [
        GAS_TRANSPORT_INVENTORIES,
        "Bussa et al. (2021), table 4.13 and country inventory tables for LNG transport",
        "Reviewed LNG foregrounds in CLIC archive 24278693",
    ]
    reviews["bp-b70ddddeca802ef5"] = {
        "target": _native("Transoceanic freight ship", "OCE", "unit"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The six LNG transport inventories use the original study's generic freight ship construction proxy "
            "on a vessel-unit basis. The native ship models hull and construction materials for a different design "
            "and carrying capacity than the newer container ship market and omits LNG-specific fit-out. Keep the "
            "published vessel share and the foreground's separate LNG operation, maintenance and port-related demands."
        ),
        "evidence": lng_evidence,
    }
    reviews["bp-c21c3c6d433f3246"] = {
        "target": _native("Maintenance, transoceanic freight ship", "RER", "unit"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The six LNG transport inventories originally use the native repainting proxy per ship maintenance "
            "reference unit. Restore that proxy on the published amount. The later container ship inventory "
            "covers a wider overhaul, including steel and abrasive waste. Port operation, bilge treatment and "
            "LNG vessel operation in the foreground retain their original scope."
        ),
        "evidence": lng_evidence,
    }
    reviews["bp-ec6cace9d071615c"] = {
        "target": _native("Diesel, at refinery", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The CLIC diesel container-ship scenario buys low-sulfur fossil diesel as refinery output by "
            "mass. The UVEK refinery model covers European low-sulfur diesel, which its documentation calls "
            "diesel without a sulfur qualifier, and uses the same 43 MJ/kg lower heating value. Both "
            "inventories end before fuel distribution and vessel use. "
            "The UVEK model uses a different crude supply and allocates refining burdens between products. "
            "Preserve the archived kilograms and the separate onboard combustion emissions. The native "
            "refinery represents the specified distillate input, with no assumption about bunker delivery."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC diesel container ship, record 2694)",
            "https://esu-services.ch/fileadmin/download/publicLCI/"
            "jungbluth-2018-LCI%20for%20oil%20refinery%20processing%20and%20products.pdf "
            "(Jungbluth et al., diesel properties, European refinery inventory, and section 16)",
            "Exact ecoinvent 3.12 and UVEK 2025 refinery-gate diesel inventories",
        ],
    }
    reviews["bp-dd3e07b2dd28af80"] = reviewed_flue_gas_activated_lignite()
    reviews["bp-0baf74e5f1f09452"] = reviewed_grain_oriented_electrical_steel()
    agricultural_packaging = (
        (
            "bp-cf2ed054ced71820",
            "clic-fertiliser-sack-per-kg-packed",
            "Packaging service for dry fertiliser, European polyethylene sack",
            "packaging service per kilogram of packed dry fertiliser",
            2 * 0.92 * 0.60 * 135e-6 * 920 / 50,
            "Polyethylene, LDPE, granulate, at plant",
            "Extrusion, plastic film",
            0.976,
            0.28,
            0.30,
            (
                "Use a 50 kg dry fertiliser sack with two film faces. Use the FAO dimensions, the midpoint of "
                "the manufacturer's 120–150 micrometre film range and a nominal low-density polyethylene density "
                "of 920 kg per cubic metre. Use the European Commission's contemporary agricultural-plastics "
                "treatment split of 28% recycling, 30% energy recovery and 42% landfill as a regional scenario. "
                "Small sacks can also be reused on farms. Reuse and local treatment shares are unspecified."
            ),
            [
                "https://www.fao.org/4/aq354e/aq354e.pdf (50 kg bag, figure 44)",
                "https://aydoganplastik.com/en/products/industrial-packaging/fertilizer-packaging/ "
                "(heavy-duty fertiliser sack film range)",
                "https://www.triferto.eu/en/export/services/packaging (50 kg polyethylene fertiliser bags)",
                "https://cdn.www.gob.pe/uploads/document/file/3393228/EETT-EN.pdf.pdf "
                "(Annex 1, independent 50 kg LDPE urea sack specification)",
                "https://eur-lex.europa.eu/legal-content/EN/TXT/?uri=CELEX:52018SC0016 "
                "(European agricultural-plastics treatment shares)",
            ],
        ),
        (
            "bp-6073dd107b7b9ea8",
            "clic-pesticide-jerrycan-per-kg-packed",
            "Packaging service for liquid pesticide, European HDPE jerrycan",
            "packaging service per kilogram of packed liquid pesticide",
            0.95 / (20 * 1.0),
            "Polyethylene, HDPE, granulate, at plant",
            "xx Blow moulding",
            0.997,
            0.90 * 0.80,
            1 - 0.90 * 0.80,
            (
                "Use a 0.95 kg 20-litre HDPE jerrycan and a nominal formulation density of one kilogram per "
                "litre. The crop inventory gives no formulation. This is a packaging scenario for liquids near "
                "that density. Use the French scheme's reported 2017 jerrycan recycling rate of 80% of collected "
                "cans and a rounded 90% collection rate. Send the residual mass to thermal treatment as a "
                "managed waste scenario. This route models empty rinsed packaging. It excludes spent pesticide, "
                "farm rinsing and contamination of the discarded plastic."
            ),
            [
                "https://www.kautex.com/sites/default/files/_files/resources/"
                "Kautex_Agropack_PlantCare_Catalogue_05.2023.pdf (AgroPack model 723 020 35)",
                "https://www.patrico.co.uk/app/uploads/2025/12/"
                "20L-Natural-Stackable-UN-Approved-Jerry-Can_PD020.LNATUNGRP2.pdf (extrusion blow moulding)",
                "https://www.agro.basf.fi/api/msds/sds_30276412_en_EU.pdf (example liquid herbicide density)",
                "https://www.adivalor.fr/docs/sharedoc/1/adivalor_ra_2017_versionweb2.pdf "
                "(plastic pesticide jerrycans, pages 14–15)",
            ],
        ),
    )
    for (
        rule_id,
        recipe_id,
        name,
        product,
        mass,
        polymer,
        forming,
        yield_,
        recycling,
        incineration,
        basis,
        sources,
    ) in agricultural_packaging:
        reason = (
            "Three European crop inventories buy a packaging service per kilogram of packed agrochemical. "
            "Retain the recorded packed-product kilograms and the separate agrochemical exchanges. "
            f"{basis} Use native polymer and forming, including the forming dataset's own manufacturing "
            "scrap treatment. At end of life send the collected recyclable share to the native cut-off "
            "handoff with a 50 km road collection scenario. Use native Swiss treatment for the residual "
            "share. The packaging service excludes transport of the filled agrochemical and any recycling "
            "credit. The packaging form, managed waste routes and transport assumptions represent regional "
            "proxies. This review applies to the European crop records."
        )
        evidence = [
            "https://zenodo.org/records/24278693 (CLIC records 1571, 1582 and 1594)",
            "https://www.psi.ch/sites/default/files/2019-09/Cozzolino_377125_%20Research%20Project%20Report.pdf",
            "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/change_report_v3_6_20190912.pdf "
            "(solid fertiliser and liquid pesticide packaging reference basis)",
            *sources,
            "https://www.kiwa.com/492f42/globalassets/germany/veroffentlichte-epds/2024/0124/"
            "epd-kiwa-ee-158059-en.pdf (European plastics collection distance scenario, module C2)",
            "Exact UVEK 2025 forming yields, PE recycling handoff and municipal disposal inventories",
        ]
        inputs = [
            (polymer, "RER", "kilogram", mass / yield_),
            (forming, "RER", "kilogram", mass / yield_),
            ("xx Recycling PE", "RER", "kilogram", mass * recycling),
            ("Transport, freight, lorry, fleet average", "RER", "ton kilometer", mass * recycling * 50 / 1000),
            ("Disposal, polyethylene, 0.4% water, to municipal incineration", "CH", "kilogram", mass * incineration),
        ]
        if incineration + recycling < 1:
            inputs.append(
                (
                    "Disposal, polyethylene, 0.4% water, to sanitary landfill",
                    "CH",
                    "kilogram",
                    mass * (1 - incineration - recycling),
                )
            )
        reviews[rule_id] = {
            "target": {"recipe_ref": recipe_id},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": evidence,
            "recipe": {
                "name": name,
                "reference product": product,
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {**_native(activity, location, unit), "type": "technosphere", "amount": amount}
                    for activity, location, unit, amount in inputs
                ],
                "rationale": reason,
                "evidence": evidence,
            },
        }
    reviews["bp-bfe333cadde4fa6d"] = {
        "target": _native("Magnesium oxide, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "Eight reformer inventories use the same magnesium oxide and dose as the documented native reformer "
            "model. The two DRC cobalt hydroxide inventories use magnesium oxide for precipitation and report "
            "separate freight. The native plant's magnesite inputs and iron mining and lime calcination "
            "assumptions identify the legacy caustic-magnesia model. Use it as a European factory-gate supply, "
            "retaining the reported kilograms and separate foreground freight. The native model uses historical "
            "estimates for mining and calcination and has no separate sulfidic mining waste-treatment input. "
            "It provides no assurance of a particular commercial assay or reactivity."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (records 1823–1824, 2088–2091 and 2093–2096)",
            "https://doi.org/10.1039/D0SE00222D (Antonini et al., reformer models)",
            "https://www.aramis.admin.ch/Default?DocumentID=74171&Load=true (Sacchi and Bauer, Tables 16 and 19)",
            "https://doi.org/10.1007/s11367-022-02084-3 (Arvidsson et al., Table S5)",
            "https://www.ternamag.com/caustic-calcined-magnesia (caustic magnesia for nickel and cobalt precipitation)",
            "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/4608/documentation (caustic magnesia production model)",
            "Exact UVEK 2025 plant model and comparator reformer input exchanges",
        ],
    }
    reviews["bp-bedea13a2ea06f3b"] = {
        "target": _native("Electricity, medium voltage, production from hydro power, at grid", "CH", "kilowatt hour"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The two DRC cobalt hydroxide inventories require electricity delivered at medium voltage. "
            "The GREET evidence behind their published inventory reports hydroelectricity purchases at all "
            "three case-study mines. The archived global cobalt industry supply is hydro-dominated and "
            "also includes other technologies. Use native Swiss hydroelectricity delivered at medium "
            "voltage to represent the original procurement assumption. Preserve the reported kilowatt "
            "hours. The hydro plants, grid infrastructure and losses use Swiss data. The result represents "
            "the two study records' hydroelectric supply assumption, with limited geographic fidelity."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC records 1823 and 1824)",
            "https://doi.org/10.1007/s11367-022-02084-3 (Arvidsson et al., Table S5)",
            "https://greet.anl.gov/list.php (Dai et al. 2018, section 2.5, DRC electricity)",
            "https://www.sec.gov/Archives/edgar/data/1377085/000120445908000516/lundinexh991.htm "
            "(Tenke Fungurume feasibility study, sections 5.6 and 5.10)",
            "https://www.dflca.ch/inventories/Hintergrund/Stolz_Frischknecht_2017-Energiesysteme_v1.0.pdf "
            "(Swiss grid model and network losses)",
            "Exact UVEK 2025 medium-voltage hydroelectricity inventory",
        ],
    }
    reformer_supply_evidence = [
        "https://zenodo.org/records/24278693 (CLIC reformer records 2088–2091 and 2093–2096)",
        "https://doi.org/10.1039/D0SE00222D (Antonini et al., reforming, shift and capture inventories)",
        "https://www.aramis.admin.ch/Default?DocumentID=74171&Load=true "
        "(Sacchi and Bauer, Tables 16 and 19, native reformer inventories)",
    ]
    for rule_id, native_name, reason, extra_evidence in (
        (
            "bp-cc41565f947b6558",
            "Chromium oxide, flakes, at plant",
            (
                "The reformer recipes account for chromium trioxide flakes by mass in their material list. "
                "The corresponding native reformers use CrO3 flakes with the same dose. The plant identifies "
                "CrO3 by formula and CAS number and uses sodium dichromate and sulfuric acid. Use its European "
                "technology and electricity mix, keeping the kilograms of flakes and separate iron oxide. "
                "The factory-gate choice excludes finished delivery and uses a different production geography."
            ),
            ["https://www.usitc.gov/publications/701_731/pub5968.pdf (Figure 1.2, chromium trioxide flakes)"],
        ),
        (
            "bp-39c96c652df31373",
            "Portafer, at plant",
            (
                "The reformer recipes name Portafer and use the same dose as the native reformers. "
                "The European supplier models milled ferric oxide as the same named material by kilogram. "
                "Preserve the recorded mass and the separate chromium oxide purchase. The native factory-gate "
                "plant uses its own mining and milling inventory and excludes final market delivery."
            ),
            ["Exact UVEK 2025 Portafer inventory and read-only identification of the source market's product"],
        ),
        (
            "bp-cbd05b3ad7592f70",
            "xx Diethanolamine, at plant",
            (
                "Three reformer records with carbon capture buy diethanolamine as their archived proxy for "
                "the capture solvent. The adapted native reformer inventory uses the same chemical proxy. "
                "Keep each reported positive kilogram and the separate captured carbon dioxide exchange. "
                "The native ethylene oxide and ammonia model uses a historical mass allocation and ends "
                "at the factory gate. The archived chemical serves as a proxy for the process solvent. "
                "The mapping does not impose a new methylation, solvent concentration or makeup rate."
            ),
            ["Exact UVEK 2025 diethanolamine plant and its included upstream chemicals"],
        ),
    ):
        reviews[rule_id] = {
            "target": _native(native_name, "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": [*reformer_supply_evidence, *extra_evidence],
        }
    molybdenum_recipe = "clic-reformer-technical-molybdenum-oxide"
    molybdenum_reason = (
        "Eight reformer inventories buy molybdenum trioxide by kilogram without an assay. The source "
        "production description ends at roasting, so use technical molybdenum oxide from native concentrate. "
        "Use a published concentrate and roasted product balance, industrial roasting and dust-control energy, "
        "and sulfuric acid recovery with controlled sulfur dioxide releases. The native concentrate uses its own "
        "mining and coproduct allocation. The energy, release and rail-delivery assumptions combine documented "
        "industrial cases. The recovered acid receives no displacement credit. Use a fine-particle upper bound "
        "for reported PM10 and retain acid mist separately. Site-specific wet-scrubbing discharge, trace metal "
        "releases and further oxide purification are outside this factory-gate proxy. Preserve each recorded "
        "kilogram of oxide and the separate materials used by the reformers."
    )
    molybdenum_evidence = [
        *reformer_supply_evidence[:2],
        "https://doi.org/10.1007/s40831-019-00260-8 (Wei et al., supplementary Tables 4–6, case A)",
        "https://stacks.cdc.gov/view/cdc/206934/cdc_206934_DS1.pdf "
        "(US Bureau of Mines, flowsheet 20 and pp. 106–108, roasting and concentrate transport)",
        "https://publications.anl.gov/anlpubs/2015/10/121500.pdf "
        "(Benavides et al., section 2.2.3 and Tables 8–9, roasting and associated handling)",
        "https://publications.jrc.ec.europa.eu/repository/bitstream/JRC107041/kjna28648enn.pdf "
        "(JRC, sections 8.1.6.1 and 8.3.3.1.5, molybdenite roasting and sulfuric acid recovery)",
        "Exact UVEK 2025 mixed concentrate, rail freight, industrial gas combustion, grid and process water",
    ]
    # Wei et al. case A, per kg of roasted concentrate. Mo and S assays refer to incoming concentrate.
    concentrate = 1040 / 919
    sulfide_equivalent = concentrate * 0.58 * (95.95 + 2 * 32.06) / 95.95
    sulfur_to_gas = concentrate * 0.3876 - 0.001
    generated_sulfur_dioxide = sulfur_to_gas * 64.06 / 32.06
    # Benavides Tables 8–9, g per US short ton of pure MoS2. Use roaster SO2 and associated handling dust.
    short_ton_kg = 907.18474
    sulfur_dioxide = 3098 / 1000 / short_ton_kg * sulfide_equivalent
    handling_dust = (83 + 106 + 184 + 184) / 1000 / short_ton_kg * sulfide_equivalent
    # Estimate flue volume from case A. Use the JRC stack dust upper bound and the midpoint of its mist range.
    flue_volume = (9154 / 919) / 1.29
    particulates = handling_dust + flue_volume * 2e-6
    acid_mist = flue_volume * 12.5e-6 * 98.08 / 80.06
    sulfur_dioxide_removed = generated_sulfur_dioxide - sulfur_dioxide
    recovered_acid = sulfur_dioxide_removed * 98.08 / 64.06 - acid_mist
    # Bureau of Mines direct roasting gas and machinery, plus JRC sulfur-removal energy and 96% acid makeup.
    gas = 2.5e6 * 0.00105505585 * 0.90 / short_ton_kg + sulfur_dioxide_removed * 0.55 * 3.6
    electricity = (15 + 22 + 27.5) / short_ton_kg + sulfur_dioxide_removed * 0.60
    water = (recovered_acid + acid_mist) * 18.015 / 98.08 + recovered_acid * (1 / 0.96 - 1)
    reviews["bp-54fa038eaae8ff64"] = {
        "target": {"recipe_ref": molybdenum_recipe},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": molybdenum_reason,
        "evidence": molybdenum_evidence,
        "recipe": {
            "name": "Molybdenum trioxide, technical oxide from controlled roasting",
            "reference product": "molybdenum trioxide, technical oxide",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                for name, location, unit, amount in (
                    ("Molybdenite, at plant", "GLO", "kilogram", concentrate),
                    ("Transport, freight, rail", "RER", "ton kilometer", 2037 * 1.609344 / 1000),
                    ("Natural gas, burned in industrial furnace 1MW", "CH", "megajoule", gas),
                    (
                        "Electricity, medium voltage, production ENTSO-E, at grid",
                        "ENTSO-E",
                        "kilowatt hour",
                        electricity,
                    ),
                    ("Water, deionised, at plant", "CH", "kilogram", water),
                )
            ]
            + [
                {"name": name, "type": "biosphere", "categories": ["air"], "unit": "kilogram", "amount": amount}
                for name, amount in (
                    ("Sulfur dioxide", sulfur_dioxide),
                    ("Sulfuric acid", acid_mist),
                    ("Particulate Matter, < 2.5 um", particulates),
                )
            ],
            "rationale": molybdenum_reason,
            "evidence": molybdenum_evidence,
        },
    }
    reviews["bp-12e7a5399b37ae6a"] = {
        "target": _native("Secondary sulphur, at refinery", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The two DRC cobalt hydroxide inventories buy elemental sulfur by kilogram. Their published Table S5 "
            "models road and ocean freight separately. The underlying GREET study specifies recovered sulfur from "
            "oil and gas processing. Use the native refinery-gate sulfur coproduct, which represents the oil "
            "refinery branch of that route. Its European supply and flow-specific allocation differ. Keep each "
            "published sulfur mass, both separate freight exchanges and the foreground sulfur dioxide release."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (records 1823 and 1824)",
            "https://doi.org/10.1007/s11367-022-02084-3 (Table S5)",
            "https://greet.anl.gov/list.php (Dai et al. 2018, sections 2.6 and 2.7)",
            "https://esu-services.ch/fileadmin/download/publicLCI/"
            "jungbluth-2018-LCI%20for%20oil%20refinery%20processing%20and%20products.pdf (refinery product allocation)",
        ],
    }
    ship_maintenance_recipe = "clic-container-ship-lifetime-hull-maintenance"
    ship_maintenance_reason = (
        "The nine container-ship fuel scenarios request one lifetime hull maintenance service per vessel "
        "share. Use the native 25-year repainting service and the native reference ship as the size proxy. "
        "Apply the published lifetime renewal allowance of ten percent to its hull steel. The low-alloy "
        "steel supply includes hot rolling. Finished steel travels 100 km by road and 200 km by rail, "
        "consistent with the native vessel's material supply scenario. Removed steel goes to the native "
        "recycling handoff without an avoided-production credit. The dry solids of each prior coat go to "
        "the native hazardous paint treatment, using complete removal as the collection scenario. Each "
        "repaint leaves a replacement coat and the final coat remains outside maintenance. Specific "
        "antifouling chemistry, field losses, weld repairs and separate abrasive blasting and spent grit "
        "are unmodelled. Source abrasive work and grit treatment were below five percent in each of the "
        "sixteen maintenance categories screened. Preserve the vessel share and separate construction, "
        "fuel and port demands."
    )
    ship_maintenance_evidence = [
        "https://zenodo.org/records/24278693 (CLIC container-ship records 2688–2696)",
        "https://doi.org/10.1016/j.marpol.2016.04.003 (Gilbert et al., section 3.4.5, lifetime steel renewal)",
        "https://repository.tudelft.nl/file/File_dd69688f-8d8b-4da4-b557-dfa161020933 "
        "(section 8.2.4, stripping and repainting intervals over 25 years)",
        "https://puc.overheid.nl/nsi/doc/PUC_2039_14/1/ (IMO guidance on collection of removed coating)",
        "Exact UVEK 2025 transoceanic vessel, repainting, steel, freight, cut-off handoff and hazardous paint treatment",
    ]
    # Native hull steel and paint quantities, combined with the published renewal fraction.
    renewed_steel = 7_500_000 * 0.10
    stripped_dry_paint = 66_000 * 0.40
    reviews["bp-5190369e8ee0e087"] = {
        "target": {"recipe_ref": ship_maintenance_recipe},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": ship_maintenance_reason,
        "evidence": ship_maintenance_evidence,
        "recipe": {
            "name": "Lifetime hull maintenance, container ship, UVEK 2025 proxy",
            "reference product": "container ship lifetime hull maintenance",
            "location": "RER",
            "unit": "unit",
            "inputs": [
                {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                for name, location, unit, amount in (
                    ("Maintenance, transoceanic freight ship", "RER", "unit", 1),
                    ("Steel, low-alloyed, at plant", "RER", "kilogram", renewed_steel),
                    ("Transport, freight, lorry, fleet average", "RER", "ton kilometer", renewed_steel / 1_000 * 100),
                    ("Transport, freight, rail", "RER", "ton kilometer", renewed_steel / 1_000 * 200),
                    ("Recycling steel and iron", "RER", "kilogram", renewed_steel),
                    (
                        "Disposal, paint remains, 0% water, to hazardous waste incineration",
                        "CH",
                        "kilogram",
                        stripped_dry_paint,
                    ),
                )
            ],
            "rationale": ship_maintenance_reason,
            "evidence": ship_maintenance_evidence,
        },
    }
    reviews["bp-c7c88174c5f11ce8"] = {
        "target": _native("Sodium hypochlorite, 15% in H2O, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The original LNG shipping and evaporation inventories specify European 15% aqueous sodium "
            "hypochlorite at the plant. The archived quantities match the published solution masses. "
            "The later ecoinvent supplier label is on an active-ingredient basis. Preserve the recorded "
            "solution mass using the original native supplier. Its production uses captured chlorine and "
            "aqueous sodium hydroxide and models supply up to the plant."
        ),
        "evidence": lng_evidence,
    }

    for rule_id, pressure, inventory_table, retirement in (
        (
            "bp-523c71f13c41f304",
            "high",
            "5.1",
            "The native inventory includes construction landfill for the removed pipeline.",
        ),
        (
            "bp-6bc966c9e61a4705",
            "low",
            "6.1",
            "The native inventory includes the original bitumen and mixed-plastic disposal flows.",
        ),
    ):
        name = f"Pipeline, natural gas, {pressure} pressure distribution network"
        reviews[rule_id] = {
            "target": _native(name, "CH", "kilometer"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                f"The reviewed consumer inventories use the study's Swiss {pressure}-pressure distribution "
                "infrastructure for Switzerland and Europe. The native reference represents construction and "
                f"upkeep of one kilometre of that network. {retirement} The later ecoinvent model treats "
                "removed steel and concrete separately. Keep the published length charge and retain "
                "separately recorded gas supply, compression and leakage."
            ),
            "evidence": [
                GAS_TRANSPORT_INVENTORIES,
                f"Bussa et al. (2021), table {inventory_table} and the Swiss and European consumer inventory tables",
                "The archived network lengths and compressor demands preserve the publication's per-unit allocation",
            ],
        }
    pva_evidence = [PVPS_CELL_INFRASTRUCTURE_AND_PASTE, "Jungbluth et al. (2012), table 15.16"]
    historical_pva_methanol = {
        "target": _native("Methanol, at regional storage", "CH", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The original European polyvinyl alcohol inventory explicitly buys methanol at Swiss regional "
            "storage. The later releases split the generic methanol input among regional markets. Use the "
            "native Swiss storage inventory for those successors in this foreground. It includes storage "
            "and delivery from overseas and European suppliers on its own route mix. Keep the combined "
            "methanol purchase and the study's separately reported freight."
        ),
        "evidence": [*pva_evidence, "Exact UVEK 2025 Swiss methanol storage and supply inventory"],
    }
    for rule_id in (
        "bp-b0c4568d0667e4fb",
        "bp-bb8a79f93fdd449d",
        "bp-d9dff2b3e143606d",
        "bp-ee1c1222e2ed87cd",
        "bp-c737caf54f076a0f",
        "bp-b66dfbc369655321",
        "bp-e54563c89ccb06bf",
        "bp-21f1decd6754a0e0",
        "bp-10b54b65995c0c84",
        "bp-7fc8f95421e57abc",
        "bp-4826fe790fbe6aa0",
    ):
        reviews[rule_id] = historical_pva_methanol
    historical_pva_methyl_acetate = {
        "target": _native("Methyl acetate, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The original polyvinyl alcohol inventory specifies European factory-gate methyl acetate and "
            "reports freight separately. Restore that supplier for both market successors. The native "
            "inventory models methyl acetate as a coproduct of butane oxidation with mass allocation. "
            "Retain the combined purchase and the foreground freight."
        ),
        "evidence": [*pva_evidence, "Exact UVEK 2025 European methyl acetate production inventory"],
    }
    for rule_id in ("bp-2fc8897696d10d94", "bp-853601af224faeaf"):
        reviews[rule_id] = historical_pva_methyl_acetate
    reviews["bp-9b6b68753c5e8cb5"] = {
        "target": _native("Water, decarbonised, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The original polyvinylbutyral inventory explicitly buys factory-gate decarbonised water and "
            "models treatment of the used water separately. Restore the native European treatment of water "
            "by kilogram. It includes lime, other treatment chemicals and handling of the resulting solids. "
            "The market uses a different electricity and residual-mass model. Keep the foreground's "
            "separate wastewater treatment after the water is used."
        ),
        "evidence": [
            PVPS_CELL_INFRASTRUCTURE_AND_PASTE,
            "Jungbluth et al. (2012), table 15.20",
            "Exact UVEK 2025 decarbonised water and residual treatment inventories",
        ],
    }
    reviews["bp-c5ad7d30b2b18c4c"] = {
        "target": _native("Water, decarbonised, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed biomethane combined-cycle inventory buys decarbonised industrial water by mass. "
            "The source market passes through one decarbonised water producer at the plant. The native European "
            "model provides the same treated water by kilogram, uses lime, acid and iron chloride, and includes "
            "handling of the resulting residues. Its electricity, geography, transport and residue model differ. "
            "Keep the foreground water mass, boiler auxiliaries and emissions as recorded."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (biomethane combined-cycle generation, record 1614)",
            "Exact ecoinvent 3.12 cut-off market and plant and UVEK 2025 European decarbonised water reference",
        ],
    }
    reviews["bp-1a39c7b4c1f58b77"] = {
        "target": _native("Polyphenylene sulfide, at plant", "GLO", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The original engine inventory specifies solid factory-gate polyphenylene sulfide for the injection "
            "system, air filter and other parts. Preserve the archived resin purchase including the fabrication "
            "allowance. Use the native plant inventory, with its own process and emissions coverage. The later "
            "market includes delivery of the finished resin."
        ),
        "evidence": [POWERTRAIN_MATERIALS, "Reviewed CLIC motorcycle powertrain in archive 24278693"],
    }
    reviews["bp-7b57882e271d26d2"] = {
        "target": _native("Disposal, plastics, mixture, 15.3% water, to municipal incineration", "CH", "kilogram"),
        "factor": -1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed powertrain foreground sends its fabrication rejects to Swiss mixed-plastic "
            "disposal. Preserve the recorded waste mass and the foreground's generic mixed-plastic "
            "composition proxy for the polyphenylene sulfide rejects. The native Swiss municipal "
            "incinerator represents energy recovery, flue-gas treatment and ash handling. The source "
            "market includes collection transport and additional disposal routes. Convert negative "
            "waste mass to positive demand at the native treatment gate."
        ),
        "evidence": [
            POWERTRAIN_MATERIALS,
            "Reviewed CLIC motorcycle powertrain in archive 24278693",
            "https://www.bafu.admin.ch/en/plastics",
        ],
    }

    scooter_recipe = "clic-scooter-production-and-retirement"
    scooter_reason = (
        "The reviewed motorcycle and scooter inventories use the original 50 cc scooter proxy, with "
        "disposal included per unit. The native scooter stock includes transoceanic shipment from Asia to "
        "Europe. Remove that exact native shipment once, because the foregrounds model their own "
        "vehicle delivery. Add the Swiss disposal service for the matching 90 kg scooter. Retain the "
        "native manufacturing inputs and other existing freight and preserve the caller's scooter-unit scaling."
    )
    scooter_evidence = [
        VEHICLE_INVENTORY_STUDY,
        TWO_WHEELER_MANUFACTURING,
        "Leuenberger and Frischknecht (2010), table 1.16 and scooter end-of-life inventory",
        "Exact UVEK 2025 scooter, freight and disposal inventories",
        "Reviewed CLIC vehicle manufacturing inventories in archive 24278693",
    ]
    reviews["bp-b531fa282aec9f8f"] = {
        "target": {"recipe_ref": scooter_recipe},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": scooter_reason,
        "evidence": scooter_evidence,
        "recipe": {
            "name": "50 cc scooter manufacture and retirement, with sea freight modelled separately",
            "reference product": "motor scooter, 50 cubic cm engine",
            "location": "RER",
            "unit": "unit",
            "inputs": [
                {
                    **_native("Scooter, ICE, at regional storage", "RER", "unit"),
                    "type": "technosphere",
                    "amount": 1,
                },
                {
                    **_native("Transport, transoceanic freight ship", "OCE", "ton kilometer"),
                    "type": "technosphere",
                    # Cancel the direct Asia-to-Europe shipment in the exact UVEK 2025 stock inventory.
                    "amount": -1870.1,
                },
                {**_native("Disposal, scooter", "CH", "unit"), "type": "technosphere", "amount": 1},
            ],
            "rationale": scooter_reason,
            "evidence": scooter_evidence,
        },
    }
    bicycle_recipe = "clic-conventional-bicycle-without-delivery"
    bicycle_reason = (
        "The reviewed urban bicycle inventory scales the original 17 kg bicycle design to 12 kg and models "
        "its own road and sea delivery. The native bicycle stock represents the original model, with end-of-life "
        "treatment and both finished-bicycle freight legs included. Subtract those two exact native legs once "
        "per reference bicycle. Retain the existing material, manufacturing and retirement inputs and the "
        "foreground's separate delivery and amount per bicycle."
    )
    bicycle_evidence = [
        VEHICLE_INVENTORY_STUDY,
        "Sacchi and Bauer (2023), section II.E and table 25",
        TWO_WHEELER_MANUFACTURING,
        "Exact UVEK 2025 regional-stock and conventional urban bicycle inventories",
        "Reviewed conventional urban bicycle inventory in CLIC archive 24278693",
    ]
    reviews["bp-276764d654b95632"] = {
        "target": {"recipe_ref": bicycle_recipe},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": bicycle_reason,
        "evidence": bicycle_evidence,
        "recipe": {
            "name": "Conventional bicycle, with delivery modelled separately",
            "reference product": "bicycle",
            "location": "RER",
            "unit": "unit",
            "inputs": [
                {**_native("Bicycle, at regional storage", "RER", "unit"), "type": "technosphere", "amount": 1},
                # Cancel the two finished-bicycle delivery legs in the exact UVEK 2025 stock inventory.
                {
                    **_native("Transport, freight, lorry, fleet average", "RER", "ton kilometer"),
                    "type": "technosphere",
                    "amount": -17,
                },
                {
                    **_native("Transport, transoceanic freight ship", "OCE", "ton kilometer"),
                    "type": "technosphere",
                    "amount": -221,
                },
            ],
            "rationale": bicycle_reason,
            "evidence": bicycle_evidence,
        },
    }
    nf3_wastewater_evidence = [
        PVPS_CELL_INFRASTRUCTURE_AND_PASTE,
        "Jungbluth et al. (2012), section 15.9.6.7",
        "Original Swiss NF3 wastewater model in UVEK 2025 and corresponding CLIC archive 24278693 inventory",
    ]
    for rule_id, name, unit, factor, reason in (
        (
            "bp-d3545e95bee1e57e",
            "Electricity from waste, at municipal waste incineration plant",
            "kilowatt hour",
            1,
            "The original Swiss NF3 wastewater inventory accounts for electricity recovered during "
            "sludge incineration separately from grid electricity. Link to the original native waste "
            "electricity co-product and retain the recorded negative kilowatt-hours. UVEK allocates "
            "incineration burdens to waste treatment, so this exchange carries no avoided burden. The "
            "later source reuse market includes some suppliers with allocated burdens.",
        ),
        (
            "bp-aea1107403f82694",
            "Heat from waste, at municipal waste incineration plant",
            "megajoule",
            1,
            "The original Swiss NF3 wastewater inventory accounts for heat recovered during sludge "
            "incineration separately from purchased boiler heat. Link to the original native waste heat "
            "co-product and retain the recorded negative megajoules. UVEK allocates incineration burdens "
            "to waste treatment, so this exchange carries no avoided burden. The later source reuse "
            "market includes some suppliers with allocated burdens.",
        ),
        (
            "bp-6cde7a786204aaed",
            "Disposal, paper, 11.2% water, to municipal incineration",
            "kilogram",
            -1,
            "The original NF3 wastewater inventory sends its ordinary paper waste directly to Swiss "
            "municipal incineration. Restore this incinerator service by kilogram of discarded paper. "
            "The native inventory models its own moisture, emissions and residual treatment. The source "
            "successor includes fly-ash extraction. Preserve the recorded waste mass as positive demand.",
        ),
        (
            "bp-493c019dada5efae",
            "Wastewater treatment plant, class 3",
            "unit",
            1,
            "The original NF3 wastewater inventory uses Swiss class 3 municipal plant infrastructure. "
            "The native unit covers a whole plant with a nominal annual capacity of five million cubic "
            "metres. Preserve the allocated plant fraction and the separate sewer grid, operating and "
            "sludge treatment exchanges.",
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, "CH", unit),
            "factor": factor,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": [
                *nf3_wastewater_evidence,
                (
                    "https://www.doka.ch/13_IV_WastewaterTreatment.pdf"
                    if rule_id == "bp-493c019dada5efae"
                    else "https://www.doka.ch/13_II_WasteIncineration.pdf"
                ),
            ],
        }
    for rule_id, reason in (
        (
            "bp-011b0c14ef8a369d",
            "The NF3 wastewater model likewise specifies this European plant-gate pigment mix for sludge incineration.",
        ),
        (
            "bp-1dcdeeb013b32a77",
            "The original NF3 wastewater model uses the same generic proxy for sludge-incineration auxiliaries.",
        ),
        (
            "bp-4b44c923668b502f",
            "The NF3 wastewater model also buys heat from this boiler class and accounts for recovered heat separately.",
        ),
        (
            "bp-7002e6264367bba3",
            "The NF3 treatment model uses the same Euro IV weight class for plant and sludge freight.",
        ),
    ):
        existing = reviews[rule_id]
        reviews[rule_id] = {
            **existing,
            "reason": f"{existing['reason']} {reason}",
            "evidence": [*existing["evidence"], *nf3_wastewater_evidence],
        }
    for rule_id, name, unit, reference, reason in (
        (
            "bp-540ff97390e0c7e0",
            "Sewer grid, class 3",
            "kilometer",
            "https://www.doka.ch/13_IV_WastewaterTreatment.pdf",
            "The class 3 sewer assets both have positive references per kilometre of network.",
        ),
        (
            "bp-39e3b5f11c74f945",
            "Slag compartment",
            "unit",
            "https://www.doka.ch/13_III_Landfills.pdf",
            "The Swiss bottom-ash compartments both have positive references per complete construction asset.",
        ),
        (
            "bp-c9505a8c97b2f4bc",
            "Process-specific burdens, slag compartment",
            "kilogram",
            "https://www.doka.ch/13_III_Landfills.pdf",
            "Both Swiss bottom-ash operation references measure burdens per positive kilogram separately from construction.",
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, "CH", unit),
            "factor": 1,
            "reason": reason,
            "evidence": [*nf3_wastewater_evidence, reference],
        }
    microsilicon_evidence = [
        "https://clic.psi.ch/datasets/photovoltaic-laminate-micro-si-at-plant/",
        "https://clic.psi.ch/datasets/photovoltaic-panel-micro-si-at-plant/",
        "Oerlikon Solar (2011), ThinFab planning data cited in the archived inventories",
        "Original Chinese micro-Si panel and laminate inventories in UVEK 2025",
    ]
    micro_waste_freight = {
        "target": _native(
            "Transport, freight, lorry, diesel, 26t gross weight, 2002, EURO-III, regional delivery",
            "RER",
            "ton kilometer",
        ),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed micro-Si inventories model return freight for scrap glass and foil separately "
            "from incoming materials. The 3.7 link splits into two Euro III markets in later releases. "
            "Retain the combined tonne-kilometres and use a native European 26 tonne Euro III lorry "
            "as the vehicle proxy for this documented return journey."
        ),
        "evidence": microsilicon_evidence,
    }
    for rule_id in ("bp-0cd9ee651d87f3d0", "bp-ca48c4b546f70f2e"):
        reviews[rule_id] = micro_waste_freight
    for rule_id, name, location, unit, factor, reason in (
        (
            "bp-aa6d5da9c1314113",
            "Compressed air, average generation, >30kW, 7 bar gauge, at compressor",
            "RER",
            "cubic meter",
            1,
            "The original micro-Si inventories use 7 bar gauge air from large industrial generation. "
            "The native compressor supplies the same pressure and cubic-metre basis at the compressor. "
            "The Pelamis painting inventory also specifies average generation over 30 kW at 700 kPa gauge, "
            "as the source of air for the spray equipment. Retain the archived air volume at the same pressure. "
            "The native inventory supplies compressor output and uses its own electricity and leakage assumptions.",
        ),
        (
            "bp-813e89e197b90e26",
            "Water, deionised, at plant",
            "CH",
            "kilogram",
            1,
            "The reviewed micro-Si inventories explicitly separate deionised and decarbonised water. "
            "Restore the original Swiss deionisation supplier and keep the independently recorded "
            "kilograms. The native ion-exchange treatment includes regeneration and its own utilities.",
        ),
        (
            "bp-a96c757b32d22d8a",
            "Heat, at cogen 160kWe Jakobsberg, allocation exergy",
            "CH",
            "megajoule",
            1,
            "The archived micro-Si links supply useful heat from the Swiss 160 kW electrical Jakobsberg "
            "cogenerator. The matching native plant delivers heat at the generator and uses the same "
            "exergy allocation convention. Keep the useful-heat quantity. The background gas, equipment "
            "and oil treatments follow the native inventories.",
        ),
        (
            "bp-4e6d79177301ae4d",
            "Disposal, rubber, unspecified, 0% water, to municipal incineration",
            "CH",
            "kilogram",
            -1,
            "The original micro-Si models use Swiss municipal incineration for nonhazardous hot-melt "
            "rubber waste. Preserve the discarded mass as positive treatment demand. The native "
            "service uses its own air pollution controls and ash handling.",
        ),
        (
            "bp-20eda04218234aad",
            "Zeolite, slurry, 50% in H2O, at plant",
            "RER",
            "kilogram",
            1,
            "The reviewed micro-Si cleaning stages record the original mass of zeolite detergent slurry. "
            "The matched UVEK originals specify 50% slurry on that same quantity. Restore the European "
            "slurry basis despite the later dry-basis product label. Preserve the total slurry mass.",
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, location, unit),
            "factor": factor,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": (
                [*microsilicon_evidence, PELAMIS_COATING_INVENTORY]
                if rule_id == "bp-aa6d5da9c1314113"
                else microsilicon_evidence
            ),
        }
    for rule_id, reason in (
        ("bp-e1f8de5b5a35b0d1", "The original micro-Si models also specify this silver stock."),
        (
            "bp-9b6b68753c5e8cb5",
            "The micro-Si models use the same native decarbonised water separately from deionised water.",
        ),
        ("bp-1bfce495104ca961", "The micro-Si models use this same original organic chemicals proxy."),
        (
            "bp-7002e6264367bba3",
            "The micro-Si models use that vehicle weight class and emission standard for incoming freight.",
        ),
    ):
        existing = reviews[rule_id]
        reviews[rule_id] = {
            **existing,
            "reason": f"{existing['reason']} {reason}",
            "evidence": [*existing["evidence"], *microsilicon_evidence],
        }
    cis_evidence = [
        PVPS_INVENTORIES,
        "IEA PVPS 2020, Table 27, and exact UVEK 2025 German CIS laminate inventory",
        "https://clic.psi.ch/datasets/photovoltaic-laminate-cis-at-plant/",
    ]
    for rule_id, name, location, factor, reason, references in (
        (
            "bp-3aedb5762ff23e68",
            "Disposal, inert waste, 5% water, to construction waste landfill",
            "CH",
            -1,
            "The German CIS laminate specifies the Swiss inert mineral-waste landfill proxy. "
            "Its solvent and silicon-wafer waste streams are separate. Preserve the documented discarded "
            "mass and use the native generic mineral-waste service, including its own landfill and moisture model.",
            ["https://www.doka.ch/13_V_building_material_disposal.pdf"],
        ),
        (
            "bp-d31321e3d2e22424",
            "Disposal, glass, 0% water, to municipal incineration",
            "CH",
            -1,
            "The German CIS laminate explicitly sends a small glass fraction to municipal incineration. "
            "The native Swiss service accepts that glass by mass and includes the slag compartment. "
            "The ash treatment differs from the fly-ash extraction in the later source.",
            ["https://www.doka.ch/13_II_WasteIncineration.pdf"],
        ),
        (
            "bp-0ac55c2e2b94f03e",
            "Diode, glass-, through-hole mounting, at plant",
            "GLO",
            1,
            "The reviewed German CIS laminate records an ordinary glass through-hole diode and its own "
            "materials freight. Use the matching native factory-gate electronic component. Preserve "
            "the recorded component mass and the archive's qualification as a package and rating proxy.",
            ["CLIC archive correction NB-PV-CIS-DIODE-144"],
        ),
        (
            "bp-8bd56d2892aa1834",
            "Flux, wave soldering, at plant",
            "GLO",
            1,
            "The historical CIS laminate specifies this global plant-gate wave-soldering flux. The native "
            "model covers the ingredient recipe and the successor estimates additional generic plant "
            "operation. Preserve the original flux mass and keep the laminate's own process exchanges.",
            [],
        ),
        (
            "bp-6ba00777ba874b2d",
            "Molybdenum, at regional storage",
            "RER",
            1,
            "The original CIS coating buys the documented European regional-storage molybdenum proxy. "
            "The native supplier uses molybdenite and a zinc-metallurgy approximation with corrected "
            "concentrate and regional delivery. Keep the coating metal mass. The processing and allocation "
            "coverage differ from the later molybdenum inventory.",
            [PVPS_CELL_INFRASTRUCTURE_AND_PASTE],
        ),
        (
            "bp-62e49214293d700c",
            "Urea, as N, at regional storehouse",
            "RER",
            1,
            "The published CIS dip-coating inventory records urea as kilograms of nitrogen. The archived "
            "quantity matches that documented basis despite the later whole-urea supplier label. Restore "
            "the original nitrogen-mass supplier and preserve the recorded quantity.",
            [PVPS_CELL_INFRASTRUCTURE_AND_PASTE],
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, location, "kilogram"),
            "factor": factor,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": [*cis_evidence, *references],
        }
    for rule_id, reason in (
        ("bp-ebd7c279dbf36002", "The German CIS model also specifies this high-purity dip-coating material."),
        ("bp-e3fed10e5cfb35ce", "The German CIS laminate likewise specifies the class 3 unpolluted sewage proxy."),
    ):
        existing = reviews[rule_id]
        reviews[rule_id] = {
            **existing,
            "reason": f"{existing['reason']} {reason}",
            "evidence": [*existing["evidence"], *cis_evidence],
        }

    sulphide_recipe = "clic-hydrogen-sulphide-with-refinery-sulphur"
    sulphide_evidence = [
        *cis_evidence,
        "Exact UVEK 2025 hydrogen sulphide and allocated secondary refinery sulphur inventories",
    ]
    sulphide_reason = (
        "The CIS laminate buys plant-gate hydrogen sulphide. Use the native plant and replace only its "
        "elementary sulphur input with the same native mass of recovered refinery sulphur. Retain "
        "the original processing, hydrogen and freight. The UVEK proxy has limited emissions data "
        "and a different allocation of the sulphur supply."
    )
    # The sulphur amount is from the exact UVEK hydrogen sulphide inventory.
    sulphur_mass = 1.1221
    reviews["bp-675a7c922da8d4bf"] = {
        "target": {"recipe_ref": sulphide_recipe},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": sulphide_reason,
        "evidence": sulphide_evidence,
        "recipe": {
            "name": "Hydrogen sulphide, at plant, with recovered refinery sulphur",
            "reference product": "hydrogen sulfide",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {**_native("Hydrogen sulphide, H2S, at plant", "RER", "kilogram"), "type": "technosphere", "amount": 1},
                {
                    "name": "Sulfur",
                    "categories": ["natural resource", "in ground"],
                    "type": "biosphere",
                    "unit": "kilogram",
                    "amount": -sulphur_mass,
                },
                {
                    **_native("Secondary sulphur, at refinery", "RER", "kilogram"),
                    "type": "technosphere",
                    "amount": sulphur_mass,
                },
            ],
            "rationale": sulphide_reason,
            "evidence": sulphide_evidence,
        },
    }

    zinc_stock_rule = "bp-cea75c05c210848a"
    zinc_stock, zinc_stock_inventory = stock_recipe(
        ("zinc scrap, post-consumer, Recycled Content cut-off", "zinc scrap, post-consumer", "GLO", "kilogram"),
        review_path="Exact source inventory witness in the ecoinvent 3.12 to UVEK 2025 quality ledger",
    )
    zinc_stock_decision = {
        "target": {"recipe_ref": zinc_stock},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": zinc_stock_inventory["rationale"],
        "evidence": zinc_stock_inventory["evidence"],
        "recipe": zinc_stock_inventory,
    }
    reviews[zinc_stock_rule] = zinc_stock_decision
    zinc_stock_entry = _clic_profile_review(zinc_stock_decision)
    zinc_stock_binding = zero_supplier_binding(
        {
            "id": zinc_stock_rule,
            "target": zinc_stock_decision["target"],
            "reference_flow_sign_review": {"profiles": [zinc_stock_entry]},
        },
        zinc_stock_entry["source_profile"],
        zinc_stock,
    )
    oxide_recipe = "clic-zinc-oxide-with-post-consumer-zinc"
    oxide_evidence = [
        *cis_evidence,
        "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.12/Change%20Report%20v3.12.pdf",
        "Exact UVEK 2025 zinc oxide stock and freight and verified positive cut-off zinc scrap stock",
    ]
    oxide_reason = (
        "The CIS laminate buys factory-gate zinc oxide. Replace the historical iron scrap proxy with "
        "post-consumer zinc. Keep the native quantity of feedstock and the plant's freight, energy and "
        "processing. The scrap receives no pre-collection burden. Supply geography and freight mode "
        "mix follow the European UVEK model."
    )
    # The scrap amount and its separate freight are from the exact UVEK zinc oxide inventory.
    scrap_mass = 0.84526
    reviews["bp-2884ba578c4664f2"] = {
        "target": {"recipe_ref": oxide_recipe},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": oxide_reason,
        "evidence": oxide_evidence,
        "recipe": {
            "name": "Zinc oxide, at plant, from post-consumer zinc",
            "reference product": "zinc oxide",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {**_native("Zinc oxide, at plant", "RER", "kilogram"), "type": "technosphere", "amount": 1},
                {**_native("Iron scrap, at plant", "RER", "kilogram"), "type": "technosphere", "amount": -scrap_mass},
                {"recipe": zinc_stock, "amount": scrap_mass, "zero_burden_supplier": zinc_stock_binding},
            ],
            "rationale": oxide_reason,
            "evidence": oxide_evidence,
        },
    }

    selenium_recipe = "clic-selenium-with-copper-anode-slime"
    selenium_evidence = [
        *cis_evidence,
        "https://doi.org/10.3390/su18126273",
        "Paschalidou et al. (2026), section 2.4, selenium grade from a global refinery survey",
        "https://rmis.jrc.ec.europa.eu/uploads/CRM_2020_Factsheets_non-critical_Final.pdf",
        "JRC (2020), selenium factsheet, recovery from copper anode slime",
        "Exact UVEK 2025 selenium finishing and allocated primary-copper anode slime inventories",
    ]
    selenium_reason = (
        "The reviewed CIS laminate buys elemental selenium. Add the copper anode slime missing from "
        "the native finishing inventory. Use the allocated UVEK raw slime as the feed for a single-output "
        "selenium finishing model. The public survey gives 7% selenium in raw slime and the recovery "
        "scenario uses 90%. Other grades, recoveries and joint precious-metal refining allocations "
        "are possible. Preserve the native finishing inputs and the recorded selenium mass."
    )
    reviews["bp-473d497e4a30c161"] = {
        "target": {"recipe_ref": selenium_recipe},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": selenium_reason,
        "evidence": selenium_evidence,
        "recipe": {
            "name": "Selenium, at plant, with copper anode slime supply",
            "reference product": "selenium",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {**_native("Selenium, at plant", "RER", "kilogram"), "type": "technosphere", "amount": 1},
                {
                    **_native(
                        "Anode slime, silver and tellurium containing, primary copper production", "GLO", "kilogram"
                    ),
                    "type": "technosphere",
                    "amount": 1 / (0.07 * 0.90),
                },
            ],
            "rationale": selenium_reason,
            "evidence": selenium_evidence,
        },
    }
    pipeline_evidence = [
        "https://doi.org/10.1016/j.ijggc.2013.03.003",
        "https://clic.psi.ch/datasets/pipeline-supercritical-carbon-dioxide/",
        "https://chemrxiv.org/engage/api-gateway/chemrxiv/assets/orp/resource/item/60c7593a4c8919c972ad4d29/original/si-life-cycle-assessment-of-direct-air-carbon-capture-and-storage-with-low-carbon-energy-sources.pdf",
        "The corresponding UVEK 2025 pipeline construction inventory and its direct suppliers",
    ]
    air_transport = (
        "https://www.dflca.ch/inventories/Hintergrund/Messmer_Frischknecht_2016-LCI-Air-Transport-Services_v2.0.pdf"
    )
    pipeline_aviation_evidence = [
        *pipeline_evidence,
        air_transport,
        "Messmer and Frischknecht (2016), section 3.2 and tables 3.2 and 3.5",
        "Exact UVEK 2025 single-engine freight and cruise-only inventories have the same inputs and outputs",
    ]
    helicopter_recipe = "clic-single-engine-helicopter-flight-hour"
    helicopter_reason = (
        "The reviewed carbon dioxide pipeline records flight hours independently of take-off and landing. "
        "The native single-engine inventory without these cycles equals the native freight inventory "
        "in all inventory exchanges. The source report and native kerosene basis define one flight hour, "
        "although the catalog labels the reference year. Preserve the actual flight hours and separate cycles. "
        "UVEK uses a Swiss single-engine model with its own fuel supply and emissions instead of a global fleet."
    )
    reviews["bp-3cecf2e64b5b1f44"] = {
        "target": {"recipe_ref": helicopter_recipe},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": helicopter_reason,
        "evidence": pipeline_aviation_evidence,
        "recipe": {
            "name": "Transport, single-engine helicopter, flight hour without take-off and landing",
            "reference product": "transport, helicopter, kerosene",
            "location": "CH",
            "unit": "hour",
            "inputs": [
                {
                    **_native("Transport, passenger, helicopter, single-engine, without LTO", "CH", "year"),
                    "type": "technosphere",
                    "amount": 1,
                }
            ],
            "rationale": helicopter_reason,
            "evidence": pipeline_aviation_evidence,
        },
    }
    for rule_id, name, unit, factor, reason, evidence in (
        (
            "bp-d954f07e666d8132",
            "Transport, helicopter, single-engine, LTO cycle",
            "unit",
            1,
            "The carbon dioxide pipeline records take-off and landing separately from flight hours. Restore "
            "the original Swiss single-engine cycle and retain the cycle count. This aircraft and its "
            "emissions inventory differ from the later generic fleet.",
            pipeline_aviation_evidence,
        ),
        (
            "bp-b39070e2c2728597",
            "Disposal, mineral wool, 0% water, to construction waste landfill",
            "kilogram",
            -1,
            "The pipeline explicitly sends used mineral-wool insulation to a Swiss construction landfill. "
            "Link to the landfill inside the native disposal inventory at its gate. The archive carries "
            "its own freight. Preserve the waste mass and apply the native landfill infrastructure and "
            "insulation waste composition.",
            pipeline_evidence,
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, "CH", unit),
            "factor": factor,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": evidence,
        }

    solvent_evidence = [
        "https://doi.org/10.1016/j.ijggc.2013.03.003",
        "https://www.rsc.org/suppdata/d3/ee/d3ee03875k/d3ee03875k1.pdf",
        "Table S3 records separate road and rail freight for the Volkart solvent inventory",
        "https://clic.psi.ch/datasets/selexol-dimethylether-of-polyethylene-glycol/",
    ]
    for rule_id, name, reason in (
        (
            "bp-6c86005a2117819c",
            "Dimethyl sulphate, at plant",
            "The solvent foreground buys liquid dimethyl sulfate as a material input and records its own "
            "delivery. The native model represents dimethyl ether and sulphur trioxide production at the "
            "European plant gate. Foreground freight remains separate. The native process has incomplete "
            "emissions data and a different production inventory.",
        ),
        (
            "bp-4cfebace89e5bd1c",
            "Triethylene glycol, at plant",
            "The solvent foreground buys virgin triethylene glycol by mass and records its delivery. "
            "The native European plant supplies the same glycol from ethylene oxide and allocates "
            "among the three glycol co-products. Plant allocation and energy differ. Keep the original "
            "freight and reagent mass.",
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": solvent_evidence,
        }
    borehole_evidence = [
        "https://doi.org/10.1016/j.ijggc.2013.03.003",
        "https://clic.psi.ch/datasets/drilling-deep-borehole/",
        "https://www.doka.ch/CCSDiplomaWildbolz07.pdf",
        "Wildbolz (2007), section 4.4.2.1, and the exact original UVEK 2025 deep borehole inventory",
    ]
    for rule_id, name, location, unit, reason, references in (
        (
            "bp-07968f74bde91ad7",
            "Diesel, burned in diesel-electric generating set",
            "GLO",
            "megajoule",
            "The original borehole model uses diesel fuel consumed on site per metre drilled. Its archived "
            "quantity matches the same physical fuel demand in the original UVEK inventory and the "
            "published drilling inventory. The 3.6 generator reference describes electrical output. The "
            "unchanged historical demand and the native fuel inventory support treating the archived quantity "
            "as fuel, the reference basis restored in 3.7. Preserve that quantity in this foreground. The native estimate "
            "has different engine capacity, exhaust and capital assumptions.",
            [
                "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/change-report_v3-7_20200918.pdf",
                "https://chemrxiv.org/engage/api-gateway/chemrxiv/assets/orp/resource/item/60c7593a4c8919c972ad4d29/original/si-life-cycle-assessment-of-direct-air-carbon-capture-and-storage-with-low-carbon-energy-sources.pdf",
                "https://link.springer.com/article/10.1186/s40517-014-0008-y",
            ],
        ),
        (
            "bp-c6f0c708990e4109",
            "Barite, at plant",
            "RER",
            "kilogram",
            "The original borehole model specifies barite for the drilling fluid. The native plant "
            "proxy covers regional barite extraction, process electricity and short transport. Use the "
            "original historical proxy and keep the reported mass and separate freight. The later source "
            "models beneficiation explicitly. The native proxy has no independently specified grading "
            "or separately resolved beneficiation.",
            ["https://pubs.usgs.gov/myb/vol1/2022/myb1-2022-barite.pdf"],
        ),
        (
            "bp-9c3675cc3a3f003c",
            "Portland cement, strength class Z 42.5, at plant",
            "CH",
            "kilogram",
            "The borehole inventory specifies Swiss Portland cement at the plant. The original native "
            "cement covers Portland clinker and grinding and supplies the same binder function in the "
            "well inventory. Retain the cement mass and the foreground freight. The cement production "
            "mix and vintage differ.",
            [],
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, location, unit),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": [*borehole_evidence, *references],
        }

    ferrosilicon_recipe = "clic-ferrosilicon-75-chinese-procurement"
    ferrosilicon_reason = (
        "The non-oriented electrical steel inventory buys ferrosilicon by alloy mass. Use a conventional "
        "Chinese 75% silicon alloy as a procurement proxy for that foreground's global supplier. "
        "The helper represents submerged-arc reduction and industrial delivery using published operating data. "
        "It uses prepared iron scrap and the native metallurgical-silicon models for the quartz, electrode "
        "and slag treatment proxies. The native furnace represents capital equipment per lifetime output. "
        "Cooling water is modelled as evaporative makeup in a closed loop. Captured silica fume is "
        "landfilled in this case, with all production burdens assigned to the alloy. Stack factors use "
        "separate Chinese and international sources, with fine particulate and aggregate PAH proxies. "
        "Upstream supply geography, electrode manufacture, waste treatment and delivery depend on the "
        "procurement scenario. The measured input estimates and published emission factors describe "
        "different surveys and serve as representative factors rather than a single plant balance."
    )
    ferrosilicon_evidence = [
        "https://susproc.jrc.ec.europa.eu/product-bureau/sites/default/files/2026-03/Task%204%20LCA%20analysis_0.pdf",
        "https://www.usgs.gov/centers/national-minerals-information-center/china",
        "https://cdn.ymaws.com/www.intlmag.org/resource/resmgr/docs/membership_central/mg_industry_studies/IMA_Life_Cycle_Analysis_Stud.pdf",
        "https://files.sciengine.com/pdfs/1007-7545/9DE56A51D4D84BB28DD9947A31C0A471.pdf",
        "https://publications.jrc.ec.europa.eu/repository/bitstream/JRC107041/kjna28648enn.pdf",
        "https://www.ipcc-nggip.iges.or.jp/public/2006gl/pdf/3_Volume3/V3_4_Ch4_Metal_Industry.pdf",
        "https://www.miljodirektoratet.no/globalassets/publikasjoner/M704/M704.pdf",
        "https://environmentclearance.nic.in/writereaddata/Online/TOR/22_Jun_2022_18235964792131372PFRwithAnnexure.pdf",
        "UVEK 2025 Chinese metallurgical-grade silicon, coke and furnace inventory documentation",
    ]
    reviews["bp-ab66d17baa663f1c"] = {
        "target": {"recipe_ref": ferrosilicon_recipe},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": ferrosilicon_reason,
        "evidence": ferrosilicon_evidence,
        "recipe": {
            "name": "Ferrosilicon, 75% silicon, conventional Chinese supply, delivered",
            "reference product": "ferrosilicon",
            "location": "CN",
            "unit": "kilogram",
            "inputs": [
                {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                for name, location, unit, amount in (
                    # IMA Tables 6 and 7. The native RER coke inventory defines 28.6 MJ per kg.
                    ("Electricity, medium voltage, at grid", "CN", "kilowatt hour", 8.5),
                    ("Hard coal coke, at plant", "RER", "megajoule", 28.6),
                    ("Silica sand, at plant", "DE", "kilogram", 1.9),
                    ("Iron scrap, at plant", "RER", "kilogram", 0.24),
                    ("Graphite, at plant", "RER", "kilogram", 0.06),
                    ("Transport, freight, lorry, 16t-32t gross weight, fleet average", "RER", "ton kilometer", 0.2),
                    ("Electric arc furnace converter", "RER", "unit", 1 / (500_000 * 1_000 * 50)),
                    # Rounded from 20 m³/day at 13,827 tonnes/year in the closed-loop plant scenario.
                    ("Tap water, at user", "RER", "kilogram", 0.5),
                    # Midpoint of JRC Table 8.26 and native Chinese MG-silicon slag per kg of product.
                    ("Disposal, inert waste, 5% water, to construction waste landfill", "CH", "kilogram", 0.25),
                    (
                        "Disposal, slag from MG silicon prod., 0% water, to construction waste landfill",
                        "CH",
                        "kilogram",
                        0.025,
                    ),
                )
            ]
            + [
                {"name": name, "type": "biosphere", "categories": ["air"], "unit": unit, "amount": amount}
                for name, unit, amount in (
                    # Chinese study Table 4. Power supply emissions belong to the grid above.
                    ("Carbon dioxide, fossil", "kilogram", 2.79),
                    ("Carbon monoxide, fossil", "kilogram", 0.02334),
                    ("Sulfur dioxide", "kilogram", 0.000125),
                    ("Nitrogen oxides", "kilogram", 0.00033),
                    ("Particulate Matter, < 2.5 um", "kilogram", 0.00141),
                    # IPCC Table 4.7 and Norwegian Environment Agency Table 4.16, respectively.
                    ("Methane, fossil", "kilogram", 0.001),
                    ("PAH, polycyclic aromatic hydrocarbons", "kilogram", 0.0000015),
                    ("Water", "cubic meter", 0.0005),
                )
            ],
            "rationale": ferrosilicon_reason,
            "evidence": ferrosilicon_evidence,
        },
    }
    pelamis_pvc = {
        "target": _native("Polyvinylchloride, suspension polymerised, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The two Pelamis inventories use suspension-polymerised PVC by mass with no specific "
            "resin grade, producer or supply route. The old global market splits into five regional "
            "purchases for the same bulk resin. The native European plant supplies suspension PVC "
            "before forming. Keep the combined resin mass and the platform's separate extrusion. "
            "The native model uses its own production mix and omits finished-resin distribution."
        ),
        "evidence": [PELAMIS_CORRECTION, PELAMIS_COATING_INVENTORY, PVC_PROFILES],
    }
    for rule_id in (
        "bp-de4dae29e1325ae4",
        "bp-d2d7f0ba8896d6db",
        "bp-d60cfd3a952ede13",
        "bp-e18cb40b07da40f8",
    ):
        reviews[rule_id] = pelamis_pvc
    reviews["bp-39082305d5dfda95"] = {
        "target": _native("Electricity, high voltage, production CN, at grid", "CN", "kilowatt hour"),
        "factor": 1,
        "reason": (
            "The public Chaerhan workbook specifies the Northwest China high-voltage production mix for brine "
            "mining and concentration, battery-grade lithium carbonate production and reverse-osmosis water. "
            "The native domestic production mix supplies the same voltage with the 2023 national generation "
            "mix and its own transmission network and losses. The Chinese ministry's 2023 national grid CO2 "
            "factor is about 4% lower than the Northwest factor. It is a regional screening check; Qinghai's "
            "provincial factor and other environmental profiles can differ substantially. Keep each archived "
            "electricity demand and use the native national proxy only for the three reviewed inventories."
        ),
        "evidence": [
            "https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx",
            "Workbook sheet PR8_Li2CO3_CN_Chaerhan_Brines, rows 10–20, 35–44 and 58",
            "https://www.mee.gov.cn/xxgk2018/xxgk/xxgk01/202512/W020251231726284332528.pdf",
            "MEE and NBS, 2023 electricity CO2 factors, tables 1–3",
            "Exact UVEK 2025 high-voltage domestic production mix for China",
        ],
    }
    reviews["bp-bdd23386b11f2233"] = {
        "target": _native("Soda, powder, at plant", "RER", "kilogram"),
        "factor": 1,
        "reason": (
            "The published Chaerhan model calculates the dry sodium carbonate mass for lithium carbonate "
            "precipitation and adds water separately. The native Solvay powder supplies dry sodium carbonate. "
            "Keep the recorded reagent mass and water use. The native powder uses European inputs and "
            "calcium chloride allocation and omits finished-product transport. The original study gives "
            "no supplier or delivery route for this reagent."
        ),
        "evidence": [
            "https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx",
            "Workbook sheet PR8_Li2CO3_CN_Chaerhan_Brines, row 46",
            "https://www.research-collection.ethz.ch/server/api/core/bitstreams/e07754a3-4edc-4dd1-a75b-7b54caaa1d8b/content",
            "Schenker, Table A.1, first lithium carbonate precipitation and deionized water demand",
        ],
    }
    reviews["bp-b5f918f3f46c2bf1"] = {
        "target": _native("Soda, powder, at plant", "RER", "kilogram"),
        "factor": 1,
        "reason": (
            "The original Chaerhan precipitation inventory calculates dry sodium carbonate and adds water "
            "separately. Its global soda ash supplier splits into regional light soda ash markets during "
            "release migration. The native Solvay powder provides the same carbonate reagent on the dry basis. "
            "Preserve the combined reagent mass and the recorded water demand. The original study gives no "
            "supplier or delivery route. The native European model ends at the plant and uses its own inputs "
            "and calcium chloride allocation."
        ),
        "evidence": [
            "https://zenodo.org/records/8228815",
            "Schenker workbook, LCI - Chaerhan salt lake, rows 60–64",
            "https://www.research-collection.ethz.ch/server/api/core/bitstreams/e07754a3-4edc-4dd1-a75b-7b54caaa1d8b/content",
            "Schenker, Appendix A.2, Table A.15, first carbonate precipitation",
            "Exact UVEK 2025 dry Solvay soda powder at the plant",
        ],
    }
    argentina_lithium_workbook = "https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx"
    reviews["bp-a38412fa92e914af"] = {
        "target": _native("Heat, at cogen 1MWe lean burn, allocation exergy", "RER", "megajoule"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed Olaroz inventories buy useful heat from the specified lean-burn natural-gas "
            "cogenerator. The mine report describes an on-site closed hot-water circuit recovering engine "
            "exhaust heat. The native heat and electricity suppliers use the same named 1 MWe design "
            "and exergy allocation as the archived background suppliers. Keep the heat and electricity "
            "quantities separately. Use the native European gas supply, infrastructure and emissions."
        ),
        "evidence": [
            argentina_lithium_workbook,
            "Workbook sheet PR7_Li2CO3_AR_Olaroz_Brines, rows 28–60",
            "https://zenodo.org/records/8228815",
            "https://www.sec.gov/Archives/edgar/data/1977303/000114036123053422/ny20009544x11_ex96-2.htm",
            "Olaroz technical report, sections 14.4.1–14.4.2",
        ],
    }
    hombre_muerto_caustic = {
        "target": _native("Sodium hydroxide, 50% in H2O, membrane cell, at plant", "RER", "kilogram"),
        "factor": 1,
        "reason": (
            "The Hombre Muerto North design uses technical-grade sodium hydroxide for pH control. "
            "The archived neutralising-agent link selects sodium hydroxide as its sole chemical, on an "
            "active mass basis, and the release migration splits this supplier by region. Each successor "
            "uses the existing native membrane-cell inventory on the same active basis. Membrane cells "
            "operate commercially in Argentina. The native model uses European inputs, its own co-product "
            "allocation and a factory-gate boundary. Keep the combined active mass and the separately "
            "modelled water. The design does not name a supplier or delivery route."
        ),
        "evidence": [
            argentina_lithium_workbook,
            "Workbook sheet PR9_Li2CO3_AR_HombreM_Brines, row 48",
            "https://minedocs.com/20/Hombre_Muerto_North-PEA-06032019.pdf",
            "Knight Piésold and JDS Energy & Mining, sections 13.2.2.3 and 17.3.3",
            "https://unipar.com/es/productos/soda-caustica-liquida",
            "Exact ecoinvent 3.12 neutralising-agent suppliers and UVEK 2025 membrane-cell production",
        ],
    }
    for rule_id in ("bp-5bef9c3cf56c07fd", "bp-4fdb7f9aa7160e11"):
        reviews[rule_id] = hombre_muerto_caustic

    cleaning_carbonate = {
        "target": _native("Soda, powder, at plant", "RER", "kilogram"),
        "factor": 1.325,
        "clear_shared_loss": True,
        "reason": (
            "The published battery-container surface cleaning inventory explicitly uses a soda ash "
            "neutralising-agent link. The release migration splits the link geographically. Each successor "
            "uses the same dry Solvay sodium carbonate as the native powder. By complete acid neutralisation, "
            "one mole of sodium carbonate accepts two protons, so one kilogram of NaOH-equivalent capacity "
            "requires 1.325 kilograms of dry soda ash. The native plant uses European inputs, its own calcium "
            "chloride allocation and a factory-gate boundary. Keep the original capacity and separate acid, "
            "water and wastewater exchanges. The archived dose differs from the earlier caustic soda inventory. "
            "This link follows the published CLIC soda ash scenario."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693",
            "https://clic.psi.ch/datasets/cleaning-surface-production-for-sib-battery/",
            "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx",
            "Zhang et al., inventory_chemical sheet, rows 127–136",
            "https://doi.org/10.1007/s11367-021-01976-0",
            "Chordia et al., supporting information, Tables S5-9 and S7-19",
            "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/29293/export",
            "https://www.nemi.gov/methods/method_pdf/9212/",
            "UVEK 2025 European Solvay soda powder inventory",
        ],
    }
    for rule_id in ("bp-c0c6ae8881712f37", "bp-7c27ffa9177e6568"):
        reviews[rule_id] = cleaning_carbonate

    reviews["bp-ac05197a0852076a"] = {
        "target": _native("Steel, converter, low-alloyed, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The published sodium-ion cell container uses European low-alloy steel stock and records "
            "sheet rolling, cleaning and plating separately. Both steel datasets cover primary European "
            "basic-oxygen-furnace steelmaking and supply cast stock by mass. The native model uses "
            "different charge, alloying, utility and residue assumptions. Keep the model's generic steel "
            "stock and its separate forming, coating and freight exchanges."
        ),
        "evidence": [
            "https://clic.psi.ch/datasets/21700-container-production-for-sib-battery/",
            "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx",
            "Zhang et al., inventory_chemical sheet, rows 114–126",
            UVEK_STEEL_INVENTORIES,
            "https://data.probas.umweltbundesamt.de/datasetdetail/process.xhtml?lang=en&uuid=fa6b3081-da1f-593f-8b4c-134c38ea7f89",
            "Exact UVEK 2025 European low-alloyed converter-steel inventory",
        ],
    }
    reviews["bp-7e6ad253b8455774"] = {
        "target": _native("Transport, freight, rail", "RER", "ton kilometer"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The source aggregates Swiss and other European electric and diesel rail freight. The native "
            "European fleet-average service supplies a tonne-kilometre of the same transport mode, including "
            "electric and diesel traction, rolling stock and railway infrastructure. Its country weights, "
            "traction energy, equipment and infrastructure estimates follow its own European fleet model. "
            "Keep the signed freight demand and the separate road legs. The link covers the generic RER "
            "service and uses the native model's technology mix and allocation."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693",
            "https://support.ecoinvent.org/transport",
            "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/6719",
            "Exact ecoinvent 3.12 RER rail group, its CH and Europe without Switzerland suppliers, and UVEK 2025 rail",
        ],
    }
    station_waste_evidence = [
        "CLIC published fuel-at-station foregrounds in Zenodo archive 24278693, https://zenodo.org/records/24278693",
        f"Jungbluth and Meili (2018), mineral-oil distribution, tables 9.3 and 9.4, {OIL_PRODUCT_DISTRIBUTION}",
    ]
    for rule_id, name, unit, reason in (
        (
            "bp-35c7a09fc71ff9db",
            "Treatment, sewage, to wastewater treatment, class 2",
            "cubic meter",
            "The ethanol station wrappers reproduce the ordinary used-water demand from the fuel-distribution "
            "inventory. It assigns that stream to the native Swiss class 2 sewage treatment. Use the recorded "
            "volume. The native treatment includes sewer infrastructure, and the archived generic treatment "
            "used a different plant scale and geography. Oily runoff and separator sludge are separate streams.",
        ),
        (
            "bp-017349b2cbda287c",
            "Treatment, rainwater mineral oil storage, to wastewater treatment, class 2",
            "cubic meter",
            "The ethanol station wrappers reproduce the contaminated runoff volume from the petrol and "
            "diesel distribution inventory. Use the native Swiss treatment explicitly specified in that inventory. "
            "The archived generic market routes some water to direct release. The native model treats the "
            "recorded volume and uses its own sewer, treatment and effluent assumptions.",
        ),
        (
            "bp-bff3edbd14ec0e95",
            "Disposal, separator sludge, 90% water, to hazardous waste incineration",
            "kilogram",
            "The ethanol station wrappers reproduce the wet oil-separator sludge demand from the petrol and "
            "diesel distribution inventory. The market's waste suppliers treat separator sludge. Use the "
            "native Swiss hazardous-waste incinerator, preserving the received wet mass. The native inventory "
            "uses its own recovery and residue assumptions and starts at waste receipt.",
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, "CH", unit),
            "factor": -1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": [
                *station_waste_evidence,
                "Exact ecoinvent 3.12 and UVEK 2025 waste-service reference flows",
            ],
        }
    for rule_id in (
        "bp-64d27d9b41870b7d",
        "bp-bad5423fd503d150",
        "bp-36935fcb496acfd3",
        "bp-0460c70592f60770",
        "bp-1e572a24c4c85844",
        "bp-7664f1609c9684c2",
        "bp-302e3e90194d0d8e",
    ):
        reviews[rule_id] = {
            "target": _native("Disposal, municipal solid waste, 22.9% water, to sanitary landfill", "CH", "kilogram"),
            "factor": -1,
            "reason": (
                "All four signed waste demands in the reviewed ethanol stations match the petrol and diesel "
                "distribution inventory. Its mixed solid waste goes to a Swiss sanitary landfill. The version "
                "route distributes one archived waste demand across seven market identities. Use the native "
                "landfill for the total wet mass, with its own treatment and release assumptions from waste receipt. "
                "The regional markets use other routes and include market freight. The Swiss treatment is a proxy "
                "for the archived station locations and applies only to this evidenced distribution model."
            ),
            "evidence": [
                *station_waste_evidence,
                "Jungbluth et al. (2007), ethanol distribution, table 16.36, "
                "https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf",
                "Exact ecoinvent 3.12 and UVEK 2025 waste-service reference flows",
            ],
        }
    reviews["bp-6501bd73396374f4"] = {
        "target": _native("Heat, light fuel oil, at boiler 100kW, average", "CH", "megajoule"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed ethanol station inventories use small-scale useful heat for storage and station operation. "
            "The ethanol distribution study specifies a 100 kW light-fuel-oil boiler for that duty. Use the native "
            "boiler as a proxy for the broader non-gas utility market, with the native fuel, efficiency and releases. "
            "Keep each archived megajoule and the separately modelled electricity, transport and waste services."
        ),
        "evidence": [
            "Published CLIC ethanol station inventories in Zenodo archive 24278693, https://zenodo.org/records/24278693",
            "Jungbluth et al. (2007), ethanol distribution, table 16.36, "
            "https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf",
            "Jungbluth and Meili (2018), oil boiler heat, section 3.3 and table 7.4, "
            "https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2018_LCI_of_oil_heating_systems.pdf",
            "Exact ecoinvent 3.12 and UVEK 2025 heat-service reference flows",
        ],
    }
    reviews["bp-090187e1cd9f8fc7"] = {
        "target": _native("Disposal, municipal solid waste, 22.9% water, to municipal incineration", "CH", "kilogram"),
        "factor": -1,
        "reason": (
            "The reviewed fuel-at-station models send mixed station waste to the Swiss municipal solid waste market. "
            "The distribution study distinguishes it from sanitary used water, oily runoff and separator sludge. "
            "Controlled incineration dominates the archived Swiss supplier. The native incinerator covers the same mixed "
            "waste from the receiving gate, with its domestic controls, ash handling and recovery assumptions. "
            "It omits market freight "
            "and the small alternate routes, including the legacy distribution study's landfill pathway. Local checks found "
            "less freight influence on climate and acidification than on fossil energy and particulate matter. "
            "Keep the recorded mass as a treatment demand and retain all foreground transport."
        ),
        "evidence": station_waste_evidence,
    }
    reviews["bp-dfd19ab20aef043f"] = {
        "target": _native("Disposal, separator sludge, 90% water, to hazardous waste incineration", "CH", "kilogram"),
        "factor": -1,
        "reason": (
            "The reviewed fuel-at-station withdrawals match the oil-separator sludge waste specified in the distribution "
            "study. Both treatment suppliers in the source market describe separator sludge despite its fly ash and scrubber "
            "sludge label. The native Swiss hazardous-waste incinerator treats wet separator sludge by kilogram and has its "
            "own energy recovery, combustion and residue assumptions. Its boundary starts at waste receipt and lacks "
            "market freight. Preserve the recorded wet mass as a treatment demand. The signed credits need evidence "
            "for their intended substitution."
        ),
        "evidence": station_waste_evidence,
    }
    reviews["bp-f1810846999bc5bf"] = {
        "target": _native("Heat, light fuel oil, at boiler 100kW, average", "CH", "megajoule"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed CLIC station wrappers use small-scale Swiss heat and exclude natural gas. The original fuel "
            "distribution inventory uses a 100 kW light-fuel-oil boiler for the same storage utility. Light fuel oil "
            "is the largest component of the archived market. Use the native boiler's useful heat output and preserve "
            "the recorded megajoules, site electricity and freight. This proxy replaces the broader source technology "
            "mix with the documented station heating technology. A read-only comparison found higher climate and "
            "nonrenewable-energy impacts and lower particulate-matter impacts for the native boiler heat."
        ),
        "evidence": [
            *station_waste_evidence,
            "Jungbluth et al. (2007), bioenergy inventory, table 2.2, "
            "https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf",
            "Jungbluth and Meili (2018), oil boiler heat, section 3.3 and table 7.4, "
            "https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2018_LCI_of_oil_heating_systems.pdf",
        ],
    }
    femo_evidence = [
        "Lai et al., ferromolybdenum workbook, sheets PR1, PR2 and PR3, "
        "https://zenodo.org/records/15075067/files/Mo_LCIs_BW_Final_v1.xlsx",
        "Wei et al., ferromolybdenum production, Table 4 and supplementary Table 4, "
        "https://doi.org/10.1007/s40831-019-00260-8",
        "FOEN iron and steel inventories, pellet production and scrap preparation, " + UVEK_STEEL_INVENTORIES,
    ]
    for rule_id, name, location, reason in (
        (
            "bp-432926f797c65cd6",
            "Pellets, iron, at plant",
            "GLO",
            "Wei et al. model a purchased iron pellet charge by mass. The RAWCLIC workbook uses a crude iron ore "
            "market as its proxy. Use the native complete pellet supply, including beneficiation and pelletizing, "
            "for these three FeMo inventories. Keep the recorded charge kilograms. The target uses its own "
            "grade, feedstock, fuel and freight assumptions and stops at the pellet plant.",
        ),
        (
            "bp-aaad45c466e08242",
            "Quicklime, milled, packed, at plant",
            "CH",
            "Wei et al. specify CaO as the slag-forming reagent and model limestone burning for its production. "
            "The RAWCLIC workbook picked the old packed lime label that later became packed limestone. Restore "
            "packed quicklime for this exact reagent charge, preserving each kilogram. Native materials, fuel "
            "and packaging follow the Swiss model at the plant gate. The original study assumes local supply.",
        ),
        (
            "bp-e4d29736d626d202",
            "Iron scrap, at plant",
            "RER",
            "The FeMo charges buy scrap as a positive iron-bearing feed. The source market includes sorting and "
            "pressing. The native European process includes collection, transport to the scrap yard, sorting "
            "and pressing, with its own freight modes, sourcing and preparation estimates. It supplies prepared "
            "scrap before furnace use and final delivery. Keep each recorded mass and the separate pellet charge.",
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, location, "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": reason,
            "evidence": femo_evidence,
        }
    reviews["bp-646012c1e3a5e346"] = {
        "target": _native("Quicklime, milled, packed, at plant", "CH", "kilogram"),
        "factor": 1,
        "reason": (
            "The two reviewed RAWCLIC European alumina models reproduce the IAI survey's calcined lime "
            "doses. The archived packed-lime market resolves to packed limestone after the release migration. "
            "Restore quicklime for these reagent demands and preserve the recorded kilograms. Use the native "
            "Swiss plant-gate inventory as a proxy. It includes milling and bags, and the survey does not "
            "specify the supplier, packaging or finished-lime delivery."
        ),
        "evidence": [
            "https://international-aluminium.org/resources/2019-life-cycle-inventory-lci-data-and-environmental-metrics/ "
            "(2019 LCI data v3, Europe and Russia and Other Euro product sheets E18)",
            "https://zenodo.org/records/15075067/files/Al_LCIs_BW_Final_v2.xlsx "
            "(PR4_Al_EUR row 12 and PR5_Al_ROE row 13)",
        ],
    }
    reviews["bp-c1de7d85c9c3190c"] = {
        "target": _native("Heat, wood pellets, at furnace 50kW", "CH", "megajoule"),
        "factor": 1,
        "reason": (
            "The Aitik mine and concentrator buy two positive quantities of useful heat from local pellet "
            "boilers. The original study models 20–120 kW equipment and excludes direct auxiliary electricity "
            "from heat because it is counted separately in the foreground. Use the native 50 kW boiler as a "
            "capacity-class proxy and keep both heat quantities and the foreground electricity. Native Swiss "
            "fuel, emissions and efficiency differ. Its direct auxiliary electricity adds less than 0.001% "
            "of the recorded electricity and at most 0.021% in any tested EF 3.1 midpoint category for the "
            "combined heat and electricity supplies. The native direct link retains this overlap."
        ),
        "evidence": [
            "https://doi.org/10.1007/s11367-021-02018-5 (Supplement SM-A, rows 6, 23, 40 and 41)",
            "https://zenodo.org/records/15075067/files/Cu_LCIs_BW_Final_v2.xlsx "
            "(PR13_Cu_SE_Pyro, rows 11–12 and 17–18)",
            "https://www.bafu.admin.ch/dam/de/sd-web/nvfAUu7H1nBr/life-cycle-inventories-of-heating.pdf "
            "(wood pellet boiler capacity classes and useful heat)",
            "Exact UVEK 2025 50 kW pellet heat and Swedish high-voltage electricity inventories, "
            "EF 3.1 midpoint comparison with and without the Swiss auxiliary demand",
        ],
    }
    reviews["bp-68faa29ecd203ad4"] = {
        "target": _native("Heat, wood pellets, at furnace 50kW", "CH", "megajoule"),
        "factor": 1,
        "reason": (
            "The NewRide charger bill of materials names useful heat from a Swiss 50 kW wood-pellet furnace. "
            "Restore that supplier for the onboard charger and auxiliary converter that use the same "
            "manufacturing reference. Keep useful megajoules and separate electricity. The native model uses "
            "its own fuel supply, efficiency and emissions."
        ),
        "evidence": [
            "https://www.newride.ch/documents/Forschungsprojekt_E-Scooters_2013/"
            "Anhang_zu_Schlussbericht_E-Scooter_2013.pdf#page=66 (BRUSA charger heat row)",
            "https://zenodo.org/records/24278693 (records 3754 and 3755, retained useful heat)",
            "Exact UVEK 2025 Swiss 50 kW wood-pellet furnace model, useful megajoule reference",
        ],
    }
    coal_gasification_evidence = [
        "https://clic.psi.ch/datasets/hydrogen-production-coal-gasification/",
        "https://clic.psi.ch/datasets/hydrogen-production-coal-gasification-with-ccs/",
        "https://doi.org/10.1016/j.jclepro.2022.132514",
    ]
    reviews.update(
        {
            "bp-2fec29dcd42e8b41": {
                "target": _native(
                    "Transport, freight, lorry, diesel, 40t gross weight, 2002, EURO-III, long haul",
                    "RER",
                    "ton kilometer",
                ),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "Schenker's Atacama workbook specifies a heavy Euro III diesel lorry for transporting "
                    "concentrated brine from the salar to the chemical plant. Use the same native heavy Euro III "
                    "long-haul supplier already reviewed for the source market that passes through this "
                    "transport process. Keep the published tonne-kilometres. The European model uses its own "
                    "diesel supply, payload, road infrastructure and driving cycle."
                ),
                "evidence": [
                    "https://zenodo.org/records/8228815",
                    "https://doi.org/10.1016/j.resconrec.2022.106611",
                    "https://doi.org/10.1007/s11367-024-02378-8",
                    "Exact ecoinvent 3.12 and UVEK 2025 heavy Euro III diesel freight services",
                ],
            },
            "bp-9f9636dda90d67be": {
                "target": _native("Transport, freight, rail", "RER", "ton kilometer"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The reviewed Bayan Obo leaching worksheet purchases Chinese fleet-average rail freight "
                    "and lists road freight separately. The rail purchase specifies no cargo, traction class "
                    "or route. Use native European mixed-traction freight rail for the rail service. Both "
                    "models include locomotive operation, rolling stock and tracks. Track use, electrical "
                    "supply, traction shares and loading follow the native fleet model. Keep the recorded "
                    "rail tonne-kilometres and separate road demand."
                ),
                "evidence": [
                    "https://zenodo.org/records/15075067",
                    "https://doi.org/10.1016/j.resconrec.2025.108709",
                    "https://www.unece.org/sites/default/files/2024-05/Rail%20statistics%20on%20energy%20consumption%20and%20emissions%20-%20UIC.pdf",
                    "https://pmc.ncbi.nlm.nih.gov/articles/PMC13401036/",
                    "Exact ecoinvent 3.12 Chinese freight market and UVEK 2025 European fleet-average rail",
                ],
            },
        }
    )
    for rule_id in ("bp-29164e65cd34871f", "bp-5ede2be860ad337d", "bp-ef1c280e44de25d7"):
        reviews[rule_id] = {
            "target": _native("Hard coal supply mix", "CN", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The two reviewed coal-gasification inventories derive the unburned hard-coal feed from the "
                "Chinese study. Each originally uses one Rest-of-World hard-coal market and records the coal "
                "at its process mass. The version route subdivides this market. Apply the native Chinese "
                "hard-coal mix to each migrated share to preserve that total mass and represent Chinese "
                "procurement. The native steam-coal model supplies bulk, non-coking hard coal through regional "
                "storage with preparation, freight and losses. The CLIC record specifies no single coal grade. "
                "Supply vintages and coal properties vary. Keep the separate freight and gasification exchanges."
            ),
            "evidence": [
                *coal_gasification_evidence,
                SOLID_FOSSIL_FUELS,
                "Exact ecoinvent 3.12 cut-off market leaves and UVEK 2025 Chinese hard-coal supply",
            ],
        }
    for rule_id in (
        "bp-0569767606379956",
        "bp-44aac036417de331",
        "bp-66394d45f1ae5fbc",
        "bp-68d591256051d1d8",
        "bp-cf5910bd51b3c9bd",
        "bp-ddeb36567b9098d9",
        "bp-ebabd0c6b66f7ee6",
    ):
        reviews[rule_id] = {
            "target": _native("Aluminium oxide, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The two published coal-gasification workbooks buy bulk metallurgical aluminium oxide "
                "by kilogram. The version route divides the originally generic purchase among seven markets. "
                "Use the reviewed European refinery for each share to preserve the total quantity and the "
                "published bulk-grade proxy. The native Bayer process uses European material and utility "
                "supplies, its own residue handling and a factory-gate boundary. This loses the source "
                "market's producer mix and delivery. No activated alumina or other specialised processing "
                "is established by the workbooks."
            ),
            "evidence": [
                *coal_gasification_evidence,
                "Premise coal-gasification workbooks, conventional row 21 and capture row 23",
                "https://www.dflca.ch/inventories/Hintergrund/Stolz_Frischknecht_2016-Oekobilanz-Aluminium-Bauprodukte_v1.0-Web.pdf",
                "Stolz and Frischknecht, section 3.2, European aluminium-oxide refining to the factory gate",
            ],
        }
    for rule_id in (
        "bp-6b3e4af23a81b434",
        "bp-6f86cbd6961fdfc9",
        "bp-7ab29bd4ae95bc4a",
        "bp-c536e3fc733a22e3",
        "bp-d0d4b74627896ca6",
    ):
        reviews[rule_id] = {
            "target": {"recipe_ref": "clic-delivered-european-liquid-nitrogen"},
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed capture inventory originally buys bulk liquid nitrogen from a generic market. "
                "The version route splits this supply into five branches. Use the existing cryogenic nitrogen "
                "and heavy road freight recipe for each branch. Chinese producers document road tanker delivery "
                "and regional supply by the same technology. The case study gives no supplier or haul distance. "
                "The European plant and the existing road route are proxies for the process and delivery service. "
                "Keep the full mass of delivered liquid nitrogen and the separate capture inputs."
            ),
            "evidence": [
                *coal_gasification_evidence,
                "https://www.messergroup.cn/en/supply/bulk",
                "https://reportdocs.static.szse.cn/UpFiles/rasinfodisc1/202203/RAS_202203_00017E6884D6FB3FD27128AC31EFAC3F.pdf",
                LIQUID_OXYGEN_DELIVERY,
                "Exact ecoinvent 3.12 nitrogen markets and UVEK 2025 air separation and road freight",
            ],
        }
    reviews.update(
        {
            "bp-b1760645eb3dd03d": {
                "target": _native("Transport, freight, rail", "RER", "ton kilometer"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "Both reviewed coal-gasification inventories take this separately modelled rail service "
                    "from Simons and Bauer's German hard-coal scenario. Use native European fleet-average "
                    "freight rail for the recorded tonne-kilometres. It covers diesel and electric trains, "
                    "rolling stock, and rail infrastructure. Power, fleet mix, geography and loading differ. "
                    "The recorded inland-barge leg stays separate."
                ),
                "evidence": [
                    *coal_gasification_evidence,
                    "https://doi.org/10.1017/CBO9781139018036.006",
                    "https://www.psi.ch/sites/default/files/import/ta/PublicationTab/Bauer_2008.pdf",
                    "Exact ecoinvent 3.12 and UVEK 2025 fleet-average freight rail",
                ],
            },
            "bp-771ff30bce4560aa": {
                "target": _native("Disposal, gypsum, 19.4% water, to construction waste landfill", "CH", "kilogram"),
                "factor": -1,
                "clear_shared_loss": True,
                "reason": (
                    "Felder's coal-gasification table specifies a separate gypsum disposal flow. The two "
                    "reviewed foregrounds use the isolated gypsum mass at the inert landfill, with hard-coal "
                    "ash recorded separately. The Rest-of-World treatment describes the same service as the "
                    "already reviewed European version. The native Swiss landfill treats the mineral gypsum "
                    "fraction as calcium sulphate dihydrate. Its stated water is part of that mineral basis. "
                    "Preserve the waste mass and normalize the treatment demand sign. Landfill infrastructure, "
                    "leachate treatment and region follow the native inventory."
                ),
                "evidence": [
                    *coal_gasification_evidence,
                    "https://www.research-collection.ethz.ch/bitstream/handle/20.500.11850/150260/eth-30096-02.pdf#page=78",
                    "https://www.doka.ch/13_V_building_material_disposal.pdf",
                    "Exact ecoinvent 3.12 gypsum treatments and UVEK 2025 inert construction landfill",
                ],
            },
            "bp-8c3b3ceb3e9c8bef": {
                "target": _native("Disposal, hard coal ash, 0% water, to residual material landfill", "DE", "kilogram"),
                "factor": -1,
                "clear_shared_loss": True,
                "reason": (
                    "The two archived workbooks use residual-material landfill for the dry hard-coal residue from "
                    "Simons and Bauer's German hard-coal scenario. Figure 8 locates the slag stream at the gasifier "
                    "before syngas cleaning. Use native German hard-coal ash as the proxy for the specified landfill "
                    "service. Preserve the recorded residue mass as positive treatment demand and preserve the separate "
                    "gypsum. The native treatment models dry combustion ash. Its composition and modeled leaching can "
                    "differ materially from entrained-flow gasification slag."
                ),
                "evidence": [
                    *coal_gasification_evidence,
                    "https://doi.org/10.1017/CBO9781139018036.006",
                    "https://doi.org/10.3390/min8050202",
                    "https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf",
                    "Exact ecoinvent 3.12 treatment reference and UVEK 2025 DE dry hard-coal ash landfill",
                ],
            },
            "bp-48df3f130afafd5c": {
                "target": _native("Ammonia, liquid, at regional storehouse", "RER", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The reviewed capture inventory buys anhydrous liquid ammonia as a reagent by mass. "
                    "It specifies a generic market and gives no plant or ammonia production route. The native "
                    "regional stock supplies the same liquid chemical with production and freight. Use the "
                    "European conventional supply as a proxy. Its steam-reforming and oil feedstocks differ "
                    "from the coal-based production common in China. Keep the original reagent mass and the "
                    "separate capture process."
                ),
                "evidence": [
                    *coal_gasification_evidence,
                    "https://www.iea.org/reports/ammonia-technology-roadmap/executive-summary",
                    "Exact ecoinvent 3.12 liquid ammonia market and UVEK 2025 regional liquid ammonia storehouse",
                ],
            },
            "bp-c050583a8ee4b3d7": {
                "target": _native("Ammonia, liquid, at regional storehouse", "RER", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The reviewed US forest-residue fermentation inventories buy liquid ammonia by mass. "
                    "The native European regional store supplies the same reagent and includes delivery by "
                    "rail and road. Conventional natural-gas steam reforming serves both markets. The native "
                    "inventory also includes oil-based production and uses European feedstock and freight "
                    "assumptions. Keep the original mass of ammonia."
                ),
                "evidence": [
                    "https://zenodo.org/records/24278693",
                    "https://publications.anl.gov/anlpubs/2007/01/58217.pdf",
                    "https://pubs.usgs.gov/periodicals/mcs2026/mcs2026.pdf",
                    "Exact ecoinvent 3.12 North American ammonia market and UVEK 2025 regional liquid ammonia storehouse",
                ],
            },
            "bp-95da75538a86123f": {
                "target": _native("Liquid storage tank, chemicals, organics", "CH", "unit"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "Both reviewed coal-gasification inventories use a fraction of the generic capital module "
                    "for organic-liquid storage. The source and native inventories represent the same design "
                    "of four tanks with 16,000 cubic metres of combined capacity and a 50-year lifetime. "
                    "Preserve the recorded fraction of the full installation. Use the native installation's "
                    "construction, land occupation and dismantling assumptions."
                ),
                "evidence": [
                    *coal_gasification_evidence,
                    "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/3831/documentation",
                    "Exact ecoinvent 3.12 and UVEK 2025 organic chemical liquid storage inventories",
                ],
            },
            "bp-b53187b24a160299": {
                "target": _native("Water, deionised, at plant", "CH", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The reviewed conventional coal-gasification inventory buys deionised process water. "
                    "The capture variant explicitly uses desalted water for capture. The native plant supplies "
                    "industrial deionised water by kilogram, including feedwater, regeneration chemicals and "
                    "plant infrastructure. Preserve the full water mass in each foreground. Use the Swiss site "
                    "as a process proxy for the archived Rest-of-World supply in the Chinese case study. "
                    "Local electricity, raw-water supply and treatment efficiency follow the Swiss inventory."
                ),
                "evidence": [
                    *coal_gasification_evidence,
                    "Exact ecoinvent 3.12 and UVEK 2025 industrial deionised water production inventories",
                ],
            },
        }
    )
    for rule_id in ("bp-a7eac76090d17135", "bp-ed48fb5bb01803ff"):
        reviews[rule_id] = {
            "target": _native("Sodium hydroxide, 50% in H2O, production mix, at plant", "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                "Schenker's three reviewed boron-removal inventories explicitly calculate sodium hydroxide "
                "from the borate reaction, then link that active mass to a generic neutralising-agent market. "
                "The original workbook labels name sodium hydroxide. Use the native industrial solution "
                "on the same active-kilogram basis for both successor markets. Keep the separate acid, "
                "solvent and process water. The native European production mix, carrier solution and "
                "factory-gate boundary serve as the procurement proxy."
            ),
            "evidence": [
                "https://zenodo.org/records/8228815",
                "https://doi.org/10.1016/j.resconrec.2022.106611",
                "https://www.sec.gov/Archives/edgar/data/1440972/000156459018007027/lac-ex991_11.htm",
                "https://patents.google.com/patent/US5939038A/en",
                "Exact ecoinvent 3.12 neutralising capacity and UVEK 2025 industrial caustic soda",
            ],
        }
    reviews["bp-9765caf9341f8e72"] = {
        "target": _native(
            "Transport, freight, lorry, diesel, 26t gross weight, 2020, EURO-VI, regional delivery",
            "RER",
            "ton kilometer",
        ),
        "factor": 1,
        "reason": (
            "Seven Francini laboratory equipment inventories use a 16 to 32 tonne Euro VI diesel lorry for 100 km "
            "material deliveries or shipment to end-of-life treatment. Use the native European 26 tonne Euro VI "
            "diesel lorry in regional delivery. Preserve each positive tonne-kilometre and the distinct inbound and "
            "end-of-life legs. UVEK uses its own vehicle, loading, traffic, road and fuel assumptions. This approval "
            "represents the study's generic 100 km haul in the reviewed equipment inventories."
        ),
        "evidence": [
            "https://doi.org/10.1016/j.jclepro.2025.147016",
            "https://zenodo.org/records/17348137/files/LCI_data_NMs_recovery.xlsx",
            "Francini et al., section 2.3.3 and LCI_equipment rows 33, 80, 92, 106, 115, 116, 123 and 162",
            "https://download.hbefa.net/reports/hb51/HBEFA5.1_Update_documentation.pdf",
            "Exact UVEK 2025 European 26 tonne Euro VI diesel lorry, regional delivery",
        ],
    }
    reviews["bp-7d1cbd89fff74546"] = {
        "target": _native("Disposal, steel, 0% water, to construction waste landfill", "CH", "kilogram"),
        "factor": -1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed cryogenic tank and SOEC stack inventories send their dry chromium-steel fraction to final "
            "disposal. Inert landfilling dominates the archived European waste-steel service in both original "
            "profiles. Use the native dry-steel landfill at waste receipt and convert each negative waste flow to "
            "positive treatment demand. The Swiss generic steel composition, landfill operation and leaching represent "
            "the disposal proxy. The original markets also include delivery and a minor incineration route."
        ),
        "evidence": [
            "https://clic.psi.ch/datasets/cryogenic-hydrogen-storage-tank-production-with-retirement/versions/1.0.0/",
            "https://doi.org/10.1016/j.apenergy.2026.127666",
            "https://ars.els-cdn.com/content/image/1-s2.0-S0306261926003181-mmc1.docx",
            "Wei et al., Table S30, dry chromium-steel tank mass. The CLIC revision adds final disposal.",
            "https://www.doka.ch/13_III_Landfills.pdf",
            "Exact ecoinvent 3.12 waste-steel treatment boundary and UVEK 2025 Swiss dry-steel landfill inventory",
            "https://doi.org/10.1016/j.est.2021.102759",
            "Gerloff, section 2.1.9 and Table 4, steel disposal market",
            "https://clic.psi.ch/datasets/treatment-of-electrolyzer-stack-1mwe-soec/versions/1.0.1/",
            "Exact ecoinvent 3.9 waste disposal service and the 3.12 successor",
        ],
    }
    reviews["bp-0cbbd373574b3465"] = {
        "target": _native("Calcium chloride, CaCl2, at regional storage", "CH", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The Caucharí–Olaroz sulfate-removal model buys calcium chloride on a dry CaCl2 basis "
            "and models reverse-osmosis water separately. Native UVEK supplies the dry salt through "
            "regional storage with road and rail distribution. Preserve the kilograms of reagent "
            "and the separate water input. The European Solvay production mix, allocation and "
            "distribution differ from the Rest-of-World market. Site delivery in Argentina is not "
            "modelled separately because the supplier and route are unverified."
        ),
        "evidence": [
            "https://clic.psi.ch/datasets/lithium-brine-production-sulfate-removal-from-salar-de-cauchari-olaroz/versions/1.0.1/",
            "https://zenodo.org/records/8228815",
            "Schenker et al., Supplement B, worksheet LCI - Salar de Cauchari-Olaroz, rows 97–100",
            "https://www.research-collection.ethz.ch/server/api/core/bitstreams/e07754a3-4edc-4dd1-a75b-7b54caaa1d8b/content",
            "Schenker et al., Supplement A, Table A.10, gypsum precipitation and calcium chloride preparation",
            "https://www.sec.gov/Archives/edgar/data/1440972/000106299326005797/exhibit99-1.htm",
            "Lithium Argentina operating report, section 14.8, on-site preparation with purified water",
            "Exact ecoinvent 3.12 dry-salt reference and UVEK 2025 Swiss regional store inventory",
        ],
    }
    reviews["bp-38648d48f8a72d17"] = {
        "target": _native("Transport, aircraft, freight, long-haul", "RER", "ton kilometer"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed SHIFT6m capacitor replacement specifies an intercontinental flight from Hangzhou "
            "to Frankfurt, with road delivery modelled separately. The civil aviation authority licensed "
            "a mixed passenger and cargo service on that exact route, and the documented passenger service "
            "operated during the study period. UVEK's long-haul belly freight represents that air transport "
            "scenario on the same tonne-kilometre basis. The foreground gives no carrier or aircraft. "
            "The proxy uses UVEK's average load, fleet, fuel, airport and allocation assumptions. The original "
            "background market includes a wider mix of distances and dedicated cargo flights."
        ),
        "evidence": [
            "https://data.mendeley.com/datasets/w3gyzc4x5s/1",
            "SHIFT6m replacement process 4af2cc5a-07b1-45a1-a2e1-22a4121fd389, original air exchange",
            "https://www.caac.gov.cn/XXGK/XXGK/TZTG/202011/P020201109611832713352.pdf",
            "https://finance.sina.com.cn/jjxw/2022-09-12/doc-imqmmtha6998030.shtml",
            "https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf",
        ],
    }
    reviews["bp-201e223414b0f46e"] = {
        "target": _native("Panel components, at plant", "GLO", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The original SHIFT6m polarisation-filter inventory buys the combined LCD panel components by kilogram. "
            "The native UVEK inventory uses the same Japanese EPA model for polariser manufacture, colour-filter "
            "patterning and liquid-crystal manufacture. A read-only comparison confirms a common mass basis. "
            "Preserve the signed kilograms and the separate downstream road and sea freight. UVEK uses its own "
            "chemical sourcing, heat and waste treatment. Both inventories use a historical desktop-display proxy."
        ),
        "evidence": [
            "https://data.mendeley.com/datasets/w3gyzc4x5s/1",
            "SHIFT6m process 51bc9dc7-a111-46f3-8cf3-9a06479bc27b and "
            "downstream freight process 80169a0c-8050-42d6-b82b-d085bf9fa36f",
            "https://19january2021snapshot.epa.gov/sites/static/files/2015-04/documents/ch2.pdf",
            "US EPA Desktop Computer Displays, Table 2-55, Panel components",
            "https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf",
            "FOEN ICT report, LCD module assembly inventory; "
            "exact UVEK 2025 and ecoinvent 3.12 reference and shared-input checks",
        ],
    }
    tractor_recipe = "clic-short-haul-agricultural-tractor"
    tractor_reason = (
        "The biochar inventory uses an agricultural tractor and trailer to move biochar from farm to field. "
        "The original thesis models this as a short haul and records the lorry leg separately. Use the average "
        "of the two measured tractor cycles for a 50 kW tractor and a 5.8-tonne payload, including the empty "
        "return. The native agricultural diesel operation includes fuel supply, exhaust, tractor, trailer "
        "and shed. Keep the recorded tonne-kilometres. The actual biochar trip gives no payload, gradient or "
        "equipment model. The public short-route tests and UVEK machinery and emissions provide the proxy."
    )
    tractor_evidence = [
        "https://clic.psi.ch/datasets/carbon-dioxide-captured-and-stored-by-biochar-application-on-mineral-soil/",
        "https://www.psi.ch/en/media/77183/download?attachment=",
        "https://www.agriculturejournals.cz/pdfs/rae/2008/01/01.pdf",
        "https://ira.agroscope.ch/en-US/Page/Einzelpublikation/Download?einzelpublikationId=19492",
        "https://www.bafu.admin.ch/dam/it/sd-web/t4ePrWF0xz9r/BAFU20XY%20LCI%20Data%20Quality%20Requirements%20DQRv2.1%20.pdf",
        "Jílek et al., Figure 4, Zetor 7745, 5.8 t payload, both loaded directions with an empty return; FOEN Table 4.5 diesel density",
        "Exact UVEK 2025 Swiss agricultural diesel use, fuel supply, tractor, trailer and shed",
    ]
    # Take the mean of the measured litres per payload tonne-kilometre, then convert to kilograms.
    diesel_per_tonne_kilometre = (0.077 + 0.058) / 2 * 0.84
    reviews["bp-baf6539c2cb435dc"] = {
        "target": {"recipe_ref": tractor_recipe},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": tractor_reason,
        "evidence": tractor_evidence,
        "recipe": {
            "name": "Transport, freight, small agricultural tractor and trailer, short haul",
            "reference product": "agricultural tractor and trailer freight",
            "location": "CH",
            "unit": "ton kilometer",
            "inputs": [
                {
                    **_native("Diesel, burned in agricultural machine", "CH", "kilogram"),
                    "type": "technosphere",
                    "amount": diesel_per_tonne_kilometre,
                }
            ],
            "rationale": tractor_reason,
            "evidence": tractor_evidence,
        },
    }
    reviews["bp-6d9835071349170f"] = reviewed_ocean_liming_diesel()
    airport_residual_waste = reviewed_airport_residual_waste()
    reviews["bp-b5bf651194b1a5a3"] = airport_residual_waste
    reviews["bp-168324086066bce9"] = {
        "target": airport_residual_waste["target"],
        "recipe": airport_residual_waste["recipe"],
        "factor": -1,
        "clear_shared_loss": True,
        "reason": (
            "The CLIC battery-pouch film inventory assigns the recorded manufacturing waste to European "
            "municipal solid waste treatment. Represent that stated disposal service using the existing EU "
            "incineration and sanitary-landfill mix and regional collection. Preserve the negative waste "
            "quantity as a positive treatment demand by kilogram. The native treatment uses mixed residual "
            "waste composition. The archive leaves the actual waste composition, recycling split and "
            "treatment destinations unverified."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (record 1137, signed municipal solid waste treatment)",
            "https://clic.psi.ch/datasets/multilayer-film-production-for-li-o2-battery/versions/1.0.1/",
            "https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/env_wasmun?lang=EN&unit=THS_T&geo=EU27_2020&time=2022",
            "Exact UVEK 2025 incineration, sanitary landfill and collection used in the existing residual waste helper",
        ],
    }
    reviews["bp-6f3df80c57491efd"] = reviewed_battery_binder_rubber()
    reviews["bp-7cb1bc0d031575e5"] = reviewed_mountain_pass_electricity()
    reviews["bp-31566bfe80c3a485"] = reviewed_southwest_china_electricity()
    reviews["bp-ea15dec65fc353b2"] = reviewed_south_american_aluminium_electricity()
    reviews["bp-561db61b644cb833"] = reviewed_recycled_hdpe_for_lorry_battery()
    reviews["bp-71160c84c9244bfa"] = {
        "target": _native("NCA electrode material (LiNi0.8Co0.15Al0.05O2)", "JP", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed CLIC inventory buys one kilogram of finished lithium nickel cobalt aluminium oxide "
            "active material from the Chinese market. The native UVEK plant supplies the same lithiation stage "
            "and 80:15:5 metal ratio. Preserve the positive mass and the separate electrode and cell manufacturing "
            "stages. The native factory-gate model uses its own precursors, global electricity and European "
            "industrial heat. A read-only EF 3.1 comparison found that finished-product delivery was a minor part "
            "of the source market. The direct link omits that delivery. A UVEK grid sensitivity found a small "
            "climate effect and a material water-use difference. The scope covers the generic active-material "
            "inventory with the documented proxy for production geography."
        ),
        "evidence": [
            "https://clic.psi.ch/datasets/nca-oxide/versions/1.0.1/",
            "https://doi.org/10.1016/j.resconrec.2021.105619",
            "https://doi.org/10.1021/acs.est.8b05317",
            "Crenna et al., modular active material, electrode preparation and cell manufacture",
            "Schmidt et al., supporting battery inventory and native UVEK 2025 NCA active material",
            "Exact ecoinvent 3.12 cut-off market reference and local read-only EF 3.1 finished delivery comparison",
            "Exact UVEK 2025 target and EF 3.1 sensitivity to exchanging global and Chinese medium-voltage power",
        ],
    }
    reviews["bp-adec20c1bc413276"] = {
        "target": _native("Cellulose fibres (injected), at regional storage", "CH", "kilogram"),
        "factor": 1,
        "reason": (
            "The reviewed aircraft inventories use the source market for loose cellulose insulation from recovered "
            "paper as a mass proxy for the cellulose input to filter manufacture. The UVEK regional stock uses "
            "the Isofloc production inventory and adds delivery for imports. The underlying manufacturing "
            "model supplies uninstalled material by mass. The native Swiss and European supply, packaging, "
            "and background processing differ from the Rest-of-World market. Preserve the recorded material "
            "mass and the foreground assembly. This approval covers the archived material proxy for filters."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693",
            "https://clic.psi.ch/datasets/systems-production-for-regional-aircraft-conventional-turboprop-2030-technology/",
            "https://ecoquery.ecoinvent.org/3.9.1/undefined/dataset/273809",
            "https://www.ecobau.ch/resources/uploads/Oekobilanzdaten/Hintergrundberichte/KBOB_BAFU_AHB_2022_Baumaterialien_v1_3.pdf",
            "https://www.schreinerzwei.ch/fileadmin/pdf/Daemmung/20150610-Broschuere-Oekologie-de-mail.pdf",
            "Exact UVEK 2025 Swiss regional-stock inventory and its Isofloc manufacturing supplier",
        ],
    }

    eu_farm_evidence = [
        "https://zenodo.org/records/24278693 (wheat grain, maize, sugar beet and rapeseed farm inventories)",
        "https://publications.jrc.ec.europa.eu/repository/bitstream/JRC104483/kj1a28349enn.pdf "
        "(cultivation tables and sections on mineral fertiliser supply)",
        "Exact ecoinvent 3.12 agricultural nutrient references and UVEK 2025 regional-stock inventories",
    ]
    reviews.update(
        {
            "bp-debda812c6313c05": {
                "target": _native("Average mineral fertiliser, as N, at regional storehouse", "RER", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The four reviewed European crop inventories buy generic mineral fertiliser by kilogram of N. "
                    "The native European stock supplies that nutrient with its own carriers, allocation and distribution."
                ),
                "evidence": eu_farm_evidence,
            },
            "bp-9bcfc79d3362fe6f": {
                "target": _native("Triple superphosphate, as P2O5, at regional storehouse", "RER", "kilogram"),
                "factor": 1,
                "reason": (
                    "The reviewed European crop inventories buy generic phosphate per kilogram of P2O5. The native "
                    "European stock of triple superphosphate provides that phosphate basis and represents a single "
                    "carrier for the unspecified mix."
                ),
                "evidence": eu_farm_evidence,
            },
            "bp-4d440a5ab156b17c": {
                "target": _native("Average mineral fertiliser, as K2O, at regional storehouse", "RER", "kilogram"),
                "factor": 1,
                "reason": (
                    "The reviewed European crop inventories buy generic potassium fertiliser as K2O equivalent. "
                    "The native European stock supplies this basis with chloride and sulfate carriers."
                ),
                "evidence": eu_farm_evidence,
            },
        }
    )

    crop_seed_evidence = [
        "https://zenodo.org/records/24278693 (European crop seeding exchanges)",
        "https://publications.jrc.ec.europa.eu/repository/bitstream/JRC104483/kj1a28349enn.pdf "
        "(Tables 86, 130 and 147)",
        "Exact ecoinvent 3.12 crop seed references and UVEK 2025 seed storehouse inventories",
    ]
    seed_scopes = (
        (
            ("bp-28e530da32914497",),
            "Wheat seed IP, at regional storehouse",
            "The reviewed wheat inventory buys conventional sowing seed by fresh mass. The native storehouse "
            "provides the corresponding Swiss seed supply.",
        ),
        (
            ("bp-a0a4f5a8616f11e2",),
            "Sugar beet seed IP, at regional storehouse",
            "The reviewed sugar beet inventory records coated sowing seed by mass. The native Swiss regional "
            "storehouse is a planting-seed supply proxy with a historical seed preparation model.",
        ),
        (
            (
                "bp-d1fb560fc5bd5bff",
                "bp-d4a0f5c85477360e",
                "bp-107a7aeb54c3527a",
                "bp-8060b7f0d929fd22",
                "bp-6401bd7b0e071cf2",
                "bp-4936d2a17671adb4",
                "bp-afb876f643e8c21b",
            ),
            "Rape seed IP, at regional storehouse",
            "The reviewed rapeseed cultivation inventory records seed for sowing under a generic harvested "
            "rapeseed market. The native Swiss seed storehouse supplies the documented planting function. "
            "Preserve the combined seed mass across the ecoinvent version successors.",
        ),
    )
    for rules, name, reason in seed_scopes:
        for rule_id in rules:
            reviews[rule_id] = {
                "target": _native(name, "CH", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": reason,
                "evidence": crop_seed_evidence,
            }

    us_farm_evidence = [
        "https://zenodo.org/records/24278693",
        "https://clic.psi.ch/datasets/farming-and-supply-of-corn-stover/versions/1.0.0/",
        "https://publications.anl.gov/anlpubs/2014/02/77595.pdf",
        "https://www.bafu.admin.ch/dam/bafu/en/dokumente/wirtschaft-konsum/externe-studien-berichte/"
        "report_tomatoes_and_beans.pdf.download.pdf/report_tomatoes_and_beans.pdf",
    ]
    reviews.update(
        {
            "bp-bd7ba1d16a722d39": {
                "target": _native("Average mineral fertiliser, as N, at regional storehouse", "RER", "kilogram"),
                "factor": 1,
                "clear_shared_loss": True,
                "reason": (
                    "The reviewed US farm inventories purchase a generic mineral nitrogen supply per kilogram of N. "
                    "The UVEK European regional stock delivers the same nutrient on the declared N basis. "
                    "It uses a different mix of nitrogen carriers, allocation and supply routes. The native "
                    "carrier inputs sum to 0.973 per declared kilogram. Preserve the reference basis, the recorded "
                    "nutrient demand and the foreground field emissions. The approval covers the reviewed positive "
                    "farm purchases."
                ),
                "evidence": us_farm_evidence,
            },
            "bp-0cb5cbfb2134d167": {
                "target": _native("Triple superphosphate, as P2O5, at regional storehouse", "RER", "kilogram"),
                "factor": 1,
                "reason": (
                    "The reviewed US farm inventories buy mineral phosphate by kilogram of P2O5. The existing native "
                    "triple superphosphate supplies this quantity at regional storage. It is a straight phosphate "
                    "fertiliser used in US corn nutrient management and in a published corn-stover LCA. It uses "
                    "different phosphate-rock supply, processing and freight, and represents one carrier within the "
                    "original mixed fertiliser demand. Preserve the recorded P2O5 and the separately modelled nitrogen "
                    "purchase and field emissions. The approval covers the reviewed positive farm purchases."
                ),
                "evidence": [
                    *us_farm_evidence,
                    "https://corn.agronomy.wisc.edu/Management/pdfs/NCH13.pdf",
                    "https://pstorage-acs-6854636.s3.amazonaws.com/3584319/es100186h_si_001.pdf",
                ],
            },
            "bp-41b83536c4b66e37": {
                "target": _native("Average mineral fertiliser, as K2O, at regional storehouse", "RER", "kilogram"),
                "factor": 1,
                "reason": (
                    "The reviewed US farm inventories buy generic potash per kilogram of K2O equivalent. The native "
                    "European regional stock supplies this basis with chloride and sulfate carriers. Chloride is a "
                    "common carrier for US field crops. The native and source inventories use different mixtures, "
                    "production regions and routes to market. Preserve the K2O equivalent and separate field exchanges. "
                    "The approval covers the reviewed positive farm purchases."
                ),
                "evidence": [
                    *us_farm_evidence,
                    "https://extension.umn.edu/agriculture/crop-production/nutrient-management-for-minnesota-crops/"
                    "potassium-for-crop-production",
                ],
            },
        }
    )

    reviews["bp-b99d1f0a44a8371c"] = {
        "target": _native("xx Urea ammonium nitrate, as N, at regional storehouse", "RER", "kilogram"),
        "factor": 0.30,
        "mass_basis": {
            "quantity": "kilograms of nitrogen",
            "source_mass_fraction": 0.30,
            "target_mass_fraction": 1,
            "evidence": [
                "https://www.usitc.gov/publications/701_731/pub5338.pdf",
                "https://www.pioneer.com/us/agronomy/common_n_fertilizers_stabilizers.html",
                "Exact UVEK 2025 nitrogen reference",
            ],
        },
        "reason": (
            "The reviewed US fermentation inventories buy liquid urea-ammonium nitrate on a solution-mass basis. "
            "The source market describes the conventional 30-0-0 grade. Use 0.30 kg N per kilogram of solution "
            "and the existing European UVEK regional stock, whose reference is one kilogram of nitrogen. "
            "UVEK represents the same urea and ammonium nitrate formulation at 32 percent N, with a simplified "
            "production inventory based on ammonia and nitric acid and its own road and rail delivery. The higher "
            "concentration reduces the solution mass associated with that nitrogen in the UVEK model. The native "
            "inventory leaves the carbon dioxide handoff to urea synthesis implicit. Preserve the reviewed nitrogen "
            "purchase and the foreground operations."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693",
            "https://www.usitc.gov/publications/701_731/pub5338.pdf",
            "https://www.pioneer.com/us/agronomy/common_n_fertilizers_stabilizers.html",
            "https://ecoquery.ecoinvent.org/3.11/undefined/dataset/106863",
            "https://ecoquery.ecoinvent.org/3.3/cutoff/dataset/7528",
            "Exact UVEK 2025 nitrogen reference and read-only supplier comparison",
        ],
    }

    ground_lime = _native("Limestone, milled, loose, at plant", "CH", "kilogram")
    liming_evidence = [
        "https://zenodo.org/records/24278693",
        "https://www.kfn.ch/en/lime/ground-limestone/",
        "https://www.kfn.ch/fileadmin/Dateiliste/7_Downloads/Technische_Merkblaetter/nekafor15_E.pdf",
        "https://corn.agronomy.wisc.edu/Management/pdfs/a3671.pdf",
        "Exact UVEK 2025 Netstal limestone mill and read-only supplier comparison",
    ]
    reviews["bp-ffcd093245457004"] = {
        "target": ground_lime,
        "factor": 1 / 0.94,
        "mass_basis": {
            "quantity": "kilograms of calcium carbonate equivalent",
            "source_mass_fraction": 1,
            "target_mass_fraction": 0.94,
            "evidence": liming_evidence,
        },
        "clear_shared_loss": True,
        "reason": (
            "The reviewed crop inventories buy a positive amount of soil-liming capacity in kilograms of CaCO3 "
            "equivalent. Use the UVEK Netstal mill as a proxy for the mill's fine agricultural limestone grade. "
            "Its published calcium and magnesium carbonate contents give about 0.94 kg CaCO3 equivalent per "
            "kilogram of product. Convert to product mass on that basis. This single Swiss ground carbonate "
            "represents the agricultural function of a mixed source market. It has different mineral sourcing, "
            "allocation and milling energy and ends before distribution. Leave field application, carbonate "
            "releases and crop operations as recorded."
        ),
        "evidence": [
            *liming_evidence,
            "https://publications.jrc.ec.europa.eu/repository/bitstream/JRC104483/kj1a28349enn.pdf",
            "https://www.alice.cnptia.embrapa.br/alice/bitstream/doc/1151210/1/PC-Coeficientes-tecnicos-Mostra-2022.pdf",
        ],
    }
    reviews["bp-1c1655bacef211d9"] = {
        "target": ground_lime,
        "factor": 1,
        "reason": (
            "The reviewed willow and eucalyptus inventories purchase bulk agricultural limestone by product mass. "
            "The original generic lime label resolves to milled uncalcined limestone through the ecoinvent "
            "version migrations. Use the native ground carbonate by kilogram. It uses Swiss quarrying and "
            "milling and ends at the factory gate. The native link omits the source market's final delivery. "
            "Preserve the original rate of application and the foreground's field exchanges."
        ),
        "evidence": liming_evidence,
    }

    field_service_evidence = [
        "https://zenodo.org/records/24278693",
        "https://clic.psi.ch/datasets/farming-and-supply-of-miscanthus/",
        "https://www.extension.iastate.edu/dubuque/files/documents/2023%20Iowa%20Farm%20Custom%20Rate%20Survey.pdf",
        "Iowa State University Extension survey, page 2, ground sprays and dry bulk fertiliser application.",
        "Exact UVEK 2025 per-hectare field service references and local read-only supplier comparison.",
    ]
    reviews["bp-212e20c3ed446444"] = {
        "target": _native("Application of plant protection products, by field sprayer", "CH", "hectare"),
        "factor": 1,
        "reason": (
            "The reviewed US crop inventories buy ground application of plant protection products per hectare "
            "treated. The UVEK tractor-pulled field sprayer supplies the same service and excludes the chemical "
            "being sprayed. Both inventories include equipment, diesel and exhaust. The Swiss rig is one "
            "alternative to the global equipment and fuel mix. Preserve the positive treated area and leave "
            "the foreground fuel and field exchanges as recorded. The approval covers the seven reviewed crops."
        ),
        "evidence": field_service_evidence,
    }
    reviews["bp-369d57f3c4e633f1"] = {
        "target": _native("Fertilising, by broadcaster", "CH", "hectare"),
        "factor": 1,
        "reason": (
            "The reviewed US crop inventories record mechanically broadcast field work and list the mineral "
            "nutrient purchases separately. Their broadcast exchanges trace back to crop operations for willow, "
            "miscanthus and sweet sorghum. Use the UVEK mineral fertiliser broadcaster for the same area of "
            "land worked. Its own equipment, fuel and exhaust represent Swiss conditions, and it excludes the "
            "fertiliser. The source market has a wider machinery mix, including a US inventory with a manure "
            "loading description. The approval applies to mineral crop fertilising only. Preserve the positive "
            "area and the separately modelled nutrient, diesel and field exchanges."
        ),
        "evidence": field_service_evidence,
    }

    reviews["bp-6dc688e961ea71df"] = {
        "target": _native("Sugar beet seed IP, at regional storehouse", "CH", "kilogram"),
        "factor": 1,
        "reason": (
            "The poplar, willow and miscanthus inventories carry a positive kilogram demand for prepared Swiss "
            "integrated-production sugar beet seed. The cited crop inventories use this seed as a proxy for "
            "oil-radish seed sown after plantation clearing to suppress regrowth. Use the same declared seed "
            "product from UVEK on its fresh-mass basis. The native inventory includes cultivation inputs, seed "
            "treatment, power and regional haulage with its own sourcing and allocation. Preserve the archived "
            "cover-crop proxy and the separate crop operations, including sowing where recorded."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693",
            "https://clic.psi.ch/datasets/farming-and-supply-of-miscanthus/",
            "Exact crop lineage checked read-only for willow short-rotation coppice and miscanthus.",
            "Exact source and UVEK 2025 references for one fresh kilogram of Swiss integrated-production sugar beet seed.",
        ],
    }

    reviews["bp-89125291fb94d47e"] = {
        "target": _native("xx Insecticides, at regional storehouse", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed poplar, corn and sugarcane inventories purchase a positive mass of pyrethroid active "
            "ingredient. Use the European UVEK insecticide production and distribution inventory for that mass. "
            "The AusAgLCI method documents the same class-level production proxy for active ingredients "
            "including bifenthrin, cypermethrin, cyfluthrin and lambda-cyhalothrin. UVEK uses a broader chemical "
            "mix and its own manufacturing and distribution assumptions. This approval covers upstream supply. "
            "Keep the original application, active-ingredient mass and any separately recorded field emissions."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693",
            "https://clic.psi.ch/datasets/farming-and-supply-of-corn/",
            "https://auslci.com.au/Documents/AusLCI%20agriculture%20methodology%20report%20GRDCV1_9.pdf",
            "AusAgLCI Table 46, pp. 58–61, production of insecticide active ingredients.",
            "Exact ecoinvent 3.12 pyrethroid active-ingredient reference and UVEK 2025 insecticide supply comparison.",
        ],
    }
    reviews["bp-571ade4459ecb5b2"] = {
        "target": _native("Maize seed IP, at regional storehouse", "CH", "kilogram"),
        "factor": 1,
        "reason": (
            "The two reviewed corn supply inventories record fresh kilograms of conditioned maize seed for sowing. "
            "The UVEK regional storehouse includes Swiss seed cultivation and the conditioning and distribution "
            "stage. It declares the same fresh-mass basis and maximum moisture content. Seed treatment, "
            "cultivation, utilities and freight follow the Swiss model. Preserve the recorded positive seed mass, "
            "separate sowing and field operations."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693",
            "https://clic.psi.ch/datasets/farming-and-supply-of-corn/",
            "https://clic.psi.ch/datasets/farming-and-supply-of-corn-2/versions/1.0.0/",
            "https://seedlab.iastate.edu/event/2026/seed-corn-conditioning-august",
            "Exact ecoinvent 3.12 prepared seed and UVEK 2025 regional storehouse reference on a fresh basis.",
        ],
    }

    reviews["bp-d0e6ca1d19a58c1d"] = {
        "target": _native("Irrigation, sprinkler", "CH", "cubic meter"),
        "factor": 1,
        "reason": (
            "The reviewed US crop inventories buy irrigation by cubic metre supplied to the crop and report field "
            "water releases separately. UVEK's Swiss sprinkler service supplies that volume, including withdrawals, "
            "pumping and infrastructure. It assigns evaporation and water returns to the crop. Pressure systems "
            "provide most of the irrigation volume for US grain corn and grain sorghum in the USDA survey. "
            "This proxy uses one Swiss sprinkler model in place of the source mix of surface, drip and sprinkler "
            "irrigation. Water sourcing, power, infrastructure and impacts differ substantially. Keep the recorded "
            "cubic metres and field releases. The UVEK US process adds a water return that overlaps the field releases."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693",
            "https://support.ecoinvent.org/water-supply",
            "https://www.nass.usda.gov/Publications/AgCensus/2022/Online_Resources/Farm_and_Ranch_Irrigation_Survey/fris_2_039_039.pdf",
            "USDA 2023 Irrigation and Water Management Survey, Table 39, reported area and volume.",
            "https://carbotech.ch/en/projekte/oekobilanz-verschiedener-anbauarten/",
            "Exact per-cubic-metre reference and water balance checked with the five original crop inventories.",
        ],
    }

    reviews["bp-f5c20db2989094da"] = reviewed_farm_gasoline()
    reviews["bp-75e7c824212b9716"] = {
        "target": _native("Yeast paste, from whey, at fermentation", "CH", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The archived US fermentation inventories use fodder yeast as a proxy for yeast. The source "
            "market and its Swiss and rest-of-world suppliers provide the same whey fermentation co-product "
            "as the native UVEK yeast paste. The 3.8 property uses a generic dry-protein feed assumption. "
            "Its process describes paste and its market buys that paste by product mass with freight. "
            "The later release updates the whey co-product properties to the documented paste basis. "
            "Keep the recorded positive kilograms and the original proxy. The native inventory uses Swiss "
            "production and co-product allocation and ends at the fermentation plant. The global market's "
            "delivery and geographic mix are outside that boundary. The match resolves the recorded paste proxy. "
            "The strain, activity and moisture specifications of the actual US fermentation yeast remain unknown."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693",
            "https://clic.psi.ch/datasets/ethanol-production-via-fermentation-from-sweet-sorghum-energy-allocation/",
            "https://clic.psi.ch/datasets/ethanol-production-via-fermentation-from-miscanthus-system-expansion/",
            "https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf",
            "Jungbluth et al. 2007, sections 14.7.7 and 14.7.8, whey fermentation co-products and wet-paste basis.",
            "https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf",
            "Exact ecoinvent 3.8 and 3.12 market and producer references and UVEK 2025 paste checked read-only.",
        ],
    }

    reviews["bp-6e3f61d03dd09ea6"] = {
        "target": _native("Disposal, solvents mixture, 16.5% water, to hazardous waste incineration", "CH", "kilogram"),
        "factor": -1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed BAT4EVER synthesis and carbonate-electrolyte rows send spent solvent mixture for "
            "treatment. Both branches of the exact 3.12 cut-off European waste market use hazardous waste "
            "incineration on the wet mixture basis. The Swiss UVEK service treats the same waste class and "
            "includes flue-gas cleaning, stabilisation and disposal of residues. Convert negative kilograms "
            "of waste to positive kilograms of treatment. Use the native incinerator's energy and residue "
            "accounting. The native scope begins at the incinerator and does not include the source market's "
            "road and rail collection. The archived rows specify no collection route."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (BAT4EVER records 3908–3911, 3927, 3929 and 3931)",
            "Exact ecoinvent 3.12 cut-off market and both treatment branches, checked read-only.",
            "Exact UVEK 2025 Swiss hazardous waste incineration reference and residue handling.",
        ],
    }
    reviews["bp-d262805ddd8a5f1e"] = {
        "target": _native("Ethanol, 99.7% in H2O, from biomass, at distillation", "BR", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The BAT4EVER polyvinyl alcohol inventory uses fermented ethanol in 99.7% solution and calculates the dose "
            "from pure ethanol molecular mass. The UVEK Brazilian distillation process supplies the same solution state "
            "per kilogram of active ethanol. Sugarcane is the leading feedstock in the source mix. The native model uses "
            "Brazilian sugarcane and molasses with its own allocation, electricity and factory-gate boundary. The "
            "foreground specifies no supplier region or final delivery route. Preserve the positive active ethanol mass."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (record 3910, 3.Anode materials!A124)",
            "https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf (section 15.4.1)",
            "Exact ecoinvent 3.12 cut-off market and UVEK 2025 distillation reference checked read-only.",
        ],
    }
    silica_gel_recipe = "clic-silica-gel-for-biogas-drying"
    silica_gel_reason = (
        "The reviewed amine-upgrading process buys activated silica by kilogram as a desiccant for the incoming "
        "biogas. Commercial silica gel serves this drying function. Use the European factory-gate silica gel "
        "model published by CLIC, adapted to UVEK inputs and preserving the purchased mass. The model uses sodium "
        "silicate and active sulphuric acid, deionised wash water, gas heat and generic sewage treatment. It "
        "represents dryer dust as fine particles as in the CLIC model. Pore grade, water uptake, shaping, "
        "regeneration and use-phase emissions are outside the manufacturing model. The foreground gives no "
        "grade-specific adsorption capacity or replacement schedule."
    )
    silica_gel_evidence = [
        "https://clic.psi.ch/datasets/biomethane-production-from-biogas-upgrading-using-amine-scrubbing/versions/1.0.0/",
        "https://clic.psi.ch/datasets/silica-gel-production-for-sorbent-based-direct-air-capture-system/versions/1.0.0/",
        "https://doi.org/10.26434/chemrxiv.12833747.v1",
        "https://doi.org/10.1021/acs.iecr.0c00949",
        "https://patents.google.com/patent/US8747522B2/en",
        "https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2019-11/lvic-s_bref_0907.pdf",
        "JRC LVIC-S tables 5.10, 5.11, 5.13 and 5.14. CLIC records 1616 and 1789, archive 24278693.",
    ]
    reviews["bp-c6828ba55cd05f7d"] = {
        "target": {"recipe_ref": silica_gel_recipe},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": silica_gel_reason,
        "evidence": silica_gel_evidence,
        "recipe": {
            "name": "Silica gel, for biogas drying, at plant",
            "reference product": "silica gel",
            "location": "RER",
            "unit": "kilogram",
            "inputs": [
                {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                for name, location, unit, amount in (
                    # Preserve the SiO2 mass with the native silicate's 3.3 mass modulus.
                    (
                        "Sodium silicate, furnace liquor, 37% in H2O, at plant",
                        "RER",
                        "kilogram",
                        3.9 * 0.27 * (1 + 1 / 3.3),
                    ),
                    ("Sulphuric acid, liquid, at plant", "RER", "kilogram", 0.66 * 0.96),
                    ("Heat, from natural gas", "ENTSO-E", "megajoule", 19.5),
                    ("Water, deionised, at plant", "CH", "kilogram", 40),
                    ("Treatment, sewage, to wastewater treatment, class 2", "CH", "cubic meter", 0.035),
                )
            ]
            + [
                {
                    "name": "Particulate Matter, < 2.5 um",
                    "type": "biosphere",
                    "categories": ["air"],
                    "unit": "kilogram",
                    "amount": 0.0013,
                }
            ],
            "rationale": silica_gel_reason,
            "evidence": silica_gel_evidence,
        },
    }
    reviews["bp-30a2d390a7132058"] = {
        "target": _native("Diethyl ether, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed polyethyleneimine recipe uses fresh diethyl ether for precipitation after accounting "
            "for solvent recovery. The study specifies the European ethylene-hydration route. The exact native "
            "European inventory provides the same active ether in 99.95 percent solution, allocated as a "
            "co-product of ethylene hydration. It uses its own utilities, allocation and plant boundary "
            "and omits finished-solvent delivery and the separate ethanol-dehydration producer in the source "
            "market. Preserve the net fresh amount, recovery assumptions and separately recorded solvent treatment."
        ),
        "evidence": [
            "https://doi.org/10.1038/s41560-020-00771-9",
            "https://doi.org/10.26434/chemrxiv.12833747.v1",
            "https://clic.psi.ch/datasets/polyethyleneimine-pei-production-for-sorbent-based-direct-air-capture-system/",
            "Exact ecoinvent 3.12 and UVEK 2025 diethyl ether references, CAS 60-29-7",
        ],
    }
    for rule_id, supplier, location, function in (
        ("bp-6ff0ed6b48374b39", "Connector, clamp connection, at plant", "GLO", "finished clamp connector"),
        ("bp-8282cb27172d524b", "Integrated circuit, IC, logic type, at plant", "GLO", "packaged logic circuit"),
        ("bp-26ab81ba3944d3c6", "Brass, at plant", "CH", "bulk brass stock"),
    ):
        reviews[rule_id] = {
            "target": _native(supplier, location, "kilogram"),
            "factor": 1,
            "reason": (
                f"The exact source and native target each supply one positive kilogram of {function}. "
                "The native plant includes its own production and inbound logistics. Its reference ends at "
                "the factory gate. Each allowed foreground needs a separate quality approval."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693",
                "https://doi.org/10.1111/jiec.12072",
                "Read-only comparison of the exact ecoinvent 3.12 and UVEK 2025 unit inventories",
            ],
        }
    reviews["bp-4b1f3597c3df412d"] = {
        "target": _native("Tube insulation, elastomere, at plant", "DE", "kilogram"),
        "factor": 1,
        "reason": (
            "The exact source and native reference flows each supply one positive kilogram of finished tube "
            "insulation. The German plant models insulation for hot-water tubing and includes inbound freight. "
            "Finished distribution falls outside the UVEK boundary. Approved uses require a foreground review."
        ),
        "evidence": [
            "https://doi.org/10.1016/j.spc.2023.06.016 (Table 4)",
            "https://zenodo.org/records/24278693 (industrial heat-pump production record 2012)",
            "Read-only comparison of the exact ecoinvent 3.12 and UVEK 2025 unit inventories",
        ],
    }
    reviews["bp-650d9e755cc074db"] = {
        "target": _native("Isopropanol, at plant", "RER", "kilogram"),
        "factor": 1,
        "reason": (
            "Both references supply a positive kilogram of isopropanol. UVEK uses European propylene-based "
            "production with its own energy and inbound freight. It ends at the plant gate. The source market "
            "also includes final road, rail and barge delivery. Approved uses require a foreground review."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC European isopropanol purchases)",
            "Read-only comparison of exact ecoinvent 3.12 cut-off and UVEK 2025 unit inventories",
        ],
    }
    for rule_id in (
        "bp-374adbf07a0ef554",
        "bp-1ab26622b3d27a56",
        "bp-988f8bc391a1e057",
        "bp-6bacb339c888d393",
        "bp-5ab9bc60e7aa5f8a",
        "bp-0dd64e468b775af7",
        "bp-8723611509cd9298",
        "bp-cf21cc3742c0d6db",
    ):
        reviews[rule_id] = {
            "target": _native("Polycarbonate, at plant", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "The ecoinvent and native factories both supply polycarbonate resin by kilogram. "
                "The native aggregated European profile covers resin production and ends before shaping. "
                "Preserve the recorded polymer mass and any separate forming exchanges. "
                "Approved uses require a foreground review."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (reviewed polycarbonate resin purchases)",
                "Read-only comparison of the exact ecoinvent 3.12 cut-off and UVEK 2025 unit inventories",
            ],
        }
    reviews["bp-f017f86d53ae4242"] = {
        "target": _native(
            "Transport, freight, lorry, diesel, 7.5t gross weight, 2020, EURO-VI, regional delivery",
            "RER",
            "ton kilometer",
        ),
        "factor": 1,
        "reason": (
            "The reviewed goggles inventory uses a 100 kilometre raw-material haul in a light Euro VI diesel "
            "lorry. The native 7.5 tonne Euro VI lorry supplies the same regional tonne-kilometres with its "
            "own vehicle, fuel, loading and road assumptions. Preserve the recorded transport demand."
        ),
        "evidence": [
            "https://zenodo.org/records/17348137 (LCI_equipment, row 63)",
            "https://zenodo.org/records/24278693 (CLIC goggles inventory 3995)",
            "Exact UVEK 2025 European 7.5 tonne Euro VI regional freight",
        ],
    }
    for rule_id, name, location, reason in (
        (
            "bp-f86b39e701278bc4",
            "Transport, freight, lorry, diesel, 26t gross weight, 2010, EURO-V, long haul",
            "RER",
            "The archived concentrate uses a 16 to 32 tonne Euro V diesel lorry. Native long-haul freight "
            "uses a 26 tonne Euro V diesel vehicle for the same cargo tonne-kilometres. It uses European "
            "vehicle loading, fuel, maintenance and road assumptions as a proxy for the Chinese activity.",
        ),
        (
            "bp-eb59311c4e14f314",
            "Transport, freight, rail, diesel",
            "US",
            "The archived concentrate uses a complete diesel rail service per cargo tonne-kilometre. "
            "The native US-labelled service uses European diesel traction, rolling stock, maintenance "
            "and track. It approximates the Chinese supply while keeping rail and road freight separate.",
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, location, "ton kilometer"),
            "factor": 1,
            "reason": reason,
            "evidence": [
                "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx"
                " (PR3_REO_CN_BayanObo_Bast-Mona, rows 63–64)",
                "https://zenodo.org/records/24278693 (concentrate inventory 4823)",
                "Exact ecoinvent 3.12 cut-off and UVEK 2025 freight service boundaries",
            ],
        }
    ferrous_sulfate_id = "clic-ferrous-sulfate-delivered-in-japan"
    ferrous_sulfate_reason = (
        "The Japanese LFP cathode inventory buys ferrous sulfate on a dry FeSO4 mass basis. "
        "The target uses native European steel-coproduct ferrous sulfate as a production proxy. "
        "Add a 500 km domestic interprefectural road scenario from Japan's carbon-footprint "
        "guidance. UVEK's European medium-duty fleet supplies the tonne-kilometres. The actual supplier, "
        "route and purity are unreported. The scenario uses road only in place of the source market's "
        "multi-mode international distribution and keeps any separately recorded cathode inputs."
    )
    ferrous_sulfate_evidence = [
        "https://clic.psi.ch/datasets/lithium-iron-phosphate-lifepo4/ (archived LFP record 1244)",
        "https://www.env.go.jp/earth/ondanka/supply_chain/gvc/files/guide/CFP_jinzai_guide_3.pdf"
        " (slide 8, domestic interprefectural freight scenario)",
        "Exact ecoinvent 3.12 and UVEK 2025 ferrous sulfate reference, CAS 7720-78-7",
        "Exact UVEK 2025 European 16–32 tonne freight service",
    ]
    reviews["bp-c72d44ff0bcd02b4"] = {
        "target": {"recipe_ref": ferrous_sulfate_id},
        "factor": 1,
        "reason": ferrous_sulfate_reason,
        "evidence": ferrous_sulfate_evidence,
        "recipe": {
            "name": "Ferrous sulphate, delivered with a Japanese road freight scenario",
            "reference product": "ferrous sulphate, delivered",
            "location": "JP",
            "unit": "kilogram",
            "inputs": [
                {
                    **_native("Iron sulphate, at plant", "RER", "kilogram"),
                    "type": "technosphere",
                    "amount": 1,
                },
                {
                    **_native("Transport, freight, lorry, 16t-32t gross weight, fleet average", "RER", "ton kilometer"),
                    "type": "technosphere",
                    "amount": 500 / 1000,
                },
            ],
            "rationale": ferrous_sulfate_reason,
            "evidence": ferrous_sulfate_evidence,
        },
    }
    pet_carbon = 10 * 12.011 / (10 * 12.011 + 8 * 1.008 + 4 * 15.999)
    ps_carbon = 8 * 12.011 / (8 * 12.011 + 8 * 1.008)
    polycarbonate_carbon = 16 * 12.011 / (16 * 12.011 + 14 * 1.008 + 3 * 15.999)
    ps_share = (polycarbonate_carbon - pet_carbon) / (ps_carbon - pet_carbon)
    pc_incineration_id = "clic-polycarbonate-municipal-incineration"
    pc_incineration_reason = (
        "The lab goggles send one kilogram of nominally dry polycarbonate to municipal incineration. "
        "Approximate incineration at the gate with native low-moisture PET and solid polystyrene treatment. "
        "The shares are derived from the fossil carbon in the published polymer repeat-unit formulae. "
        "The estimated net heating value of the blend is about 28.8 MJ/kg, compared with the JRC value "
        "of 29.6 MJ/kg for polycarbonate. The native plant and residue models supply both treatment shares. "
        "Their direct fossil CO2 is about 2.52 kg per kg treated, about nine percent below complete oxidation "
        "of ideal polycarbonate. Additives and polymer-specific trace emissions are unverified."
    )
    pc_incineration_evidence = [
        "https://zenodo.org/records/17348137 (LCI_equipment, Table A6, rows 59–64)",
        "https://pstorage-acs-6854636.s3.amazonaws.com/10430607/es7b04573_si_001.pdf (polymer repeat-unit formulae)",
        "https://eplca.jrc.ec.europa.eu/permalink/PLASTIC_LCI/Plastics%20LCA_Report%20II_Annexes_2020.06.03.pdf"
        " (polycarbonate net calorific value, see process 87c4dd89-af50-458b-b696-f00150396ab2)",
        "Exact UVEK 2025 low-moisture PET and solid polystyrene municipal incineration inventories",
    ]
    reviews["bp-80731b3f645aa9b2"] = {
        "target": {"recipe_ref": pc_incineration_id},
        "factor": -1,
        "reason": pc_incineration_reason,
        "evidence": pc_incineration_evidence,
        "recipe": {
            "name": "Treatment, polycarbonate waste, municipal incineration proxy",
            "reference product": "polycarbonate waste incineration",
            "location": "CH",
            "unit": "kilogram",
            "inputs": [
                {
                    **_native(
                        "Disposal, polyethylene terephtalate, 0.2% water, to municipal incineration", "CH", "kilogram"
                    ),
                    "type": "technosphere",
                    "amount": 1 - ps_share,
                },
                {
                    **_native("Disposal, polystyrene, 0.2% water, to municipal incineration", "CH", "kilogram"),
                    "type": "technosphere",
                    "amount": ps_share,
                },
            ],
            "rationale": pc_incineration_reason,
            "evidence": pc_incineration_evidence,
        },
    }
    electronics_disposal_reason = (
        "The reviewed CLIC passenger cars, perovskite wafer cleaning and electrolyzer balance-of-plant "
        "retirements send a separately recorded electronics-plastic waste fraction to treatment. The "
        "native Swiss inventory incinerates this waste class on an as-received mass basis. The source "
        "markets also represent delivery. Use the public Swiss scenario for carrying separated electronics "
        "plastics 50 km to incineration, 80% by 28-tonne lorry and 20% by rail. Keep the signed waste "
        "quantity and separate material and waste routes. The incinerator, moisture, freight mix and "
        "residues use Swiss assumptions. The actual waste composition, plant and route are unspecified."
    )
    electronics_disposal_evidence = [
        "https://zenodo.org/records/24278693",
        "https://doi.org/10.1016/j.eiar.2005.04.003",
        "Hischier et al., Table 3, disposal of the separated plastics fraction",
        "https://www.doka.ch/13_I_WasteTreatmentGeneral.pdf (section 5.1, delivery to the disposal site)",
        "Exact UVEK 2025 Swiss electronics-plastics incineration, 16–32 tonne lorry fleet and rail with shunting",
    ]
    tonne_kilometres_per_kg = 50 / 1_000
    electronics_disposal_suppliers = (
        ("Disposal, plastic, industr. electronics, 15.3% water, to municipal incineration", "kilogram", 1),
        (
            "Transport, freight, lorry, 16t-32t gross weight, fleet average",
            "ton kilometer",
            0.8 * tonne_kilometres_per_kg,
        ),
        ("Transport, freight, rail, electricity with shunting", "ton kilometer", 0.2 * tonne_kilometres_per_kg),
    )
    electronics_disposal = {
        "target": {"recipe_ref": "clic-delivered-electronics-plastic-incineration"},
        "factor": -1,
        "reason": electronics_disposal_reason,
        "evidence": electronics_disposal_evidence,
        "recipe": {
            "name": "Disposal, electronics plastics, delivered to municipal incineration",
            "reference product": "collected electronics plastics disposal",
            "location": "CH",
            "unit": "kilogram",
            "inputs": [
                {**_native(name, "CH", unit), "type": "technosphere", "amount": amount}
                for name, unit, amount in electronics_disposal_suppliers
            ],
            "rationale": electronics_disposal_reason,
            "evidence": electronics_disposal_evidence,
        },
    }
    for rule_id in ("bp-ab1d27770658d83e", "bp-00d0820dc5481d5d"):
        reviews[rule_id] = electronics_disposal
    reviews["bp-6e0d9f6bffa6184f"] = {
        "target": _native("Disposal, rubber, unspecified, 0% water, to municipal incineration", "CH", "kilogram"),
        "factor": -1,
        "clear_shared_loss": True,
        "reason": (
            "The corresponding UVEK electric-bicycle maintenance inventory sends the same discarded rubber "
            "mass to Swiss municipal incineration. Convert the negative waste input to a positive treatment "
            "demand. The native service uses a generic dry rubber inventory and its own combustion and "
            "residue assumptions. It starts at the treatment gate. The approval covers this bicycle maintenance "
            "foreground and preserves its separate rubber purchase and mixed-plastic disposal."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (electric-bicycle maintenance, record 3147)",
            "Exact UVEK 2025 Maintenance, electric bicycle, without battery inventory and Swiss rubber treatment",
        ],
    }
    reviews["bp-0aad4bc42cf9b4c7"] = {
        "target": _native("N-methyl-2-pyrrolidone, at plant", "RER", "kilogram"),
        "factor": 1,
        "reason": (
            "The exact UVEK LFP cathode-paste inventory uses this solvent at the same mass per kilogram "
            "as the archived paste. Preserve the purchased mass, binding polymer and other ingredients. "
            "The European solvent inventory uses its own production and inbound freight. It ends at the "
            "plant gate and omits the source market's distribution of finished solvent."
        ),
        "evidence": [
            "https://clic.psi.ch/datasets/cathode-paste-lfp/versions/1.0.0/",
            "https://doi.org/10.1021/acs.est.8b05313 (Schmidt et al., stationary battery inventories)",
            "Exact UVEK 2025 Cathode paste, LFP inventory and native solvent supplier",
        ],
    }
    reviews["bp-6738809955ecd4d5"] = {
        "target": _native("Graphite, battery grade, at plant", "CN", "kilogram"),
        "factor": 1,
        "reason": (
            "The revised CLIC LTO anode paste buys battery-grade graphite material separately from carbon "
            "black and binders. The native Chinese supplier provides battery-grade graphite by mass without "
            "electrode manufacture. Its legacy model adds coke and electricity to a generic graphite "
            "inventory. Its feedstock blend and production assumptions differ from the synthetic market. "
            "Use it for this paste's grade-specific ingredient and preserve the archived mass. The supplier "
            "ends at the factory gate."
        ),
        "evidence": [
            "https://clic.psi.ch/datasets/anode-paste-lto/versions/1.0.2/",
            "https://doi.org/10.1021/acs.est.8b05313",
            "https://eplca.jrc.ec.europa.eu/EUFRP/showProcess.xhtml?stock=SASLAB&uuid=6af6a4f9-80ed-409a-84de-3c60484175b3",
            "Exact UVEK 2025 Chinese battery-grade graphite output and supporting inventory",
        ],
    }
    compressor_evidence = [
        "https://zenodo.org/records/24278693 (hydrogen transmission compressor, record 2042)",
        "https://doi.org/10.1016/j.apenergy.2022.120097",
        "Exact UVEK 2025 Compressor assembly for transmission hydrogen pipeline inventory",
    ]
    reviews["bp-ad43c87e102ce339"] = {
        "target": _native(
            "Compressed air, average installation, >30kW, 7 bar gauge, at supply network", "RER", "cubic meter"
        ),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The matching UVEK transmission-compressor assembly uses the same volume of air delivered "
            "at 7 bar gauge. This equals the archived 700 kPa gauge designation. The UVEK factory network "
            "includes compressor operation and distribution losses. Its electricity and installed capacity "
            "assumptions differ. Preserve the published manufacturing air demand."
        ),
        "evidence": compressor_evidence,
    }
    reviews["bp-ab9453aea35efe0a"] = {
        "target": _native("Metal working machine, unspecified, at plant", "RER", "kilogram"),
        "factor": 1,
        "reason": (
            "The exact native transmission-compressor assembly uses the same allocated kilogram demand "
            "for generic metalworking-machine capital. The native plant supplies machine stock and leaves "
            "finished-machine delivery outside its boundary. The conversion retains separate factory "
            "operation, heat, compressed air and building demands."
        ),
        "evidence": compressor_evidence,
    }
    reviews["bp-916505768d6f8a96"] = {
        "target": _native("Copper telluride cement, from copper production", "GLO", "kilogram"),
        "factor": 1,
        "reason": (
            "The published CdTe recycling inventory credits unrefined copper telluride cement by product "
            "mass. Its exact native counterpart uses this global primary-copper anode-slime intermediate "
            "at the same credited mass. Both suppliers have a positive kilogram reference. Keep the negative "
            "credit and the separate cadmium-sludge credit. The native model has its own allocation and "
            "does not explicitly route copper slag. The cement assay is unspecified. This approval is for "
            "the study's intermediate displacement scenario."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC record 391)",
            "https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf (Table 34)",
            "Exact UVEK 2025 CdTe avoided-burden inventory and primary-copper telluride cement reference",
        ],
    }
    reviews["bp-196c97185a9ac94e"] = {
        "target": _native(
            "Single cell, lithium-ion battery, lithium manganese oxide/graphite, at plant", "CN", "kilogram"
        ),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "Restore the exact 3.12 successor of the Chinese Li-ion cell supplier in the original SHIFT6m "
            "battery inventory. The native Chinese factory-gate cell supplies the same lithium manganese oxide "
            "and graphite chemistry, electrolyte, separator and complete cell assembly. Preserve the purchased "
            "cell mass and the separately modelled battery components. The native cell uses its own materials, "
            "energy, delivery of inputs and historical design assumptions."
        ),
        "evidence": [
            "https://doi.org/10.17632/w3gyzc4x5s.1 (LP:Battery, original cell provider)",
            "https://support.ecoinvent.org/hubfs/Change-Report-v3.9.pdf (Li-ion cell rename)",
            "https://doi.org/10.1021/es903729a (Notter et al., supporting single-cell inventory)",
        ],
    }
    reviews["bp-c262dc4d9b1cac43"] = {
        "target": _native(
            "Single cell, lithium-ion battery, lithium manganese oxide/graphite, at plant", "CN", "kilogram"
        ),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The CLIC pack without electronics buys finished LiMn2O4 cells by mass. The native Chinese "
            "cell includes the lithium manganese oxide cathode, graphite anode, electrolyte, separator and "
            "cell manufacture. It represents the same cell chemistry at the factory gate. Its historical "
            "design, material and energy assumptions and domestic production scope differ from the global "
            "market. A read-only comparison found that finished-cell delivery was under five percent in all "
            "sixteen EF 3.1 categories. Keep the published cell mass and the separately specified enclosure, "
            "cooling, forming and control boundary."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC lithium manganese oxide pack without electronics, record 3732)",
            "https://doi.org/10.1021/es903729a (Notter et al., supporting single-cell inventory)",
            "Exact ecoinvent 3.12 cut-off cell market and UVEK 2025 Chinese single-cell manufacturing inventory",
        ],
    }
    lto_recipe = "clic-uvek-2025-lithium-titanate-supply"
    lto_reason = (
        "The CLIC LTO electrode material is a one-to-one purchase of finished lithium titanate spinel. "
        "Its foreground identity is also the native UVEK activity identity. Referencing that identity "
        "directly would create a self-link. This distinct supplier reproduces the exact UVEK 2025 "
        "production inventory, including its freight, fossil carbon dioxide and exchange uncertainty. "
        "It uses the native carbonate route and its global supply assumptions for the recorded mass."
    )
    lto_evidence = [
        "https://zenodo.org/records/24278693 (CLIC LTO electrode material, record 1309)",
        "https://doi.org/10.1021/acs.est.8b05313 (Schmidt et al., stationary battery inventories)",
        "Exact UVEK 2025 LTO electrode material (Li4Ti5O12), global, per kilogram",
    ]
    lto_inputs = [
        {**_native(name, location, unit), "type": "technosphere", "amount": amount, "loc": loc}
        for name, location, unit, amount, loc in (
            ("Electricity, medium voltage, production GLO, at grid", "GLO", "kilowatt hour", 2.88, 1.0577902941478545),
            ("Lithium carbonate, at plant", "GLO", "kilogram", 0.338, -1.0847093834991182),
            ("Titanium dioxide, production mix, at plant", "RER", "kilogram", 0.87, -0.13926206733350766),
            (
                "Transport, freight, lorry, 16t-32t gross weight, fleet average",
                "RER",
                "ton kilometer",
                0.121,
                -2.111964733385396,
            ),
            ("Transport, freight, rail", "RER", "ton kilometer", 0.377, -0.9755100915341263),
        )
    ] + [
        {
            "name": "Carbon dioxide, fossil",
            "type": "biosphere",
            "categories": ["air", "non-urban air or from high stacks"],
            "unit": "kilogram",
            "amount": 0.192,
            "loc": -1.6502599069543555,
        }
    ]
    for exchange in lto_inputs:
        exchange.update({"uncertainty type": 2, "scale": 0.1068625196687621})
    reviews["bp-3d42ad5090eb09e4"] = {
        "target": {"recipe_ref": lto_recipe},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": lto_reason,
        "evidence": lto_evidence,
        "recipe": {
            "name": "Lithium titanate spinel, UVEK 2025 supply",
            "reference product": "lithium titanate spinel",
            "location": "GLO",
            "unit": "kilogram",
            "inputs": lto_inputs,
            "rationale": lto_reason,
            "evidence": lto_evidence,
        },
    }
    for rule_id in ("bp-3f812af11b538e63", "bp-ae4b2ffe636d8406"):
        reviews[rule_id] = {
            "target": _native("Lithium hexafluorophosphate, at plant", "CN", "kilogram"),
            "factor": 1,
            "reason": (
                "The exact UVEK 2025 LFP and LTO electrolyte inventories use the Chinese plant-gate salt "
                "on the same salt-to-electrolyte mass basis as the archived recipes. Preserve the total "
                "mass across the two ecoinvent release-migration branches and keep the separate solvent. "
                "The native supplier uses its own production inventory and stops before finished-salt "
                "distribution. These approvals cover the two reviewed electrolyte formulations."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (CLIC records 1241 and 1308)",
                "https://doi.org/10.1021/acs.est.8b05313 (Schmidt et al., stationary battery inventories)",
                "Exact UVEK 2025 Electrolyte, LFP and Electrolyte, LTO inventories and Chinese salt supplier",
            ],
        }
    aircraft_motors = [
        "https://zenodo.org/records/24278693 (records 4278, 4285, 4303 and 4316)",
        "https://github.com/nilstho/pLCA_RegAC/tree/561c6a0 (GENESIS motor and waste workbooks)",
    ]
    reviews["bp-4bcf22902e6261d9"] = {
        "target": _native("Disposal, used mineral oil, 10% water, to hazardous waste incineration", "CH", "kilogram"),
        "factor": -1,
        "reason": (
            "The reviewed Mount Weld mining inventory returns the spent lubricating oil to hazardous waste "
            "incineration. The native Swiss reference treats used mineral oil with the same nominal 10% water "
            "content. Keep the wet mass and convert the negative waste exchange to a positive treatment demand. "
            "The Swiss facility uses its own incineration, energy recovery and residue treatment assumptions. "
            "Both links start at the treatment plant."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC record 4860)",
            "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx "
            "(PR4_REO_AU-MY_MtWeld_Monazite, rows 11 and 19)",
            "https://www.doka.ch/13_I_WasteTreatmentGeneral.pdf (section 4.27.1)",
            "Exact source and target reference signs and nominal waste water fraction",
        ],
    }
    reviews["bp-dc3ac2fe6b0e61bf"] = {
        "target": _native("Disposal, used mineral oil, 10% water, to hazardous waste incineration", "CH", "kilogram"),
        "factor": -1,
        "clear_shared_loss": True,
        "reason": (
            "The four aircraft motor inventories send their aggregated manufacturing waste oil to the "
            "3.12 mineral-oil market. Its active treatment branches are hazardous incineration of wet "
            "mineral oil. Use the corresponding Swiss UVEK gate treatment and retain the full wet mass "
            "as a positive treatment demand. This uses native incineration, energy accounting and residue "
            "treatment, with no separate collection freight. The archived motor factories do not specify "
            "a collection route. The earlier exact-profile market model remains separate."
        ),
        "evidence": [
            *aircraft_motors,
            "https://www.doka.ch/13_I_WasteTreatmentGeneral.pdf (section 4.27.1)",
            "Exact 3.12 used-oil market routes and UVEK 2025 wet-mineral-oil incineration reference",
        ],
    }
    reviews["bp-c5d34e59260d6ab0"] = {
        "target": _native("Metal values from electric waste, in blister-copper, at converter", "SE", "kilogram"),
        "factor": 1,
        "reason": (
            "The four aircraft motor inventories use positive kilograms of the copper conversion intermediate "
            "as their proxy for the treatment of winding and wire-termination scrap. The 3.12 anode-labelled "
            "activity documents the same Boliden secondary conversion intermediate as the UVEK Swedish "
            "blister-copper reference. Use the native converter model per positive kilogram and retain the "
            "published proxy. UVEK represents the scrap feed, electricity, slag and allocation differently. "
            "The supplier covers conversion up to the intermediate and leaves electrolytic refining outside. "
            "The original proxy for manufacturing copper scraps remains an approximation."
        ),
        "evidence": [
            *aircraft_motors,
            "https://www.boliden.com/operations/smelters/boliden-ronnskar/ (electronics recycling and copper conversion)",
            "https://www.zh.ch/content/dam/zhweb/bilder-dokumente/themen/umwelt-tiere/abfall-rohstoffe/"
            "abfallwirtschaft/publikationen/kehrichtverwertung-kva/endbericht%20_bewertung_metallr%C3%BCckgewinnung_kva_schlacke_zav_jan_2021.pdf"
            " (Appendix 1, Figure A.1)",
            "Exact ecoinvent 3.12 and UVEK 2025 secondary-copper production boundary and reference basis",
        ],
    }
    aircraft_retirement = [
        "https://zenodo.org/records/24278693 (regional-aircraft retirement records 4263, 4271, 4281, 4294, 4307, 4312 and 4323)",
        "https://github.com/nilstho/pLCA_RegAC/tree/561c6a0 (GENESIS aircraft retirement workbooks)",
    ]
    reviews["bp-e5c0f91e3ad85dad"] = {
        "target": _native("Natural gas, high pressure, at consumer", "GLO", "megajoule"),
        "factor": 38.3,
        "clear_shared_loss": True,
        "reason": (
            "The seven aircraft retirement workbooks calculate high-pressure gas volumes for titanium "
            "recovery from fuel energy using 38.3 MJ per cubic metre. Restore that energy basis with the "
            "native global high-pressure gas supply at the consumer. The UVEK model uses its own extraction, "
            "trade, transport, compression and distribution. This scope preserves the study's fuel demand "
            "and separate process operations. It does not add end-use combustion to the gas supply."
        ),
        "evidence": [
            *aircraft_retirement,
            "https://doi.org/10.1016/j.cirp.2022.04.047 (titanium recovery process)",
            GAS_TRANSPORT_INVENTORIES + " (high-pressure gas, energy reference at consumer)",
        ],
    }
    for rule_id, country in (
        ("bp-d072bb271c449f54", "AU"),
        ("bp-17606fa239810bd8", "BR"),
        ("bp-8fca502dd106b7c4", "DE"),
        ("bp-6d5f9395586fd691", "TR"),
        ("bp-c05bcd27383a0d1d", "US"),
    ):
        reviews[rule_id] = {
            "target": _native("Natural gas, high pressure, at consumer", country, "megajoule"),
            "factor": UVEK_NATURAL_GAS_MJ_PER_STANDARD_CUBIC_METER,
            "clear_shared_loss": True,
            "reason": (
                "The reviewed RAWCLIC exchanges buy high-pressure natural gas in standard cubic metres. "
                "Use the native high-pressure consumer supply for the country named in the source exchange. "
                "The existing conversion uses the public standard-volume convention and UVEK's net calorific "
                "value per normal cubic metre. Each country's UVEK model supplies the industrial connection "
                "with its own sourcing, network operation and losses. Keep the foreground fuel use and "
                "emissions accounting."
            ),
            "evidence": [
                "https://zenodo.org/records/24278693 (RAWCLIC purchases of delivered high-pressure natural gas)",
                "https://support.ecoinvent.org/fuels (public standard-volume convention since 3.9)",
                GAS_TRANSPORT_INVENTORIES + " (high-pressure delivery to the customer)",
                f"Exact UVEK 2025 high-pressure gas at the consumer in {country}, with its native net calorific value",
            ],
        }
    for rule_id, country in (
        ("bp-07e4c528db23ef0d", "AR"),
        ("bp-476bb558c884407b", "BO"),
        ("bp-4700a789f3ae9506", "EG"),
        ("bp-967e377871c1fe6e", "IN"),
        ("bp-e7777beda8701f77", "KR"),
        ("bp-7cb5e101cdf52fc6", "OM"),
        ("bp-a1c141b3da665817", "PE"),
        ("bp-17f28998ff9aed05", "TH"),
        ("bp-bb37d888fa9029fc", "TM"),
        ("bp-a15856ac54da0d3d", "TT"),
        ("bp-8a2f7bb95b103757", "TW"),
        ("bp-d36a3b328418776d", "UZ"),
    ):
        reviews[rule_id] = {
            "target": _native("Natural gas, high pressure, at consumer", country, "megajoule"),
            "factor": UVEK_NATURAL_GAS_MJ_PER_STANDARD_CUBIC_METER,
            "reason": (
                "The archived Weber fuel purchases use the rest-of-world supply by standard volume. "
                "Keep the region assigned by the ecoinvent release migration and use UVEK high-pressure "
                "gas delivered at the industrial connection in that region. Use the reviewed standard-volume "
                "conversion and keep foreground emissions and other fuels separate. Native sourcing, "
                "network infrastructure and gas losses follow UVEK assumptions."
            ),
            "evidence": [
                "https://doi.org/10.1021/acs.est.8b02073 (Tables S11 and S13, gas fuel purchases in cubic metres)",
                "https://zenodo.org/records/24278693 (records 1407 and 1417, background profile 3.9 cut-off)",
                "https://support.ecoinvent.org/fuels (public standard-volume convention since 3.9)",
                GAS_TRANSPORT_INVENTORIES + f" (high-pressure delivery in {country}, in net megajoules)",
            ],
        }
    reviews["bp-3152f9f78a6f11c4"] = {
        "target": _native("Disposal, electronics for control units", "RER", "kilogram"),
        "factor": -1,
        "clear_shared_loss": True,
        "reason": (
            "The reviewed aircraft retirement inventories book control-unit or circuit waste separately "
            "from bulk aircraft materials. Preserve the workbook's control-unit treatment proxy per "
            "kilogram and change its negative waste demand to a positive treatment demand. The European "
            "UVEK inventory treats the cable, plastic and board fractions and uses its own allocation, "
            "freight and material mix. The foreground retains its separately managed metals and other wastes."
        ),
        "evidence": [
            *aircraft_retirement,
            "https://doi.org/10.1016/j.eiar.2005.04.003 (electronics treatment boundaries)",
            "Exact ecoinvent 3.12 and UVEK 2025 control-unit treatment inventory structure",
        ],
    }
    reviews["bp-023f7765de659691"] = {
        "target": _native("Electricity, hydropower, at reservoir power plant", "BR", "kilowatt hour"),
        "factor": 1,
        "reason": (
            "The two RAWCLIC Tenke Fungurume hydrometallurgical inventories model purchased electricity. "
            "The mine report identifies hydroelectric supply through the Fungurume substation and a contract "
            "for Nseke reservoir generation. Use the existing Brazilian reservoir generation mix as a proxy "
            "for hydroelectric supply to these inventories. Keep the positive kilowatt hours, including the "
            "separate copper electrowinning demand. The UVEK mix uses regional reservoir and European data. "
            "It ends at generation and leaves site delivery, transformation and occasional grid imports "
            "outside the proxy."
        ),
        "evidence": [
            "https://zenodo.org/records/15075067 (cobalt PR2 and copper PR17 workbooks)",
            "https://greet.anl.gov/files/update_cobalt (Dai et al., Table 3 and Appendix D)",
            "https://minedocs.com/12/TenkeFungurume_TR_2014-07-21.pdf (sections 5.2.3 and 18.3)",
            "https://www1.hkexnews.hk/listedco/listconews/sehk/2017/0329/ltn20170329745.pdf (pp. 54–55)",
            "https://www.ucmenergie-rdc.com/doc/AMI_NZILO.pdf (section 2.2, Nseke reservoir)",
            "Exact UVEK 2025 Brazilian reservoir hydropower generation inventory",
        ],
    }
    reviews["bp-aa056a9baa1ba455"] = {
        "target": _native("Disposal, hazardous waste, 0% water, to underground deposit", "DE", "kilogram"),
        "factor": -1,
        "reason": (
            "Three fuel-cell aircraft retirement workbooks send specified graphite, resin, zirconium oxide "
            "or hydrogen-storage residues to the underground-deposit waste market. The active 3.12 treatment "
            "route is dry hazardous-waste disposal in a salt mine. Use the native German salt-mine inventory "
            "for the same disposal service per kilogram, with a single conversion to positive treatment demand. "
            "The UVEK model includes its own packaging, mine operation and background supply. The archived "
            "foregrounds provide no collection route, so the direct link starts at reception and leaves "
            "the source market's generic collection freight outside the model."
        ),
        "evidence": [
            *aircraft_retirement,
            "https://www.doka.ch/13_III_Landfills.pdf (section 10, underground hazardous waste disposal)",
            "Exact ecoinvent 3.12 market treatment route and UVEK 2025 underground-deposit reference",
        ],
    }
    reviews["bp-a6f4142a2e79f3eb"] = {
        "target": _native("Dismantling, industrial devices, mechanically, at plant", "GLO", "kilogram"),
        "factor": -1,
        "reason": (
            "The LFP and NMC811 home-storage inventories separately book the lifetime mass of retired "
            "electronics. The source market sends complete devices to mechanical treatment. Use the native "
            "mechanical dismantling inventory, including shredding, board treatment and residue disposal, "
            "per kilogram received. The target represents equipment before dismantling and has its own "
            "fraction yields and collection boundary. Retain the separate cell, cable, steel and rubber "
            "demands and the recorded lorry delivery of the manufactured system. The generic waste-market "
            "collection routes are outside the plant gate."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (home-storage records 2017 and 2018)",
            "https://publikationen.bibliothek.kit.edu/1000148250/149191979 (Jasper et al., sections 2.2, 2.4 and 2.5)",
            "https://doi.org/10.1016/j.resconrec.2020.105307 (Hischier et al., Swiss electronics treatment)",
            "Exact ecoinvent 3.12 mechanical-treatment branch and UVEK 2025 dismantling reference",
        ],
    }
    wood_gas_plant = [
        "https://zenodo.org/records/24278693 (record 65, original SimaPro supplier labels and exchanges)",
        "https://doi.org/10.1016/j.ijggc.2013.03.003 (Volkart et al., power and capture inventories)",
    ]
    for rule_id in ("bp-919665db57ff4e83", "bp-85c10e8456182e5a"):
        reviews[rule_id] = {
            "target": _native("Nickel, 99.5%, at plant", "GLO", "kilogram"),
            "factor": 1,
            "reason": (
                "The wood-to-gas plant explicitly purchases 99.5 percent nickel metal. The ecoinvent route "
                "splits the old link into two concentrate suppliers while preserving the numeric mass. Restore "
                "the original native refined nickel on the combined recorded metal mass. This approval covers "
                "the archived metal purchase and leaves genuine concentrate purchases outside its scope."
            ),
            "evidence": wood_gas_plant,
        }
    reviews["bp-7773de411c88568e"] = {
        "target": _native("Concrete, sole plate and foundation, at plant", "CH", "cubic meter"),
        "factor": 1,
        "reason": (
            "The wood-to-gas plant explicitly buys Swiss sole-plate and foundation concrete. Restore the original "
            "UVEK reference per cubic metre after the ecoinvent route relabels the purchase as drilled-pile concrete. "
            "The native plant uses its own cement recipe and stops before final delivery."
        ),
        "evidence": wood_gas_plant,
    }
    reviews["bp-8524eaa651699c01"] = {
        "target": _native(
            "Transport, freight, lorry, diesel, 32t gross weight, 2006, EURO-IV, long haul", "RER", "ton kilometer"
        ),
        "factor": 1,
        "reason": (
            "The wood-to-gas plant specifies European Euro IV diesel freight in the 16–32 tonne gross vehicle "
            "class. Use the native 32 tonne Euro IV lorry, with the long-haul duty profile as a representative "
            "assumption for this supply leg. Keep the recorded tonne-kilometres and the separate transport rows. "
            "UVEK uses its own loading, fuel and pollutant assumptions."
        ),
        "evidence": [*wood_gas_plant, "Exact UVEK 2025 Euro IV heavy-lorry class and reference unit"],
    }
    volkart_coal = [
        "https://zenodo.org/records/24278693 (records 42–45, original storage label and common fuel-purchase basis)",
        "https://doi.org/10.1016/j.ijggc.2013.03.003 (Volkart et al., power plant variants)",
        "Exact UVEK 2025 UCTE coal storage and national supply inventories",
    ]
    for rule_id in (
        "bp-3c23a0e236bb18e9",
        "bp-5433552bf11f178a",
        "bp-a3ff2bc7faadd6c0",
        "bp-f4cfa55991a07e23",
        "bp-6486e8e7fd39dc3e",
        "bp-1f6ca2801dcb0f68",
        "bp-49be4a653e82dd3a",
        "bp-e283c32dbde2e0d9",
        "bp-81d052f9fb6c47bc",
        "bp-744df90ff9fcf3d9",
    ):
        reviews[rule_id] = {
            "target": _native("Hard coal mix, at regional storage", "UCTE", "kilogram"),
            "factor": 1,
            "reason": (
                "The four Volkart power plant inventories use the same unburned European coal purchase. "
                "The two IGCC variants name the UCTE regional storage mix. The other variants select the same "
                "archived coal market and energy-to-mass convention. Restore the named supply per kilogram "
                "across the release-migration branches. Preserve the combined purchase and separate foreground "
                "freight, combustion and waste treatment. UVEK uses its own sourcing, delivery and storage model."
            ),
            "evidence": volkart_coal,
        }
    for rule_id, country in (
        ("bp-64dd0ce5e42a50ef", "AT"),
        ("bp-4392a93c0e0e4796", "BE"),
        ("bp-233566c4232c0724", "CZ"),
        ("bp-184b2049fdffba97", "DE"),
        ("bp-d1d4502257a11542", "ES"),
        ("bp-e35d1e2978d9c1e8", "FR"),
        ("bp-356d77d8812a9302", "HR"),
        ("bp-2e931212b11f7b25", "IT"),
        ("bp-c968584cc555b156", "NL"),
        ("bp-ebde413c0c4bf1c9", "PL"),
        ("bp-b5af9c171d8ddc99", "PT"),
        ("bp-0b7df8ea0ede92a7", "SK"),
    ):
        reviews[rule_id] = {
            "target": _native("Hard coal supply mix", country, "kilogram"),
            "factor": 1,
            "reason": (
                "Keep the reviewed national delivered-coal supply on the same kilogram basis. The explicit "
                "positive reference factor also supports a scoped regional storage match for the Volkart cases."
            ),
            "evidence": volkart_coal,
        }
    epr_named_suppliers = [
        "https://zenodo.org/records/24278693 (records 2156–2158, original reference labels and common exchange basis)",
        "https://doi.org/10.1177/0957650912440549 (Simons and Bauer, EPR life-cycle inventories)",
        "Exact UVEK 2025 reference products, signs and inventory descriptions",
    ]
    for rule_id, name, location, unit, factor, reason in (
        (
            "bp-7c111e39dcbb9e0d", "Anionic resin, at plant", "CH", "kilogram", 1,
            "Restore the original plant-gate anionic ion-exchange resin. The named native reference supplies "
            "moist resin on the original mass basis. Its production inputs and freight follow UVEK.",
        ),
        (
            "bp-87b6d29e36b3fb39", "Cationic resin, at plant", "CH", "kilogram", 1,
            "Restore the original plant-gate cationic ion-exchange resin. The named native reference supplies "
            "moist resin on the original mass basis. Its production inputs and freight follow UVEK.",
        ),
        (
            "bp-40a0b1f25780b41f", "Bitumen, at refinery", "RER", "kilogram", 1,
            "The archived original name specifies refinery bitumen. Restore that material on its recorded mass "
            "basis after the later label substituted mastic asphalt. Use the European refinery mix for the "
            "shared purchase, whose original name does not specify a refinery country.",
        ),
        (
            "bp-d8817f735332be46", "Paper, woodfree, coated, at integrated mill", "RER", "kilogram", 1,
            "Restore the original coated woodfree paper from the integrated European mill. Preserve the "
            "recorded purchase mass and the named mill-gate boundary. The native mill uses its own inputs.",
        ),
        (
            "bp-4433b0151d6fc8e4", "Radioactive waste, in final repository for nuclear waste LLW", "CH", "cubic meter", -1,
            "Restore the named Swiss final repository operation on the recorded packaged-waste volume. "
            "The native model includes repository haulage. Interim storage and conditioning stay separate.",
        ),
        (
            "bp-4a9201c03bc0716c", "Radioactive waste, in interim storage conditioning", "CH", "cubic meter", -1,
            "Restore the named conditioning service for low-level waste on the recorded volume. UVEK uses "
            "its own conditioning process. The foreground accounts for final disposal separately.",
        ),
        (
            "bp-d635005c2db60716", "Nuclear spent fuel, in reprocessing, at plant", "RER", "kilogram", -1,
            "Restore the named European reprocessing service for the two EPR variants with an active demand. "
            "Preserve the recorded spent-fuel mass. UVEK uses its own plant and transport assumptions.",
        ),
    ):
        reviews[rule_id] = {
            "target": _native(name, location, unit),
            "factor": factor,
            "reason": reason,
            "evidence": epr_named_suppliers,
        }
    anode_supplies = [
        "https://doi.org/10.1016/j.resconrec.2021.105619 (Crenna et al., NMC111, NMC811 and NCA anode recipes)",
        "https://ars.els-cdn.com/content/image/1-s2.0-S0921344921002287-mmc2.xlsx (rows 145–154 of the chemistry sheets)",
        "https://zenodo.org/records/24278693 (records 1215, 1219, 1225, 1231 and 3642, original anode material roles)",
        "Exact UVEK 2025 factory-gate reference products and production inventories",
    ]
    reviews["bp-82479bd5f6b8b893"] = {
        "target": _native("Graphite, battery grade, at plant", "CN", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The Crenna cells and engineering NMC955 paste explicitly use dry synthetic battery graphite. "
            "Reuse the native Chinese coke-based battery graphite inventory at the plant. Keep the recorded "
            "graphite mass, separate silicon and binder where present, and electrode processing. UVEK uses "
            "its own production model and ends before finished graphite delivery."
        ),
        "evidence": anode_supplies,
    }
    reviews["bp-e1534916663b141b"] = {
        "target": _native("Latex, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The original Crenna anode worksheets identify the latex row as styrene-butadiene rubber and "
            "count it in the dry paste fraction. The native styrene-butadiene dispersion production model "
            "represents that dry-solids allowance on the same nominal polymer mass basis. Preserve the separate "
            "mixing water and graphite. UVEK uses European production and ends at the plant gate."
        ),
        "evidence": anode_supplies,
    }
    reviews["bp-b7910586a5387b5d"] = {
        "target": _native("White spirit, at plant", "RER", "kilogram"),
        "factor": 1,
        "reason": (
            "The Gebeng foreground buys low-volatility industrial kerosene as an extraction diluent. "
            "High-flash mineral spirits are commercially used for this function. Use the native factory-gate "
            "white spirit inventory as a manufacturing proxy and keep the purchased mass, separate freight, "
            "solvents and site releases. The native model uses refinery naphtha and finishing utilities and "
            "gives no specific flash point, aromatic content or distillation range. The substitution changed "
            "the quantified background purchase score by less than five percent in all 16 EF 3.1 categories."
        ),
        "evidence": [
            "https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx (Gebeng solvent, row 140)",
            "https://parlimen.gov.my/images/webuser/jkuasa%20lamp/Memorandum/"
            "Laporan%20Preliminary%20Environmental%20Impact%20Assessment%20%28PEIA%29/"
            "Preliminary%20Environmental%20Impact%20Assessment%20and%20Quantitative%20Risk%20Assessment.pdf"
            " (section 2.4.4, low-volatility 65 °C extraction diluent)",
            "https://inchem.org/documents/ehc/ehc/ehc187.htm (sections 2.2 and 3.2, high-flash mineral spirits)",
            "https://s08.static-shell.com/content/dam/royaldutchshell/documents/corporate/shellsol-2046-na.pdf"
            " (technical datasheet for a commercial mineral-spirit diluent used in mining)",
            "Exact UVEK 2025 white spirit production boundary and read-only EF 3.1 background purchase screen",
        ],
    }
    reviews["bp-1338a8724acf99de"] = {
        "target": _native("Treatment, sewage, to wastewater treatment, class 3", "CH", "cubic meter"),
        "factor": -1,
        "clear_shared_loss": True,
        "reason": (
            "The disodium disulphite foreground records three small volumes sent for average wastewater treatment "
            "and models cooling-water exchanges separately. The existing Swiss class 3 collection and treatment "
            "service represents the generic wastewater workload per cubic metre. Preserve all three treatment "
            "volumes and convert the waste sign once. The UVEK service uses its own influent, sewer and sludge "
            "models. The published foreground gives no plant-specific effluent composition or receiving treatment."
        ),
        "evidence": [
            "https://clic.psi.ch/datasets/disodium-disulphite/versions/1.0.0/ (three generic treatment volumes)",
            "https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2019-11/lvic-s_bref_0907.pdf"
            " (sections 7.16.3.3.2 and 7.16.4.4, wastewater from sulphite production)",
            "https://www.doka.ch/13_IV_WastewaterTreatment.pdf (Swiss average sewage and collection boundary)",
        ],
    }
    reviews["bp-a6decba2f917d896"] = {
        "target": _native("Glued laminated timber, average glue mix, at plant", "RER", "cubic meter"),
        "factor": 1,
        "reason": (
            "The electric cargo bicycle specifies a glued laminated spruce timber cargo box and records the "
            "purchase in cubic metres with an average glue mix. The native European laminated timber plant "
            "supplies the same form of wood and averaging basis at the factory gate. Keep the recorded volume. "
            "The UVEK inventory uses its own wood supply, adhesive proportions, energy and coproduct treatment."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (cargo bicycle record 3149 and its documented cargo box material)",
            "Exact ecoinvent 3.12 cut-off and UVEK 2025 European glued laminated timber reference products",
        ],
    }
    for rule_id, metal, target, tables in (
        ("bp-695d07a4eb154ba8", "copper", "Copper, secondary, at refinery", "Tables 31 and 34"),
        ("bp-84737a1a1790ee76", "aluminium", "Aluminium, secondary, from old scrap, at plant", "Table 31"),
    ):
        reviews[rule_id] = {
            "target": _native(target, "RER", "kilogram"),
            "factor": 1,
            "clear_shared_loss": True,
            "reason": (
                f"The matching photovoltaic recycling foreground and the IEA PVPS study charge the refining effort "
                f"for secondary {metal} recovered from old scrap. Use the same mass and native refining inventory "
                "for the documented positive demand. The primary metal credit stays separate. Use the UVEK producer's "
                "own scrap preparation, energy and allocation assumptions."
            ),
            "evidence": [
                f"https://iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf ({tables})",
                "Exact UVEK 2025 photovoltaic recycling inventories and their positive secondary-refining demands",
                "https://zenodo.org/records/24278693 (records 391 and 392, secondary refining efforts)",
            ],
        }
    for rule_id in ("bp-ce29b0a3bea8b637", "bp-25df14f03c53ac5f"):
        reviews[rule_id] = {
            "target": _native("Coke oven gas, at plant", "GLO", "megajoule"),
            "factor": 1,
            "reason": (
                "The archived graphite tar-pitch inventory buys coke oven gas for the gaseous share of its "
                "energy input. The release migration replaces the old coking link with two coke production "
                "suppliers. The UVEK coke oven supplies the same unburned coproduct per megajoule at the plant. "
                "Keep the sum of the split demands and the separate power purchase and direct releases. "
                "The native global coke production mix and energy allocation approximate the original supply."
            ),
            "evidence": [
                "https://doi.org/10.1111/jiec.13234 (Table 3, gaseous energy input for tar pitch)",
                "https://clic.psi.ch/datasets/coal-coking-for-coal-tar-pitch-production/versions/1.0.0/ "
                "(archived selection of coke oven gas)",
                "Exact ecoinvent 3.12 cut-off coke production gas and UVEK 2025 global coke oven gas references",
            ],
        }
    reviews["bp-f968f450dde9256c"] = {
        "target": _native("xx Sugar, from sugar beet, at sugar refinery", "CH", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The published CMK-3 foreground buys crystalline beet sucrose as a carbon precursor. The archived "
            "mass preserves the sugar-to-template recipe ratio during its documented carbon-retention adjustment. "
            "The Swiss refinery supplies the same beet sucrose by positive kilogram. Its native crop, refinery "
            "allocation and upstream logistics apply. The refinery gate excludes finished-sugar delivery."
        ),
        "evidence": [
            "https://doi.org/10.1021/acssuschemeng.3c00141 (supporting information, Table S16, beet sucrose)",
            "https://zenodo.org/records/24278693 (record 1168, sugar and template masses)",
            "https://pubdb.bfe.admin.ch/en/publication/download/2616 (section 16.5.3, beet sugar refinery)",
            "Exact UVEK 2025 Swiss beet-sugar refinery reference output",
        ],
    }
    reviews["bp-3d257e55be3541c6"] = {
        "target": _native("Acetonitrile, at plant", "RER", "kilogram"),
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "The lithium-sulfur cathode, methyl viologen and BAT4EVER laboratory inventories buy generic "
            "acetonitrile by mass. The native plant supplies the same coproduct of propylene ammoxidation "
            "as the source market producers. Keep the published positive kilograms and separate solvent "
            "recovery and disposal where reported. Native mass-balance allocation differs. The plant-gate "
            "supply omits finished-solvent freight, which was below five percent in all 16 screened EF 3.1 "
            "midpoint categories for the exact source market."
        ),
        "evidence": [
            "https://doi.org/10.1021/acssuschemeng.3c00141 (supporting Table S19, cathode solvent make-up)",
            "https://clic.psi.ch/datasets/methyl-viologen-mv-production-negolyte-active-material-for-rfb/versions/1.0.0/ "
            "(positive acetonitrile input in the published inventory)",
            "https://zenodo.org/records/12724732 (6.Electrolyte, row 24, solvent volume and mass)",
            "Exact source market and UVEK 2025 product witness plus read-only EF 3.1 delivery comparison",
        ],
    }
    return reviews


def reviewed_clic_recipe_alternatives():
    """Return recipes that have a narrower scope than an existing supplier mapping."""
    static_nmc622_reason = (
        "The static mix needs a complete NMC622 traction pack at 175.2 Wh/kg on a nominal capacity basis. "
        "Argonne's 2019 NMC622 graphite design gives 174 rated Wh/kg for the complete pack and 227 for the cell. "
        "Use their ratio for the cell mass share, with native NMC622 cell manufacturing and native pack housing, "
        "controls, cooling and assembly for the balance. The native cathode has an active material loading "
        "consistent with the benchmark cell. The UVEK inputs model manufacturing per kilogram and the benchmark "
        "provides the design performance. Keep the original capacity share, pack mass and separate spent-pack "
        "treatment. Reuse the already reviewed European delivery scenario and count embedded freight toward it."
    )
    static_nmc622_evidence = [
        "https://clic.psi.ch/datasets/battery-capacity-supply-li-ion-mix-static-ecoinvent-312/ (record 3640)",
        "https://www.anl.gov/sites/www/files/2025-09/GPRA2025_%2011Sep2025.pdf (pp. 4–5, 2019 rated design)",
        VEHICLE_INVENTORY_STUDY + " (PSI vehicle report, section I.C.10, delivery scenario)",
        MOBITOOL_BATTERY_INTEGRATION,
        "Exact UVEK 2025 NMC622 graphite cell, cathode stack, pack balance of plant and embedded freight",
    ]
    # Argonne sizes the cell and complete pack at the same rated capacity.
    static_nmc622_cell_share = 174 / 227
    static_nmc622_pack = (
        ("Battery cell, NMC-622", static_nmc622_cell_share),
        ("Battery BoP", 1 - static_nmc622_cell_share),
    )
    static_nmc622_delivery = (
        ("Transport, freight, lorry, 16t-32t gross weight, fleet average", "RER", (1_000 - 160) / 1_000),
        ("Transport, transoceanic container ship", "OCE", (15_900 - 4_900) / 1_000),
    )
    scrubber_reason = (
        "The three pulverised-lignite inventories use a wet limestone scrubber per kilogram of retained SO2. "
        "Use native sulfur removal and add disposal of the gypsum mineral formed by forced oxidation. The public "
        "reaction gives one mole of calcium sulfate dihydrate per mole of SO2 retained. Native disposal represents "
        "the isolated gypsum mineral at an inert construction-waste landfill, using its own transport and leaching "
        "assumptions. The source includes sanitary as well as inert landfill and has its own gypsum composition. "
        "The helper represents disposal of the mineral fraction without a gypsum recovery credit. The generic source "
        "purge treatment remains outside this model. It was below 5% of the separate fuel supply score in each "
        "screened EF 3.1 category for these three uses."
    )
    scrubber_evidence = [
        "https://zenodo.org/records/24278693 (records 47–49, wet scrubbing per kilogram retained SO2)",
        "https://www.psi.ch/sites/default/files/import/ta/PublicationTab/Bauer_2008.pdf (Table 3.8)",
        "https://eu.prtr-es.miteco.gob.es/Data/images/JRC_107769_LCPBref_2017.pdf (equation 4 and Table 3.9)",
        "https://eur-lex.europa.eu/legal-content/en/TXT/?uri=CELEX%3A32025R2547 (dry gypsum method)",
        "https://www.doka.ch/13_V_building_material_disposal.pdf (isolated mineral gypsum treatment)",
        "Exact UVEK 2025 native scrubber and mineral gypsum disposal, and read-only waste-stage screen",
    ]
    rationale = (
        "The calcium zirconate engineering inventory buys dry precipitated calcium carbonate as a nominally "
        "pure chemical precursor. This European supply scenario uses native commercial hydrated lime and "
        "liquid carbon dioxide, with carbonation, dewatering, drying and representative bulk delivery. "
        "Public industrial data bound the operating assumptions. Report unused carbon dioxide and water "
        "leaving the dryer. Keep the bound carbon in the product without a separate sequestration credit. "
        "The foreground already reports carbon dioxide from making the zirconate. The scenario separates "
        "neutral mineral residues and settled process water, and uses an industrial drying-energy estimate "
        "with gas heat. Site-specific dust measurements, final powder "
        "particle size and plant design remain uncertain."
    )
    evidence = [
        "https://clic.psi.ch/datasets/calcium-zirconate-production-for-capacitors/versions/1.0.0/",
        "https://bureau-industrial-transformation.jrc.ec.europa.eu/node/42",
        "https://calcium-carbonate.org.uk/media/moka1qmr/cca-lca-pcc-dry.pdf",
        "https://downloads.unido.org/ot/48/19/4819516/15001-20000_17160.pdf",
        "https://patents.google.com/patent/EP3464182A1/en",
        "https://www.kfn.ch/fileadmin/Dateiliste/7_Downloads/Technische_Merkblaetter/nekapur2_F.pdf",
        EUROPEAN_FREIGHT,
        "JRC LVIC-S section 7.12 and Table 7.77. UNIDO report 17160 Annex A15 for dry filter-cake energy and water removal.",
    ]
    # One kilogram of nominal dry CaCO3 from hydrated lime with a published commercial assay.
    hydrated_lime = 0.78
    calcium_hydroxide = hydrated_lime * 0.978
    carbonate_formed = calcium_hydroxide * 100.09 / 74.09
    supplied_carbon_dioxide = 0.52
    carbon_dioxide_vented = supplied_carbon_dioxide - calcium_hydroxide * 44.01 / 74.09
    residue = carbonate_formed - 1 + hydrated_lime * (1 - 0.978)
    # Two kilograms of makeup water and water formed by carbonation, less dryer evaporation.
    evaporated_water = 1.5
    residue_as_disposed = residue / 0.95
    wastewater = (2 + calcium_hydroxide * 18.015 / 74.09 - evaporated_water - 0.05 * residue_as_disposed) / 1_000
    cauchari_lime_reason = (
        "The two reviewed Cauchari–Olaroz workbook activities buy dry quicklime by kilogram and model plant "
        "preparation separately. The operating report records bulk delivery to silos from a supplier 150 km from "
        "the project. Use native Swiss milled loose calcium oxide and European regional heavy lorry freight for "
        "that road delivery. The native kiln and freight differ from the Argentine supplier and truck fleet. "
        "Preserve the original reagent mass, on-site water and electricity."
    )
    cauchari_lime_evidence = [
        "https://zenodo.org/records/8228815",
        "Schenker et al., Supplement B, LCI - Salar de Cauchari-Olaroz, rows 16 and 74",
        "https://www.sec.gov/Archives/edgar/data/1440972/000106299326005797/exhibit99-1.htm",
        "Lithium Argentina operating report, sections 15.5.1 and 18.3.2, bulk quicklime and 150 km supplier",
        "Exact UVEK 2025 Swiss milled loose quicklime and European 40-tonne regional road freight",
    ]
    steel_recycling_reason = (
        "Five reviewed Francini equipment inventories use a primary-steel exchange as their published proxy for the "
        "study's end-of-life recycling treatment. Use the native European scrap-fed electric arc furnace and express "
        "its inventory per kilogram of prepared scrap accepted, allocating half of the burden to treatment as in the "
        "original model. UVEK includes upstream scrap preparation and transport and manages slag, dust and inert "
        "residue in its own inventory. Preserve the published positive treatment burden and its waste mass. "
        "Use the native furnace yield and residue management and add no separate landfill exchange or avoided-steel credit."
    )
    steel_recycling_evidence = [
        "https://doi.org/10.1016/j.jclepro.2025.147016",
        "https://zenodo.org/records/17348137/files/LCI_data_NMs_recovery.xlsx",
        "Francini et al., LCI_equipment rows 9, 34, 93, 124 and 163, accepted steel mass, secondary output and allocation",
        "https://bureau-industrial-transformation.jrc.ec.europa.eu/reference/iron-and-steel-production",
        "Exact UVEK 2025 European electric steel and its scrap input, inert residue, slag and dust treatment",
    ]
    # Francini allocates 50% of the burden to treatment. UVEK uses 1.1341 kg of scrap per kg of steel.
    treatment_share = 0.5
    abs_recycling_reason = (
        "The glove workbook uses ABS as the material proxy and sends the clean forming scrap to recycling. "
        "Use the measured German post-industrial ABS regrind operation as the recycling proxy. The foreground "
        "keeps its positive scrap quantity and assigns half of the incoming freight, grinding electricity, "
        "knife wear and reject treatment to the recycling service. The native incinerator treats mixed plastics "
        "on an equivalent dry-solids basis. The proxy uses its own regrind yield and separates product "
        "packaging from treatment. The used gloves retain their separate hazardous incineration."
    )
    abs_recycling_evidence = [
        "https://zenodo.org/records/17348137/files/LCI_data_NMs_recovery.xlsx (Table A5, rows 53–57)",
        "https://www.mdpi.com/2813-0391/1/1/10 (sections 2.2 and 3.1, Figures 3–6 and Table 3)",
        "https://zenodo.org/records/24278693 (record 3994, original recycling-treatment amount)",
        "Exact UVEK 2025 German electricity, European lorry and knife steel, and Swiss mixed plastics incineration",
    ]
    abs_after_sorting = 1 - 0.001
    abs_regrind = abs_after_sorting * (1 - 0.04)
    scrap_per_kg_steel = 1.1341
    steel_disposal_reason = (
        "The reviewed electrolyzer retirement inventories assign their dismantled stack or equipment steel "
        "to the European waste-steel treatment market. The native Swiss dry-steel landfill represents its "
        "dominant treatment route. Add 100 km of road freight to the landfill using the published end-of-life "
        "scenario for separated steel structures. Preserve the signed kilograms of discarded steel and keep "
        "cast iron, reinforcement and other components in their separate routes. The road distance, landfill "
        "leaching and minor alternative treatment routes differ from the original market."
    )
    steel_disposal_evidence = [
        "https://doi.org/10.1016/j.est.2021.102759",
        "https://www.rsc.org/suppdata/d3/ee/d3ee03875k/d3ee03875k1.pdf",
        "https://www.kiwa.com/globalassets/germany/veroffentlichte-epds/2022/10-1222/epd-rtmetals-254-en.pdf/",
        "RT Metals steel structures declaration, module C2, landfill delivery scenario",
        "https://zenodo.org/records/24278693",
        "Exact UVEK 2025 dry-steel landfill and regional bulk-road freight",
    ]
    tube_insulation_reason = (
        "The alkaline electrolyzer balance of plant sends its discarded elastomeric tube insulation to the "
        "German mixed-plastic waste market. The native dry rubber incineration inventory represents the thermal "
        "treatment of this stream. Add 100 km by road using the published industrial elastomeric insulation "
        "scenario. Keep the discarded mass and the separate electronic plastics, cables and polyethylene. "
        "The native rubber formulation, Swiss treatment and landfill or other treatment shares differ from the source."
    )
    tube_insulation_evidence = [
        "https://zenodo.org/records/24278693",
        "https://doi.org/10.1016/j.est.2021.102759",
        "https://www.armacell.com/sites/default/files/2025/05/23/AF-ArmaFlex%20-%20Environmental%20Product%20Declaration%20-%20no-NO.pdf",
        "Armacell elastomeric insulation declaration, sections 3.3 and 3.5 and module C2",
        "Exact UVEK 2025 dry-rubber incineration and regional bulk-road freight",
    ]
    disposal_freight = {
        **_native(
            "Transport, freight, lorry, diesel, 40t gross weight, fleet average, regional delivery",
            "RER",
            "ton kilometer",
        ),
        "type": "technosphere",
        "amount": 100 / 1_000,
    }
    module_hardware_reason = (
        "The sodium-ion inventory sends only the fixed module casing and busbars for treatment. "
        "Use native collection and mechanical shredding as the proxy for one kilogram of separated hardware. "
        "Send the recorded polypropylene mass share to low-moisture polyolefin incineration. UVEK also uses "
        "this polyethylene treatment in its PE/PP products route. The remaining ferrous and nonferrous "
        "hardware leaves as scrap at the treatment cut-off. The scenario carries the native transport, plant "
        "and residue assumptions. Recovery yields remain unspecified and the cells follow their separate route."
    )
    module_hardware_evidence = [
        "https://zenodo.org/records/24278693 (module hardware and retirement mass in record 3798)",
        "https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf"
        " (section 8.8.4, mechanical treatment and freight)",
        "https://en.acatech.de/wp-content/uploads/sites/6/2023/04/2_202304_Battery-Pass_Rules-for-calculating-the-Carbon-Footprint_upd.pdf"
        " (page 40, separated passive pack components)",
        "Exact UVEK 2025 shredding, low-moisture polyethylene incineration and PE/PP product disposal references",
    ]
    board_offcut_reason = (
        "The two battery control board inventories assign their bare laminate fabrication losses to the Swiss "
        "mixed-plastics market and count copper scrap separately. Their documented dry laminate contains 60% glass "
        "fibre and 40% epoxy. Use the native dry-glass incineration model for the glass carried into the plant "
        "with the laminate and the native mixed-plastic incineration model as the proxy for its resin fraction. "
        "The two native services cover one kilogram of accepted offcuts, including their own water, residue, "
        "energy-recovery and transport assumptions. The split is an inventory calculation for one waste stream. "
        "Keep the original signed reject mass and separate copper scrap. The generic plastic model has its own "
        "moisture and composition. No additional collection, sorting, or metal recovery credit is included."
    )
    board_offcut_evidence = [
        "https://zenodo.org/records/24278693 (records 3681 and 3682, laminate geometry, 60/40 composition and material retention)",
        "https://www.doka.ch/13_II_WasteIncineration.pdf (material-specific municipal incineration inventories)",
        "https://www.aramis.admin.ch/Default?DocumentID=65544&Load=true (Swiss resin and mineral composite waste modelling)",
        "Exact UVEK 2025 Swiss dry glass and mixed-plastic incineration inventories",
    ]
    return {
        "bp-8c81d7f44cf4e235": {
            "recipe_id": "clic-delivered-nmc622-static-capacity-pack",
            "reason": static_nmc622_reason,
            "evidence": static_nmc622_evidence,
            "recipe": {
                "name": "Battery, lithium-ion, NMC622, 174 Wh/kg traction pack, delivered",
                "reference product": "battery, Li-ion, NMC622, rechargeable",
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {**_native(name, "GLO", "kilogram"), "type": "technosphere", "amount": amount}
                    for name, amount in static_nmc622_pack
                ]
                + [
                    {**_native(name, location, "ton kilometer"), "type": "technosphere", "amount": amount}
                    for name, location, amount in static_nmc622_delivery
                ],
                "rationale": static_nmc622_reason,
                "evidence": static_nmc622_evidence,
            },
        },
        "bp-dd3e07b2dd28af80": reviewed_granular_lignite(),
        "bp-7b9f2134fcb65b6d": {
            "recipe_id": "clic-wet-lignite-scrubbing-with-gypsum-disposal",
            "reason": scrubber_reason,
            "evidence": scrubber_evidence,
            "recipe": {
                "name": "Sulfur dioxide retained in lignite wet scrubbing, with gypsum disposal",
                "reference product": "sulfur dioxide retained in lignite wet scrubbing",
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native("SOx retained, in lignite flue gas desulphurisation", "GLO", "kilogram"),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    {
                        **_native("Disposal, gypsum, 19.4% water, to construction waste landfill", "CH", "kilogram"),
                        "type": "technosphere",
                        # CaSO4·2H2O and SO2 molar masses in g/mol. The mineral includes its water of crystallisation.
                        "amount": 172.17 / 64.064,
                    },
                ],
                "rationale": scrubber_reason,
                "evidence": scrubber_evidence,
            },
        },
        "bp-7b57882e271d26d2": {
            "recipe_id": "clic-control-board-laminate-offcut-treatment",
            "reason": board_offcut_reason,
            "evidence": board_offcut_evidence,
            "recipe": {
                "name": "Treatment, battery control board laminate fabrication offcuts",
                "reference product": "battery control board laminate offcut treatment",
                "location": "CH",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native("Disposal, glass, 0% water, to municipal incineration", "CH", "kilogram"),
                        "type": "technosphere",
                        "amount": 0.6,
                    },
                    {
                        **_native(
                            "Disposal, plastics, mixture, 15.3% water, to municipal incineration", "CH", "kilogram"
                        ),
                        "type": "technosphere",
                        "amount": 0.4,
                    },
                ],
                "rationale": board_offcut_reason,
                "evidence": board_offcut_evidence,
            },
        },
        "bp-11eb77f35655db2a": {
            "recipe_id": "clic-cell-free-module-hardware-treatment",
            "reason": module_hardware_reason,
            "evidence": module_hardware_evidence,
            "recipe": {
                "name": "Treatment, cell-free battery module hardware",
                "reference product": "cell-free battery module hardware treatment",
                "location": "CH",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native("Shredding, electrical and electronic scrap", "CH", "kilogram"),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    {
                        **_native("Disposal, polyethylene, 0.4% water, to municipal incineration", "CH", "kilogram"),
                        "type": "technosphere",
                        "amount": 2.75 / (24.971 - 18.768),
                    },
                ],
                "rationale": module_hardware_reason,
                "evidence": module_hardware_evidence,
            },
        },
        "bp-7d1cbd89fff74546": {
            "recipe_id": "clic-collected-steel-landfill",
            "reason": steel_disposal_reason,
            "evidence": steel_disposal_evidence,
            "recipe": {
                "name": "Disposal, collected dry steel, to landfill",
                "reference product": "collected dry steel disposal",
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native("Disposal, steel, 0% water, to construction waste landfill", "CH", "kilogram"),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    disposal_freight.copy(),
                ],
                "rationale": steel_disposal_reason,
                "evidence": steel_disposal_evidence,
            },
        },
        "bp-e172491d6da0b115": {
            "recipe_id": "clic-collected-elastomeric-insulation-incineration",
            "reason": tube_insulation_reason,
            "evidence": tube_insulation_evidence,
            "recipe": {
                "name": "Disposal, collected elastomeric tube insulation, to incineration",
                "reference product": "collected elastomeric insulation disposal",
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native(
                            "Disposal, rubber, unspecified, 0% water, to municipal incineration", "CH", "kilogram"
                        ),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    disposal_freight.copy(),
                ],
                "rationale": tube_insulation_reason,
                "evidence": tube_insulation_evidence,
            },
        },
        "bp-ac05197a0852076a": {
            "recipe_id": "clic-francini-steel-recycling-service",
            "reason": steel_recycling_reason,
            "evidence": steel_recycling_evidence,
            "recipe": {
                "name": "Recycling treatment, steel scrap, electric arc furnace, 50% allocation to treatment",
                "reference product": "steel scrap recycling treatment",
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native("Steel, electric, un- and low-alloyed, at plant", "RER", "kilogram"),
                        "type": "technosphere",
                        "amount": treatment_share / scrap_per_kg_steel,
                    },
                ],
                "rationale": steel_recycling_reason,
                "evidence": steel_recycling_evidence,
            },
        },
        "clic-francini-abs-offcut-recycling": {
            "recipe_id": "clic-francini-abs-offcut-recycling",
            "reason": abs_recycling_reason,
            "evidence": abs_recycling_evidence,
            "recipe": {
                "name": "Recycling treatment, clean ABS forming scrap, 50% allocation to treatment",
                "reference product": "clean ABS scrap recycling treatment",
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native("Electricity, medium voltage, at grid", "DE", "kilowatt hour"),
                        "type": "technosphere",
                        "amount": treatment_share * abs_regrind * 0.172 / 3.6,
                    },
                    {
                        **_native(
                            "Transport, freight, lorry, 7.5t-16t gross weight, fleet average", "RER", "ton kilometer"
                        ),
                        "type": "technosphere",
                        "amount": treatment_share * 25 / 1000,
                    },
                    {
                        **_native("Steel, electric, chromium steel 18/8, at plant", "RER", "kilogram"),
                        "type": "technosphere",
                        "amount": treatment_share * abs_after_sorting * (5 * 5.5 + 2 * 7.3) / 1_000_000,
                    },
                    {
                        **_native(
                            "Disposal, plastics, mixture, 15.3% water, to municipal incineration", "CH", "kilogram"
                        ),
                        "type": "technosphere",
                        "amount": treatment_share * (1 - abs_regrind) / (1 - 0.153),
                    },
                ],
                "rationale": abs_recycling_reason,
                "evidence": abs_recycling_evidence,
            },
        },
        "bp-39c85a579d30850c": {
            "recipe_id": "clic-delivered-bulk-quicklime-cauchari-olaroz",
            "reason": cauchari_lime_reason,
            "evidence": cauchari_lime_evidence,
            "recipe": {
                "name": "Quicklime, milled, loose, delivered to Cauchari–Olaroz",
                "reference product": "quicklime, milled, loose",
                "location": "AR",
                "unit": "kilogram",
                "inputs": [
                    {
                        **_native("Quicklime, milled, loose, at plant", "CH", "kilogram"),
                        "type": "technosphere",
                        "amount": 1,
                    },
                    {
                        **_native(
                            "Transport, freight, lorry, diesel, 40t gross weight, fleet average, regional delivery",
                            "RER",
                            "ton kilometer",
                        ),
                        "type": "technosphere",
                        "amount": 150 / 1_000,
                    },
                ],
                "rationale": cauchari_lime_reason,
                "evidence": cauchari_lime_evidence,
            },
        },
        "bp-9c5fc38656c5bb31": {
            "recipe_id": "clic-delivered-dry-precipitated-calcium-carbonate",
            "reason": rationale,
            "evidence": evidence,
            "recipe": {
                "name": "Precipitated calcium carbonate, dry, conventional European supply, delivered",
                "reference product": "calcium carbonate, precipitated",
                "location": "RER",
                "unit": "kilogram",
                "inputs": [
                    {**_native(name, location, unit), "type": "technosphere", "amount": amount}
                    for name, location, unit, amount in (
                        ("Lime, hydrated, loose, at plant", "CH", "kilogram", hydrated_lime),
                        ("Carbon dioxide liquid, at plant", "RER", "kilogram", supplied_carbon_dioxide),
                        ("Electricity, medium voltage, at grid", "RER", "kilowatt hour", 0.2),
                        ("Heat, natural gas, at industrial furnace 1MW", "CH", "megajoule", 5.4),
                        ("Tap water, at user", "RER", "kilogram", 2),
                        (
                            "Treatment, sewage, unpolluted, to wastewater treatment, class 3",
                            "CH",
                            "cubic meter",
                            wastewater,
                        ),
                        (
                            "Disposal, inert waste, 5% water, to construction waste landfill",
                            "CH",
                            "kilogram",
                            residue_as_disposed,
                        ),
                        ("Transport, freight, lorry, 16t-32t gross weight, fleet average", "RER", "ton kilometer", 0.2),
                        # Generic chemical plant infrastructure over a 50 kt/year, 25-year scenario.
                        ("Chemical plant, organics", "RER", "unit", 1 / (50_000 * 1_000 * 25)),
                    )
                ]
                + [
                    {"name": name, "type": "biosphere", "categories": ["air"], "unit": unit, "amount": amount}
                    for name, unit, amount in (
                        ("Water", "cubic meter", evaporated_water / 1_000),
                        ("Carbon dioxide, fossil", "kilogram", carbon_dioxide_vented),
                    )
                ],
                "rationale": rationale,
                "evidence": evidence,
            },
        },
    }


def apply_clic_supplier_endpoints(resource):
    """Apply the exact-profile targets and retain review records used by other rules."""
    rules = {rule["id"]: rule for rule in resource["replace"]}
    for alternative in reviewed_clic_recipe_alternatives().values():
        recipe_id, recipe = alternative["recipe_id"], alternative["recipe"]
        if resource["recipes"].setdefault(recipe_id, recipe) != recipe:
            raise ValueError(f"CLIC recipe collision for {recipe_id}.")
    superseded_reviews = set()
    added_supplier = False
    for rule_id, decision in reviewed_clic_endpoints().items():
        source = decision.get("new_source")
        previous_rule = rules.get(rule_id)
        if source and (previous_rule is None or previous_rule.get("mapping_method") != "reviewed_clic_supplier"):
            if rule_identifier(resource["name"], source) != rule_id:
                raise ValueError(f"CLIC supplier rule identifier does not match {rule_id}.")
            rules[rule_id] = {
                "id": rule_id,
                "source": source,
                "target": decision["target"],
                "confidence": 1.0,
                "mapping_method": "reviewed_clic_supplier",
            }
            if previous_rule is not None:
                if review_ref := previous_rule.get("review_ref"):
                    superseded_reviews.add(review_ref)
                resource["replace"].remove(previous_rule)
            resource["replace"].append(rules[rule_id])
            added_supplier = True
        rule = rules[rule_id]
        sign_review = rule.get("reference_flow_sign_review", {})
        if decision.get("replace_base_target"):
            if sign_review or "recipe_ref" in rule["target"] or "recipe_ref" in decision["target"]:
                raise ValueError(f"CLIC base target cannot replace a profile-specific or recipe rule {rule_id}.")
            rule.update(target=decision["target"], conversion_factor=decision["factor"])
            continue
        if "profiles" not in sign_review:
            sign_review = {
                "status": "unresolved",
                "reason": "The replacement has a review for an exact source profile.",
                "evidence": decision["evidence"],
                "profiles": [],
            }
            rule["reference_flow_sign_review"] = sign_review
        profiles = sign_review["profiles"]
        entry = _clic_profile_review(decision)
        retired_recipe = decision.get("retired_recipe")
        if retired_recipe:
            resource["recipes"].pop(retired_recipe, None)
        if decision.get("clear_shared_loss") and rule.get("technosphere_information_loss"):
            entry["technosphere_information_loss"] = None
        if recipe := decision.get("recipe"):
            recipe_id = decision["target"]["recipe_ref"]
            if decision.get("replace_recipe"):
                resource["recipes"][recipe_id] = recipe
            elif resource["recipes"].setdefault(recipe_id, recipe) != recipe:
                raise ValueError(f"CLIC recipe collision for {recipe_id}.")
        if recipe or retired_recipe or ("recipe_ref" in decision["target"] and "review_ref" not in rule):
            if "review_ref" in rule:
                superseded_reviews.add(rule["review_ref"])
            rule["review_ref"] = intern_review(
                resource,
                {"rationale": decision["reason"], "evidence": decision["evidence"]},
            )
        profiles[:] = [previous for previous in profiles if previous["source_profile"] != entry["source_profile"]] + [
            entry
        ]

    for review_ref in superseded_reviews - referenced_review_ids(resource):
        del resource["reviews"][review_ref]
    if added_supplier:
        refresh_forward_coverage(resource)
