"""Integrated TFE monomer supply for the GENESIS aircraft fuel cells."""

if __package__:
    from scripts.clic_chemical_utilities import PLANT_EVIDENCE, UTILITY_EVIDENCE, material, plant_units, release
else:
    from clic_chemical_utilities import PLANT_EVIDENCE, UTILITY_EVIDENCE, material, plant_units, release

TFE = "clic-genesis-tetrafluoroethylene-monomer"


def reviewed_tfe_monomer():
    """Supply one kg at a colocated polymer plant, before polymerisation."""
    # Use the published DuPont net feed ratio and the central feedstock
    # throughput in Rust et al. Internal HCFC-22 recycle is not a purchase.
    feed = 1.78
    output = 25_000_000 / feed
    tj = 1e6 / output  # MJ/kg per TJ/year
    # PBL/TNO, Fig. 3 and Table 8. The first furnace, dryer and first
    # column serve TFE. The second furnace and column serve HFP only.
    # Pool refrigeration, compression and shared vent destruction once.
    steam = (121 + 43.5 + 24.5) * tj
    gas = (87 / 2 + 24) * tj + steam * 122 / (328 + 106)
    power = 32 + 111
    pumps = 44 * power / (power + 42 + 23 + 39)
    electricity = (power + pumps) * tj / 3.6

    # UVEK Dutch HCFC-22 inputs. Replace the site-wide heat, power and
    # emissions estimates instead of adding another whole HCFC-22 process.
    # Make up the monomer washer with the midpoint of Sannong's range.
    soda = 0.061562 * feed + (0.029 + 0.038) / 2
    methanol = 3600 / output
    coolant = 9000 / output
    # Quzhou, Table 4.2.1-2, both nitrogen grades in Nm³ per tonne.
    nitrogen = (0.5 + 5) * 1.2506 / 1000
    sludge = 0.0044 * feed + 0.0043885
    refuse = 0.0012 * feed + 0.001223
    freight = (1.6 + 0.55 + 0.21254) * feed + 2 * soda + methanol + coolant + nitrogen

    # LP08 and LP14 cover the precursor and monomer trains together.
    # Allow carrier water in the recovered acids. Count the water in
    # purchased 50% caustic once. The cooling circuit has its own purge.
    effluent = (93_285 + 45_964) / output
    dilution = feed * 2 * 36.46 / 86.47 * 68 / 32 + 10_000_000 / output * 67 / 33
    process_water = 1000 * effluent + dilution - soda
    # Same tower as clic_chemical_utilities, scaled to Quzhou's heat load.
    # Pump electricity is already in the Dutch plant balance.
    scale = 359.78 * 4.186 * 6 / 36_000_000
    vapour = 12008.503 * scale / 1000
    blowdown = 5875.05 * scale / 1000
    air = ("air",)
    river = ("water", "surface water")
    inputs = [
        material("Trichloromethane, at plant", 1.6 * feed),
        material("Hydrogen fluoride, at plant", 0.55 * feed, "GLO"),
        material("Sulphuric acid, liquid, at plant", 0.21254 * feed),
        material("Sodium hydroxide, 50% in H2O, production mix, at plant", soda),
        material("Nitrogen, liquid, at plant", nitrogen),
        material("Dichloromethane, at plant", coolant),
        material("Methanol, at plant", methanol, "GLO"),
        material("Water, deionised, water balance according to MoeK 2013, at plant", process_water, "NL"),
        material("Electricity, medium voltage, at grid", electricity, "NL", "kilowatt hour"),
        material("Natural gas, burned in industrial furnace 1MWth", gas, "CH", "megajoule"),
        material(
            "Heat from waste, at municipal waste incineration plant", steam * 328 / (328 + 106), "CH", "megajoule"
        ),
        material("Chemical plant, organics", feed * plant_units(25_000) + plant_units(output / 1000), unit="unit"),
        material("Disposal, refinery sludge, 89.5% water, to hazardous waste incineration", sludge, "CH"),
        material("Disposal, municipal solid waste, 22.9% water, to municipal incineration", refuse, "CH"),
        material(
            "Transport, freight, lorry, fleet average",
            0.1 * freight + 0.05 * sludge + 0.01 * refuse,
            unit="ton kilometer",
        ),
        material("Transport, freight, rail", 0.6 * freight, unit="ton kilometer"),
        # Rust et al., Table 1. These factors include the monomer stage.
        release("Trifluoromethane", 0.0019 * feed, air),
        release("Chlorodifluoromethane", 0.0025 * feed, air),
        release("Dichlorofluoromethane", 0.000060 * feed, air),
        # Upper estimate of converter process CO2 if the balance of the
        # generated HFC-23 is oxidised. The furnace supplies combustion CO2.
        release("Carbon dioxide, fossil", (1_000_000 / output - 0.0019 * feed) * 44.01 / 70.01),
        # Retain a single Dutch UVEK estimate for CFCs, once per kg of
        # precursor. The separate -45 °C machine uses equal parts R32/R125.
        release("Trichlorofluoromethane", 0.0000017585 * feed, air),
        release("Dichlorodifluoromethane", 0.00012529 * feed, air),
        release("Difluoromethane", 350 / output, air),
        release("Pentafluoroethane", 350 / output, air),
        release("Dichloromethane", coolant, air),
        release("Methanol", methanol, air),
        release("Nitrogen", nitrogen, air),
        # Attribute the full 2025 site totals for these trace gases to
        # the precursor and monomer lines as conservative proxies.
        release("Chloroform", 47 / output, air),
        release("Hydrochloric acid", 62 / output, air),
        release("Hydrogen fluoride", 25 / output, air),
        release("Heat, waste", electricity * 3.6, air, "megajoule"),
        release("Water, river", vapour + blowdown, ("natural resource", "in water"), "cubic meter"),
        release("Water", vapour, air, "cubic meter"),
        release("Water", effluent + blowdown, river, "cubic meter"),
        release("Chloride", (7779 + 589915) / output, river),
        release("Fluoride", (27500 + 16000) / output, river),
        release("Zinc II", (30 + 9.1) / output, river),
        release("Chloroform", (11 + 4) / output, river),
        release("Antimony ion", (14.6 + 0.5) / output, river),
        release("Arsenic ion", (1.4 + 0.3) / output, river),
    ]
    return {
        "name": "Tetrafluoroethylene monomer, integrated production, at polymer plant",
        "reference product": "tetrafluoroethylene monomer",
        "location": "NL",
        "unit": "kilogram",
        "inputs": inputs,
        "rationale": (
            "Supply monomer for the two GENESIS aircraft ionomer purchases. Use a Dutch plant as a proxy. "
            "Make HCFC-22 from chloroform and HF, crack it, recover unreacted feed, separate and cool the "
            "monomer and supply it on site. Share first-stage burdens by mass with the TFE sent to HFP. "
            "Exclude HFP conversion and polymer manufacture. Give no credit for recovered acids or dimer. "
            "Count the measured fluorinated gas factors once across both stages under normal treatment. "
            "The exact supplier, utilities, by-product sales, waste and release splits are uncertain. "
            "UVEK 2025 lacks exact air flows for TFE, HFP and PFC-318. The last omission may understate "
            "100-year climate impact by about 2.36 kg CO2-equivalent per kg in this scenario. No other gas "
            "stands in for these releases. Keep the separate aircraft PTFE inputs and air releases unchanged."
        ),
        "evidence": [
            "https://zenodo.org/records/8155003 (GENESIS PEM engineering workbook, Table 6.1 rows 383 and 380)",
            "https://doi.org/10.1021/acs.est.8b02073 (Supporting Information, Table S2, TFE for the ionomer)",
            "https://pdf.dfcfw.com/pdf/H3_AP202304071585225919_1.pdf#page=15 (DuPont net R22 consumption, 1.78 tonnes per tonne of TFE)",
            "https://publications.tno.nl/publication/34638336/yLRT2Q/rodriguez-2021-decarbonisation.pdf#page=16 (PBL and TNO, Figs. 2–3, Tables 7–8, shared energy, feed, recycle and product ranges, sections 2.1 and 4.1)",
            "https://doi.org/10.1038/s41586-024-07833-y (Rust et al., Table 1, normal treatment, feedstock throughput and emission factors for the integrated plant)",
            "https://repository.officiele-overheidspublicaties.nl/Bijlagen/TerInzageLegging/2022/til-2022-1560/1/bijlage/RWS-2022.11353_DCMR_%28coordinatie%29_ontw._besluit_en_maatwerk_Chemours_RWSZ2018-00006445_%283%29.pdf#page=17 (Dordrecht water permit, pp. 16, 24–27, TFE to HFP, acid recovery, direct outfalls and demineralised water)",
            "https://repository.officiele-overheidspublicaties.nl/Bijlagen/TerInzageLegging/2022/til-2022-1560/1/bijlage/Geanonimiseerd_3549379_1641815020938_bijlxxvi_imm_toets_chemours_v1_75.pdf#page=7 (Dordrecht permit assessment, Tables 2.3 and 4.3, LP08 and LP14 design loads only)",
            "https://www.chemours.com/en/-/media/files/corporate/dordrecht/2025/bijlage-i-toelichting-jaarvrachten-pfas-en-mogelijke-emissiereducties.pdf#page=12 (Chemours, Table 4.1, 2023 discharge volumes, including some rainfall)",
            "https://repository.officiele-overheidspublicaties.nl/Bijlagen/TerInzageLegging/2022/til-2022-1560/1/bijlage/Geanonimiseerd_CHEMOURS_2018_PROJECT_REPORT_SEC_DEFINITIEF_89.pdf#page=25 (CB&I, section 4.3, refrigerant losses and blend)",
            "https://repository.officiele-overheidspublicaties.nl/Bijlagen/TerInzageLegging/2022/til-2022-1560/1/bijlage/753217_Ontwerpbeschikking.pdf#page=74 (DCMR draft, section 8.6.5, secondary coolant limits used as upper estimates)",
            "https://www.chemours.com/en/-/media/files/corporate/dordrecht/2026/ontwikkeling-van-emissiereductie-chemours-versie-2026_final.pdf#page=1 (Chemours, 2025 site air totals, trace releases and limitations on allocating TFE and HFP)",
            "https://zjjcmspublic.oss-cn-hangzhou-zwynet-d01-a.internet.cloud.zj.gov.cn/jcms_files/jcms1/web3060/site/attach/0/381d68413c714b8d971dc3a2845c5d3a.pdf#page=105 (Quzhou TFE unit, Table 4.2.1-2, purge gas and cooling duty)",
            "https://oss.fjhb.org/202408/01/153229/4731/02%E4%B8%89%E5%86%9C%E6%B0%9F%E7%B2%BE%E7%BB%86%E5%8C%96%E5%AD%A6%E5%93%81%E4%BA%8C%E6%9C%9F%E6%8A%80%E6%94%B9%EF%BC%88%E6%8A%A5%E6%89%B9%E5%85%AC%E7%A4%BA%E6%9C%AC%EF%BC%8901.pdf#page=56 (Fujian Sannong, Table 2.1-3, caustic consumption range for the monomer unit)",
            "https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2012-LCI-Photovoltaics.pdf#page=189 (ESU-services, sections 15.4.10–11, Dutch plant, heat and site air allocations)",
            "https://www.ipcc.ch/report/ar6/wg1/downloads/report/IPCC_AR6_WGI_FGD_Chapter07_SM.pdf#page=30 (Table 7.SM.7, PFC-318 climate sensitivity only)",
            "UVEK 2025, Dutch chlorodifluoromethane materials, CFCs, freight and waste. Use the bulk fluoropolymer waste services as monomer residue proxies only.",
            *PLANT_EVIDENCE,
            *UTILITY_EVIDENCE[1:3],
        ],
    }
