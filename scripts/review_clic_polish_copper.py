"""Anode stock and shaft-furnace matte issued to the Głogów cathode routes.

These are quantities per kg of intermediate. The two cathode records
already carry their own allocation and the subsequent processing.
"""

from math import log1p

if __package__:
    from scripts.clic_chemical_utilities import material, release
else:
    from clic_chemical_utilities import material, release

ANODE = "clic-glogow-cast-anode-stock"
MATTE = "clic-glogow-shaft-matte"
_BOOK = "https://zenodo.org/records/15075067/files/Cu_LCIs_BW_Final_v2.xlsx"
_STACKS = "https://edzienniki.duw.pl/WDU_D/2015/4538/akt.pdf"
_AMK = "https://www.amk.krakow.pl/files/839233900/fgd-catalogueen.pdf"
_MICON = "https://kghm.com/sites/default/files/document-attachments/kghm_technical_report_micon.pdf"
_COMMON = (
    "https://media.springernature.com/original/springer-static/esm/art:10.1111%2Fjiec.12369/MediaObjects/44498_2016_2002009_MOESM1_ESM.pdf#page=6 "
    "(Kulczycka et al., Table S3, 2012 main inputs and separate co-products)",
    "https://pyrometallurgy.co.za/pjmackey/Files/2010-Coursol.pdf (Coursol et al., Copper 2010, Tables 1 and 5, process energy and gas volumes)",
    "https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2020-01/JRC107041_NFM_bref2017.pdf "
    "(non-ferrous metals BREF, chapter 3, Głogów shaft and anode gas treatment, pp. 293–294 for anodes)",
    "https://www.eea.europa.eu/publications/emep-eea-guidebook-2013/part-b-sectoral-guidance-chapters/2-industrial-processes/2-c-metal-production/2-c-7-a-copper-production "
    "(Table 3.2, primary smelting particle size fractions)",
    "https://archive.ipcc-nggip.iges.or.jp/public/2006gl/pdf/2_Volume2/V2_2_Ch2_Stationary_Combustion.pdf#page=18 "
    "(IPCC 2006, Table 2.3, industrial coke and natural gas combustion)",
    f"{_AMK}#page=19 (AMK, Głogów I spray absorber tests, 97.2% removal and 1.1 kg CaO/kg SO2 captured)",
    "https://documents1.worldbank.org/curated/en/256911468769135709/pdf/23488010vol-01.pdf#page=58 (spray dryer absorption, 25–30% slaked lime slurry)",
)


def _sorbent(captured):
    # The 1.1 rate was measured on the boiler train. Use it as a proxy
    # for the separate anode spray absorber with the same reagent.
    lime = 1.1 * captured
    hydrated = lime * 74.093 / 56.077
    yield material("Quicklime, milled, loose, at plant", lime, "CH")
    yield material("Tap water, at user", hydrated / 0.275 - lime)


def _stack(dust, arsenic, nox, so2, gas_mj, *, coke_mj=0.0, rock_co2=0.0):
    # Arsenic is a constituent of dust. Its flow adds speciation for
    # toxicity, without increasing the reported particle mass.
    yield release("Particulate Matter, < 2.5 um", dust * 0.6)
    yield release("Particulate Matter, > 2.5 um and < 10um", dust * 0.2)
    yield release("Particulate Matter, > 10 um", dust * 0.2)
    yield release("Arsenic ion", arsenic)
    yield release("Nitrogen oxides", nox)
    yield release("Sulfur dioxide", so2)
    yield release("Carbon dioxide, fossil", rock_co2 + 0.0561 * gas_mj + 0.107 * coke_mj)
    yield release("Methane, fossil", 1e-6 * gas_mj + 10e-6 * coke_mj)
    yield release("Dinitrogen monoxide", 0.1e-6 * gas_mj + 1.5e-6 * coke_mj)


def _anode():
    # Keep one gross kg at the booked grade. Anode slag goes back to
    # converters. Assume net metal retention after the return.
    blister = 0.9975 / 0.98
    gas_mj = (888 + 224) / 1000
    exhaust = 1494 / 1000
    # The BREF gives 10–100 and 20–200 mg SO2/Nm³. The two plants
    # report equal annual cathode tonnage. Use the pooled midpoints.
    so2 = exhaust * (55 + 110) / 2 * 1e-6
    sulfur = blister * (0.0003 + 0.003) / 2
    captured = sulfur * 64.066 / 32.065 - so2
    return {
        "name": "Copper anode from blister, cast stock for electrorefining, Głogów",
        "reference product": "copper anode, cast stock for electrorefining",
        "unit": "kilogram",
        "location": "PL",
        "inputs": [
            material("Copper, blister-copper, at primary smelter", blister),
            material("Natural gas, high pressure, at consumer", gas_mj, "PL", "megajoule"),
            material("Electricity, high voltage, at grid", (14.7 + 12.7) / 1000, "PL", "kilowatt hour"),
            *_sorbent(captured),
            *_stack(exhaust * 3e-6, (2.8 + 43.7) / 460e6, exhaust * 105e-6, so2, gas_mj),
            release("Dioxins, measured as 2,3,7,8-tetrachlorodibenzo-p-dioxin", exhaust * 0.036e-12),
        ],
        "rationale": (
            "Preserve the two positive, separately booked semi-finished inputs as anode stock at the "
            "electrorefinery. KGHM includes anodes in work in progress and documents drawing stored anodes "
            "to supply cathode production. Model prior production outside the current charge at the booked "
            "99.75% Cu grade. Start with European 98% blister, add fire refining, casting and gas control "
            "in Poland, then stop before electrorefining. Keep the flash route's separate 98.7% blister "
            "charge. Assume local issue without a further freight leg. The 2012 grade, provenance and "
            "treatment of internal transfers are unknown. This scenario would double count upstream work "
            "for metal already in the current throughput. Check an internal return in sensitivity analysis. "
            "The energy model, recovered slag metal, early stack tests, gas volume and pooled emissions "
            "are proxies. Bath additives, water loops and trace releases are incomplete."
        ),
        "evidence": [
            f"{_BOOK} (PR14 row 12 and PR15 rows 12–14, two distinct inputs under the anode name)",
            "https://kghm.com/sites/default/files/document-attachments/report_2012.pdf#page=51 (KGHM, section 2.2.7, work in progress and anode copper)",
            "https://kghm.com/sites/default/files/document-attachments/11_assessment_standing_for_2018.pdf#page=10 (Głogów II issue of anodes during maintenance)",
            "Exact ecoinvent 3.10 and 3.12 cut-off anode market product basis and UVEK 2025 RER primary blister grade",
            "https://www.researchgate.net/publication/310503800_Reducing_agents_in_fire_refining_of_copper_-_analysis_of_the_reduction_process_and_its_costs_Journal_Rudy_i_Metale_Niezelazne_vol_58_issue_12_2013 (Głogów II, blister sulfur range and Table 3 on gas reduction)",
            f"{_STACKS}#page=85 (Głogów I and II anode slag return, controls and 2013 arsenic)",
            f"{_AMK}#page=22 (separate Głogów I anode gas train)",
            *_COMMON,
        ],
    }


def _matte():
    # One kg of smelter intermediate on the reported 56% Cu
    # basis. No conversion to blister and no production of sulfuric acid.
    copper = 0.56
    returned_cu = 0.22 * 0.065
    slag = 2.2 * copper
    fines_per_feed = 43.6 / 900
    feed = (copper + slag * 0.004 - returned_cu) / (0.22 - fines_per_feed * 0.017)
    # Shaft-only consumables in Table S3. Coke used to clean slag in the
    # separate flash plant is outside this calculation.
    lump = feed * 58 / 900
    breeze = feed * 32 / 900
    binder = feed * 110 / 900
    coke_mj = (lump + breeze) * 29.5
    wet_feed = feed / (1 - 0.085)
    dry_mix = feed + breeze + 0.5 * binder
    evaporated = wet_feed - feed + 0.5 * binder - dry_mix * 0.045 / (1 - 0.045)
    gas_mj = 5 * evaporated

    # Charge sulfur minus sulfides leaving in matte and fine dust. Use
    # Głogów I's tested removal on the shaft share of the mixed boiler gas.
    fines = feed * fines_per_feed
    sulfur_in = 0.12 * feed + 0.006 * lump + 0.007 * breeze + 0.08 * 0.5 * binder
    sulfur_gas = sulfur_in - 0.21 - 0.105 * fines
    gross_so2 = sulfur_gas * 64.066 / 32.065
    captured = gross_so2 * 0.972
    # Use the English equipment specification's 18 g SO2/Nm³ to allocate
    # filter throughput by sulfur load. Do not charge the boiler coal.
    treated = gross_so2 / 0.018
    # The plant reuses more than half of the absorber residue. Bound
    # disposal at half of dry reagent plus absorbed gas as sulfite.
    placed = 0.5 * (1.1 + 1) * captured

    # Low pressure shaft blast, at the midpoint of the Legnica range.
    # Isothermal work per normal m³ with 70% assumed overall efficiency.
    blast = feed * 1500 / 900
    blower = blast * 101.325 * log1p(16.5 / 101.325) / (3600 * 0.70)
    power = blower + 0.0085 * treated + 0.003 * slag + 0.009 + (0.003 + 0.030) * copper
    # The concentrate carries combustible carbon and carbonate. Apply
    # the ore terms only to concentrate, never to the coke or binder.
    rock_co2 = feed * (0.08 * 44.01 / 12.011 + 0.124)
    stack_as = (83.23 + 0.035 + 0.478 + 890.5 + 0.89) * feed / 900e6
    return {
        "name": "Copper matte from shaft smelting, 56% copper, Głogów",
        "reference product": "copper matte, 56% copper",
        "unit": "kilogram",
        "location": "PL",
        "inputs": [
            material("Copper concentrate, at beneficiation", feed),
            material("Transport, freight, rail", 40 * wet_feed / 1000, "RER", "ton kilometer"),
            material("Hard coal coke, at plant", coke_mj, "RER", "megajoule"),
            {"recipe": "clic-glogow-liquid-binder", "amount": binder},
            material("Oxygen, liquid, at plant", feed * 76_000 / 900e6 * 1.429),
            material("Natural gas, high pressure, at consumer", gas_mj, "PL", "megajoule"),
            material("Electricity, high voltage, at grid", power, "PL", "kilowatt hour"),
            *_sorbent(captured),
            material("Process-specific burdens, residual material landfill", placed, "CH"),
            material("Residual material landfill facility", placed / 480_000_000, "CH", "unit"),
            *_stack(
                treated * 5e-6,
                stack_as,
                (173 * coke_mj + 74 * gas_mj) * 1e-6,
                gross_so2 - captured,
                gas_mj,
                coke_mj=coke_mj,
                rock_co2=rock_co2,
            ),
            release("Carbon dioxide, non-fossil", binder * 0.5 * 0.40 * 44.01 / 12.011),
        ],
        "rationale": (
            "PR15 row 13 uses a sulfate name for the separate 85 tonnes of 56% copper matte in Table S3. "
            "Preserve the allocated gross matte charge, with no hydrate factor. Model local stock from the "
            "adjacent shaft process, up to matte handoff. Balance copper in 22% concentrate, returned converter "
            "slag, outgoing slag and lead fines. Charge shaft coke, liquid binder, drying, blast, handling and "
            "the shaft sulfur share of gas treatment. Stop before converting, casting, electrorefining or "
            "acid production. Give no credit for heat, metals or aggregate. The exact origin and return flows "
            "are unknown. Check a transfer already inside the boundary separately. Feed grades, utility splits, "
            "dry solids, mixed stack emissions and European inputs are estimates. Water loops, leaching, trace "
            "metals and transport beyond concentrate and binder are incomplete."
        ),
        "evidence": [
            f"{_BOOK} (PR14 rows 12–21 and PR15 rows 12–14, separate metal quantities and coke energy)",
            f"{_MICON}#page=124 (Micon, Tables 17.1, 17.2 and 17.4, moisture, rail, grades and Głogów I shaft route)",
            "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=20006FRH.TXT (US EPA, Tables 1–2 and converter slag return at Głogów I)",
            "https://kghm.com/sites/default/files/document-attachments/5annual_report_2013.pdf#page=132 (KGHM, concentrate selection above 8% organic carbon)",
            "https://e-prawnik.pl/interpretacje-podatkowe/ilpp3443-10011-3tk-1.html (shaft coke use in briquetting and matte smelting)",
            "https://www.researchgate.net/publication/316602354_INFLUENCE_OF_SHAFT_FURNACE_OPERATION_PARAMETERS_ON_COPPER_LOSSES_IN_SLAG (shaft charge and coke rates during trials)",
            "https://patents.google.com/patent/PL185036B1/pl (Polish shaft briquette example, 4.5% water)",
            "https://www.mdpi.com/2305-7084/4/1/18 (direct dryer energy range per kg evaporated)",
            "https://www.subopol.pl/en/products-and-services/trading-in-solid-fuels/coke (lump and breeze sulfur ranges)",
            "https://doi.org/10.1002/cssc.202201991 (Table 1, sodium lignosulfonate carbon and sulfur)",
            "https://www.mdpi.com/2075-163X/6/4/119 (discard slag mass proxy per tonne Cu)",
            "https://bip.imn.gliwice.pl/uzp/70 (IMN, Legnica shaft air connection, 15–18 kPa)",
            f"{_STACKS}#page=77 (Głogów I, Figure 24, lead fines, 2013 arsenic, absorber residue and slag destinations)",
            "https://www.eea.europa.eu/en/analysis/publications/emep-eea-guidebook-2023/part-b-sectoral-guidance-chapters/1-energy/1-a-combustion/1-a-2-combustion-in (EMEP/EEA 2023, Tables 3-2 and 3-3, industrial NOx factors)",
            "UVEK 2025 RER concentrate and coke, Polish utilities and Swiss residual material landfill operations",
            *_COMMON,
        ],
    }


def reviewed_polish_copper_recipes():
    """Yield the separately reviewed Polish copper intermediates."""
    yield ANODE, _anode()
    yield MATTE, _matte()
