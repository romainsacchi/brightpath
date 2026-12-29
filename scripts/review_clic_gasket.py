"""Delivered granular PTFE and separate treatment of clean trim for CLIC 3649."""

if __package__:
    from scripts.clic_chemical_utilities import PLANT_EVIDENCE, UTILITY_EVIDENCE, material, release, utilities
    from scripts.review_clic_tfe import TFE
else:
    from clic_chemical_utilities import PLANT_EVIDENCE, UTILITY_EVIDENCE, material, release, utilities
    from review_clic_tfe import TFE

RESIN = "clic-gasket-ptfe-suspension-resin"
TRIM = "clic-gasket-ptfe-trim-disposal"
RESIN_RULE = "bp-542a7236d91c37ce"
TRIM_RULE = "bp-b7606642f4256898"
_GASKET = "https://zenodo.org/records/24278693 (CLIC 3649, publication 5762, resin, forming utilities and trim)"
_JUHUA = (
    "https://zjjcmspublic.oss-cn-hangzhou-zwynet-d01-a.internet.cloud.zj.gov.cn/"
    "jcms_files/jcms1/web3060/site/attach/0/381d68413c714b8d971dc3a2845c5d3a.pdf#page=113"
)
_WATER = "Water, deionised, water balance according to MoeK 2013, at plant"
_CF2 = 12.011 + 2 * 18.998


def resin_inputs(*, primary_only=False):
    """Supply a kg of dry resin, including the monomer, before gasket fabrication."""
    # Juhua, suspension line only. Share the load by mass with the two
    # collected off-grades. Recovered TFE circulates within the site.
    output = 14632.09 if primary_only else 14632.09 + 818.76 + 548.44
    # Model the unmodified resin as a homopolymer. Represent the 0.1%
    # modifier by the same mass of monomer. Include the reported purges.
    monomer = (16231.60 - 222.57 + 16.23) / output
    # Tables 4.2.2-9 and 14. The filtered wash goes to equipment cleaning.
    # Pass the water on once for hydraulic treatment without a reuse credit.
    # Do not add 120 m³/t of gross wash duty to the physical water balance.
    vapour = 6301.68 / output
    reused = 94907.14 / output
    # Apply the same shared cooling model at a 6 K rather than 10 K rise.
    # Use hourly duties for refrigeration, with an assumed COP of two.
    cooling = 16_000_000 / output * 6 / 10
    refrigeration = (41.67 + 472.22 + 500) * 7200 * 10 / (3600 * output * 2)
    # Treat the early purge at the plant. Emissions follow the project's
    # TFE oxidiser. Allocate its HF stack load by mass of acid generated.
    # The acid leaves as a product without a substitution credit.
    purge = 10.92 / output
    burnt = purge * 0.999
    hf = burnt * 2 * 20.006 / _CF2
    airborne_hf = hf * 0.09 / (9000 * 0.30 + 0.09)
    dilution = (hf - airborne_hf) * 0.7 / 0.3
    # GFL measured utilities for destruction of fluorinated waste gas.
    # The UVEK plant service already includes some furnace gas.
    power = 64000000 / (1000 * output) + refrigeration + purge * 163172 / 78270
    heat = (128000 / output + purge * 23535 / 78270) * 2.75
    nitrogen = 3200 / output
    return [
        {"recipe": TFE, "amount": monomer},
        material("Sulphuric acid, liquid, at plant", 0.98 / output),
        material("Chemicals inorganic, at plant", (0.02 + 0.12) / output, "GLO"),
        material(_WATER, (42011.2 + 59197.6) / output + dilution + burnt * 18.015 / _CF2, "CN"),
        material(
            "Compressed air, average generation, >30kW, 6 bar gauge, at compressor", 28800 / output, unit="cubic meter"
        ),
        *utilities(
            annual=16000,
            power=power,
            heat=heat,
            cooling=cooling,
            fresh=0,
            wastewater=reused,
            nitrogen=nitrogen,
            drying=vapour,
        ),
        release("Nitrogen", nitrogen * 1.2506),
        release("Particulate Matter, > 2.5 um and < 10um", 2.26 / output),
        material("Process-specific burdens, hazardous waste incineration plant", purge, "CH"),
        material("Hazardous waste incineration plant", purge / (20_000_000 * 40), "CH", "unit"),
        material(
            "Natural gas, burned in industrial furnace 1MW", purge * (11181 * 48 / 78270 - 0.2), "CH", "megajoule"
        ),
        release("Carbon dioxide, fossil", burnt * 44.009 / _CF2),
        release("Hydrogen fluoride", airborne_hf),
        material(
            "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
            1,
            unit="ton kilometer",
        ),
        material("Transport, transoceanic container ship", 18, "OCE", "ton kilometer"),
    ]


def reviewed_gasket_resin():
    """Replace the incompatible chemical with a dry suspension-resin model in this gasket only."""
    recipe = {
        "name": "PTFE, dry granular moulding resin, suspension route, delivered",
        "reference product": "PTFE granular moulding resin",
        "location": "GLO",
        "unit": "kilogram",
        "inputs": resin_inputs(),
        "rationale": (
            "CLIC 3649 uses the emulsion resin market as a proxy for granular moulding stock. Use the existing "
            "integrated TFE supply as a technology proxy at the polymer plant. Add suspension production, drying, "
            "purge treatment and delivery. Base the resin step on Quzhou and share burdens by mass with off-grade "
            "output. Keep the foreground forming, cutting and trim separate. Medium confidence. Supplier, grade, "
            "refrigeration, off-grade use, final cleaning water fate and transport are uncertain. Approximate minor "
            "PPVE by TFE, and the initiator and activator by inorganic chemicals. The suspension recipe lists no "
            "fluorinated surfactant. The catalogue lacks TFE emissions, PFC-318 and specific processing-aid flows. "
            "This inventory cannot assess trace fluoropolymer and PFAS releases."
        ),
        "evidence": [
            _GASKET,
            _JUHUA + " (Juhua, suspension utilities and Tables 4.2.2-9 and 12–15, sections 4.3 and 4.4)",
            "https://publications.tno.nl/publication/34638336/yLRT2Q/rodriguez-2021-decarbonisation.pdf "
            "(PBL and TNO, granular PTFE process, Tables 7–8, monomer recycle and polymer plant utilities)",
            "https://epb.zibo.gov.cn/uploads/soft/170412/22-1F41210515I30.pdf#page=106 "
            "(Zibo suspension process, Tables 3.3-10 and 11, monomer and wash water comparison)",
            "https://cdm.unfccc.int/UserManagement/FileStorage/QS6TUTMCQT4D68HAMKUX41I4OYNK28 "
            "(GFL monitoring report, Appendix 1, gas, power and steam for purge treatment)",
            "https://people.ohio.edu/urieli/thermo/property_tables/H2O/H2O_PresSat2.html (low pressure steam)",
            "https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng (PEF, section 4.4.3.4, overseas delivery)",
            *PLANT_EVIDENCE,
            *UTILITY_EVIDENCE[1:],
        ],
    }
    return {
        "target": {"recipe_ref": RESIN},
        "factor": 1,
        "reason": "Only the unfilled gasket uses dry granular PTFE before forming. Boron trifluoride is not a resin.",
        "evidence": recipe["evidence"][:4],
        "recipe": recipe,
    }


def trim_inputs(*, capture=0.995, excess=1.5):
    """Charge a kg of unfilled PTFE in a mixed load with dry lime treatment."""
    # CF2 + H2O + 0.5 O2 -> CO2 + 2 HF. Water in the other waste
    # supplies hydrogen. Ca(OH)2 + 2 HF -> CaF2 + 2 H2O.
    groups = 1 / _CF2
    lime = groups * 74.092
    dry = groups * 78.074 * capture + lime * (excess - capture)
    urban = ("air", "urban air close to ground")
    # Retain UVEK municipal plant, combustion and DeNOx per kg of
    # fluoropolymer. Replace wet scrubbing, PVF composition, slag,
    # cement and landfill releases with the dry salt route.
    co, methane = 3.0686e-5, 2.7078e-7
    return [
        material("Municipal waste incineration plant", 2.5e-10, "CH", "unit"),
        material("Ammonia, liquid, at regional storehouse", 0.00087524, "CH"),
        material("Chromium oxide, flakes, at plant", 1.1191e-6),
        material("Titanium dioxide, production mix, at plant", 5.4836e-5),
        material("Natural gas, burned in industrial furnace 1MW", 0.16367, "CH", "megajoule"),
        material("Lime, hydrated, loose, at plant", lime * excess, "CH"),
        material("Transport, freight, lorry, fleet average", 0.05 * dry, unit="ton kilometer"),
        material("Disposal, hazardous waste, 0% water, to underground deposit", dry, "DE"),
        release("Hydrogen fluoride", groups * 2 * 20.006 * (1 - capture), urban),
        release("Carbon monoxide, fossil", co, urban),
        release("Methane, fossil", methane, urban),
        release("Carbon dioxide, fossil", (groups - co / 28.01 - methane / 16.043) * 44.009, urban),
        release("Nitrogen oxides", 0.00032587, urban),
        release("Dinitrogen monoxide", 1.5764e-5, urban),
        release("Ammonia", 1.0291e-6, urban),
        release("Particulate Matter, < 2.5 um", 2.1553e-6, urban),
        release("Water", groups * (2 * capture - 1) * 18.015 / 1000, ("air",), "cubic meter"),
        release("Heat, waste", 5.4, urban, "megajoule"),
    ]


def reviewed_gasket_trim():
    """Retain treatment of manufacturing reject without credit or a second gasket disposal."""
    return {
        "name": "Treatment, clean unfilled PTFE trim, municipal co-incineration with dry lime scrubbing",
        "reference product": "clean PTFE production trim treatment",
        "location": "RER",
        "unit": "kilogram",
        "inputs": trim_inputs(),
        "rationale": (
            "Only CLIC 3649. Keep the manufacturing reject on its recorded disposal basis, with one sign change "
            "and no recycling or heat credit. Model co-incineration with commercial waste at the treatment gate. "
            "Use UVEK municipal infrastructure, combustion and nitrogen control, with the carbon and fluorine of "
            "unfilled PTFE. Assume full mineralisation to size flue gas treatment. Capture 99.5% of HF using "
            "1.5 times stoichiometric hydrated lime, then send dry calcium fluoride and excess lime to underground "
            "disposal. No aqueous scrubber discharge. Medium confidence. Actual plant, trace products, lime dose "
            "and residue acceptance are unknown. This is separate from retirement of the finished gasket."
        ),
        "evidence": [
            _GASKET,
            "https://www.fluoropolymers.eu/wp-content/uploads/2026/06/EoL-Report-1.pdf#page=41 "
            "(Ramboll, section 4.4, co-incineration of clean manufacturing scrap sent for disposal)",
            "https://doi.org/10.1016/j.jfluchem.2026.110603 "
            "(Jappen et al., Tables 4–5, PTFE mineralisation and HF upstream of final gas cleaning)",
            "https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2020-03/superseded_wi_bref_0806_0.pdf#page=372 "
            "(European Commission, waste incineration, Tables 4.42–43, flash dry lime capture and reagent range)",
            "https://eipie.eu/wp-content/uploads/2025/05/WI-BREF-D1.pdf#page=615 "
            "(JRC draft, Tables 4.43–45, and dry residue handling on PDF p. 717)",
            "https://www.pro-kunststoff.de/assets/Merkbl%C3%A4tter%20und%20Co/FP%20TM-10-Recycling-of-fluoropolymers.pdf "
            "(pro-K, section 7.3, PTFE calorific value)",
            "https://www.ks-cz.com/en-data/documents/waste-management-underground-waste-disposal_en.pdf "
            "(K+S, dry filter residues subject to acceptance)",
            "https://doi.org/10.1007/s11367-016-1228-0 (Hong et al., Figure 1b, haul scenario)",
            "UVEK 2025, Swiss municipal polyvinylfluoride disposal for common plant and combustion services only.",
        ],
    }
