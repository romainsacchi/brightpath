"""Aggregate cradle-to-gate proxies for the two Gansu mining purchases in Bai et al. Table S1."""

if __package__:
    from scripts.clic_chemical_utilities import material
else:
    from clic_chemical_utilities import material

ITEM = "clic-gansu-mining-accessory"
LINE = "clic-gansu-mining-line"
_EPD = (
    "https://epd-global.no/getfile.php/13176275-1741650022/EPDer/Byggevarer/"
    "NEPD-7474-6859_Exel-Neo-----Non-electric-initiation-system.pdf"
)
_EVIDENCE = (
    "https://ars.els-cdn.com/content/image/1-s2.0-S0301479722005229-mmc1.docx (Bai et al., Table S1)",
    "https://zenodo.org/records/15075067/files/Ni_LCIs_BW_Final_v2.xlsx (PR6 and PR7, rows 11 and 12)",
    _EPD + " (NEPD-7474-6859, declared unit, aggregate material shares, energy scenarios and length adjustment)",
    "https://doi.org/10.1016/j.heliyon.2025.e42371 (independent Czech comparison, A1–A3 in Table 3)",
    "https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng (European industrial inputs, inbound freight)",
)


def _inbound(kg):
    # Average European supplier-to-factory freight on purchased stocks only.
    yield material(
        "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
        0.130 * kg,
        "RER",
        "ton kilometer",
    )
    yield material("Transport, freight, rail", 0.240 * kg, "RER", "ton kilometer")
    yield material("Transport, barge", 0.270 * kg, "RER", "ton kilometer")


def reviewed_gansu_supply_recipes():
    """Model the published count and length without duplicating the line in the item."""
    # The EPD reports 0.450 kWh for one average packed unit. The per-metre
    # footprint change across electricity scenarios estimates the variable
    # share. Keep the metered total fixed despite rounded impact scores.
    length = 8.2
    line_power = (0.0231 - 0.0228) / (0.067 - 0.020)
    fixed_power = 0.450 - length * line_power
    # The split is by broad expenditure of materials, independent of the
    # factory's process details. Use a single upstream industrial basket
    # for the unclassified remainder. No onsite operation or use emissions.
    gross = 0.054
    polymer = gross * 0.83 / length
    metal = gross * 0.08
    other = gross - metal - length * polymer
    board = 0.002 / 0.386
    power = "Electricity, low voltage, at grid"
    common = (
        "Use the Swedish declaration as a regional proxy for manufacturing only. The published product "
        "includes the line, so split the two purchases before applying the nickel route multiplier. "
        "The original generic kilogram placeholders have no measured mass basis. "
        "The model excludes distribution to the mine, use and disposal. Keep the separate bulk purchase "
        "and refining chemicals unchanged."
    )
    yield ITEM, {
        "name": "Non-electric mining accessory, excluding separately supplied line, at plant",
        "reference product": "non-electric mining accessory, counted supply without line",
        "unit": "unit",
        "location": "SE",
        "inputs": [
            material(power, fixed_power, "SE", "kilowatt hour"),
            material("Aluminium, primary, at plant", metal),
            material("Chemicals inorganic, at plant", other, "GLO"),
            material("Corrugated board, mixed fibre, single wall, at plant", board),
            *_inbound(metal + other + board),
        ],
        "rationale": (
            "Restore the count in Bai et al. Table S1 for the non-electric detonator purchase. "
            "The fixed share includes Swedish factory electricity, aluminium stock, a generic industrial "
            "basket for remaining non-plastic inputs and packaging from declared biogenic carbon. "
            "The basket cannot represent product-specific emissions. " + common
        ),
        "evidence": [
            *_EVIDENCE,
            "https://www.ipcc.ch/site/assets/uploads/2018/05/Doc_9b_Rev_2_Accepted_Report_KP_Supplement-1.pdf (IPCC Table 2.8.1, paper and paperboard)",
        ],
    }
    yield LINE, {
        "name": "Mining initiation line, per metre, at plant",
        "reference product": "mining initiation line, supplied length",
        "unit": "meter",
        "location": "SE",
        "inputs": [
            material(power, line_power, "SE", "kilowatt hour"),
            material("Polyethylene, HDPE, granulate, at plant", polymer),
            *_inbound(polymer),
        ],
        "rationale": (
            "Restore the separately reported metres in Bai et al. Table S1. The source worksheet uses thermal "
            "insulation as a mass proxy. Use polyethylene as a generic stock proxy for the declared polymer "
            "share and the variable part of factory electricity. The grade and allocation by length are uncertain. "
            + common
        ),
        "evidence": list(_EVIDENCE),
    }
