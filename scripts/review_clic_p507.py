"""Reconstruct the two public production models for the three reviewed CLIC P507 purchases."""

from urllib.parse import quote

ALCOHOL = "clic-oxo-2-ethylhexanol-cn"
EXTRACTANT = "clic-p507-commercial-cn"
_STEAM_HEAT = 2.5  # MJ of useful heat per kg of imported steam, engineering assumption.
_NANJING = "https://qxb-img-osscache.qixin.com/qianlima/" + quote(
    "南京诺奥新材料有限公司年产2万吨丙醛和10万吨正丙醇装置技改项目环境影响评价第二次公示-诺奥建设项目征求意见稿.pdf"
)
_LUOYANG = "https://oss.ly.gov.cn/lyssthjj/upload/File/20231212/6383799548800625199079972.pdf"
_HEAT = "Heat, hard coal, at cogen, allocation exergy"
_POWER = "Electricity, medium voltage, at grid"
_WATER = "Tap water, water balance according to MoeK 2013, at user"
# The UVEK reference kilogram is active NaOH. Convert only the purchased solution mass.
_CAUSTIC = "Sodium hydroxide, 50% in H2O, membrane cell, at plant"
_WASTEWATER = "Treatment, sewage, to wastewater treatment, class 1"
_STACK = "non-urban air or from high stacks"
_GROUND = "urban air close to ground"
_NMVOC = "NMVOC, non-methane volatile organic compounds"


def _input(name, location, amount, unit="kilogram"):
    return {
        "name": name,
        "reference product": name,
        "location": location,
        "unit": unit,
        "amount": amount,
        "type": "technosphere",
    }


def _air(name, compartment, kg):
    return {"name": name, "categories": ["air", compartment], "unit": "kilogram", "amount": kg, "type": "biosphere"}


def _oxo_alcohol():
    # Nanjing, Tables 4.2-6 and 4.2-7. Allocate the shared aldehyde step by product mass.
    aldehyde = 1.181
    propylene = aldehyde * 0.594
    syngas = aldehyde * 0.439
    # Equimolar CO and H2 as a design assumption. Approximate the small inert fraction as effective gas.
    co = syngas * 28.01 / (28.01 + 2.016)
    hydrogen = syngas - co + aldehyde * 0.0014 + 0.036
    co_volume = co * 22.414 / 28.01
    effective_gas = co_volume + hydrogen * 22.414 / 2.016

    # Liu and Li, scheme A. The shift reaction exchanges one mole of CO for one of H2.
    raw_gas = effective_gas / (0.4801 + 0.3189)
    shifted = raw_gas * 0.4801 - co_volume
    gas_carbon = raw_gas * (0.4801 + 0.1948) * 12.011 / 22.414
    coal = gas_carbon / (0.98 * 0.661)
    residue = coal * ((1 - 0.1105) * 0.0971 + 0.02 * 0.661)
    gas_co2 = (raw_gas * 0.1948 + shifted) * 44.01 / 22.414
    oxygen = effective_gas * 0.45212 * 31.998 / 22.414
    # On-site air separation supplies oxygen and by-product nitrogen. No purchased liquid oxygen.
    gas_power = 0.138 * coal + 0.280 * oxygen
    # Conventional low-temperature methanol wash, CN115350566A, 111,450 normal m³/h clean gas.
    wash_share = effective_gas / 111450
    # Changqingqiao includes isobutanol. Annual outputs and inputs below are in millions of units.
    output = 100 + 140 + 27.5
    power = 30.86 / output + gas_power + 4109.4 * wash_share
    steam = 672 / output + (10.88 + 1.81) * 1000 * wash_share
    # Model combustion of residual process carbon with no heat credit.
    residue_co2 = (propylene * 3 / 42.081 + co / 28.01 - 8 / 130.231) * 44.01
    return {
        "name": "2-Ethylhexanol, oxo route with coal-derived synthesis gas, at plant",
        "reference product": "2-ethylhexanol",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            _input("Propylene, at plant", "RER", propylene),
            _input("Hard coal supply mix", "CN", coal),
            _input("Methanol, at plant", "GLO", 80.1 * wash_share),
            _input(_CAUSTIC, "RER", 29.34 * 0.30 / 10000),
            _input("Rhodium, at regional storage", "RER", aldehyde * 1e-9),
            _input(_WATER, "CN", 0.41970 * effective_gas),
            _input("Water, deionised, water balance according to MoeK 2013, at plant", "CN", shifted / 22.414 * 18.015),
            _input(_POWER, "CN", power, "kilowatt hour"),
            _input(_HEAT, "CN", steam * _STEAM_HEAT, "megajoule"),
            _input(
                "Compressed air, average generation, >30kW, 7 bar gauge, at compressor",
                "RER",
                2.4 / output,
                "cubic meter",
            ),
            _input("Disposal, hard coal ash, 0% water, to residual material landfill", "DE", residue),
            _input(_WASTEWATER, "CH", 1.815 / 1000, "cubic meter"),
            _air("Carbon dioxide, fossil", _STACK, gas_co2 + residue_co2),
        ],
        "rationale": (
            "One kg of finished oxo alcohol. Allocate joint aldehyde feeds by mass. Use equimolar synthesis gas, "
            "separate hydrogenation, Chinese coal gasification, shift and cold methanol washing. Balance coal on "
            "the gas carbon at 98% conversion and 66.1% feed carbon. Assume no gas losses or CO2 capture and "
            "oxidation of excess carbon after alcohol production without energy credit. Use shared oxo utilities "
            "by output mass, 2.5 MJ/kg of steam, a 7 bar air proxy and the upper estimate of rhodium loss. "
            "Use German combustion-ash landfill for dry gasifier residue and Swiss treatment for mixed oxo "
            "effluent. Catalyst turnover, trace additives, gas cleaning losses, heat integration, water reuse, "
            "slag leaching and equipment differ across plants. Exclude capital goods and delivery."
        ),
        "evidence": [
            _NANJING + "#page=160 (Nanjing Nuoao, Tables 4.2-6 and 4.2-7, published joint and separate reagent doses)",
            _NANJING + "#page=178 (octanol material balance, 8.8 t/year of active sodium hydroxide)",
            "https://static.sse.com.cn/stock/disclosure/announcement/c/202509/002047_20250930_EE0E.pdf#page=305 "
            "(Shuguang, independent check of gasifier coal per kg of alcohol)",
            "https://doi.org/10.1515/gps-2024-0202 (Liu and Li, Tables 1, 3 and 4, scheme A gas composition and "
            "gasifier demand)",
            "https://static-content.springer.com/esm/art%3A10.1038%2Fs41467-023-43540-4/MediaObjects/"
            "41467_2023_43540_MOESM1_ESM.pdf#page=28 (Supplementary Table 15, air separation and gasification power)",
            "https://patentimages.storage.googleapis.com/55/cc/03/2a1cc26f01eead/CN115350566A.pdf#page=23 "
            "(paragraph 183 and Tables 1 and 2, conventional process column)",
            "https://www.ningxian.gov.cn/Upload/main/InfoPublicity/PublicInformation/File/2022/08/30/"
            "202208301559405282.pdf#page=124 (Changqingqiao, Tables 6-11-1 to 6-11-4, combined alcohol production "
            "and utilities)",
            "https://atlas.cheme-as-code.org/lci/2-ethylhexanol-1/2-ethylhexanol-by-propylene-hydroformylation-"
            "aldol-condensation-and-hydrogenation-120-kt-a/product/ehp/#exchanges (Process Atlas cea8fb8, stream S2 "
            "equimolar assumption)",
            "https://www.mee.gov.cn/gkml/hbb/bgg/201712/W020180108392887933177.pdf#page=154 (Table B.5, low "
            "pressure oxo alcohol wastewater)",
            "https://doi.org/10.1007/s10553-023-01527-3 (low pressure oxo synthesis, rhodium losses per kg of "
            "aldehyde)",
        ],
    }


def _p507():
    # Figure 3-26 balances the water loop separately from the gross saline waste streams.
    water_share = 260.91 / (179.26 + 260.91 + 67.17)
    condensate = 65.78 * water_share * 330 / 10000
    return {
        "name": "P507 extractant, commercial grade, at plant",
        "reference product": "P507 extractant, 95% active",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            {"recipe": ALCOHOL, "amount": 9471.1 / 10000},
            _input("Phosphorous chloride, at plant", "RER", 4959.6 / 10000),
            _input(_CAUSTIC, "RER", 6889 / 10000 * 0.48),
            _input(_POWER, "CN", 5960.52 * 10000 / 60000000, "kilowatt hour"),
            _input(_HEAT, "CN", 150.2 * 330 / 10000 * _STEAM_HEAT, "megajoule"),
            _input(_WATER, "CN", 64581 / 60000),
            _input(_WASTEWATER, "CH", condensate / 1000, "cubic meter"),
            _input("Disposal, hazardous waste, 25% water, to hazardous waste incineration", "CH", (3518 + 178) / 60000),
            _air("Hydrochloric acid", _STACK, 2636.13 * 0.0002 / 10000),
            _air(_NMVOC, _STACK, (60 + 41.33) * 0.015 / 10000),
            _air("Hydrochloric acid", _GROUND, 0.4825 / 10000),
            _air(_NMVOC, _GROUND, 1.5427 / 10000),
        ],
        "rationale": (
            "One kg of commercial P507 at the plant, based on the Luoyang 10,000 t/year line and a 95% grade. "
            "Use fresh alcohol, phosphorus trichloride and active caustic as 50% solution. Retain internal acid, "
            "recovered alcohol and recycled wash water inside the boundary. Allocate site electricity including "
            "evaporation, municipal water and oily and treatment sludges over 60,000 t/year of main products. "
            "Use line steam over 330 days at 2.5 MJ/kg. The water balance sends only the allocated condensate "
            "to downstream treatment. Approximate offsite effluent treatment and hazardous residue management "
            "with Swiss services. Use controlled stack and separate fugitive releases. No credits for recovered "
            "salt or chlorinated coproduct. Exclude the separately purchased carrier solvent, equipment, packaging "
            "and final delivery. "
            "This is a public design proxy. Actual reagent grade, utility split and waste destinations are unknown."
        ),
        "evidence": [
            _LUOYANG
            + "#page=68 (Luoyang Sannuo, Tables 3-3 and 3-11, specification, annual purchases and site utilities)",
            _LUOYANG + "#page=90 (Figure 3-1, line steam and operating days)",
            _LUOYANG + "#page=113 (Figures 3-6 and 3-7, 1,500 kg batch and internal circulation)",
            _LUOYANG + "#page=161 (Figure 3-26, shared evaporator inlet, reuse and condensate discharge)",
            _LUOYANG + "#page=200 (Tables 3-21 and 3-29, line gases, controls and fugitive releases)",
            _LUOYANG + "#page=220 (Table 3-35, waste oil sludge and wastewater sludge)",
            "https://irel.co.in/documents/20126/251538/IREL.%2B%288%29.pdf/b0a1dbdd-e76a-7fcb-0efa-"
            "75936c841e81#page=12 (IREL, PC 88 A bill of quantities and commercial specification)",
        ],
    }


def reviewed_p507_recipes():
    """Return fresh inventories for the P507 supply and its alcohol precursor."""
    return {ALCOHOL: _oxo_alcohol(), EXTRACTANT: _p507()}
