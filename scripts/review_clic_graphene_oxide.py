"""Dry graphene oxide for the GENESIS lithium–sulfur composite, CLIC 4276 only."""

if __package__:
    from scripts.clic_chemical_utilities import UTILITY_EVIDENCE, material, release, utilities
else:
    from clic_chemical_utilities import UTILITY_EVIDENCE, material, release, utilities

OXIDE = "clic-genesis-graphene-oxide"
RULE = "bp-6738809955ecd4d5"


def graphene_oxide_inputs(*, wash=200, peroxide=4.9, fines=1.4213 * 1.4 - 1, capture=0.98, vent=1, mvr=0.06):
    """Supply one dry kg, including oxidation, wash liquor, solid residues and delivery."""
    # Deng, Eq. 36 and Table S8. Charge the published feed once. A
    # different centrifuge recovery changes how much carbon leaves in
    # the filter cake rather than with the reactor gases.
    carbon = 47.06 / (47.06 + 27.97)  # Hummers & Offeman, dry ash-free
    graphite, acid, nitrate = 1.4213, 45.8 * 0.98, 0.7107
    sulfur = acid / 98.079
    nitrogen = nitrate / 101.103
    # Bound nitrate fumes by sending all N to an alkaline peroxide
    # scrubber. 2 NO2 + 2 KOH + H2O2 -> 2 KNO3 + 2 H2O. Return the
    # excess base from the 1 M KOH / 0.12 M peroxide loop to the acid.
    fumes = nitrogen * vent
    absorbed = fumes * capture
    escaped = fumes - absorbed
    alkali = absorbed * 0.5 / 0.12
    oxidant = peroxide + absorbed * 0.5 * 34.015
    # Mol balances in kmol. After the peroxide quench, remove fines
    # and treat the combined acid and washes. 3 Mn(II) + 2 Mn(VII)
    # give 5 MnO2. Count the additional permanganate and its potassium.
    mn = 8.5279 / 158.034 * 5 / 3
    potassium_sulfate = (mn + alkali + escaped) / 2
    magnesium = sulfur - potassium_sulfate
    salts = potassium_sulfate * 174.26 + magnesium * 138.381 + (nitrogen - escaped) * 101.103
    dioxide = mn * 86.936
    # MgSO4.H2O retains crystal water. Include the carriers of the
    # 98% acid and 50% peroxide. Set aside centrifuge cake water before
    # evaporating the liquor. S8 already includes drying the product.
    water = 45.8 - acid + oxidant + (sulfur + oxidant / 34.015 + alkali / 2 - magnesium) * 18.015
    water += 100 + wash
    cakes = (1 + fines) * 0.25
    finish = dioxide + salts * 0.05 / 0.95
    distillate = water - cakes - finish
    # Keep carbon solids out of mineral disposal. Use the Swiss plant
    # by wet mass, with fuel to reach 10 MJ/kg wet feed. No energy credit.
    wet = fines * 1.25
    oil = 10 * wet - fines * (9.95 - 0.25 * 2.44)
    co = wet * 1.2076e-5
    co2 = ((graphite - carbon) / 12.011 - co / 28.01) * 44.009
    # O atoms left after sulfate, water and metal balances, less
    # oxygen bound in carbon oxides and the dry product.
    magnesia = magnesium * 40.304
    free = 1.5 * mn + escaped / 2 + oxidant / 34.015
    oxygen = (free - 2 * co2 / 44.009 - co / 28.01) * 15.999 - (1 - carbon)
    if min(distillate, magnesium, oxygen, graphite - carbon * (1 + fines)) <= 0:
        raise ValueError("Inconsistent graphene oxide material balance")
    # Condense evaporator steam internally. Charge electricity to vapour
    # recompression and use the study's tray dryer rates for wet solids.
    power = 3.1 + mvr * distillate + 0.1 * finish
    heat = 3.0 + 4.35 * finish
    # Approximate net heat of reaction, dilution and neutralisation
    # from formation enthalpies, then reject compressor work as heat.
    cooling = 135 + mvr * distillate * 3.6
    return [
        material("Graphite, at plant", graphite),
        material("Potassium nitrate, as N, at regional storehouse", nitrate * 0.14),
        material("Potassium nitrate, as K2O, at regional storehouse", nitrate * 0.44),
        material("Potassium permanganate, at plant", mn * 158.034),
        material("Sulphuric acid, liquid, at plant", acid),
        material("Hydrogen peroxide, 50% in H2O, at plant", oxidant),
        material("Potassium hydroxide, at regional storage", alkali * 56.106),
        material("Magnesium oxide, at plant", magnesia),
        material("Disposal, hazardous waste, 0% water, to underground deposit", salts + dioxide, "DE"),
        material("Process-specific burdens, hazardous waste incineration plant", wet, "CH"),
        material("Hazardous waste incineration plant", wet / (20_000_000 * 40), "CH", "unit"),
        material("Light fuel oil, burned in boiler 100kW, non-modulating", oil, "CH", "megajoule"),
        material("Transport, freight, lorry, fleet average", (wet + salts + dioxide) * 0.05, unit="ton kilometer"),
        *utilities(
            annual=1,
            power=power,
            heat=heat,
            cooling=cooling * 1000 / (4.186 * 10),
            fresh=100 + wash,
            wastewater=distillate,
            drying=cakes + finish,
            region="ES",
            heat_source="Heat, natural gas, at CHP power plant",
        ),
        release("Nitrogen oxides", escaped * 46.006),
        release("Carbon monoxide, fossil", co),
        release("Carbon dioxide, fossil", co2),
        release("Oxygen", oxygen, ("air",)),
        material(
            "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul", 0.13, unit="ton kilometer"
        ),
        material("Transport, freight, rail", 0.24, unit="ton kilometer"),
        material("Transport, barge", 0.27, unit="ton kilometer"),
    ]


def reviewed_graphene_oxide():
    """Limit the production scenario to the graphene oxide purchase in Battery Li-S row 28."""
    return {
        "name": "Graphene oxide, dry, from graphite oxidation, delivered for cathode production",
        "reference product": "graphene oxide, dry",
        "location": "RER",
        "unit": "kilogram",
        "inputs": graphene_oxide_inputs(),
        "rationale": (
            "Only CLIC 4276, Battery Li-S row 28. The graphite proxy buys graphene oxide. Keep its mass. "
            "Use Deng's graphite oxidation, washing and drying. Add delivery in Europe. Remove manganese as dioxide, "
            "neutralise the remaining acid and evaporate the wash liquor. Send dry mineral residues to underground "
            "disposal and carbon fines to thermal treatment. No recovery credit. Leave composite manufacture "
            "in the pack. Medium confidence. The producer and waste contractor are unknown. Spanish utilities, "
            "the peroxide basis, centrifuge losses, nitrate fumes, gas cleaning, cooling, evaporation and final "
            "residue moisture are estimates. Trace impurities and particle escape are unquantified."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC 4276, publication 6477, exchange 19)",
            "https://zenodo.org/records/8250228 (GENESIS, Battery Li-S row 28, graphene oxide proxy)",
            "https://ars.els-cdn.com/content/image/1-s2.0-S0378775317300368-mmc1.docx "
            "(Deng et al., Tables S7 and S8, Fig. S8, Eq. 36, wash volume and vacuum tray dryer)",
            "https://patents.google.com/patent/CN114162841A/en (examples 1 and 2, graphite oxide liquor filtration, "
            "magnesia, permanganate precipitation and crystallisation, excluding fertiliser manufacture)",
            "https://qxb-img-osscache.qixin.com/qianlima/2022%E5%B9%B45%E6%9C%8827%E6%97%A5%E9%A1%B9%E7%9B%AE%E7%8E"
            "%AF%E8%AF%84%E6%96%87%E4%BB%B6%EF%BC%88%E6%8A%A5%E5%91%8A%E4%B9%A6%EF%BC%89%E5%8F%97%E7%90%86%E5%85"
            "%AC%E7%A4%BA-%E9%99%84%E4%BB%B6_274349178_174866680.pdf#page=118 "
            "(Shandong Jinlite, PDF pp. 1, 86 and 118, manganese removal, filter residue and 5% wet waste salts)",
            "https://reks.de/en/disposal/underground-disposal/ (German filtration and evaporation residues)",
            "https://doi.org/10.1021/ja01539a017 (Hummers and Offeman, quench, Table I dry composition analogue)",
            "https://patents.google.com/patent/CN105923628A/en (example 2, reagent proportions, 98% acid)",
            "https://doi.org/10.1038/srep36143 (nitrate route, NO2 and N2O4 formation)",
            "https://ntrs.nasa.gov/api/citations/19960011436/downloads/19960011436.pdf#page=3 "
            "(alkaline peroxide scrubber, review of NO2 removal)",
            "https://ebner-co.de/en/applications/crystallization-of-mgso4-7h2o/ (evaporation to monohydrate)",
            "https://www.bluestone-cn.com/prod_view.aspx?FId=t3%3A66%3A3&Id=179&TypeId=66 "
            "(50–70 kWh per tonne evaporated, equipment proxy)",
            "https://www.sciencedirect.com/science/article/pii/S2666352X20300133 (graphene oxide heat in air)",
            "https://www.umweltbundesamt.at/fileadmin/site/publikationen/rep0831.pdf#page=30 "
            "(Arnoldstein mixed waste firing, fuel support)",
            "https://www.graphenea.com/blogs/graphene-news/graphenea-opens-new-graphene-oxide-pilot-plant "
            "(Spanish capacity analogue only)",
            "https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng (PEF, 4.4.3.4, European delivery)",
            "UVEK 2025. Combine both allocated potassium nitrate nutrients. Use active acid and peroxide, "
            "the Swiss hazardous waste operation and CO from its aqueous waste models. See the workflow "
            "for the heat balance and sensitivity cases.",
            *UTILITY_EVIDENCE,
        ],
    }
