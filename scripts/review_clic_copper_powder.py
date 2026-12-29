"""Public plant-gate proxy for the commercial copper powder used at Rönnskär."""

COPPER_POWDER = "clic-ronnskar-water-atomised-copper-powder"


def reviewed_copper_powder():
    """Rebuild a kilogram of dry water-atomised copper powder for precious-metal recovery."""

    def supply(name, location, amount, unit="kilogram"):
        return {
            "name": name,
            "reference product": name,
            "location": location,
            "unit": unit,
            "amount": amount,
            "type": "technosphere",
        }

    def release(name, amount, *, ground=False, unit="kilogram"):
        height = "urban air close to ground" if ground else "non-urban air or from high stacks"
        return {"name": name, "categories": ["air", height], "amount": amount, "type": "biosphere", "unit": unit}

    # Scale the furnace stack over the three atomised lines. Only the site total is available for fugitive dust.
    stack = 134 / 3_500_000
    fugitive = 294 / 8_000_000
    metal = 1 + stack + fugitive
    cover = 10 / 1000 * metal

    # Coreless furnace at 1,200 °C. The pressurised flow circulates internally.
    melting = 0.36 * metal
    pumping = 15.5 * 14 / (3600 * 0.70)
    finishing = (5 * 1.5 + 9 * 15 + 5 * 7.5) * 8 * 300 / 10_000_000
    # Four percent water on a wet-cake basis. The drying estimate is fuel input, the UVEK reference is useful heat.
    retained_water = 0.04 / (1 - 0.04)
    heat = retained_water * 5 * 0.95
    makeup = 5760 / 8000 + retained_water
    return {
        "name": "Copper powder, water atomised, for precious-metal recovery, at plant",
        "reference product": "copper powder",
        "location": "GB",
        "unit": "kilogram",
        "inputs": [
            supply("Copper, secondary, at refinery", "RER", metal * 0.95),
            supply("Copper, primary, at refinery", "RER", metal * 0.05),
            supply("Electricity, medium voltage, at grid", "GB", melting + pumping + finishing, "kilowatt hour"),
            supply("Heat, natural gas, at industrial furnace 1MW", "CH", heat, "megajoule"),
            supply("Tap water, water balance according to MoeK 2013, at user", "GB", makeup),
            supply("Charcoal, at plant", "GLO", cover),
            supply("Disposal, wood ash mixture, pure, 0% water, to sanitary landfill", "CH", cover * 0.03),
            release("Water", makeup / 1000, unit="cubic meter"),
            release("Copper ion", stack),
            release("Copper ion", fugitive, ground=True),
            release("Carbon dioxide, non-fossil", cover * 0.75 * 44.01 / 12.011),
        ],
        "rationale": (
            "Model a commercial UK irregular powder for precious-metal recovery. Use the conservative 95% recycled "
            "content boundary and 5% primary metal. European refinery outputs approximate clean feed. Assume return "
            "of oversize and captured metallic fines, and replace released dust as copper. Treat all estimated dust "
            "as copper for screening. Use the reported fugitive row despite the inconsistent site total. Allocate "
            "cooling losses and rated screening, crushing and mixing power by output. Pump 15.5 L/kg at 14 MPa "
            "and 70% efficiency. Replace cooling and cake evaporation once. Dry 4% wet cake with 5 MJ of gas per "
            "kg of water and Swiss furnace heat at 95% efficiency. Treat charcoal cover as oxidised fixed carbon "
            "with a clean wood ash proxy. Exclude additives, reduction annealing, packaging, equipment and delivery. "
            "The historical supplier, metal origin, process yields and emissions are unknown. Secondary copper "
            "is a legacy German proxy and feed choice materially affects toxicity and resource indicators."
        ),
        "evidence": [
            "https://www.makin-metals.com/copper/irregular-copper-powder/ (water atomisation, pure grade and "
            "precious-metal recovery)",
            "https://www.makin-metals.com/about-makin-metal-powders/ (over 95% post-consumer content of atomised "
            "copper powders, contemporary supplier declaration)",
            "https://politicheambientali.cittametropolitana.ve.it/sites/default/files/"
            "B.18-Relazione-tecnica-Pometon-Rev-03.pdf#page=25 (sections 2.4.1 and 2.4.2, induction melting, "
            "charcoal, recirculating water, vacuum filtration, gas fluid-bed drying, classification and rework)",
            "https://www.coppercouncil.org/wp-content/uploads/2023/02/3-Esser.pdf#page=5 "
            "(IWCC 2023, coreless induction furnace, 340 to 380 kWh/t of copper at 1200 degrees Celsius)",
            "https://ftp.idu.ac.id/wp-content/uploads/ebook/tdg/TEKNOLOGI%20REKAYASA%20MATERIAL%20PERTAHANAN/"
            "Handbook_of_non-ferrous_metal_powders.pdf#page=334 (chapter 16, copper atomisation water flow, "
            "pressure, gas drying and recycling of coarse powder)",
            "https://www.metal-powder.tech/wp-content/uploads/2022/03/PM-Review-Spring-2022.pdf#page=84 "
            "(water atomisation, cyclone and vacuum filtration, 3 to 5% cake moisture)",
            "https://www.teknologisk.dk/_/media/62666_Ebbe%20Norgaard%20-%20Energy%20aspects%20and%20practical"
            "%20challenges.pdf#page=6 (Danish industrial fluid-bed dryer fuel use, 4 to 6 MJ/kg evaporated water)",
            "https://www.fjyx.gov.cn/zwgk/hjbh/hpsp/202108/P020210820332147681171.pdf#page=9 "
            "(Fuheng, production schedule and Table 2-3 equipment ratings, full-load finishing proxy)",
            "https://www.kangliwei.com/attached/file/20240108/20240108142745_96031.pdf#page=18 "
            "(Haoteng, Table 3.2-1, Figure 3.4-1, section 4.1.1 and Table 9.2-12, shared cooling, furnace and "
            "fugitive particulate estimates)",
            "https://www.intechopen.com/chapters/1221801 (charcoal cover in copper casting, 10 to 11 kg/t)",
            "https://www.fao.org/4/X5555E/x5555e03.htm (wood carbonisation, commercial charcoal fixed carbon)",
            "https://www.fao.org/4/X5328e/x5328e0b.htm (section 10.1, ash in lump charcoal)",
        ],
    }
