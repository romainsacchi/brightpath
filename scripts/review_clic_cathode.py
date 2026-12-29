"""Carbon-only factory supplies for the reviewed IAI electrolysis purchases."""

if __package__:
    from scripts.clic_chemical_utilities import material, release
else:
    from clic_chemical_utilities import material, release

BLOCK = "clic-graphitized-aluminium-cathode-block"
IMPREGNATED = "clic-impregnated-graphitized-aluminium-cathode-block"
_GAS = "Natural gas, burned in industrial furnace 1MW"
_PACKING = "Hard coal coke, at plant"
_POWER = "Electricity, medium voltage, at grid"
_EAST_HOPE = "https://sthjt.xinjiang.gov.cn/xjepd/sthjt_hjyxpj/202304/e7cf3d36869847ad9a095b40edbe4270/files/-%E6%96%B0%E7%96%86%E4%B8%9C%E6%96%B9%E5%B8%8C%E6%9C%9B%E7%A2%B3%E7%B4%A0%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%E5%B9%B4%E4%BA%A73%E4%B8%87%E5%90%A8%E7%9F%B3%E5%A2%A8%E7%94%B5%E6%9E%81%E9%A1%B9%E7%9B%AE.pdf#page=64"
_WANJI = "https://wanjigroup.com/Upload/file/20220810/1660100599607278.pdf#page=24"
_BREF = "https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2020-01/JRC107041_NFM_bref2017.pdf#page=1020"
_PANDEY = "https://www.osti.gov/servlets/purl/3008207#page=7"
_BAKE = (3.95 + 5.93) / 50 * 36  # million Nm³ of gas, million kg of product, UVEK MJ/Nm³
_POWER_KWH = (84.77 + 127.15) / 50
_TAR = 500 / 50_000
_DUST = 3897 / 33_523_000  # Vénissieux 2024, per kg through one bake


def _baking_inputs(pitch_loss, packing_loss, dust, bap, *, passes=1):
    # Volatile carbon as a share of pitch volatiles. Captured tar goes to
    # treatment. Its oxidation and fuel combustion stay in the UVEK supplies.
    tar = passes * _TAR
    carbon = (pitch_loss - tar) * 0.35 / 0.45 + packing_loss * 0.85
    return [
        material(_PACKING, packing_loss * 28.6, unit="megajoule"),
        material(_GAS, passes * _BAKE, "CH", "megajoule"),
        material("Disposal, used mineral oil, 10% water, to hazardous waste incineration", tar / 0.90, "CH"),
        release("Carbon dioxide, fossil", carbon * 44 / 12),
        release("Particulate Matter, < 2.5 um", dust * 0.70),
        release("Particulate Matter, > 2.5 um and < 10um", dust * 0.30),
        release("Benzo(a)pyrene", bap),
    ]


def reviewed_cathode_recipes():
    """Return one kg of machined block and a separate, once-impregnated grade."""
    # Chenfeng Table 3.1-17, dedicated cathode column. Take the ratio
    # after calcining. Recover solid returns and allocate machining
    # burdens by mass, with no avoided-product credit for offcuts.
    ratio = 6073 / (33536 * 0.81)
    coke = 1 / (1 + ratio * 0.55)
    binder = coke * ratio
    packing = 0.26 * 0.47
    # m³/year per MWh/year has the same numerical value as kg/kWh.
    water = _POWER_KWH * (34_500 - 5_200) / 40_000
    # East Hope graphitization vents only. Use the adjacent line's design
    # hours for this estimate. The UVEK furnace includes combustion emissions.
    graphitization_so2 = 2 * 2.32 * 8400 / 30_000_000
    block = {
        "name": "Cathode carbon block, graphitized, at plant",
        "reference product": "graphitized cathode carbon block",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            {"recipe": "clic-anode-grade-calcined-petroleum-coke", "amount": coke},
            {"recipe": "clic-coal-tar-pitch-aluminium-anode-binder", "amount": binder},
            material(_POWER, _POWER_KWH, "CN", "kilowatt hour"),
            material("Transport, freight, rail", (coke + packing) * 0.5, unit="ton kilometer"),
            material("Tap water, water balance according to MoeK 2013, at user", water, "CN"),
            release("Water", water / 1000, ("air",), "cubic meter"),
            release("Sulfur dioxide", graphitization_so2),
            *_baking_inputs(binder * 0.45, packing, 62.7 / 30_000, 0.0073 / 30_000),
        ],
        "rationale": (
            "Supply machined carbon for the global purchase. The cathode survey omits the grade mix. Graphitized "
            "blocks are a common industrial grade. Use the cathode design ratio of pitch to calcined coke, "
            "55% pitch retention, recycled solids and mass allocation to useful machining returns. Replace only "
            "the estimated packing coke lost during heating. Wanji recirculates this coke between furnaces. "
            "Use annual electricity and gas at design output through machining, with the Chinese grid and a 500 km "
            "incoming coke rail haul. Estimate evaporative cooling from an electric carbon furnace per kWh. "
            "Use a hazardous oil incineration proxy for captured tar, with no second release of its carbon. "
            "Use cathode design dust, benzo[a]pyrene and graphitization sulfur dioxide. Assume 70% fine dust as "
            "for carbon paste, with the balance in the coarse PM10 fraction. Grade, power origin, yields, cooling, "
            "tar treatment, other sulfur and trace releases and haul are uncertain. Exclude customer delivery, "
            "collector bars, refractory, pot operation and spent lining. The inventories record freight separately."
        ),
        "evidence": [
            "https://icsoba.org/assets/files/publications/2016/AL28.pdf#page=4 (Rivoaland, section 3.1 and Figure 3, cathode sales by grade)",
            "https://www.simonsen.eu/wp-content/uploads/2025/10/Dynasty-Update-2007-rev-compressed-1.pdf#page=9 (Simonsen, Wanji graphitized and impregnated blocks for export)",
            "https://doi.org/10.71659/icsoba2024-al031 (Carrère et al., factory gate, rail receipts, mass allocation and climate benchmarks)",
            "https://sthjt.xinjiang.gov.cn/xjepd/hjyxpjsl/202408/b99986fc5f0a49fda50799ae8e81d5c6/files/%E6%96%B0%E7%96%86%E8%BE%B0%E4%B8%B0%E7%A2%B3%E7%B4%A0%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%E7%BB%BF%E8%89%B2%E8%8A%82%E8%83%BD%E4%B8%80%E4%BD%93%E5%8C%96%E8%AF%95%E9%AA%8C%E9%A1%B9%E7%9B%AE.pdf#page=100 (Chenfeng, Table 3.1-17, cathode column, raw coke, calcination yield and solid pitch)",
            _PANDEY + " (Pandey et al., Figure 2 and section 2.3, furnace packing and pitch volatilization analogues)",
            _WANJI
            + " (Wanji, Tables 4-3 and 4-4, annual utilities at capacity, sections 4.4.1 and 4.4.2, return solids, water and tar)",
            _EAST_HOPE
            + " (East Hope, Tables 3.5-5 and 3.5-8, pre-retrofit cathode releases, adjacent design hours in section 4)",
            "https://19562085.s21i.faiusr.com/61/ABUIABA9GAAg6NeAjgYo4bazzQc.pdf#page=20 (Shizuishan, Table 3-6 and section 3.5.3, cooling losses and site power)",
            "https://www.canada.ca/en/environment-climate-change/services/national-pollutant-release-inventory/report/sector-specific-tools-calculate-emissions/emission-estimation-guide-primary-aluminum-producers.html (Environment Canada, section 6.3.3, carbon paste dust size analogue)",
            _BREF + " (EU non-ferrous metals reference, sections 10.2 and 10.2.3, energy and recovered solids)",
        ],
    }

    # Full-size block, Carbone Savoie example. Around half of the pitch
    # absorbed before firing remains in the block after the second bake.
    stock = 1 / 1.095
    pitch = 0.19 * stock
    impregnated = {
        "name": "Cathode carbon block, graphitized and pitch-impregnated, at plant",
        "reference product": "pitch-impregnated graphitized cathode carbon block",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            {"recipe": BLOCK, "amount": stock},
            {"recipe": "clic-medium-temperature-coal-tar-pitch", "amount": pitch},
            *_baking_inputs(
                pitch * 0.5, 0.015 * stock, _DUST * stock, 0.000028 * 8400 / 30_000_000 * stock, passes=stock
            ),
        ],
        "rationale": (
            "Use the 2019 Emirates Global Aluminium grade for the Gulf purchase. In the full-size example, "
            "impregnation adds 19% by mass before firing and 9.5% after firing. Scale the original block to "
            "the retained mass. Use medium-temperature pitch as a proxy for the impregnant. Allow one more "
            "gas bake with net packing replacement, captured tar, process carbon and baking stack releases. "
            "Do not repeat graphitization. The regional grade share, pitch grade and rebake emissions are uncertain. "
            "Exclude unmetered vacuum and nitrogen, installation, smelter work and spent lining disposal."
        ),
        "evidence": [
            "https://icsoba.org/assets/files/publications/2022/Papers/KN03%20-%20EGA%20Story%20from%20Humble%20Beginnings%20to%20a%20Mega%20Smelter.pdf#page=12 (EGA, 2019 cathode grades, Table 2)",
            "https://patents.google.com/patent/US6723212B1/en (Carbone Savoie, full-size graphite cathode impregnation example)",
            _BREF + " (section 10.2.1, baking packing consumption, midpoint of electrode range)",
            "https://www.georisques.gouv.fr/webappReport/ws/installations/inspection/1fPw9bnkVxOaCSnUYaUa5vfyI0zHoBTM#page=13 (Vénissieux, findings 4 and 5, 2024 baking throughput and stack dust)",
            _EAST_HOPE + " (East Hope, Table 3.5-5, baking stack only)",
            _WANJI + " (Wanji, baking gas and captured tar assumptions inherited from the first bake)",
            _PANDEY + " (Pandey et al., section 2.3, carbon fractions)",
        ],
    }
    return {BLOCK: block, IMPREGNATED: impregnated}
