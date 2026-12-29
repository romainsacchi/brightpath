"""Rebuild the BAT4EVER dry carbonate supply and the two on-site finishing scenarios."""

CARBONATE = "clic-bat4ever-cobalt-carbonate"
RULE = "bp-fe74f2ee5244ca8a"
_YUEYANG = "https://hbj.yueyang.gov.cn/uploadfiles/202601/2026011813464149001.pdf"
_STACK = "non-urban air or from high stacks"
_FUGITIVE = "urban air close to ground"
_CO = 58.9332
_CARBONATE = 118.942
_CO2 = 44.0095
_WATER = 18.0153
_BICARBONATE = 79.0553
_AMMONIA = 17.0305
_HCL = 36.461
_HYDROGEN = 2.01588
_AMMONIUM_CHLORIDE = 53.491

_RATIONALE = (
    "Deliver 1 kg dry, anhydrous CoCO3 for the BAT4EVER baseline acetate only. Combine the Yingde metal-to-salt "
    "route with the Yueyang balance through precipitation, hot washing and gas flash drying. Dissolve primary "
    "cobalt in HCl, vent hydrogen and neutralise the free acid with additional ammonium bicarbonate. Charge "
    "salt concentration and crystallisation, scrubbers, residual solids, final moisture removal, bags and "
    "overseas transport. Return treated water internally. Assign full burdens to carbonate without credits "
    "for salt, hydrogen or cobalt in recovered sludge. Stop before oxide calcination. The separate acetate "
    "reaction releases the remaining carbonate carbon. Plant integration, duties, dust size, shared cooling, "
    "regional supply, allocation and delivery are estimates. UVEK metal supply drives large differences in "
    "climate, minerals and water. Legacy chlorine production dominates ozone depletion."
)
_EVIDENCE = (
    "https://www.yingde.gov.cn/attachment/0/40/40156/1363329.pdf#page=17 "
    "(Yingde, purchased metal route to refined salts, Figures 1-1 to 1-5, acid demand p. 12 and mist Tables 1-19 to 1-20)",
    "https://patents.google.com/patent/CA1193827A/en "
    "(Tables III and IV, uncatalysed tests H and M, circulation, dissolved Co, residual acid and hydrogen)",
    "https://doi.org/10.3390/ma12203394 (Section 2 and Figure 4, chloride and ammonium bicarbonate to dry CoCO3)",
    f"{_YUEYANG}#page=83 "
    "(Yueyang, Figure 3-3 and Tables 3-16 to 3-18, carbonate through drying, precipitation and pH control chemistry)",
    f"{_YUEYANG}#page=72 (Tables 3-11 and 3-14, dissolution, precipitation and washing equipment)",
    f"{_YUEYANG}#page=94 (Table 3-25, W2-1 and cooling and spray water in section 3.8.3)",
    f"{_YUEYANG}#page=247 (Section 7.1.2 and Table 7-2, filtration, membrane treatment, MVR feed and reuse)",
    f"{_YUEYANG}#page=106 (Tables 3-30 to 3-32, tank breathing, vent flow, dust controls and air releases)",
    f"{_YUEYANG}#page=112 (Section 3.8.6, solid recovery, impurities and membrane replacement)",
    "https://static.cninfo.com.cn/finalpage/2018-10-16/1205508958.PDF#page=165 "
    "(Jiana hot wash precedent, assumed 50 °C for the two carbonate washes)",
    "https://citeseerx.ist.psu.edu/document?doi=ba11fea90eeca61e477708207113ff347315b347&repid=rep1&type=pdf#page=80 "
    "(Generic flowsheet model, section 2.8.7, mixing power and motor efficiency)",
    "https://www.moew.government.bg/static/media/ups/tiny/file/Waste/sewage_sludge/Technical_guide_EN.pdf#page=17 "
    "(Chamber press electricity per cubic metre of slurry, Table 1, equipment analogy only)",
    "https://library.wateractionhub.org/wp-content/uploads/2024/11/256_Zero-Discharge-of-Hazardous-Chemicals-ZDHC-Programme-2018.pdf#page=101 "
    "(ZDHC, Table 29, ultrafiltration and two-pass reverse osmosis electricity)",
    "https://www.ontario.ca/document/water-and-energy-conservation-guidance-manual-sewage-works/energy-conservation-measures "
    "(Ontario, nanofiltration benchmark)",
    "https://www.xny365.com/huanbao/article-21190.html (Industrial MVR, 46 kWh per tonne of feed)",
    "https://www.qishigz.com/proinfo/30.html (XSG-8 flash dryer motor and evaporation ranges)",
    "https://arquivos.ufrrj.br/arquivos/202306814924e437030207de806caa67f/Arun_S._Mujumdar_-_Handbook_of_Industrial_Drying-CRC_Press_2006.pdf#page=45 "
    "(Handbook of Industrial Drying, flash heat consumption per kilogram evaporated)",
    "https://sgby.net.cn/pumps/122.html (11 kW pump duty proxy)",
    "https://huadacentrifuges.com/screen-worm-centrifuges/ (LLW350 centrifuge duty proxy for salt)",
    "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=P100YGBR.txt (Wet scrubber fan pressure benchmark)",
    "https://www.hrcobalt.com/en/product_show.html?a_id=671f43369d71b041bc733513&id=673afcb014da8d6c633c093b "
    "(Hanrui, 25 kg lined woven bags for a different grade of cobalt carbonate)",
    "https://gacl.com/wp-content/uploads/2023/12/HDPE-BAGS-K2CO3-25-POWDER-RED-KG.pdf#page=1 (GACL, 25 kg carbonate bag and liner mass proxy)",
    "https://environment.ec.europa.eu/system/files/2021-12/Annexes%201%20to%202.pdf#page=42 "
    "(European Commission PEF, section 4.4.3.4, international supplier transport defaults)",
    "UVEK 2025, primary cobalt, active acids and alkali, Chinese utilities where available, "
    "European chemical plant proxy at 50,000 t/y over 25 years and LDPE film for the lined bag.",
    "https://www.cobaltinstitute.org/wp-content/uploads/2025/02/Cobalt-Institute-LCA-Final-Report_v5.02_final.pdf#page=15 "
    "(Cobalt Institute, reference year 2019, Table 1-1, metal climate sensitivity only)",
)


def _supply(name, location, amount, unit="kilogram"):
    return {
        "type": "technosphere",
        "name": name,
        "reference product": name,
        "amount": amount,
        "location": location,
        "unit": unit,
    }


def _air(name, amount, compartment=None, unit="kilogram"):
    return {
        "type": "biosphere",
        "name": name,
        "amount": amount,
        "unit": unit,
        "categories": ["air", compartment] if compartment else ["air"],
    }


def _electricity(liquid, reagent_scale, slurry, wash, wastewater, concentrate, permeate, drying_water, salt):
    # kWh per day. Use the installed working volumes and full-day duty for the
    # two solution stages and precipitation. Two quarter-day slurry wash cycles
    # are represented by half-day use of the installed wash-tank volume.
    intensity = 0.8 / 0.8  # kW/m³ shaft power divided by assumed motor efficiency
    mixing = intensity * (24 * ((1 + 2 * reagent_scale) * 20 * 0.75 + 4 * 6 * 0.5) + 12 * 8 * 5)
    # Water-equivalent volume for cold slurry separation and a second press on
    # the wastewater. Only the electrical loads transfer from the sludge proxy.
    pressing = (slurry + wash + wastewater) * 6.25
    # Water treatment and salt concentration have separate hydraulic duties.
    membranes = 0.15 * wastewater + 0.85 * permeate + 0.90 * concentrate
    # This particular MVR factor is per tonne of feed, not per tonne evaporated.
    evaporator = 46 * concentrate
    # Midpoint of the XSG-8 drive and moisture-removal ranges at design load.
    dryer = (27 + 32) / 2 / 200 * (drying_water * 1000)
    # Additional acid circulation using the uncatalysed dissolution residence
    # time, plus a pump duty each for chemical transfer and shared cooling.
    # At 184 kg/m³ of dissolved cobalt, 4.916 t/d needs 26.72 m³ of acid liquor.
    leach = liquid * 44.5 * intensity
    pumps = 2 * 11 * 24
    # Allocate one acid scrubber and one alkali scrubber fan to the line.
    # Count full duty at assumed 1.5 kPa and 65% efficiency.
    fan = (5000 + 10_000) / 3600 * 1.5 / 0.65 * 24
    salt_centrifuge = 11 * salt
    return mixing + pressing + membranes + evaporator + dryer + leach + pumps + fan + salt_centrifuge


def _line_electricity(liquid, reagent_scale, salt_scale, extra_salt):
    # The extra dissolved salt displaces some membrane permeate at the same
    # inlet water duty. Preserve the design salt concentration into the MVR.
    permeate = 249.0342 - (102 - 10.7972) - (102 - 10.7972 + 5.073) * (salt_scale - 1)
    return _electricity(
        liquid,
        reagent_scale,
        126.7608 + extra_salt,
        158,
        262.2478 + extra_salt,
        102 * salt_scale,
        permeate,
        10,
        10.7972 * salt_scale,
    )


def _line_inputs():
    # Tonnes per day, on the public 9.922 t/d gross precipitate basis. Keep
    # the W2-1 solids, captured dust return and residual air releases separate.
    precipitate = 9.922
    sludge_carbonate = 0.040
    # Table 3-16 rounds G2-1 to 0.0001 t/d. Use the annual stack and fugitive
    # estimates for unrounded losses. Apply the powder packing factor separately.
    dryer_stack = 0.0045 / 300
    dryer_fugitive = 0.0153 / 300
    powder = precipitate - sludge_carbonate - dryer_stack - dryer_fugitive
    stack_dust = dryer_stack + powder * 0.0001 * 0.99 * 0.01
    fugitive_dust = dryer_fugitive + powder * 0.0001 * 0.01
    dry = precipitate - sludge_carbonate - stack_dust - fugitive_dust
    cobalt_moles = precipitate / _CARBONATE
    metal = cobalt_moles * _CO
    # Test M gives 184 kg dissolved Co and 98 kg residual HCl per m³.
    # Use unreacted metal in the next cycle. Neutralise the acid carried out
    # in the liquor with additional bicarbonate before precipitation.
    liquid = metal / 0.184
    free_acid = liquid * 0.098
    extra = free_acid / _HCL
    extra_salt = extra * _AMMONIUM_CHLORIDE
    salt_scale = 1 + extra_salt / 10.6892
    bicarbonate = 15.817 + extra * _BICARBONATE
    reagent_scale = bicarbonate / 15.817
    # Allow a small amount of the bicarbonate to decompose, including both
    # solution storage tanks. Only the remaining excess needs acid treatment.
    storage = 2 * 0.019053 * reagent_scale / 300
    process = (0.0017 + 0.0017 + 0.0003) * reagent_scale
    decomposed = (process + storage) / _AMMONIA
    bicarbonate_moles = bicarbonate / _BICARBONATE
    vented_carbon = bicarbonate_moles - cobalt_moles
    treatment = (bicarbonate_moles - 2 * cobalt_moles - extra - decomposed) * _HCL
    dissolution = 2 * cobalt_moles * _HCL + free_acid
    # Yingde acid-mist design, with a separate tank allowance from Yueyang.
    # Scale both by active acid. Replenish losses and charge NaOH to scrub them.
    leach_mist = dissolution * 0.629 / (6500 * 0.33)
    tank_mist = (dissolution + treatment) * 0.10335 / ((920 + 1271.49) * 0.30)
    acid = dissolution + treatment + leach_mist + tank_mist
    captured = (leach_mist + 0.85 * tank_mist) * 0.90
    caustic = captured * 39.997 / _HCL
    scrubbed = process * 0.99 * 0.90 + storage * 0.85 * 0.70
    scrubber_acid = scrubbed * 98.079 / (2 * _AMMONIA)

    # Make-up is the loss after recirculation. The chloride solution brings its
    # own water. Do not charge a second hydration allowance for purchased crystals.
    hydraulic_share = (262.2478 + extra_salt) / (749.792 + extra_salt)
    cooling = 288000 * 0.02 / 300 * hydraulic_share
    sprays = (2520 + 45) * 0.10 / 300
    # W2-1 water balance gives 5.073 t/d of the 7.703 t/d combined
    # evaporation in liquor recovery. Scale this part with the salt load.
    evaporation = 10 + (7.703 - 5.073) + 5.073 * salt_scale + cooling + sprays
    retained_water = 0.108 * salt_scale + 0.020
    reaction_water = (vented_carbon + captured / _HCL) * _WATER
    fresh = evaporation + retained_water - acid * 0.70 / 0.30 - caustic - reaction_water
    # Use a water heat capacity for the circulating liquor and two hot washes.
    # No heat recovery or fuel credit for the hydrogen leaving the dissolver.
    preheat = (liquid * (90 - 20) + (40 + 118) * (50 - 20)) * 0.004184
    # Useful heat from the midpoint of the flash-dryer fuel range. The ten
    # tonnes include final removal of 0.5 t otherwise sent to the oxide kiln.
    drying = 10 * 6.75 * 0.90
    membrane_waste = 0.25 / 300 * hydraulic_share
    demands = [
        _supply("Cobalt, at plant", "GLO", metal),
        _supply("Hydrochloric acid, 30% in H2O, at plant", "RER", acid),
        _supply("Ammonium bicarbonate, at plant", "RER", bicarbonate),
        _supply("Sulphuric acid, liquid, at plant", "RER", scrubber_acid),
        _supply("Sodium hydroxide, 50% in H2O, membrane cell, at plant", "RER", caustic),
        _supply("Water, deionised, water balance according to MoeK 2013, at plant", "CN", fresh),
        _supply(
            "Electricity, medium voltage, at grid",
            "CN",
            _line_electricity(liquid, reagent_scale, salt_scale, extra_salt) / 1000,
            "kilowatt hour",
        ),
        _supply("Heat, natural gas, at industrial furnace 1MW", "CH", drying + preheat, "megajoule"),
        _supply(
            "Disposal, hazardous waste, 25% water, to hazardous waste incineration",
            "CH",
            0.003 * reagent_scale + membrane_waste,
        ),
        _air("Water", evaporation / 1000, unit="cubic meter"),
        _air("Hydrogen", cobalt_moles * _HYDROGEN, _STACK),
        _air("Carbon dioxide, fossil", vented_carbon * _CO2, _STACK),
        _air("Ammonia", process * 0.99 * 0.10 + storage * 0.85 * 0.30, _STACK),
        _air("Ammonia", process * 0.01 + storage * 0.15, _FUGITIVE),
        _air("Hydrochloric acid", (leach_mist + tank_mist * 0.85) * 0.10, _STACK),
        _air("Hydrochloric acid", tank_mist * 0.15, _FUGITIVE),
    ]
    for dust, compartment in ((stack_dust, _STACK), (fugitive_dust, _FUGITIVE)):
        # PM describes the whole aerosol. The metal flow describes its cobalt content.
        demands.append(_air("Particulate Matter, < 2.5 um", dust, compartment))
        demands.append(_air("Cobalt II", dust * _CO / _CARBONATE, compartment))
    return [{**e, "amount": e["amount"] / dry} for e in demands]


def reviewed_cobalt_carbonate():
    """Return the integrated precursor, salt recovery, dry finishing and delivery model."""
    bag = (0.111 + 0.044) / 25
    return {
        "name": "Cobalt carbonate, anhydrous, from primary metal via chloride liquor, delivered",
        "reference product": "cobalt carbonate, dry",
        "unit": "kilogram",
        "location": "RER",
        "inputs": [
            *_line_inputs(),
            _supply("Packaging film, LDPE, at plant", "RER", bag),
            _supply("Chemical plant, organics", "RER", 1 / (50_000_000 * 25), "unit"),
            _supply("Transport, freight, lorry, 32t-40t gross weight, fleet average", "RER", 1 + bag, "ton kilometer"),
            _supply("Transport, transoceanic container ship", "OCE", 18 * (1 + bag), "ton kilometer"),
        ],
        "rationale": _RATIONALE,
        "evidence": list(_EVIDENCE),
    }


def reviewed_acetate_carbonate():
    """Return the scoped carbonate purchase, leaving all other carbonate supplies unapproved."""
    recipe = reviewed_cobalt_carbonate()
    return {
        "target": {"recipe_ref": CARBONATE},
        "recipe": recipe,
        "factor": 1,
        "reason": (
            "CLIC 3827 buys 0.6926935857908768 kg of anhydrous cobalt carbonate for the baseline cobalt acetate "
            "reaction. Keep its amount, the separate CO2 release during acetate synthesis and both linked supply "
            "scenarios independent. Use the delivered dry carbonate helper at medium confidence only for this "
            "purchase. The model covers primary metal, chloride solution, precipitation, liquor recovery, final "
            "drying, packing and delivery. The exact producer and allocation are unknown. This is not a general "
            "sulfate substitution. In the EF 3.1 comparison of five positive inputs, this change alone lowers "
            "climate by 49%, minerals and water by about 98% and raises ozone depletion by 70%. Review the "
            "cobalt and hydrochloric acid backgrounds before using these scores."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC 3827, publication 6028, index 2)",
            "https://zenodo.org/records/12724733/files/bat4everDB.xlsx "
            "(0.Precursors A189, B189 and I189, carbonate and carbonic acid on a common molar basis)",
            *_EVIDENCE[:4],
            _EVIDENCE[-1],
        ],
    }


def reviewed_carbonate_finishing():
    """Return paired CLIC quantities and the shared on-site service per kg of recovered dry salts."""
    # Preserve the relative cobalt purchases in Dai Table 5, using the hydrates
    # in the report and the anhydrous products in BAT4EVER. Model the routes
    # separately. Their tonnage split is a sensitivity, not a plant measurement.
    chloride = (7945 / 237.93) / (7945 / 237.93 + 7105 / 281.10)
    sulfate = 1 - chloride
    gross = 9.922
    stack = 0.0045 / 300
    fugitive = 0.0153 / 300
    dry = gross - 0.040 - stack - fugitive
    cobalt = gross * _CO / _CARBONATE
    edta = 0.0035 * cobalt

    # The chloride design uses 2.40 mol bicarbonate per mol of cobalt.
    # The sulfate seed and growth feeds include 2.49 and 2.87 mol/mol. Use the
    # industrial allowance for both. All unprecipitated carbon leaves as CO2.
    feed = 15.817
    process = 0.0017 + 0.0017 + 0.0003
    storage = 2 * 0.019053 / 300
    decomposed = (process + storage) / _AMMONIA
    excess = feed / _BICARBONATE - 2 * gross / _CARBONATE - decomposed
    carbon = feed / _BICARBONATE - gross / _CARBONATE
    # Neutralise excess bicarbonate with the acid matching each salt.
    # Alkali only scrubs acid tank mist. The site's hydroxide line and
    # oxide calciner are separate operations outside the carbonate gate.
    hcl = chloride * excess * _HCL
    mist = hcl * 0.10335 / ((920 + 1271.49) * 0.30)
    captured = mist * 0.85 * 0.90
    caustic = captured * 39.997 / _HCL
    ammonia = process * 0.99 * 0.90 + storage * 0.85 * 0.70
    sulfuric = (sulfate * excess + ammonia / _AMMONIA) * 98.079 / 2
    recovered = feed / _BICARBONATE - decomposed
    nacl = captured * 58.443 / _HCL
    nh4cl = chloride * recovered * _AMMONIUM_CHLORIDE
    ammonium_sulfate = (sulfate * recovered + ammonia / _AMMONIA) * 132.139 / 2
    salts = nh4cl + ammonium_sulfate + nacl

    # Daily hydraulic duty. Apply the Yueyang chloride balance and Guizhou
    # sulfate wash ratio, 30% moisture and 210 g/L bicarbonate separately.
    # For the sulfate liquor use 120 g Co/L and a water-equivalent volume.
    sulfate_feed = cobalt / 0.120 + feed / 0.210
    sulfate_cake = (gross - 0.040) / 0.70
    slurry = chloride * 126.7608 + sulfate * sulfate_feed
    wash = chloride * 158 + sulfate * 15 * cobalt
    water_to_dry = chloride * 10 + sulfate * sulfate_cake * 0.30
    liquor = chloride * 262.2478 + sulfate * (sulfate_feed + 15 * cobalt - sulfate_cake)
    # Feed the evaporator with concentrate only. Use a separate 13% feed
    # for ammonium sulfate. Condensate and membrane permeate return internally.
    concentrate = (nh4cl + nacl) * 102 / 10.6892 + ammonium_sulfate / 0.13
    salt_water = salts * 0.108 / 10.6892
    vapor = concentrate - salts - salt_water
    permeate = liquor - concentrate
    share = liquor / (749.792 - 262.2478 + liquor)
    cooling = 288000 * 0.02 / 300 * share
    evaporation = water_to_dry + vapor * 5.073 / (102 - 10.7972) + cooling + (2520 + 45) * 0.10 / 300
    made = (carbon + captured / _HCL) * _WATER
    fresh = evaporation + salt_water + 0.020 - (hcl + mist) * 0.70 / 0.30 - caustic - made
    power = _electricity(0, 1, slurry, wash, liquor, concentrate, permeate, water_to_dry, salts)
    # CLIC owns all utilities, both precursor purchases, bicarbonate, EDTA
    # and 32% caustic solution. The existing caustic mapping takes active kg.
    amounts = {
        1: power / 1000 / dry,
        2: water_to_dry * 6.75 * 0.90 / dry,
        3: (slurry + wash) * (50 - 20) * 0.004184 / dry,
        4: chloride * cobalt / (58.9331 / 129.8331) / dry,
        5: sulfate * cobalt / (58.9331 / 154.99) / dry,
        6: caustic / 0.32 / dry,
        7: feed / dry,
        8: edta / dry,
        9: -salts / dry,
        10: fresh / 1000 / dry,
    }
    # The helper supplies the missing acids, plant and residual treatment
    # and records the releases. No allocation or credit for recovered salts.
    inputs = [
        _supply("Hydrochloric acid, 30% in H2O, at plant", "RER", hcl + mist),
        _supply("Sulphuric acid, liquid, at plant", "RER", sulfuric),
        _supply("Chemical plant, organics", "RER", dry / (50_000_000 * 25), "unit"),
        _supply(
            "Disposal, hazardous waste, 25% water, to hazardous waste incineration",
            "CH",
            (0.003 + 0.25 / 300 * share + edta) / 0.75,
        ),
        _air("Water", evaporation / 1000, unit="cubic meter"),
        _air("Carbon dioxide, fossil", carbon * _CO2, _STACK),
        _air("Ammonia", process * 0.99 * 0.10 + storage * 0.85 * 0.30, _STACK),
        _air("Ammonia", process * 0.01 + storage * 0.15, _FUGITIVE),
        _air("Hydrochloric acid", mist * 0.85 * 0.10, _STACK),
        _air("Hydrochloric acid", mist * 0.15, _FUGITIVE),
    ]
    for dust, compartment in ((stack, _STACK), (fugitive, _FUGITIVE)):
        inputs.append(_air("Particulate Matter, < 2.5 um", dust, compartment))
        inputs.append(_air("Cobalt II", dust * _CO / _CARBONATE, compartment))
    return amounts, {
        "name": "Ammonium salt recovery and emissions from dry cobalt carbonate finishing, on site",
        "reference product": "cobalt carbonate finishing, per kg of dry salts recovered",
        "unit": "kilogram",
        "location": "GLO",
        "inputs": [{**e, "amount": e["amount"] / salts} for e in inputs],
        "rationale": (
            "Only for the paired BAT4EVER carbonate balances. Per kg of recovered salts, add acids for the "
            "chloride and sulfate liquors, gas scrubbing, plant, residual treatment and process releases. "
            "CLIC carries the salts entering precipitation, reagents, power, heat and net water. Return water "
            "and send cobalt solids for recovery without credit. Allocate the full load to dry carbonate. "
            "Exclude oxide calcination, packaging and freight. The feed split, shared equipment, assumed "
            "capture of EDTA with impurities, dust size and water recovery are design proxies."
        ),
        "evidence": [
            "https://zenodo.org/records/12724733 (BAT4EVER 0.Co rows 208–248 and 266–306, product and linked inputs)",
            "https://greet.anl.gov/files/update_cobalt (section 2.3.2 and Table 5, two hydrate feeds and oxide proxy)",
            "https://zjjcmspublic.oss-cn-hangzhou-zwynet-d01-a.internet.cloud.zj.gov.cn/"
            "jcms_files/jcms1/web3060/site/attach/0/48bd1776d29d4d41bef6307a2735fe9d.pdf#page=87 "
            "(Quzhou, printed pp. 82–83, separate carbonate, oxyhydroxide and calcination operations)",
            "https://sthj.guizhou.gov.cn/zwgk/zdlyxx/hjpj/jsxmspqgs/202207/P020221027382505774032.pdf#page=111 "
            "(Guizhou, sulfate precipitation, liquor treatment, wash return, Table 3.2-3 and sulfate evaporation)",
            "https://jxhg.ijournals.cn/jxhgen/article/pdf/201804080245#page=2 "
            "(sulfate feed concentration, crystal growth, bicarbonate and recovery of ammonium sulfate)",
            "https://patents.google.com/patent/CN105776705A/en (Example 2, sulfate concentration into evaporation)",
            *_EVIDENCE[3:20],
            "UVEK 2025 active acids, generic chemical plant (50,000 t/y, 25 years) and wet hazardous residues.",
        ],
    }
