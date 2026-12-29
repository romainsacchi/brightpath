"""Public scandium oxide supply for the two SHIFT6m camera inventories."""

from urllib.parse import quote

if __package__:
    from scripts.clic_chemical_utilities import PLANT_EVIDENCE, UTILITY_EVIDENCE, material, plant_units, release
    from scripts.review_clic_p507 import EXTRACTANT, _LUOYANG, _STEAM_HEAT
else:
    from clic_chemical_utilities import PLANT_EVIDENCE, UTILITY_EVIDENCE, material, plant_units, release
    from review_clic_p507 import EXTRACTANT, _LUOYANG, _STEAM_HEAT

SCANDIUM = "clic-shift6m-scandium-oxide"
_RULE = "bp-51812dbeaeebfa05"
_WANG = "https://ars.els-cdn.com/content/image/1-s2.0-S0959652620325117-mmc1.pdf"
_TAOJIANG = "https://sthjt.hunan.gov.cn/uploadfiles/201502/20150202114705126.pdf"
_REUSE = "https://dnr.sc.gov.cn/scdnr/sczrzf/2024/12/6/d59b1d21470647938772fce90ca213c4/files/" + quote(
    "四川省自然资源厅等7部门联合发文关于全面推进绿色矿山建设的通知.pdf"
)
_POWER = "Electricity, medium voltage, at grid"
_HEAT = "Heat, hard coal, at cogen, allocation exergy"
_WATER = "Tap water, water balance according to MoeK 2013, at user"
_LIQUOR = 1.22 / (1 + 1.22)  # Table S9, scandium in the liquor, niobium in the cake.


def _beneficiation():
    # Wang 2019 Fig. 3. Ore, water, flotation agents and dust in 10,000 tonnes.
    # The 71.81 gravity bypass only rejoins 27.46 after the niobium split.
    # In order: incoming ore, ore retained for both smelting products, kWh,
    # GJ, gross water, silicate or flotation aid, collector, frother, dust.
    final = 71.81 + 27.46
    stages = (
        (386.18, final, 3567960, 0, 820.82, 0, 0, 0, 0),
        (386.18, final, 9199080, 393164.4, 869.40, 1.16, 0.39, 0, 8.5e-5),
        (380.54, final, 1283040, 1042164.49, 121.96, 1.50, 0.26, 0, 2.2e-4),
        (365.81, final, 1306800, 1378549.61, 646.30, 0.37, 0.22, 0, 0),
        (170.94, final, 1801800, 0, 449.58, 0, 0, 0, 0),
        (170.94, final, 526680, 0, 97.66, 0, 0.05, 0.03, 7.4e-5),
        (166.05, final, 1073160, 2821860.8, 70.84, 0.55, 0.10, 0, 6.1e-4),
        (126.16, final, 217800, 0, 1069.2, 0, 0, 0, 0),
        (54.35, 27.46, 356400, 0, 18.79, 0, 0.01, 0.01, 1.9e-5),
        (53.12, 27.46, 356400, 1477154.9, 67.05, 0.19, 0.07, 0, 3.2e-4),
        (32.24, 27.46, 586080, 338093.49, 67.34, 0.13, 0.064, 0.006, 7.3e-5),
        (final, final, 930748.07, 0, 214.12, 0, 0, 0, 0),
        (final, final, 43560, 0, 0, 0, 0, 0, 5.5e-4),
    )
    # Table S4 gives 64,363.33 kg of tailings per kg of oxide against
    # 3,861,800 t/y. Use the resulting design output of 60 t/y.
    kg = 10_000_000 / 60_000

    def joint(i):
        return sum(row[i] for row in stages)

    def shared(i):
        return sum(row[i] * row[1] / row[0] for row in stages) * _LIQUOR

    def split(amount, i):
        return amount * shared(i) / joint(i)

    # Retain the oxide paper's totals. Distribute steam and flotation
    # purchases by the earlier stage demands, not the earlier totals.
    return {
        "power": shared(2) / 60_000,
        "smelting_power": 871.78 - joint(2) / 60_000,
        "heat": split(60_500, 3),
        "circulation": shared(4) * kg,
        "smelting_water": 753955.18 - joint(4) * kg,
        "silicate": split(650.01, 5),
        "collector": split(388.02, 6),
        "frother": split(7.67, 7),
        "dust": shared(8) * kg,
        "niobium_share": 27.46 / 32.24 * _LIQUOR,
        "tailings": 63.28 * kg * _LIQUOR,
        "concentrate": 35.99 * kg * _LIQUOR,
    }


def _tributyl_phosphate(kg):
    # Luoyang Tables 3-11, 3-21, 3-29 and Figure 3-12. The diagram shows
    # 160 kg soda/batch and 3.4 kg unreacted. Use the matched batch for
    # both soda and CO2 as annual procurement understates the carbon input.
    line = kg / 20_000
    site = kg / 60_000
    batch = kg / 736
    ground = ("air", "urban air close to ground")
    return [
        material("1-butanol, propylene hydroformylation, at plant", 18225.6 * line),
        material("Phosphoryl chloride, at plant", 12228.3 * line),
        material("Soda, powder, at plant", 160 * batch),
        material("Treatment, sewage, to wastewater treatment, class 1", 34735.4 * line / 1000, "CH", "cubic meter"),
        material(
            "Disposal, hazardous waste, 25% water, to hazardous waste incineration",
            2.1 * batch + (3518 + 178) * site,
            "CH",
        ),
        release("Carbon dioxide, fossil", 64.9 * batch),
        release("Hydrochloric acid", 1.1962 * line),
        release("Hydrochloric acid", 0.9776 * line, ground),
        release("NMVOC, non-methane volatile organic compounds", 1.7120 * line),
        release("NMVOC, non-methane volatile organic compounds", 2.9708 * line, ground),
    ]


def reviewed_scandium_oxide():
    """Supply one kg of delivered high-purity oxide from previously discarded rare-earth tailings."""
    b = _beneficiation()
    # Wang 2020, S4. Only literature and patent inputs and the product balance.
    # Give the entire precipitation and calcination stages to the oxide.
    oxalic = 50.17
    tbp = 6.5 * _LIQUOR
    p507 = 5.33 * _LIQUOR
    kerosene = 6.5 * _LIQUOR
    acid = 1767.83 * 0.93 * _LIQUOR
    hcl = 77.06 * 0.36 * _LIQUOR
    soda = 19.83 * _LIQUOR
    peroxide = 21.5 * _LIQUOR
    # Keep the circulating beneficiation water inside the plant. Only the
    # finishing water and the moisture of the pressed solids enter treatment.
    finishing = b["smelting_water"] * _LIQUOR
    intake = b["circulation"] * 0.10 + finishing
    effluent = (finishing + b["concentrate"] * 0.25 / 0.75) / 1000
    power = b["power"] + b["smelting_power"] * _LIQUOR + effluent * (0.9 - 0.028)

    # Taojiang 5 t/y line, 98% sulfuric and 36% hydrochloric acid. Scale
    # controlled plus diffuse mist by acid purchases, not by oxide output.
    acid_mist = acid * (0.020 + 0.040 + 0.002) / (22.80 * 0.98)
    hcl_mist = hcl * (0.004 + 0.010 + 0.002) / (85.80 * 0.36)
    # Engineering case: settle sulfate as anhydrous CaSO4 and surplus
    # oxalate as CaC2O4. Attribute one CaO per mole and allow the added
    # caustic to neutralise part of the HCl. Do not credit recovered salts.
    sulfate = (acid - acid_mist) / 98.079
    excess = oxalic / 90.034 - 3 / 137.91
    chloride = ((hcl - hcl_mist) / 36.461 - soda / 39.997) / 2
    lime = (sulfate + excess + chloride) * 56.077
    residue = b["concentrate"] - 1 + sulfate * 136.14 + excess * 128.10
    # Sacrificial organic makeup, sent to oil treatment after separation.
    oil = kerosene + tbp + p507

    # Add the TBP line's share of the plant utilities once. Steam is
    # line-specific, while electricity and water cover the entire site.
    power += 5960.52 * 10 * tbp / 60_000
    heat = b["heat"] + 65 * 330 * _STEAM_HEAT * tbp / 20_000
    intake += 64581 * tbp / 60_000

    return {
        "name": "Scandium oxide, from rare-earth tailings at Bayan Obo, delivered",
        "reference product": "scandium oxide",
        "unit": "kilogram",
        "location": "CN",
        "inputs": [
            material(_POWER, power, "CN", "kilowatt hour"),
            material(_HEAT, heat, "CN", "megajoule"),
            material(_WATER, intake, "CN"),
            material("Sodium silicate, furnace process, pieces, at plant", b["silicate"]),
            material("Phthalic anhydride, at plant", b["collector"]),
            material("Ethoxylated alcohols (AE3), petrochemical, at plant", b["frother"]),
            material("Ammonium chloride, at plant", 5.33 * b["niobium_share"], "GLO"),
            material("Carboxymethyl cellulose, powder, at plant", 2.17 * b["niobium_share"]),
            material("Sulphuric acid, liquid, at plant", acid),
            material("Hydrochloric acid, 30% in H2O, at plant", hcl),
            material("Sodium hydroxide, 50% in H2O, membrane cell, at plant", soda),
            material("Hydrogen peroxide, 50% in H2O, at plant", peroxide),
            material("Kerosene, at refinery", kerosene),
            {"recipe": EXTRACTANT, "amount": p507},
            {"recipe": "clic-rare-earth-oxalic-acid", "amount": oxalic},
            material("Chemical plant, organics", plant_units(60) * _LIQUOR, unit="unit"),
            material("Disposal, non-sulfidic tailings, off-site", b["tailings"], "GLO"),
            material("Quicklime, milled, loose, at plant", lime, "CH"),
            material("Process-specific burdens, residual material landfill", residue, "CH"),
            material("Residual material landfill facility", residue / 480_000_000, "CH", "unit"),
            material("Disposal, used mineral oil, 10% water, to hazardous waste incineration", oil / 0.9, "CH"),
            material("Treatment, sewage, unpolluted, to wastewater treatment, class 3", effluent, "CH", "cubic meter"),
            release("Water", effluent, ("water", "surface water"), "cubic meter"),
            release("Particulate Matter, > 2.5 um and < 10um", b["dust"]),
            release("Sulfuric acid", acid_mist, ("air",)),
            release("Hydrochloric acid", hcl_mist, ("air",)),
            # One mole of oxide releases six CO2. The oxalate here comes from sugar.
            release("Carbon dioxide, non-fossil", 6 * 44.01 / 137.91),
            material("Transport, freight, rail", 30181.95 / 43.89 / 1000, unit="ton kilometer"),
            material("Transport, freight, lorry, 32t-40t gross weight, fleet average", 0.174, unit="ton kilometer"),
            *_tributyl_phosphate(tbp),
        ],
        "rationale": (
            "Only the two SHIFT6m cameras. Supply 1 kg of at least 99.9% scandium oxide. Start at existing "
            "Bayan Obo tailings with no original mining burden. Allocate separation by retained ore mass, "
            "including the gravity bypass. Scale steam and flotation agents to the oxide study totals. "
            "Allocate 1.22 of 2.22 parts through purification to the scandium liquor. Charge final precipitation "
            "and calcination entirely to scandium. Include chemical plant infrastructure and Chinese grid and "
            "coal heat. Reuse 90% of mineral processing water. Model the collector and flotation aids with the "
            "study's chemical proxies and use an ethoxylated alcohol for the foamer. Use 93% sulfuric and "
            "36% hydrochloric acid, active peroxide, caustic and oxalic acid, and commercial P507. Include "
            "tributyl phosphate manufacture from fresh butanol, phosphoryl chloride and soda ash on the "
            "Luoyang line, with its utilities, residues, controlled and diffuse emissions. No coproduct credits. "
            "Include mineral tailings storage, lime treatment, effluent handling, residue containment, oil "
            "incineration, dust, acid mist and calcination CO2. Assume domestic rail and road delivery. "
            "Plant output, actual reagent grades, reuse, utility split, waste destinations and freight are "
            "uncertain. The calculation excludes site-specific metal and radionuclide releases, detailed "
            "effluent chemistry and additional process off-gases. It is unsuitable for estimating local releases."
        ),
        "evidence": [
            _WANG + "#page=4 (Wang et al. 2020, Table S4, literature and patent inputs and joint outputs only)",
            _WANG + "#page=11 (Table S9, sequential mass allocation, liquor and filter cake)",
            "https://aloki.hu/pdf/1702_43434359.pdf#page=7 (Wang et al. 2019, pp. 4347–4349, annual ore splits, stage inputs, returned water and dust in Figure 3)",
            "https://patents.google.com/patent/CN104096633A/en (Song et al., Examples 18 and 19, combined gravity and niobium tailings and magnetic separation)",
            "https://patents.google.com/patent/CN104975192A/en (Li et al., Example 1, filter cake moisture, sulfuric acid strength, two-stage leach and extraction)",
            _REUSE
            + "#page=18 (Sichuan green mine scoring guidance, 90% recirculation benchmark for metallurgical beneficiation)",
            _TAOJIANG + "#page=23 (Taojiang Ruilong, 5 t/year design, section 3.7, scandium oxalate calcination)",
            _TAOJIANG
            + "#page=29 (Tables 3.11-1 and 3.11-2, acid mist controls, lime treatment and separate brine management)",
            "https://www.mee.gov.cn/gkml/hbb/bgth/201404/W020140418578648367420.pdf#page=19 (Chinese rare-earth metallurgy guidance, sections 3.2.2.4–3.2.3, oil capture, lime neutralisation and storage)",
            _LUOYANG + "#page=68 (Luoyang Sannuo, Table 3-11, TBP feeds and site utilities, Figure 3-1, steam)",
            _LUOYANG + "#page=131 (Figure 3-12, 736 kg batch, carbonate, CO2 and still residue)",
            _LUOYANG + "#page=200 (Tables 3-29 to 3-35, stack DA002, fugitives, condensate and site sludges)",
            "https://xxgk.mot.gov.cn/2020/jigou/zhghs/202006/t20200630_3321335.html (China Ministry of Transport, 2019 rail tonne-km and tonnes, road haul)",
            *PLANT_EVIDENCE,
            UTILITY_EVIDENCE[3],
            "UVEK 2025, active reagent references, Swiss hydraulic service and residual landfill capacity.",
        ],
    }


def reviewed_scandium_endpoint():
    """Return the reviewed target. Buyer and exchange checks live in the quality ledger."""
    recipe = reviewed_scandium_oxide()
    return _RULE, {
        "target": {"recipe_ref": SCANDIUM},
        "factor": 1,
        "reason": (
            "Supply delivered high-purity scandium oxide from rare-earth tailings for the two reviewed camera "
            "purchases. Keep the prepared mass. Lithium manganese oxide cannot supply scandium."
        ),
        "evidence": recipe["evidence"][:3],
        "recipe": recipe,
    }
