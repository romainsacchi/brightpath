"""Delivered nuclear-grade zirconium sponge for the CLIC M5 alloy purchase."""

from urllib.parse import quote

if __package__:
    from scripts.clic_chemical_utilities import PLANT_EVIDENCE, UTILITY_EVIDENCE, material, plant_units, release
    from scripts.review_clic_landfill import rigid_cell_inputs
else:
    from clic_chemical_utilities import PLANT_EVIDENCE, UTILITY_EVIDENCE, material, plant_units, release
    from review_clic_landfill import rigid_cell_inputs

SPONGE = "clic-m5-nuclear-zirconium-sponge"
_JINZHOU = (
    "https://sthj.ln.gov.cn/sthj/zfxxgk/fdzdgknr/xzxkxxgk/czzj/hbzxzjxm/2025082711090271821/2025082711083845832.pdf"
)
_TONGSHENG = (
    "https://public.xinmi.gov.cn/attachment/"
    + quote("郑州同盛新材料股份有限公司年产3000吨纳米氧化锆粉体建设项目.pdf")
    + "?luc0AFZ9weqSIgQhgqDWtgrnlPbBfSLIG_uLYtKzZV_-C1H4YodRdrTqAAlo0vNiZK4XeG7NF_CRzXLKq3ipoa7OE8KAZn0W="
)
_POWER = "Electricity, medium voltage, at grid"
_WATER = "Tap water, water balance according to MoeK 2013, at user"
_CARBON = "clic-virgin-granular-hard-coal-activated-carbon-plant"
_ROAD = "Transport, freight, lorry, fleet average"
_RIVER = ("water", "surface water")


def _sponge_inputs():
    # Jinzhou Tables 3.2-1 to 10, tonnes/year. Allocate joint stages by
    # contained metal across both metals and grades. Exclude the separate
    # hafnium chloride and reduction lines from the zirconium-only charges.
    zr = 1999.6 + 73.974
    hf = 120.280 + 0.666
    product = 1999.6 / 2000
    joint = product / (zr + hf)
    line = product / zr

    # Buy Hf-bearing fused feed before wet grinding. Tongsheng Tables 6–7
    # and furnace balance. Split by relative sales values for monoclinic
    # zirconia and captured silica. Retain full line power as a proxy.
    oxide = 2800 * joint
    fusion = oxide / (3009.02 + 1467.96 * 2200 / 30000)
    sand = 600 * joint + 4484.38 * fusion
    coke = (274.032 + 116.743) * joint + 276.538 * line
    chlorine = ((3237.914 + 937.946) * joint + 3267.527 * line) * 0.996

    # Return excess metal first. Divert the molten zirconium-line salt to
    # electrolysis instead of sale. Scale Pangang section 2.6 by Mg in the
    # salt. Both products stay on site, so charge the FULL cell electricity.
    loop = 4331.061 * line * (24.305 / 95.205) / (20571.43 + 1714.29)
    recovered = 20571.43 * loop
    magnesium = (1166.366 - 55.311) * line - recovered
    chlorine -= 59600 * loop
    cell_power = recovered * 10 * (24548.85 + 26618.16 + 26664.22) / (21246.62 + 22260.07 + 22855.18)

    # Pangang Tables 2.4-4 and section 2.6 for bath and gas drying.
    # Zunyi for lining, cooling and the gas wash (56,000 t/y of chlorine).
    gas = 59600 * loop / 56000
    cooling = 9 * 365 * gas / 1000
    wash = ((6.65 - 0.33) * 80 / 70.90 + (10.64 - 0.53) * 40 / 36.46) * gas
    lining = 100 * gas

    # Jinzhou Fig. 3-2. The table's fresh intake omits the inlet to the
    # demineraliser. Count it once, treating the reject with cooling purge.
    # Distillate, compressor condensate and scrubber make-up circulate on site.
    effluent = (36000 + 255.306) * joint / 1000
    water = (50400 + 1702.041 + 8154.937) * joint + 224.22 * fusion
    vapour = (14400 + 3844.429 + 6.269) * joint + 224.22 * fusion
    # Only the water wash goes off site. Section 7.2 gives 20% capture
    # of HCl there. The separate caustic wash is already in the site inputs.
    acid = (22.967 + 1.50 + 0.604) * 0.20 * joint
    neutraliser = acid * 40 / 36.46
    liquor = 48.923 * joint
    salt = acid * 58.44 / 36.46
    residue = (246.090 + 505.614 + 7.012) * joint + salt
    power = (
        26480.3 * joint + 10000 * fusion + cell_power + effluent * (0.9 - 0.028) + 0.046 * (liquor + 2 * neutraliser)
    )

    # One 100 kg drum with liner. Keep shipment mass separate from the
    # net amount delivered to the alloy maker.
    drum = 5 / 100
    liner = 0.45 / 100
    shipment = 1 + drum + liner
    carbon = 4 * 0.120 * joint
    spent = (4 * 0.147 + 0.05 + 0.05 + 0.02) * joint
    feed = sand + 300 * fusion + oxide + coke + chlorine / 0.996 + magnesium
    feed += (50 + 50 + 371.971 + 1500 + 1500 + 30 + 48 + 9533.249 + 500 + 2 + 0.2 + 1) * joint
    feed += (60 + 160 + 60 + 75.9 + 2570) * loop + lining + wash / 0.32 + carbon + drum + liner
    waste = liquor + spent + 0.1 * joint + lining
    yield from (
        material("Zircon, 50% zirconium, at plant", sand, "AU"),
        material("Graphite, at plant", 300 * fusion),
        material("Petroleum coke, at refinery", coke),
        material("Chlorine, liquid, production mix, at plant", chlorine),
        material("Magnesium, at plant", magnesium),
        material("Sodium chloride, powder, at plant", 50 * joint + 60 * loop),
        material("Potassium chloride, as K2O, at regional storehouse", 50 * 0.60 * joint),
        {"recipe": "clic-caustic-soda-96-percent-flakes", "amount": 371.971 * 0.99 / 0.96 * joint},
        material("Hydrochloric acid, 30% in H2O, at plant", 1500 * 0.35 * joint),
        material("Sulphuric acid, liquid, at plant", (1500 * joint + 2570 * loop) * 0.98),
        material("xx 4-methyl-2-pentanone, at plant", 30 * joint),
        material("Ammonium thiocyanate, at plant", 48 * joint, "GLO"),
        material("Ammonia, liquid, at regional storehouse", 9533.249 * 0.25 * joint),
        material("Argon, liquid, at plant", 500 * joint),
        material("Lubricating oil, at plant", 2 * joint),
        material("Chromium steel 18/8, at plant", 0.2 * joint),
        material("Cationic resin, at plant", 0.5 * joint, "CH"),
        material("Anionic resin, at plant", 0.5 * joint, "CH"),
        material("Fluorspar, 97%, at plant", 160 * loop / 0.97, "GLO"),
        material("Calcium chloride, CaCl2, at plant", 60 * loop),
        {"recipe": "clic-araxa-furnace-graphite-electrode", "amount": 75.9 * loop},
        material("Refractory, basic, packed, at plant", lining, "DE"),
        material("Sodium hydroxide, 50% in H2O, production mix, at plant", wash + neutraliser),
        material(
            "Chemical plant, organics",
            plant_units(zr + hf) * product + plant_units(3009.02) * 3009.02 * fusion,
            unit="unit",
        ),
        material(_POWER, power, "CN", "kilowatt hour"),
        material(_WATER, water, "CN"),
        material("Treatment, sewage, unpolluted, to wastewater treatment, class 3", effluent, "CH", "cubic meter"),
        {"recipe": _CARBON, "amount": carbon},
        material("Disposal, hazardous waste, 25% water, to hazardous waste incineration", spent, "CH"),
        material("Disposal, used mineral oil, 10% water, to hazardous waste incineration", 0.1 * joint / 0.9, "CH"),
        material("Process-specific burdens, residual material landfill", lining, "CH"),
        material("Residual material landfill facility", lining / 480_000_000, "CH", "unit"),
        material("Steel sheet, zinc-coated, recycling share 2000 (37% Rec.)", drum, "CH"),
        material("Deep drawing, steel, 10000 kN press, automode operation", drum),
        material("Polyethylene, LDPE, granulate, at plant", liner / 0.976),
        material("Extrusion, plastic film", liner / 0.976),
        material(_ROAD, feed * 73950.2 / 403.4 / 1000 + waste * 0.05, unit="ton kilometer"),
        material(
            "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
            shipment,
            unit="ton kilometer",
        ),
        material("Transport, transoceanic container ship", 18 * shipment, "OCE", "ton kilometer"),
        release("Heat, waste", power * 3.6, unit="megajoule"),
        release("Water, river", cooling, ("natural resource", "in water"), "cubic meter"),
        release("Water", vapour / 1000 + cooling, ("air",), "cubic meter"),
        release("Water", effluent, _RIVER, "cubic meter"),
        release("COD, Chemical Oxygen Demand", 0.050 * effluent, _RIVER),
        release("Chloride", 9.855 * joint, _RIVER),
        release("Carbon dioxide, fossil", 2008.71662 * joint + 300 * fusion * 44.01 / 12.01),
        release("Carbon monoxide, fossil", 257.6195 * joint),
        release("Particulate Matter, > 2.5 um and < 10um", 0.002 * joint + 7.4 * fusion),
        release("Particulate Matter, > 2.5 um and < 10um", 0.071 * joint, ("air",)),
    )
    # Stack plus diffuse design releases in t/year (Tables 5.2-49 to 51).
    for name, stack, diffuse in (
        ("Zirconium", 0.2133, 0.235),
        ("Arsenic ion", 3.3e-7, 3.36e-7),
        ("Lead II", 1.44e-6, 1.4e-6),
        ("Mercury II", 1.07e-8, 2e-9),
        ("Chlorine", 0.311, 0.0188),
        ("Hydrochloric acid", 0.224, 0.063),
        ("Sulfuric acid", 0.379, 0.118),
        ("Ammonia", 0.09, 0.05),
        ("NMVOC, non-methane volatile organic compounds", 0.027, 0.015),
    ):
        yield release(name, stack * joint)
        yield release(name, diffuse * joint, ("air",))
    yield release("Chlorine", 0.33 * gas)
    yield release("Hydrochloric acid", 0.53 * gas)
    yield release("Chlorine", 0.14 * gas, ("air",))
    yield release("Hydrochloric acid", 0.22 * gas, ("air",))
    for item in rigid_cell_inputs():
        yield {**item, "amount": residue * item["amount"]}


def reviewed_zirconium_sponge():
    """Supply one delivered kg with an internal magnesium and chlorine return."""
    inputs = {}
    for row in _sponge_inputs():
        key = (
            row.get("name", row.get("recipe")),
            row.get("location"),
            tuple(row.get("categories", ())),
            row.get("unit"),
        )
        inputs.setdefault(key, {**row, "amount": 0})["amount"] += row["amount"]
    return {
        "name": "Zirconium sponge, nuclear grade, with salt recovery, delivered for M5 cladding",
        "reference product": "nuclear-grade zirconium sponge for M5 cladding",
        "location": "CN",
        "unit": "kilogram",
        "inputs": list(inputs.values()),
        "rationale": (
            "For the CLIC M5 alloy only. Use Chinese production and delivery to Europe as a proxy. Include "
            "zircon mining, electric fusion with saleable silica, chlorination, solvent extraction of hafnium, "
            "calcination, second chlorination, magnesium reduction, vacuum distillation, grading and packed "
            "delivery. Use Jinzhou’s HZr-01 design, with at most 80 ppm hafnium. Allocate fusion by value and "
            "shared metal stages by contained metal, including off-grade output. Charge the zirconium line "
            "separately. Give no credit for recovered silicon tetrachloride, ammonium salts or cell residues. "
            "Model the molten magnesium chloride as an internal feed to electrolysis in place of the design’s "
            "sale. Charge the entire recovery process once and buy only make-up magnesium and chlorine. "
            "Use Chinese electricity, Australian sand and mainly European reagent proxies. Include water "
            "treatment, evaporation, air releases, rigid containment of solid residues and delivery in a lined "
            "drum. Keep alloying, melting, forming and their losses outside the supply. The supplier, electricity "
            "mix, separation technology, reagent grades, recovery yields, waste outlets and distances are "
            "uncertain. No activity-specific estimate of radionuclide releases is available."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC 3645, publication 5758, sponge input and separate allowance for metalworking)",
            _JINZHOU
            + "#page=92 (Jinzhou Zekang, Tables 3.1-2, 3.1-3, 3.1-10, 3.1-11, 3.1-13, 3.2-1 to 10, Figure 3-2, sections 3.1, 3.2 and 9.3)",
            "https://www.diva-portal.org/smash/get/diva2%3A475527/FULLTEXT01.pdf#page=35 (Lundberg, sections 2.4.1–2.4.2, MIBK separation, reduction, vacuum distillation and return of both products)",
            "https://static.cninfo.com.cn/finalpage/2026-04-25/1225181253.PDF#page=10 (Sanxiang, 2025 business review, Liaoning Huazircon supplied Framatome, not evidence of the specific CLIC supplier)",
            "https://sthj.ln.gov.cn/sthj/xxgk/zwxxgk/xxgkml/2025121110403831465/index.shtml (project approval, stages, coproducts, waste transfers and permitted discharge)",
            _JINZHOU
            + "#page=157 (Tables 3.3-10, 4.2-16, 5.2-49 to 51, 5.3-1 to 3 and 7.2-7, sections 3.5 and 7.2, scrubbers and carbon filters)",
            _TONGSHENG + " (Tongsheng, Tables 6–7, furnace balance on p. 27 and off-gas treatment)",
            "https://disc.static.szse.cn/download/disc/disk03/finalpage/2026-08-08/38fd65dc-1e01-4ab2-aae7-65d2e8d67053.PDF#page=57 (Beijing Lier, project one, monoclinic oxide and silica fume price estimates, pp. 1-56 to 1-57)",
            "https://www-pub.iaea.org/MTCD/Publications/PDF/Pub1289_Web.pdf (IAEA Safety Reports 51, zircon, hafnium, fusion and natural radioactivity)",
            "https://sthjt.sc.gov.cn/sthjt/c103939/2022/10/21/2a058015e2284a58ada5890d1125af8b/files/0ec76c8acabc48c78f4ffdd699dbf214.pdf#page=103 (Pangang, existing titanium plant, Table 2.4-4, sections 2.5–2.7, Kroll recovery and residue outlets)",
            "https://pdf.dfcfw.com/pdf/H2_AN202606171823631590_1.pdf#page=124 (Jinda, full magnesium electrolysis division power and output, 2023–2025)",
            "https://sthj.guizhou.gov.cn/zwgk/zdlyxx/hjpj/jsxmslgs/202502/P020250221347566355527.pdf#page=85 (Zunyi, Tables 4.1-3, 4.1-10 and 4.2-4, Figure 4.2-4, lining, cooling and off-gas)",
            "https://sthjj.gz.gov.cn/attachment/7/7776/7776698/10162797.pdf#page=193 (Guangzhou Kecheng, caustic neutralisation and vapour recompression for saline acid liquor)",
            "https://www.xny365.com/huanbao/article-21190.html (industrial vapour recompression, 46 kWh per tonne of feed)",
            "https://www.mee.gov.cn/ywgz/fgbz/bz/bzwb/gthw/gtfwwrkzbz/201910/W020191012511561627894.pdf#page=11 (GB 18598-2019 section 6, solids acceptance and high salt content)",
            "https://www.ym.gov.cn/u/cms/ymxzfxxgk/202309/18172214dnf6.pdf#page=82 (Yimen, sections 3.2–3.5, rigid cell construction, supplies and site operations only)",
            "https://www.ecostandard.org/wp-content/uploads/2024/10/Driving-GPP-in-construction-Ramboll-November-2024.pdf#page=45 (reinforcement allowance, 120 kg per cubic metre)",
            "https://feichenghuabo.com/zh/3d-composite-drainage-net/?product=3d-composite-drainage-net (Huabo drainage core, 1 kg per square metre)",
            "https://www.tanksinternational.it/en/category/1/1/METALLIC-DRUM-OPEN-HEAD---60-LITRES-VOLUME-FOR-SOLID-PRODUCTS/2 (FM60 drum tare proxy)",
            "https://www.tanksinternational.it/en/category/5/20/LD-PE-PREFORMED-LINER-FOR-60-LT-METAL-DRUMS-/99 (Camirig60 liner mass proxy)",
            "https://www.stats.gov.cn/sj/zxfb/202402/t20240228_1947915.html (domestic road freight turnover and tonnage)",
            "https://doi.org/10.1007/s11367-016-1228-0 (Hong et al., Figure 1b, 50 km waste collection)",
            "https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng (PEF overseas delivery to Europe)",
            *PLANT_EVIDENCE,
            UTILITY_EVIDENCE[3],
            "UVEK 2025, active HCl, K2O and caustic references, Swiss hydraulic service, extrusion yield and landfill capacity.",
        ],
    }


def reviewed_zirconium_endpoint():
    """Return the M5 supply. The quality ledger restricts the buyer and purchase."""
    recipe = reviewed_zirconium_sponge()
    return "bp-a8da93328b311e8a", {
        "target": {"recipe_ref": SPONGE},
        "factor": 1,
        "reason": (
            "Supply nuclear-grade zirconium sponge to the reviewed M5 alloy only. Preserve its net metal "
            "purchase. Include hafnium removal, magnesium and chlorine recovery and delivery before alloying."
        ),
        "recipe": recipe,
        "evidence": recipe["evidence"][:4],
    }
