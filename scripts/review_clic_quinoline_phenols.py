"""Rebuild the SHIFT6m phenols and BAT4EVER diamine sharing chloronitrobenzene production.

The component balances use public data only. Adapted cooling utility inventory
© 2026 Artur Schweidtmann, ChemE-as-Code process library, Process Intelligence
Research, Delft University of Technology (CC BY 4.0). BrightPath scales make-up,
blowdown and electricity to the specified circulating water flows.
"""

if __package__:
    from scripts.clic_chemical_utilities import (
        UTILITY_EVIDENCE as _UTILITY,
        material as _material,
        plant_units as _plant_units,
        release as _flow,
        utilities as _utilities,
    )
else:
    from clic_chemical_utilities import (
        UTILITY_EVIDENCE as _UTILITY,
        material as _material,
        plant_units as _plant_units,
        release as _flow,
        utilities as _utilities,
    )

NITRO = "clic-shift6m-ortho-nitrophenol"
AMINO = "clic-shift6m-ortho-aminophenol"
PRECURSOR = "clic-shift6m-ortho-chloronitrobenzene"
NITRO_RULE = "bp-f43b23e940ad6ea6"
AMINO_RULE = "bp-07444e5136ca581f"

_INCINERATION = "Disposal, hazardous waste, 25% water, to hazardous waste incineration"
_STACK = ("air", "non-urban air or from high stacks")
_SURFACE = ("water", "surface water")
_NCB = 157.55
_ONP = 139.109
_OAP = 109.126
_HCL = 36.461
_NAOH = 39.997
_NACL = 58.443
_H2 = 2.01588
_GRADE = 0.99
_HUAYU = "https://qxb-img-osscache.qixin.com/qianlima/%E4%B8%AD%E5%8D%AB%E5%B8%82%E7%94%9F%E6%80%81%E7%8E%AF%E5%A2%83%E5%B1%80%E5%85%B3%E4%BA%8E2023%E5%B9%B49%E6%9C%8819%E6%97%A5%E5%BB%BA%E8%AE%BE%E9%A1%B9%E7%9B%AE%E7%8E%AF%E5%A2%83%E5%BD%B1%E5%93%8D%E8%AF%84%E4%BB%B7%E6%96%87%E4%BB%B6%E5%8F%97%E7%90%86%E6%83%85%E5%86%B5%E7%9A%84%E5%85%AC%E7%A4%BA-%E9%99%84%E4%BB%B6_376477226_239658643.pdf"
_RUNTU = "https://www.runtuchem.com/Public/Uploads/5938e1148a19a.pdf"
_UNIDO = "https://downloads.unido.org/ot/48/18/4818815/15001-20000_16483.pdf"
_PLANT = (
    "https://qxb-img-osscache.qixin.com/qianlima/%E6%B2%81%E9%98%B3%E6%B3%93%E7%9B%9B%E7%B2%BE%E7%BB%86%E5%8C%96%E5%B7%A5%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%E5%B9%B4%E4%BA%A71800%E5%90%A88-%E7%BE%9F%E5%9F%BA%E5%96%B9%E5%95%89%E7%AD%89%E7%B3%BB%E5%88%97%E7%B2%BE%E7%BB%86%E5%8C%96%E5%B7%A5%E4%BA%A7%E5%93%81%E9%A1%B9%E7%9B%AE%28%E9%87%8D%E6%96%B0%E6%8A%A5%E6%89%B9%29-%E6%B2%81%E9%98%B3%E6%B3%93%E7%9B%9B%E7%B2%BE%E7%BB%86%E5%8C%96%E5%B7%A5%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%E5%B9%B4%E4%BA%A71800%E5%90%A88-%E7%BE%9F%E5%9F%BA%E5%96%B9%E5%95%89%E7%AD%89%E7%B3%BB%E5%88%97%E7%B2%BE%E7%BB%86%E5%8C%96%E5%B7%A5%E4%BA%A7%E5%93%81%E9%A1%B9%E7%9B%AE%28%E9%87%8D%E6%96%B0%E6%8A%A5%E6%89%B9%29%EF%BC%88%E5%85%AC%E7%A4%BA%E7%89%88%EF%BC%89.pdf#page=89 (Qinyang Hongsheng, listed 99% grades for both phenols)",
    _HUAYU + "#page=93 (Ningxia Huayu, existing production capacities and separate products)",
    _HUAYU + "#page=102 (Hydrolysis, 31% acidification and ethanol-based nickel hydrogenation)",
    _HUAYU + "#page=106 (Common vent controls and sources of process wastes, pp. 106–107)",
    _HUAYU + "#page=118 (Annual waste register, still residue and used nickel catalyst)",
    _HUAYU + "#page=290 (DA012 combined emission rates, used only to estimate an allocation)",
    "https://www.nxhuayu.com/static/upload/file/20230208/1675827275433655.pdf#page=5 (Operator, process sequence and exhaust treatment)",
    "https://patents.google.com/patent/CN1962593A/zh "
    "(Example 1, wet ortho-nitrophenol, ethanol, nickel, hydrogenation and product isolation)",
)

_NCB_EVIDENCE = (
    _RUNTU + "#page=34 (Runtu, 30,000 t/a chloronitrobenzenes, Table 2.6 fresh feed quantities and assays)",
    _RUNTU + "#page=30 (Nitric and sulphuric acid recovery, distillation and crystallisation, pp. 30–32)",
    _RUNTU + "#page=38 (Figure 2.14, line-specific intake and wastewater, 300 days per year)",
    _RUNTU + "#page=46 (Acceptance-test production volumes, 91.08 to 92.98 tonnes daily)",
    _RUNTU + "#page=50 (Treated water at the industrial park sewer connection, composite upper bounds)",
    _RUNTU + "#page=53 (Peak measured release rates for the process, acid vent and acid concentration)",
    _UNIDO + "#page=89 (BEICIP, section 4.7, chlorobenzene manufacture outside the estimate)",
    _UNIDO + "#page=94 (Table 21, combined isomer utilities, including separation, per tonne of products)",
    "https://environmentclearance.nic.in/writereaddata/Online/TOR/20_Apr_2022_12461777338852774PFR.pdf#page=37 "
    "(Bhachau Tables 3-10 and 3-11, fresh inputs to nitration and separate spent-acid route for comparison)",
    *_UTILITY[1:],
)
_NITRO_EVIDENCE = (
    *_PLANT,
    "https://patentimages.storage.googleapis.com/e1/00/c5/0e893308ed3de4/CN102910757B.pdf#page=6 "
    "(CN102910757B, Example 4 and Table 1 on p. 7, segregated acid liquor, recovery and salt quality)",
    "https://www.oxy.com/siteassets/documents/chemicals/products/chlor-alkali/caustic.pdf#page=30 "
    "(OxyChem Table 1, solution density near 80 g/L of NaOH)",
    "https://www.lenntech.com/Data-sheets/Amberlite-XAD4-L.pdf#page=1 "
    "(XAD4 moisture and bulk mass, macroporous styrenic adsorbent analogue for XDA-1)",
    "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=P100Q5YC.TXT "
    "(US EPA, commercial XAD-4 phenol service over 1,300 cycles, lifetime analogy)",
    "https://www.xny365.com/huanbao/article-21190.html (Mechanical vapour recompression, electricity per tonne of feed)",
    "https://www.atsdr.cdc.gov/ToxProfiles/tp50.pdf#page=86 (ATSDR, 2-nitrophenol physical properties)",
    *_UTILITY,
)
_AMINO_EVIDENCE = (
    *_PLANT,
    "https://environmentclearance.nic.in/writereaddata/Online/TOR/24_Dec_2018_16084517781BTGZSPAnnexure.pdf#page=15 "
    "(Urmit, integrated route, hydrogen consumption and catalyst return, printed pp. 14–15)",
    "https://patentimages.storage.googleapis.com/29/87/57/e09e23f6a68044/CN116903445A.pdf#page=6 "
    "(CN116903445A, paragraph 0029, analogous nitroaromatic hydrogenation, ethanol recovery only)",
    "https://nopr.niscpr.res.in/bitstream/123456789/30843/1/IJCT%205%284%29%20199-208.pdf#page=3 "
    "(Choudhary and Sane, IJCT 5, 1998, pp. 199–208, Ni-Al precursor and Table 5 RN1 aluminium)",
    "https://www.sciencedirect.com/science/article/pii/S0926860X02006014 "
    "(Leaching Raney-type alloys, sodium aluminate and hydrogen)",
    "https://pubmed.ncbi.nlm.nih.gov/34397318/ (China, SBR electricity per kg COD removed at full operating load)",
    "https://download.basf.com/p1/000000000030036708_SDS_GEN_00/en_UN/NA-ETHYLATE_SOL._21_%2525_30036708_SDS_GEN_00_en_2-2.pdf#page=12 "
    "(BASF, ethanol biodegradability, screening test only)",
    *_UTILITY,
)


def _precursor():
    # Runtu Table 2.6 gives 7,200 h/year. The three isomers share the same
    # molecular weight and the separation system. Use mass allocation.
    annual = 30_000
    throughput = annual * 1000 / 300
    process_water = (83.3 + 17) * 1000 / throughput
    # Sum treatment outlet maxima, normalising by the smallest measured
    # daily output. Exclude the separate chlorobenzene and ethyl chloride lines.
    rate = 24 / 91_080
    # H2O2 oxidises absorbed NOx. Bound the unreported consumption by sending
    # an amount of NO2 equal to the excess fresh nitrate through the scrubber.
    acid = 12314.88 * 0.98 / annual
    peroxide = (acid / 63.012 - 1 / _NCB) * 0.5 * 34.015
    return {
        "name": "o-Chloronitrobenzene, separated, by mixed acid nitration, at plant",
        "reference product": "o-chloronitrobenzene",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            _material("Monochlorobenzene, at plant", 21742.56 * 0.99 / annual),
            _material("Nitric acid, 50% in H2O, at plant", acid),
            _material("Sulphuric acid, liquid, at plant", 156.96 * 0.98 / annual),
            _material("Sodium hydroxide, 50% in H2O, membrane cell, at plant", 413.28 * 0.30 / annual),
            _material("Hydrogen peroxide, 50% in H2O, at plant", peroxide),
            _material("Heat, from natural gas", 0.3 * 4.184, "CN", "megajoule"),
            *_utilities(
                annual=annual, power=0.45, heat=3.6 * 4.184, cooling=100, fresh=process_water, wastewater=process_water
            ),
            _flow("Sulfuric acid", (0.000389 + 0.000555 + 0.012) * rate),
            _flow("Nitrogen oxides", (0.00221 + 0.00115 + 0.017) * rate),
            _flow("NMVOC, non-methane volatile organic compounds", (0.0038 + 0.00236) * rate),
            _flow("COD, Chemical Oxygen Demand", 237e-6 * process_water, _SURFACE),
            _flow("Monochlorobenzene", 0.01e-6 * process_water, _SURFACE),
            _flow("Nitrobenzene", 0.3e-6 * process_water, _SURFACE),
        ],
        "rationale": (
            "Separate the ortho isomer at the gate. Use Runtu's annual fresh inputs on an active basis and allocate "
            "by mass across the combined isomers. Include distillation, crystallisation, acid recovery and "
            "chlorobenzene return. Give no displacement credit for mixed residues. Use the UNIDO combined isomer "
            "utility estimate, converted from million kcal per tonne to MJ per kilogram. Its upstream chlorobenzene "
            "manufacture is excluded. Charge Chinese heat and electricity, using European chemical supplies as "
            "proxies. Estimate peroxide for NOx recovery. Bound stack releases using reported maximum rates and "
            "represent the chlorobenzenes in air as NMVOC. Apply park outlet concentrations and reporting limits "
            "to this line's water only. These are screening estimates before further sewer treatment. Actual "
            "site utilities, trace organics, fugitive losses and isomer prices are uncertain."
        ),
        "evidence": list(_NCB_EVIDENCE),
    }


def nitrophenol_balance():
    """Reconcile the assayed filter cake, recovery, neutralisation and concentrated brine in kilograms per batch."""
    # CN1962593A Example 1. Preserve the weighed wet cake times its assay.
    # Use the sodium balance for acid demand, including excess caustic and
    # acidifying the roughly two litres of liquor to the midpoint of pH 1–2.
    feed = 0.250
    alkali = 0.150
    liquor = alkali / 0.080 * 1.08
    free_acid = 2 * 10**-1.5 / 1000  # kmol
    acid = (alkali / _NAOH - feed / _NCB + free_acid) * _HCL
    excess_base = free_acid * _NAOH
    salt = (alkali + excess_base) / _NAOH * _NACL
    # Condition to the measured 11.5% inlet. Recover ONP once using the
    # measured 98.8% yield of Example 4 in CN102910757B.
    saline = salt / 0.115
    dissolved = saline * 0.00265
    cake = 0.210 * 0.92
    recovered = dissolved * 0.988
    tail = dissolved - recovered
    residue = feed * _ONP / _NCB - cake - dissolved
    output = (cake + recovered) / _GRADE
    # One bed volume of 4% regenerant per four volumes of treated liquor.
    # The 20 m3 trial contained 60 kg of ONP. Density from reported assay.
    bed = dissolved / (60 / 20) / 4
    regenerate = bed * 1040
    strip_base = regenerate * 0.04
    strip_acid = strip_base / _NAOH * _HCL
    final_salt = salt + strip_base / _NAOH * _NACL
    brine = final_salt / 0.1203
    raw = liquor + feed + acid / 0.30 + 2 * excess_base - 0.210 - residue
    # Concentrate the regenerated liquor separately. Return cleaned salt
    # solution at the plant gate with neither credit nor electrolysis burden.
    # Substitute available 30% acid for the patent's 35% stripping acid.
    regenerated = saline + regenerate + strip_acid / 0.30 - dissolved
    evaporated = (raw - saline) + (regenerated - brine)
    return {
        "output": output,
        "nitrochlorobenzene": feed,
        "cake": cake,
        "recovered": recovered,
        "oxidised": tail,
        "residue": residue,
        "caustic": alkali + excess_base + strip_base,
        "acid": acid + strip_acid,
        "brine": brine,
        "salt": final_salt,
        "adsorbent_bed": bed,
        "process_water": liquor - 2 * alkali + regenerate - 2 * strip_base,
        "raw": raw,
        "regenerated": regenerated,
        "regenerate": regenerate,
        "evaporated": evaporated,
        "drying": 0.210 - cake - output * (1 - _GRADE),
    }


# Geisler et al., Table 2. Model one reaction and its workup at the
# midpoint of the ranges, then add solvent recovery per kg of spent charge.
_STEAM_HEAT = 2.75
_REACTION_HEAT = (1.2 + 7.7) / 2 * _STEAM_HEAT
_REACTION_POWER = (0.7 + 5.0) / 2 / 3.6
_REACTION_COOLING = (70 + 730) / 2
_REACTION_NITROGEN = (0.06 + 0.4) / 2
_NITRO_ANNUAL = 9280
_AMINO_ANNUAL = 6000
_NITRO_RATE = 7200 / (_NITRO_ANNUAL * 1000)
_AMINO_RATE = 7200 / (_AMINO_ANNUAL * 1000)
# Bound organic releases at the combined DA012 NMHC rate. Allocate the
# phenol and nitrobenzene groups to hydrolysis. Allocate the remainder to
# the ethanol circuit. Do not add those groups again on top of total VOC.
_AROMATIC_RATE = 0.00081 + 0.0018
_ETHANOL_RATE = 0.013 - _AROMATIC_RATE
_DUST = 0.011 * 7200 / ((_NITRO_ANNUAL + _AMINO_ANNUAL) * 1000)


def _nitrophenol():
    balance = nitrophenol_balance()
    kg = balance["output"]
    resin = balance["adsorbent_bed"] * 680 * (1 - 0.57) / 1300
    # Assume one active oxygen per ozone molecule for C6H5NO3 to
    # 6 CO2 + 2 H2O + HNO3. Trace nitrogen stays with the returned brine.
    oxidised = balance["oxidised"] / _ONP
    regeneration_heat = balance["regenerate"] * 4.18e-3 * (80 - 20) / 0.85
    mvr_power = (balance["raw"] + balance["regenerated"]) * 0.046
    return {
        "name": "o-Nitrophenol, 99%, by hydrolysis and acidification, at plant",
        "reference product": "o-nitrophenol",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            {"recipe": PRECURSOR, "amount": balance["nitrochlorobenzene"] / kg},
            _material("Sodium hydroxide, 50% in H2O, membrane cell, at plant", balance["caustic"] / kg),
            _material("Hydrochloric acid, 30% in H2O, at plant", balance["acid"] / kg),
            _material("Polystyrene, general purpose, GPPS, at plant", resin / kg),
            _material("Ozone, liquid, at plant", oxidised * 14 * 48 / kg),
            _material(_INCINERATION, (balance["residue"] + resin) / (0.75 * kg), "CH"),
            *_utilities(
                annual=_NITRO_ANNUAL,
                power=_REACTION_POWER + mvr_power / kg,
                heat=_REACTION_HEAT + regeneration_heat / kg,
                cooling=_REACTION_COOLING,
                fresh=(balance["process_water"] - balance["evaporated"]) / kg,
                wastewater=0,
                drying=balance["drying"] / kg,
                nitrogen=_REACTION_NITROGEN,
            ),
            _flow("Carbon dioxide, fossil", oxidised * 6 * 44.0095 / kg),
            _flow("Hydrochloric acid", 0.0014 * _NITRO_RATE),
            _flow("NMVOC, non-methane volatile organic compounds", _AROMATIC_RATE * _NITRO_RATE),
            _flow("Particulate Matter, < 2.5 um", _DUST),
        ],
        "rationale": (
            "Hydrolyse the separated ortho isomer in caustic and acidify with HCl. Base the first crop on "
            "210 g wet cake at 92% assay from 250 g of precursor. Count only the dissolved portion recovered "
            "in a separate resin step, then finish to 99% grade. The patent headline yield exceeds the weighed "
            "first crop. Charge excess base neutralisation, one bed volume of hot regenerant and stripping "
            "acid on active bases. Approximate XDA-1 manufacture and replacement with dry styrenic resin "
            "and the service life of a related adsorbent. Concentrate liquor to the recovery example's salt "
            "strengths by mechanical vapour recompression, return condensate and oxidise trace phenol "
            "with ozone. Hand off brine for electrolysis without a salt credit. This route replaces the "
            "Huayu mixed sewer arrangement. Bound organic residue as all remaining theoretical product "
            "and model it and spent resin as hazardous incineration feed. Give no kiln credit. Use midpoint "
            "reaction and workup utilities, add brine recovery, and allocate combined vent data by pollutant. "
            "Treat unclassified dust as fine for screening. Neither the actual supplier nor its trace "
            "organic releases are known."
        ),
        "evidence": list(_NITRO_EVIDENCE),
    }


def aminophenol_balance(*, yield_fraction=0.925, ethanol_recovery=0.92):
    """Return the net hydrogenation and catalyst make-up per kilogram of 99% o-aminophenol."""
    if not 0 < yield_fraction <= 1 or not 0 <= ethanol_recovery <= 1:
        raise ValueError("Yield must be positive and both fractions must be at most one.")
    reacted = _GRADE / yield_fraction / _OAP
    nitrophenol = reacted * _ONP / _GRADE
    charge = nitrophenol * 1000 / 300
    # CN1962593A recovers product from both crystals and mother liquor.
    # Assume full reduction with an isolation loss. No second product credit.
    lost_product = reacted * _OAP - _GRADE
    # DA012 is a shared, controlled stack. Cap this release at the fresh
    # alcohol input even in the hypothetical case of perfect recovery.
    alcohol = charge * 0.95 * (1 - ethanol_recovery)
    vent = min(alcohol, _ETHANOL_RATE * _AMINO_RATE)
    # Treat reported spent mass at nameplate output as dry replacement.
    # The initial catalyst charge is a circulating stock. In the RN1 proxy
    # 3.48% Al remains after leaching equal masses of nickel and aluminium.
    catalyst = 55.44 / _AMINO_ANNUAL
    return {
        "nitrophenol": nitrophenol,
        "hydrogen": reacted * 3 * _H2,
        "reaction_water": reacted * 2 * 18.01528,
        "residue": lost_product,
        "ethanol_solution": charge,
        "ethanol": alcohol,
        "vent": vent,
        "ethanol_to_water": alcohol - vent,
        "initial_catalyst": nitrophenol * 10 / 300,
        **_nickel_balance(catalyst),
    }


def _nickel_balance(catalyst):
    nickel = catalyst * (1 - 0.0348)
    leached = (2 * nickel - catalyst) / 26.982
    return {
        "replacement": catalyst,
        "nickel": nickel,
        "aluminium": nickel,
        "caustic": leached * _NAOH,
        "acid": leached * _HCL,
        "hydrogen_evolved": leached * 1.5 * _H2,
        "precipitate": leached * 78.004,
        "chloride": leached * 35.453,
        "sodium": leached * 22.990,
        "rinse": 2 * nickel * 2 / 0.05,
    }


def _aminophenol():
    b = aminophenol_balance()
    # The aromatic residue goes to incineration separately. Assign the
    # distillation effluent to two successive biological treatment stages.
    # Each removes an assumed 90% of incoming ethanol. Use a load-based
    # electricity estimate for organics in addition to hydraulic service.
    biodegraded = b["ethanol_to_water"] * (1 - 0.10**2)
    cod_removed = biodegraded * 96 / 46.069
    solvent = b["ethanol_solution"]
    # Allow for moisture in feed, product, residue and net solvent. Salt
    # from neutralising aluminate is treated independently of the ONP brine.
    effluent = (
        b["reaction_water"]
        + (b["nitrophenol"] - 1) * (1 - _GRADE)
        + b["ethanol"] * 0.05 / 0.95
        - b["residue"] / 3
        + b["rinse"]
        + b["caustic"]
        + b["acid"] * 0.70 / 0.30
        - 2 * 18.01528 * b["sodium"] / 22.990
    )
    return {
        "name": "o-Aminophenol, 99%, by nickel hydrogenation of o-nitrophenol, at plant",
        "reference product": "o-aminophenol",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            {"recipe": NITRO, "amount": b["nitrophenol"]},
            _material("Hydrogen production, steam methane reforming of natural gas, 25 bar", b["hydrogen"], "CH"),
            _material("Ethanol, 95% in H2O, from sweet sorghum, at distillery", b["ethanol"], "CN"),
            _material("Nickel, 99.5%, at plant", b["nickel"] / 0.995, "GLO"),
            _material("Aluminium, primary, at plant", b["aluminium"]),
            _material("Sodium hydroxide, 50% in H2O, membrane cell, at plant", b["caustic"]),
            _material("Hydrochloric acid, 30% in H2O, at plant", b["acid"]),
            _material(_INCINERATION, b["residue"] / 0.75, "CH"),
            _material("Disposal, hazardous waste, 0% water, to underground deposit", b["precipitate"], "DE"),
            *_utilities(
                annual=_AMINO_ANNUAL,
                power=_REACTION_POWER + solvent * 0.2 / 3.6 + 1.32 * cod_removed,
                heat=_REACTION_HEAT + solvent * 1.5 * _STEAM_HEAT + 3 * (b["aluminium"] + b["nickel"]),
                cooling=_REACTION_COOLING + solvent * 80,
                fresh=b["rinse"],
                wastewater=effluent,
                nitrogen=_REACTION_NITROGEN + solvent * 0.01,
            ),
            _flow("Chloride", b["chloride"], _SURFACE),
            _flow("Sodium I", b["sodium"], _SURFACE),
            _flow("Hydrogen", b["hydrogen_evolved"]),
            _flow("Ethanol", b["vent"]),
            _flow("Ethanol", b["ethanol_to_water"] - biodegraded, _SURFACE),
            _flow("Carbon dioxide, non-fossil", biodegraded * 2 * 44.0095 / 46.069),
            _flow("Particulate Matter, < 2.5 um", _DUST),
        ],
        "rationale": (
            "Reduce the isolated 99% ortho-nitrophenol with three moles of hydrogen per mole reacted. "
            "Use midpoint 92.5% isolated yield including recovery from mother liquor and send remaining product "
            "to hazardous incineration. Charge the reported solvent circulation for distillation utilities and "
            "only the dry ethanol make-up for supply, assuming 92% recovery by analogy. Use Chinese bioethanol "
            "as a regional proxy. Allocate the residual vent organics to ethanol. Assume two successive 90% "
            "removals of dissolved ethanol with biological oxidation and assign power by oxygen demand. "
            "Approximate spent nickel catalyst per design output as dry make-up, with recovery outside the gate. "
            "Model a 50:50 alloy, leaching to RN1 composition, recycled excess caustic, HCl neutralisation, "
            "aluminium hydroxide disposal, a rinse volume equal to the leach bath and a 3 MJ/kg alloy heat "
            "allowance. Give no hydrogen or metal credit. Apply midpoint reaction and workup utilities. "
            "Treat unclassified dust as fine. The catalyst life, actual yield, trace effluent, energy, hydrogen "
            "and solvent sources are uncertain. Plant capacities alone would imply too little precursor."
        ),
        "evidence": list(_AMINO_EVIDENCE),
    }


DIAMINE = "clic-bat4ever-para-phenylenediamine"
_FUSHUN = "https://sthj.fushun.gov.cn/hbj/14e5c06b-22a8-483f-88cf-c59cfcc782d4/24d27b88-a53d-4346-a814-d1c0c69b27ed/2.%E5%85%AC%E7%A4%BA%E7%89%88-%E8%BE%BD%E5%AE%81%E6%A3%AE%E6%BA%90%E5%8C%96%E5%B7%A5%E8%82%A1%E4%BB%BD%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B810000%E5%90%A8%E5%B9%B4%E5%AF%B9%E7%A1%9D%E5%9F%BA%E8%8B%AF%E8%83%BA%E8%A3%85%E7%BD%AE%E6%89%A9%E8%83%BD%E6%94%B9%E9%80%A0%E5%8F%8A8000%E5%90%A8%E5%B9%B4%E5%AF%B9%E8%8B%AF%E4%BA%8C%E8%83%BA%E8%A3%85%E7%BD%AE%E6%96%B0%E5%BB%BA%E5%B7%A5%E7%A8%8B%E9%A1%B9%E7%9B%AE%E7%8E%AF%E5%A2%83%E5%BD%B1%E5%93%8D%E8%AF%84%E4%BB%B7%E6%8A%A5%E5%91%8A%E4%B9%A6-%E5%85%A8%E6%9C%AC.pdf"
_HUBEI = "https://qxb-img-osscache.qixin.com/qianlima/%E5%AD%9D%E6%84%9F%E5%B8%82%E7%94%9F%E6%80%81%E7%8E%AF%E5%A2%83%E5%B1%80%E5%BB%BA%E8%AE%BE%E9%A1%B9%E7%9B%AE%E7%8E%AF%E5%A2%83%E5%BD%B1%E5%93%8D%E8%AF%84%E4%BB%B7%E6%96%87%E4%BB%B6%E5%8F%97%E7%90%86%E5%85%AC%E7%A4%BA%EF%BC%882022%E5%B9%B42%E6%9C%8814%E6%97%A5%EF%BC%89-%E5%AF%B9%E8%8B%AF%E4%BA%8C%E8%83%BA%E5%85%A8%E6%96%87%E5%85%AC%E7%A4%BA.pdf"


def reviewed_diamine_recipe():
    """Rebuild the purchased p-phenylenediamine proxy for CLIC 3913 from public plant balances."""
    # Fushun Tables 3.2-1/2 and 3.2-6. The existing and new 10,000 t/a
    # lines share the internal p-nitroaniline demand. Use their 99% grade.
    # Only nitration and ammonolysis share value with saleable NH4Cl.
    share = 10_000 * 12_500 / (10_000 * 12_500 + 4068 * 546.26)
    output = 8000
    upstream = 10_734.8 / 10_000 * share
    ncb = 11_550 * 0.99 * upstream / output
    # The plant isolates all isomers. Equal mass allocation gives the same
    # upstream inventory per kg of separated para and ortho isomer.
    precursor = _precursor()
    inputs = [{**e, "amount": ncb * e["amount"]} for e in precursor["inputs"]]
    # Annual hydrogen and hydrogenation residues close with the gross wet
    # intermediate. The printed per-tonne hydrogen figure fails that check.
    catalyst = _nickel_balance(4.77 / output)
    # Thermal oil uses gas in a dedicated furnace. Net imported steam,
    # grid power and water are site increments and include the common plant.
    # Steam contains feed water. Recovered condensate has no new water demand.
    effluent = (3393 + 1382.4 + 68 + 270 + 150) / output + catalyst["rinse"]
    vapour = (5760 + 5529.6 + 12 + 30 + 13.098 + 25.5) / output
    waste = (242.1 + 30) * upstream + 361.62 + 9.87 + 4.8 + 0.7
    haul = 1 + (11_550 * upstream + 4.77 + 18 * upstream + 4.5) / output
    water = effluent / 1000
    outlet = water - catalyst["rinse"] / 1000
    # Use plant outlet concentrations before further park treatment as
    # screening values. The supplied hydraulic service has no pollutant load.
    inputs.extend(
        [
            _material("Ammonia, liquid, at regional storehouse", 2490 * 0.99 * upstream / output),
            _material("Hydrogen production, steam methane reforming of natural gas, 25 bar", 477 / output, "CH"),
            _material("Nickel, 99.5%, at plant", catalyst["nickel"] / 0.995, "GLO"),
            _material("Aluminium, primary, at plant", catalyst["aluminium"]),
            _material("Sodium hydroxide, 50% in H2O, membrane cell, at plant", catalyst["caustic"]),
            _material("Hydrochloric acid, 30% in H2O, at plant", catalyst["acid"]),
            _material("Disposal, hazardous waste, 0% water, to underground deposit", catalyst["precipitate"], "DE"),
            {
                "recipe": "clic-virgin-granular-hard-coal-activated-carbon-plant",
                "amount": (18 * upstream + 4.5) / output,
            },
            _material("Electricity, medium voltage, at grid", 7540 / output, "CN", "kilowatt hour"),
            _material("Natural gas, burned in industrial furnace 1MWth", 1560 * 35.6 / output, "CH", "megajoule"),
            _material("Steam, for chemical processes, at plant", 25_985 / output),
            _material(
                "Tap water, water balance according to MoeK 2013, at user",
                (733.77 + 150) / output + catalyst["rinse"],
                "CN",
            ),
            _material("Treatment, sewage, unpolluted, to wastewater treatment, class 3", water, "CH", "cubic meter"),
            _material(_INCINERATION, waste / output, "CH"),
            _material("Chemical plant, organics", _plant_units(output), unit="unit"),
            _material(
                "Transport, freight, lorry, diesel, 40t gross weight, 2020, EURO-VI, regional delivery",
                haul * 0.05,
                unit="ton kilometer",
            ),
            _flow("Water", vapour / 1000, ("air",), "cubic meter"),
            _flow("Water", water, _SURFACE, "cubic meter"),
            _flow("Ammonia", 0.4914 * upstream / output),
            _flow("Aniline", 0.036 / output),
            _flow("Hydrogen", 15.03 / output + catalyst["hydrogen_evolved"]),
            _flow("COD, Chemical Oxygen Demand", outlet * 0.040, _SURFACE),
            _flow("Nitrogen", outlet * 0.0156, _SURFACE),
            _flow("Aniline", outlet * 0.00041, _SURFACE),
            _flow("Chloride", outlet * 0.2813 + catalyst["chloride"], _SURFACE),
            _flow("Sodium I", catalyst["sodium"], _SURFACE),
            _flow("Phosphorus", outlet * 0.0008, _SURFACE),
        ]
    )
    # Sum shared plant and precursor inputs once per supplier and compartment.
    combined = {}
    for entry in inputs:
        key = (entry.get("name", entry.get("recipe")), entry.get("location"), tuple(entry.get("categories", ())))
        if key in combined:
            combined[key]["amount"] += entry["amount"]
        else:
            combined[key] = entry
    return {
        "name": "p-Phenylenediamine, by hydrogenation of p-nitroaniline, delivered",
        "reference product": "p-phenylene diamine",
        "unit": "kilogram",
        "location": "CN",
        "inputs": list(combined.values()),
        "rationale": (
            "Supply a kilogram of the named proxy, including separation of the para intermediate, ammonolysis, "
            "hydrogenation, purification, waste treatment and regional delivery. Apply the same mass allocation "
            "as for ortho-chloronitrobenzene. Split the ammonolysis burden by approximate sales value with "
            "ammonium chloride. Retain all hydrogenation and finishing burdens. Use incremental site utilities excluding "
            "domestic water, using only purchased steam after heat recovery. Treat the annual catalyst purchase as dry nickel catalyst "
            "with recovery outside the boundary. Use the plant's 50 km haul, regional chemical and gas proxies, "
            "Swiss waste services and aniline for reported amine releases. Actual geography, "
            "catalyst, intermediate moisture, packaging and emissions are uncertain. The inventory represents "
            "the chosen diamine proxy. The actual organometallic reagent and the urea credit remain unverified."
        ),
        "evidence": [
            _FUSHUN + "#page=73 (Fushun, Tables 3.2-1 to 3.2-6, products, internal transfers and coproduct)",
            _FUSHUN + "#page=79 (Fushun, additional power for both stages and gas heating for finishing)",
            _FUSHUN + "#page=378 (Fushun, raw materials per batch and per year, printed p. 402, and final summary)",
            _FUSHUN + "#page=95 (Fushun, Tables 4.2.2-6 and 4.2.3-2, waste totals and incineration)",
            _FUSHUN + "#page=102 (Fushun, Tables 4.3.1-2 to 4.3.1-4, gas use, vents and stack)",
            _FUSHUN + "#page=111 (Fushun, steam recovery, water and wastewater, Tables 4.3.2-1 to 4.3.2-3)",
            _FUSHUN + "#page=118 (Fushun, carbon and sludge disposal, electricity on p. 131 and Table 4.6-1 freight)",
            _HUBEI + "#page=76 (Hubei Gehua Huaxiang, Table 4.4-2, wet feed and reusable nickel catalyst)",
            "https://static.cninfo.com.cn/finalpage/2026-05-12/1225291219.PDF#page=37 (Hubei Yihua, 2024 average ammonium chloride ex-works price)",
            "https://static.cninfo.com.cn/finalpage/2025-04-26/1223301555.PDF#page=5 (Zhejiang Longsheng, 2024 p-nitroaniline purchases, approximate chart mean)",
            *_NCB_EVIDENCE,
            "https://nopr.niscpr.res.in/bitstream/123456789/30843/1/IJCT%205%284%29%20199-208.pdf#page=3 "
            "(Choudhary and Sane, Table 5, RN1 composition used to estimate the nickel catalyst)",
            "https://www.sciencedirect.com/science/article/pii/S0926860X02006014 (Leaching of nickel-aluminium alloys)",
        ],
    }


def reviewed_phenol_recipes():
    """Return the independently purchased phenols and their shared ortho precursor."""
    return {PRECURSOR: _precursor(), NITRO: _nitrophenol(), AMINO: _aminophenol()}


def reviewed_phenol_supplies():
    """Bind each gate supply separately to the published SHIFT6m 8-hydroxyquinoline process."""
    recipes = reviewed_phenol_recipes()
    decisions = {}
    for key, recipe_id, index, amount in ((NITRO_RULE, NITRO, 3, 0.4172), (AMINO_RULE, AMINO, 4, 0.6258)):
        recipe = recipes[recipe_id]
        decisions[key] = {
            "target": {"recipe_ref": recipe_id},
            "recipe": recipe,
            "factor": 1,
            "reason": (
                f"The SHIFT6m 8-hydroxyquinoline inventory buys {amount} kg of {recipe['reference product']} "
                "per 0.8 kg output at a production gate. Preserve this separate mass and isomer. Use a 99% "
                "solid grade and the documented chloronitrobenzene route in China as a proxy for RoW. "
                "The nitrophenol consumed in hydrogenation is additional to the separately recorded oxidant. "
                "No salt, acid, metal or heat credit applies. The assumed assay, isomer allocation, energy, "
                "solvent losses and waste management warrant medium confidence only for this exchange."
            ),
            "evidence": [
                f"https://zenodo.org/records/24278693 (CLIC 4055, publication 6256, index {index})",
                "https://data.mendeley.com/datasets/w3gyzc4x5s/1 (SHIFT6m, LP:8-hydroquinoline)",
                *recipe["evidence"],
            ],
        }
    return decisions
