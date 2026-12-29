"""Rebuild a delivered bisphenol-A polysulfone and the upstream 4,4'-sulfone.

Only public process evidence and reviewed supplies enter the two balances.
Gross solvent circulation, reacted chlorobenzene and net solvent purchases
are separate quantities. All chlor-alkali purchases are on an active basis.
"""

from math import isclose
from statistics import mean

if __package__:
    from scripts.clic_chemical_utilities import UTILITY_EVIDENCE, material, release, utilities
else:
    from clic_chemical_utilities import UTILITY_EVIDENCE, material, release, utilities

RULE = "bp-3f2c045708483adc"
SULFONE = "clic-44-dichlorodiphenyl-sulfone"
RESIN = "clic-delivered-bisphenol-a-polysulfone"
_SULFOXIDE = (
    "https://patents.google.com/patent/EP3774726B1/en (BASF, example 2, dry sulfoxide, mother liquor and bottoms)",
    "https://patents.google.com/patent/US20220267261A1/en (Hydrogen chloride absorption, rinse reuse and example 1 wash)",
    "https://patents.google.com/patent/US20220388949A1/en (Organic extraction, stripping, neutralisation and filtration)",
)
_OXIDATION = (
    "https://patents.google.com/patent/CN113387851B/zh (Example 7 and Table 1, solvent reuse trials 10 through 14)",
    "https://cn.haihangchem.com/products/44-dichlorodiphenyl-sulfone-cas-80-07-9/ (Haihang, commercial assay and polysulfone use)",
    "https://www.imoa.info/download_files/molybdenum/About_Molybdenum.pdf#page=9 "
    "(IMOA, ammoniacal extraction of technical oxide and purification)",
    "https://epb.zibo.gov.cn/gongkai/channel_c_5f9fa491ab327f36e4c13066_n_1605682663.2363/doc_659ba6ba0a4ce58929e76426_bfc6e2ee826a31a993f8993d9be85e14.pdf#page=66 "
    "(Kaisheng, section 2.4.7 and Tables 2-62 and 2-63, design scale and vent analogue)",
)
_POLYMER = (
    "https://doi.org/10.1039/D2GC02400D (Bachmann et al., Green Chemistry 2022, Table 2, "
    "industrial feed cross-check, end cap and utility benchmarks, CC BY-NC 3.0)",
    "https://patents.justia.com/patent/20200009785 (PSU #1, monomer ratio, caustic, solvents, chain termination and workup)",
    "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=2000LJTI.TXT (US EPA, pp. 109–113, salt formation, DMSO and process streams)",
    "https://geos.epd.georgia.gov/GA/GEOS/Public/EnSuite/Shared/pages/util/StreamDoc.ashx?id=940432&type=PERMIT_FILLED_PDF#page=4 "
    "(Georgia EPD, Udel unit, pelletising, thermal oxidiser and scrubber)",
    "https://cdn.who.int/media/docs/default-source/wash-documents/wash-chemicals/monochlorobenzene.pdf#page=9 "
    "(WHO, monochlorobenzene density at 20 degrees Celsius)",
    "https://www.jiangmen.gov.cn/attachment/0/310/310021/3129045.pdf#page=216 "
    "(Jiangmen Youju, Table 4.4-11, relative salt split only)",
    "https://ssthjj.zhuhai.gov.cn/attachment/0/438/438013/3922189.pdf#page=129 "
    "(Zhuhai, spent purification water design benchmark)",
    "https://patents.google.com/patent/CN116478403B/en (Steps S4 to S6, wet resin and drying analogue)",
    "https://www.mee.gov.cn/xxgk2018/xxgk/xxgk06/202603/W020260324681862567284.pdf#page=11 "
    "(China MEE, industry survey, brine separation and vapour recompression)",
    "https://www.xny365.com/huanbao/article-21190.html (MVR electricity per tonne of feed)",
    "https://www.china-uju.com/upload/20221121/2b47defa0810cf.pdf#page=82 (Yichang, design scale analogue)",
    "https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng (PEF, section 4.4.3.4, international and European freight)",
)

# Consistent kg/kmol keep both element balances closed without rounded differences.
_H, _C, _O, _CL, _NA, _S, _AL = 1.008, 12.011, 15.999, 35.45, 22.990, 32.06, 26.982
_WATER = 2 * _H + _O
_NAOH = _NA + _O + _H
_SALT = _NA + _CL
_HCL = _H + _CL
_MCB = 6 * _C + 5 * _H + _CL
_THIONYL = _S + _O + 2 * _CL
_DCDPSO = 2 * _MCB + _THIONYL - 2 * _HCL
_DCDPS = _DCDPSO + _O
_BPA = 15 * _C + 16 * _H + 2 * _O
_METHYL_CHLORIDE = _C + 3 * _H + _CL
_REPEAT = _BPA + _DCDPS - 2 * _HCL
_MCB_NAME = "Monochlorobenzene, at plant"
_CAUSTIC = "Sodium hydroxide, 50% in H2O, membrane cell, at plant"
_BURN = "Disposal, hazardous waste, 25% water, to hazardous waste incineration"
_SOLVENT = "Disposal, solvents mixture, 16.5% water, to hazardous waste incineration"
_DEPOSIT = "Disposal, hazardous waste, 0% water, to underground deposit"
_VOC = "NMVOC, non-methane volatile organic compounds"
_SURFACE = ("water", "surface water")
_STEAM_MJ = 2.75
_RECYCLED_YIELD = mean((0.975, 0.977, 0.978, 0.973, 0.974))


def _check_fraction(value, name):
    if not 0 < value < 1:
        raise ValueError(f"{name} must be strictly between zero and one")


def _wet_wastes(dry_solvent, dry_organic):
    """Condition separate residuals to the moisture in the two treatment inventories."""
    if min(dry_solvent, dry_organic) < 0:
        raise ValueError("releases cannot exceed available material")
    solvent = dry_solvent / 0.835
    hazardous = dry_organic / 0.75
    return solvent, hazardous, solvent - dry_solvent + hazardous - dry_organic


def sulfone_balance(*, recovery=0.95, oxidation_yield=_RECYCLED_YIELD):
    """Return kilograms and process throughputs per kilogram of finished 4,4'-sulfone."""
    _check_fraction(recovery, "solvent recovery")
    _check_fraction(oxidation_yield, "oxidation yield")

    # Example 2, basis 5 mol SOCl2. Separate the reported residual solvent
    # from organic impurities. Bound unisolated material as sulfoxide isomers.
    charge = 0.005
    dry = 1.232
    active = dry * 0.989
    carry = dry * 0.005
    reacted = 2 * charge * _MCB
    regenerated = 0.040 * _MCB - reacted + 0.550 - carry
    sulfoxide_rejects = charge * _DCDPSO - active

    # Reuse first wash in the next hydrolysis. Neutralise the **full** acid
    # discharge plus the hydrolysed AlCl3 even when little HCl is purchased.
    hydrolysis = 3.400
    acid = hydrolysis * 0.11
    acid_top_up = acid - 2 * charge * _HCL
    wash = 3.000
    acid_water = hydrolysis - acid
    extra_water = acid_water - wash - acid_top_up * (1 / 0.30 - 1)
    aluminium = 0.0055
    chloride = aluminium * (_AL + 3 * _CL)
    base_moles = acid / _HCL + 3 * aluminium
    base = base_moles * _NAOH
    salt = base_moles * _SALT
    precipitate = aluminium * (_AL + 3 * (_O + _H))
    strip_steam = 0.08 * (acid_water + acid + chloride)
    brine_water = acid_water + base + acid / _HCL * _WATER + strip_steam
    assert isclose(hydrolysis + chloride + 2 * base + strip_steam, brine_water + salt + precipitate)

    # Example 7 per 54.50 g sulfoxide. Scale to active substrate. Only
    # reuse of the organic phase is quantified in the repeated trials.
    batches = active / 0.05450
    recycled_directly = batches * 0.200
    solvent_loss = (regenerated + recycled_directly) * (1 - recovery)
    peroxide = batches * 0.04535 * 0.30
    peroxide_moles = peroxide / (_WATER + _O)
    theoretical = active / _DCDPSO * _DCDPS
    product = theoretical * oxidation_yield
    oxidation_rejects = theoretical - product
    oxygen = (peroxide_moles - active / _DCDPSO) * _O
    assert isclose(active + peroxide, theoretical + peroxide_moles * _WATER + oxygen)

    # (NH4)2MoO4 matches the 0.03:0.06 mole ratio to oxalic acid in
    # example 7. Represent preparation in solution, without crystallisation.
    ammonia_mw = 14.007 + 3 * _H
    oxide_mw = 95.95 + 3 * _O
    catalyst = batches * 0.00118
    molybdate = catalyst / (oxide_mw + 2 * ammonia_mw + _WATER)
    ammonia = molybdate * 2 * ammonia_mw
    # Same concentrate balance as the reviewed roaster. Allow 5% Mo loss
    # in purification and retain the gangue and that loss in the solids.
    oxide_grade = (1040 / 919) * 0.58 * oxide_mw / 95.95
    oxide = molybdate * oxide_mw / (oxide_grade * 0.95)
    oxide_residue = oxide - molybdate * oxide_mw
    oxalic = batches * 0.00109
    carbon = batches * 0.001
    dilution = peroxide * (1 / 0.30 - 1 / 0.50)
    aqueous = dilution + peroxide + peroxide_moles * _WATER - molybdate * _WATER

    # Vent analogue and a screening ceiling of 19 mg/kg in the stripped
    # hydrolysate. Keep these out of the residual routed to incineration.
    air = 0.000708 * product
    to_water = 19e-6 * (hydrolysis + chloride)
    organic = sulfoxide_rejects + oxidation_rejects + carbon + oxalic + catalyst
    spent, solids, moisture = _wet_wastes(solvent_loss - air - to_water, organic)
    fresh = wash + extra_water + dilution + strip_steam
    wastewater = brine_water + aqueous - moisture
    solids_to_deposit = salt + precipitate + oxide_residue
    # Everything except the recirculation loops and cooling circuit.
    total_in = (
        charge * _THIONYL
        + chloride
        + reacted
        + solvent_loss
        + acid_top_up / 0.30
        + base / 0.50
        + peroxide / 0.50
        + ammonia
        + oxide
        + oxalic
        + carbon
        + fresh
    )
    total_out = product + solids_to_deposit + air + to_water + spent + solids + wastewater + oxygen
    assert isclose(total_in, total_out)

    return {
        key: mass / product
        for key, mass in {
            "sulfoxide": dry,
            "active_sulfoxide": active,
            "sulfoxide_rejects": sulfoxide_rejects,
            "oxidation_rejects": oxidation_rejects,
            "reacted": reacted,
            "regenerated": regenerated,
            "direct_reuse_charge": recycled_directly,
            "makeup": solvent_loss,
            "thionyl": charge * _THIONYL,
            "aluminium_chloride": chloride,
            "hcl": acid_top_up,
            "neutralised": acid,
            "caustic": base,
            "salt": salt,
            "aluminium_hydroxide": precipitate,
            "peroxide": peroxide,
            "oxalic": oxalic,
            "carbon": carbon,
            "oxide": oxide,
            "ammonia": ammonia,
            "oxygen": oxygen,
            "deposit": solids_to_deposit,
            "solvent_waste": spent,
            "hazardous": solids,
            "fresh": fresh,
            "wastewater": wastewater,
            "evaporation": wastewater,
            "stripping": strip_steam,
            "vent": air,
            "water_mcb": to_water,
            "total_in": total_in,
            "total_out": total_out,
        }.items()
    }


def _sulfone(*, recovery=0.95, oxidation_yield=_RECYCLED_YIELD, utility_fraction=0.5):
    b = sulfone_balance(recovery=recovery, oxidation_yield=oxidation_yield)
    # Geisler per kg of each isolated product, plus actual solvent sent
    # through distillation. The second loop is returned by phase separation.
    steps = 1 + b["sulfoxide"]
    distilled = b["regenerated"]
    power = (steps * (0.7 + 4.3 * utility_fraction) + distilled * 0.2) / 3.6
    steam = steps * (1.2 + 6.5 * utility_fraction) + distilled * 1.5
    cooling = steps * (70 + 660 * utility_fraction) + distilled * 80
    nitrogen = steps * (0.06 + 0.34 * utility_fraction) + distilled * 0.01
    # No condensate heat credit. Use 2.75 MJ per kg evaporated or stripped
    # steam. Include condenser duty on a 10 K cooling circuit.
    water_duty = (b["stripping"] + b["evaporation"]) * _STEAM_MJ
    cooling += b["evaporation"] * 2257 / (4.186 * 10)
    return {
        "name": "4,4'-Dichlorodiphenyl sulfone, via sulfoxide oxidation, at plant",
        "reference product": "4,4'-dichlorodiphenyl sulfone",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            {"recipe": "clic-thionyl-chloride-dichlorosulfonimide", "amount": b["thionyl"]},
            {"recipe": "clic-anhydrous-aluminium-chloride-zibo-plant-gate", "amount": b["aluminium_chloride"]},
            {"recipe": "clic-rare-earth-oxalic-acid", "amount": b["oxalic"]},
            {"recipe": "clic-virgin-granular-hard-coal-activated-carbon-plant", "amount": b["carbon"]},
            {"recipe": "clic-reformer-technical-molybdenum-oxide", "amount": b["oxide"]},
            material(_MCB_NAME, b["reacted"] + b["makeup"]),
            material("Hydrogen peroxide, 50% in H2O, at plant", b["peroxide"]),
            material("Hydrochloric acid, 30% in H2O, at plant", b["hcl"]),
            material(_CAUSTIC, b["caustic"]),
            material("Ammonia, steam reforming, liquid, at plant", b["ammonia"]),
            material(_DEPOSIT, b["deposit"], "DE"),
            material(_SOLVENT, b["solvent_waste"], "CH"),
            material(_BURN, b["hazardous"], "CH"),
            *utilities(
                annual=1000,
                power=power,
                heat=steam * _STEAM_MJ + water_duty,
                heat_source="Heat, from natural gas",
                cooling=cooling,
                fresh=b["fresh"],
                wastewater=b["wastewater"],
                nitrogen=nitrogen,
            ),
            release(_VOC, b["vent"]),
            release("Monochlorobenzene", b["water_mcb"], _SURFACE),
        ],
        "rationale": (
            "Join the isolated 98.9% sulfoxide from BASF to peroxide oxidation on an active basis. "
            "Use the mean yield across five solvent reuses and approximate the 99.9% chromatographic grade "
            "as dry sulfone. Charge chlorobenzene incorporated in the substrate and 5% makeup on solvent "
            "circulation only. Recover HCl internally, reuse the rinse, buy the shortfall and neutralise "
            "all acid and aluminium chloride with active caustic. Use aqueous diammonium molybdate from "
            "technical oxide and ammonia with 95% extraction. Avoid any recovery credit for catalyst, "
            "salt, aluminium, oxygen or organics. Strip and evaporate the aqueous streams, treat condensate "
            "and deposit dry salt, hydroxide and mineral solids. Incinerate solvent losses separately from "
            "organic residues, carbon and concentrated catalyst wastes. Bound waterborne chlorobenzene "
            "by a stripping test and use aggregate NMVOC for the vent analogue. Use two specialty chemical "
            "utility estimates and regenerate only the distilled loop. European supplies and disposal "
            "stand in for missing Chinese services. Batch scale-up, impurity rejection, utilities, solvent "
            "losses, traces in effluent and disposal are scenario assumptions."
        ),
        "evidence": [
            *_SULFOXIDE,
            *_OXIDATION,
            *UTILITY_EVIDENCE,
            "https://tsapps.nist.gov/publication/get_pdf.cfm?pub_id=906704#page=5 (Water vaporisation at 100 °C)",
        ],
    }


def resin_balance(*, recovery=0.95, isolation=0.98, dmso_recovery=None, destruction=0.98):
    """Return a one-kilogram polymer balance including salt filtration and end groups."""
    if dmso_recovery is None:
        dmso_recovery = recovery
    for value in (recovery, dmso_recovery, isolation, destruction):
        _check_fraction(value, "fraction")

    # Equal comonomer counts, one terminal aryl chloride and one methyl ether
    # per chain. Treat the reported 67 kg/mol only as a chain-length scale.
    gross = 1 / isolation
    retained_cap = gross / 67_000 * _METHYL_CHLORIDE
    units = (gross - retained_cap) / _REPEAT
    bisphenol = units * _BPA
    sulfone = units * _DCDPS
    caustic = 2 * units * _NAOH
    salt = 2 * units * _SALT
    reaction_water = 2 * units * _WATER
    assert isclose(bisphenol + sulfone + caustic + retained_cap, gross + salt + reaction_water)

    # Use a commercial allowance for chloromethane instead of the lab
    # overcharge. Oxidise the excess, then scrub the acid gas to NaCl.
    end_cap = 0.007
    excess = end_cap - retained_cap
    burned = excess * destruction / _METHYL_CHLORIDE
    vent = excess * (1 - destruction)
    scrubber = burned * _NAOH
    scrub_salt = burned * _SALT
    scrub_water = 2 * burned * _WATER
    co2 = burned * (_C + 2 * _O)
    air_oxygen = burned * 3 * _O

    batches = units / 0.0005
    mcb = (0.3196 + 0.143 + 0.400 * 1.1058) * batches
    dmso = 0.247 * batches
    makeup_mcb = mcb * (1 - recovery)
    makeup_dmso = dmso * (1 - dmso_recovery)
    # Geometric midpoint of the specialty-chemical emission factors.
    fugitive = (mcb + dmso) * 1e-5
    spent, solids, moisture = _wet_wastes(makeup_mcb + makeup_dmso - fugitive, gross - 1)

    # Filter first, then evaporate salt remaining in spent wash water.
    # Condition the incineration feeds with recovered water.
    filtered = salt * 160 / (160 + 9.98)
    brine_salt = salt - filtered + scrub_salt
    drying = 0.40 / 0.60 - 0.003 / 0.997
    wash = 4.12
    brine_water = wash + scrubber + scrub_water
    wastewater = brine_water + caustic + reaction_water - moisture
    total_in = (
        bisphenol + sulfone + 2 * (caustic + scrubber) + end_cap + makeup_mcb + makeup_dmso + wash + drying + air_oxygen
    )
    total_out = 1 + filtered + brine_salt + co2 + vent + fugitive + drying + wastewater + spent + solids
    assert isclose(total_in, total_out)
    return {
        "bisphenol": bisphenol,
        "sulfone": sulfone,
        "caustic": caustic,
        "end_cap": end_cap,
        "cap_used": retained_cap,
        "scrubber": scrubber,
        "salt": salt,
        "scrub_salt": scrub_salt,
        "filtered": filtered,
        "brine_salt": brine_salt,
        "brine_water": brine_water,
        "circulation_mcb": mcb,
        "circulation_dmso": dmso,
        "mcb": makeup_mcb,
        "dmso": makeup_dmso,
        "vent": vent,
        "co2": co2,
        "fugitive": fugitive,
        "drying": drying,
        "fresh": wash + drying,
        "wastewater": wastewater,
        "solvent_waste": spent,
        "hazardous": solids,
        "total_in": total_in,
        "total_out": total_out,
    }


def _resin(*, recovery=0.95, isolation=0.98, dmso_recovery=None, steam=18.0):
    b = resin_balance(recovery=recovery, isolation=isolation, dmso_recovery=dmso_recovery)
    # Model integrated resin utilities once, through drying and extrusion.
    # Add only the separate tower and treatment services. Fuel gas is a
    # fuel input, whereas the gas-fired steam is represented by useful heat.
    brine_power = (b["brine_water"] + b["brine_salt"]) * 0.046
    return {
        "name": "Polysulfone, bisphenol A, pellets, delivered",
        "reference product": "polysulfone",
        "location": "GLO",
        "unit": "kilogram",
        "inputs": [
            {"recipe": SULFONE, "amount": b["sulfone"]},
            material("Bisphenol A, powder, at plant", b["bisphenol"]),
            material(_CAUSTIC, b["caustic"] + b["scrubber"]),
            material("Methylchloride, at plant", b["end_cap"], "WEU"),
            material(_MCB_NAME, b["mcb"]),
            material("Dimethyl sulfoxide, at plant", b["dmso"]),
            material(_DEPOSIT, b["filtered"] + b["brine_salt"], "DE"),
            material(_SOLVENT, b["solvent_waste"], "CH"),
            material(_BURN, b["hazardous"], "CH"),
            material("Natural gas, burned in industrial furnace 1MWth", 0.051 * 50, "CH", "megajoule"),
            *utilities(
                annual=5000,
                power=6.16 / 3.6 + brine_power,
                region="DE",
                heat=steam * _STEAM_MJ,
                heat_source="Heat, from natural gas",
                cooling=610,
                fresh=b["fresh"],
                wastewater=b["wastewater"],
                drying=b["drying"],
                nitrogen=0.0001 / 1.2506,
            ),
            release("Chloromethane", b["vent"], ("air",)),
            release("Carbon dioxide, fossil", b["co2"]),
            release(_VOC, b["fugitive"]),
            material("Transport, transoceanic container ship", 18 * b["sulfone"], "OCE", "ton kilometer"),
            material(
                "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
                b["sulfone"],
                unit="ton kilometer",
            ),
            material("Transport, freight, lorry, 32t-40t gross weight, fleet average", 0.130, unit="ton kilometer"),
            material("Transport, freight, rail", 0.240, unit="ton kilometer"),
            material("Transport, barge", 0.270, unit="ton kilometer"),
        ],
        "rationale": (
            "Model an unfilled bisphenol A polysulfone, with equimolar sulfone, 98% isolation and a methyl "
            "ether end group. The model reproduces the rounded industrial comonomer feeds. Use two moles "
            "of active NaOH per mole of bisphenol to form the disodium salt. The smaller published alkali "
            "quantity cannot supply the required sodium. Use a 98% thermal destruction scenario for excess "
            "methyl chloride and scrub the resulting HCl. Filter salt and concentrate the remaining brine "
            "by vapour recompression. Deposit all dry salt without a credit. Regenerate 95% of both solvents "
            "and incinerate residues and off-grade resin separately. Use integrated industrial utility estimates, "
            "a recirculating cooling tower and separate water treatment. German processing with imported Chinese "
            "monomer and regional resin freight represents the unknown global supply. Recovery, fugitive "
            "organics, trace aqueous losses, process heat, waste destinations, packaging and logistics "
            "are uncertain. No chloromethylation, diaphragm manufacture or use is included."
        ),
        "evidence": [*_POLYMER, *UTILITY_EVIDENCE],
    }


def reviewed_polysulfone_recipes():
    """Return distinct public monomer and delivered resin supply inventories."""
    return {SULFONE: _sulfone(), RESIN: _resin()}


def reviewed_polysulfone():
    """Bind conventional PSU to two specific CLIC feedstock purchases."""
    recipe = _resin()
    return {
        "target": {"recipe_ref": RESIN},
        "recipe": recipe,
        "factor": 1,
        "reason": (
            "Both CLIC records buy conventional polysulfone by mass, as a substrate for chloromethylation "
            "in 1375 and a binder for a diaphragm in 3711. Preserve the recorded kilograms and separate "
            "downstream operations. Use a delivered, unfilled bisphenol A resin with a separately modelled "
            "4,4'-dichlorodiphenyl sulfone supply. Only medium confidence is warranted because the actual "
            "supplier, grade, solvent recovery, utility loads and waste treatment are unknown."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC 1375, publication 1375, index 10 and CLIC 3711, publication 5825, index 2)",
            "https://doi.org/10.1149/1945-7111/abda57 (Zirconia-polysulfone diaphragm construction)",
            *recipe["evidence"],
        ],
    }
