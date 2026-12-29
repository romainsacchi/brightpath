"""Author the purified methylchlorosilane supply used in CLIC 1375.

Power and cooling duties adapted from the ChemE-as-Code process library,
Process Intelligence Research, Delft University of Technology, © 2026
Artur Schweidtmann (CC BY 4.0). BrightPath uses the Shandong plant for
the joint material balance, useful cuts, purchased steam and wastes.
"""

from math import isclose
from statistics import mean

if __package__:
    from scripts.clic_chemical_utilities import UTILITY_EVIDENCE, material, release, utilities
    from scripts.review_clic_copper_powder import COPPER_POWDER
else:
    from clic_chemical_utilities import UTILITY_EVIDENCE, material, release, utilities
    from review_clic_copper_powder import COPPER_POWDER

RULE = "bp-a877b55cdb212316"
TRIMETHYL = "clic-chloromethylation-trimethylchlorosilane"
_DONGYUE = "https://epb.zibo.gov.cn/uploads/soft/160622/22-160622164543536.pdf"
_EVIDENCE = (
    _DONGYUE + "#page=54 (Shandong Dongyue, Figure 2.2-3 and Tables 2.2-3 to 2.2-6, 160 kt/y line)",
    _DONGYUE + "#page=48 (separate monomer cuts, internal recycles, column bottoms and merchant trimethyl product)",
    _DONGYUE + "#page=76 (Figure 2.2-27, purchased steam and Tables 2.2-15, 17, 20 and 21, stack tests)",
    "https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2019-11/sic_bref_0907.pdf#page=242 "
    "(European Commission, section 6.3.3, direct synthesis, copper, heat recovery and separation)",
    "https://patents.google.com/patent/CN109897057B/en (examples 1–3, separation steam sensitivity)",
    "https://patents.google.com/patent/CN115557987A/en (example 1, low-boiling fraction composition analogue)",
    "https://patents.google.com/patent/US5651807A/en (spent contact mass, copper and disposal alternatives)",
    "https://raw.githubusercontent.com/ChemE-as-Code/process-library/147b2e556f090af3690f60ad8bde6ba5cdd536af/"
    "processes/methylchlorosilanes-1/lca/dataset.yaml "
    "(ChemE-as-Code, © 2026 Artur Schweidtmann, TU Delft, CC BY 4.0. Adapted P1–P3, cooling and brine duties.)",
    "https://www.mee.gov.cn/xxgk2018/xxgk06/202603/W020260324681862567284.pdf#page=11 "
    "(China MEE, industrial brine treatment and vapour recompression)",
    "https://www.xny365.com/huanbao/article-21190.html (electricity per tonne of concentrate feed)",
    "https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng (PEF, 4.4.3.4, supply logistics scenarios)",
    *UTILITY_EVIDENCE,
)
# Annual tonnes for all three product columns and the remaining outlets,
# prior to the separate low-boiler conversion project. Treat high boilers
# transferred to recovery and the sold azeotrope as useful joint outputs.
_CUTS = {
    "dimethyldichlorosilane": 95_685,
    "trimethylchlorosilane": 8_740,
    "methyltrichlorosilane": 31_730,
    "methyldichlorosilane": 3_325,
    "azeotrope": 2_850,
    "high_boilers": 11_400,
}
_LOW = 6_270
_USEFUL = sum(_CUTS.values())
_STACK_VOC = "NMVOC, non-methane volatile organic compounds"
_PM = "Particulate Matter, < 2.5 um"


def _light_ends():
    """Estimate elemental carbon, silicon and chlorine in the low boilers from a public assay."""
    # wt%, methyl groups, Si atoms, non-methyl H atoms, Cl atoms. Assign
    # the unreported 15.10% the mean composition of identified species.
    components = (
        (3.47, 1, 0, 0, 1),  # CH3Cl
        (29.64, 4, 1, 0, 0),
        (0.42, 0, 1, 1, 3),
        (39.99, 2, 1, 1, 1),
        (11.33, 1, 1, 1, 2),
        (0.02, 0, 1, 0, 4),
        (0.03, 3, 1, 0, 1),
    )
    identified = sum(row[0] for row in components)
    carbon = silicon = chlorine = 0.0
    for weight, methyl, si, hydride, cl in components:
        molar = methyl * 15.035 + si * 28.085 + hydride * 1.008 + cl * 35.45
        kmol = weight / identified / molar
        carbon += kmol * methyl * 12.011
        silicon += kmol * si * 28.085
        chlorine += kmol * cl * 35.45
    return carbon, silicon, chlorine


def monomer_balance():
    """Return shared inputs and wastes in kg per kg of useful separated monomers."""
    # The grinding line sells 918 t of fines. Allocate that fraction of
    # the incoming metal and nitrogen to those fines. The reported 0.03 t
    # difference at synthesis is the dust transfer in Figure 2.2-3.
    powder = 39_065.53
    silicon = 39_983.55
    fines = 918
    chloromethane = 126_051.83
    copper = 676.8
    catalyst = 2_160.7
    slurry = 3_509.3
    hydrolysate = 3_861.58
    copper_liquor = 747.72
    crude = 156_571.33
    recovered_heavy = 3_486.77
    synthesis_vent = 66.03
    column_vent = 58.10
    dust = 0.03
    if not (
        isclose(silicon, powder + fines + 0.02)
        and isclose(
            powder + copper + chloromethane, crude + recovered_heavy + catalyst + slurry + synthesis_vent + dust
        )
        and isclose(slurry + 1_000 + 100, hydrolysate + copper_liquor)
        and isclose(crude + recovered_heavy, _USEFUL + _LOW + column_vent)
    ):
        raise ValueError("Dongyue monomer balance does not close")
    # 630.8 tonnes of water in the copper-bearing liquor, not another
    # 630.8 tonnes of aqueous waste. The 748.8 t in all solid wastes
    # includes a separate 379.6 t water charge at downstream cracking.
    # The remaining 369.2 t closes the slurry unit's freshwater balance.
    liquor_water = 630.8
    cake_water = 1_000 - liquor_water
    dry_residue = catalyst + hydrolysate - cake_water + copper_liquor - liquor_water
    return {
        "silicon": silicon * powder / (powder + fines) / _USEFUL,
        "nitrogen": 1_692 * powder / (powder + fines) / _USEFUL,
        "copper": copper / _USEFUL,
        "chloromethane": chloromethane / _USEFUL,
        "hydrolysis_water": 1_000 / _USEFUL,
        "lime": 100 / _USEFUL,
        "copper_liquor": copper_liquor / _USEFUL,
        "condensate": liquor_water / _USEFUL,
        "drying": cake_water / _USEFUL,
        "dry_residue": dry_residue / _USEFUL,
        "haul_to_treatment": (catalyst + hydrolysate + copper_liquor) / _USEFUL,
        "lights": _LOW / _USEFUL,
        "vent": (synthesis_vent + column_vent) / _USEFUL,
    }


def _incineration(b):
    # The furnaces also receive methyl chloride plant wastes and 21.6 t
    # from a separate high-boiler project. Scale the shared treatment by
    # handled mass, including both monomer vents exactly once.
    load = b["lights"] + b["vent"]
    total = _USEFUL * load + 1_132.82 + 78.15 + 21.6
    hours = 7_200
    furnace = load * hours / (total * 1_000)
    line = hours / (_USEFUL * 1_000)
    # Tables 2.2-20/21, four measured kg/h rates from each incinerator.
    nox = furnace * (mean([0.40, 0.41, 0.40, 0.50]) + mean([0.45, 0.44, 0.42, 0.42]))
    smoke = furnace * (mean([0.012, 0.012, 0.012, 0.015]) + mean([0.014, 0.014, 0.016, 0.018]))
    hcl = furnace * mean([0.010, 0.014, 0.014, 0.012])
    voc = furnace * (mean([0.011, 0.012, 0.012, 0.012]) + mean([0.013, 0.012, 0.013, 0.013]))
    # Swiss plant operation supplies auxiliary fuel and a fixed stack
    # burden. Add only the shortfall to the measured stack estimate.
    extra_nox = max(0.0, nox - load * 0.000181)
    extra_pm = max(0.0, smoke - load * (3.97e-5 + 1.99e-7))
    # Treat unanalysed column and synthesis vents as chloromethane.
    # Account for carbon in unburned organics as methyl chloride equivalent.
    c, si, cl = _light_ends()
    carbon = b["lights"] * c + (b["vent"] - voc) * 12.011 / 50.485
    silica = b["lights"] * si * 60.083 / 28.085 - max(smoke, load * (3.97e-5 + 1.99e-7))
    chloride = b["lights"] * cl + (b["vent"] - voc) * 35.45 / 50.485
    # Use the 140 t water in incoming caustic at the site's 30%
    # concentration for polishing. Absorb the remaining acid at 20%.
    # No recovery credit, including for steam from waste heat.
    solution_water = 140 * load / total
    caustic = solution_water * 0.30 / 0.70
    salt = caustic * 58.440 / 39.997
    liquor_water = solution_water + caustic * 18.015 / 39.997
    acid = (chloride / 35.45 - caustic / 39.997) * 36.458 - hcl
    if min(acid, silica, carbon) <= 0:
        raise ValueError("Invalid light-end treatment balance")
    return {
        "load": load,
        "caustic": caustic,
        "salt": salt,
        "absorber_water": 4 * acid,
        "scrubber_makeup": solution_water - caustic,  # dilute purchased 50% caustic to 30%
        "liquor_water": liquor_water,
        "silica": silica,
        "co2": carbon * 44.009 / 12.011,
        "nox": extra_nox,
        "dust": extra_pm + line * (0.003 + 0.004),
        "hcl": hcl + line * (0.003 + 0.003),
        # Stack 3 reports methanol separately from total non-methane
        # hydrocarbons. Keep the measured alcohol within the total VOC proxy.
        "methanol": line * 0.01,
        "voc": voc + line * (0.091 + 0.085 - 0.01),
    }


def silane_inputs(*, steam=36_000 / _USEFUL, process_power=None):
    """Build the mass-allocated plant inputs. Steam is kg/kg and electrical work is kWh/kg."""
    if not (0 < steam < float("inf")) or (process_power is not None and not 0 < process_power < float("inf")):
        raise ValueError("Positive utility loads are required")
    b = monomer_balance()
    f = _incineration(b)
    # Attribute the purchased steam for the entire monomer project to
    # separation. It is a conservative purchased-heat allocation at this
    # plant. It is not the gross reboiler duty. Do not subtract reactor
    # recovery again. Model pressurised separation electricity separately.
    output = 7_499.94 + 650.006 + 462.018
    electrical = 213.6 / output if process_power is None else process_power
    brine = 248.2 / output
    refrigeration = brine / 2  # engineering COP at the -30 °C brine service
    cooling = (8_043.4 / output + brine + refrigeration) * 3_600 / (4.186 * 10)
    # Concentrate both the copper liquor and scrubber brine before
    # containment. Use one MVR load per kg fed. Dry the wet solids with
    # purchased heat. Condensate enters hydraulic treatment only once.
    concentrate = b["copper_liquor"] + f["liquor_water"] + f["salt"]
    power = electrical + refrigeration + 0.046 * concentrate
    heat = (steam + b["drying"]) * 2.75
    fresh = b["hydrolysis_water"] + f["absorber_water"] + f["scrubber_makeup"]
    dry = b["dry_residue"] + f["silica"] + f["salt"]
    return [
        material("MG-silicon, at plant", b["silicon"], "CN"),
        material("Methylchloride, at plant", b["chloromethane"], "WEU"),
        {"recipe": COPPER_POWDER, "amount": b["copper"]},
        material("Nitrogen, liquid, at plant", b["nitrogen"]),
        material("Lime, hydrated, loose, at plant", b["lime"], "CH"),
        material("Sodium hydroxide, 50% in H2O, membrane cell, at plant", f["caustic"]),
        material("Process-specific burdens, hazardous waste incineration plant", f["load"], "CH"),
        material("Disposal, hazardous waste, 0% water, to underground deposit", dry, "DE"),
        *utilities(
            annual=160_000,
            power=power,
            heat=heat,
            cooling=cooling,
            fresh=fresh,
            wastewater=b["condensate"] + f["liquor_water"],
            drying=b["drying"],
        ),
        release("Carbon dioxide, fossil", f["co2"]),
        release("Nitrogen oxides", f["nox"]),
        release(_PM, f["dust"]),
        release("Hydrochloric acid", f["hcl"]),
        release("Methanol", f["methanol"]),
        release(_STACK_VOC, f["voc"]),
        # Factory gate. Regional raw material supplies, on-site methyl
        # chloride and nitrogen. The waste haul includes the wet masses.
        material(
            "Transport, freight, lorry, 32t-40t gross weight, fleet average",
            0.130 * (b["silicon"] + b["copper"] + b["lime"] + 2 * f["caustic"])
            + 0.050 * (b["haul_to_treatment"] + f["silica"] + f["salt"]),
            unit="ton kilometer",
        ),
    ]


def reviewed_trimethylchlorosilane():
    """Qualify the specific reagent charge for chloromethylation in the published membrane."""
    recipe = {
        "name": "Trimethylchlorosilane, direct synthesis and rectification, at plant",
        "reference product": "trimethylchlorosilane",
        "location": "CN",
        "unit": "kilogram",
        "inputs": silane_inputs(),
        "rationale": (
            "Allocate the Dongyue grinding, direct synthesis and purification burdens over 153,730 t of "
            "useful cuts by mass, including 8,740 t of purified trimethylchlorosilane. The separately sold "
            "azeotrope and converted heavy cut share the burdens. Incinerate the low boilers and vents. "
            "Use a public light fraction assay for CO2, silica and acid recovery and short stack tests for "
            "air releases. Apply native plant operation and top up stack pollutants only above that baseline. "
            "Use purchased steam for the monomer project, a conceptual process electrical and cooling model, "
            "and a brine chiller with COP 2. Treat carbide sludge as hydrated lime. Dry the cake, concentrate "
            "the copper liquor and scrubber brine and deposit dry hazardous residues. No acid, heat or metal "
            "recovery credits. Use European supplies for missing regional services, pure atomised copper for "
            "special catalyst powder and regional road haulage. Utility allocation, catalyst grade, off-site "
            "treatment, trace releases, feed transport and composition of the mixed wastes are uncertain."
        ),
        "evidence": [
            *_EVIDENCE,
            "UVEK 2025, Swiss hazardous incineration plant, fixed NOx and particle releases per kg. "
            "Use the German dry underground deposit as a containment proxy.",
        ],
    }
    return {
        "target": {"recipe_ref": TRIMETHYL},
        "recipe": recipe,
        "factor": 1,
        "reason": (
            "Only CLIC 1375 uses this correction. The membrane experiment used trimethylchlorosilane. "
            "The archived 2.0229 kg charge gives ten moles per polysulfone repeat with this reagent and "
            "8.42 with the named dimethyldichlorosilane. The paired formaldehyde and tin charges and the "
            "separate trimethylchlorosilane release support the experimental identity. Preserve the mass, "
            "factory gate and separate release. Use medium confidence because the actual manufacturer, "
            "joint burden allocation and waste destinations are unknown. This does not establish that "
            "the two silanes are interchangeable."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC 1375, publication 1375, exchange 4)",
            "https://doi.org/10.1016/j.memsci.2019.117591 (Liu and Wang, chloromethylated polysulfone at degree 1.95)",
            "https://patents.google.com/patent/CN110508167B/en (example 1, reagent and molar ratios)",
            "https://doi.org/10.1039/D4EB00027G (Zhang et al., flow battery inventory)",
            "https://github.com/polca/premise/blob/21dc818a46f9cfecdf25b2cfd8797808b7e85a2f/premise/data/"
            "additional_inventories/lci-batteries-organic-and-hybrid-redox-flow.xlsx "
            "(rows 857, 860–862 and 866, published charge and release)",
            *_EVIDENCE,
        ],
    }
