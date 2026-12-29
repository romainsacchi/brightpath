"""Prepare a separate BrightPath checkout with opt-in CLIC supplier proxies."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tarfile

from brightpath.background.migration import UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
from brightpath.background.reference_signs import select_profile_sign_rules
from brightpath.background.rule_approvals import compatibility_rule_fingerprint
from brightpath.background.uvek_quality import (
    _reserved_buyer,
    reviewed_native_alternatives,
    reviewed_recipe_alternatives,
)
from brightpath.migrations.schema import intern_review
from scripts.archive_uvek_unreferenced_reviews import refresh_forward_coverage
from scripts.clic_38_provisional import fallbacks as older_fallbacks
from scripts.review_clic_supplier_endpoints import _native, apply_clic_supplier_endpoints

ARCHIVE = "https://zenodo.org/records/24278693"
MSA_PATENT = "https://patents.google.com/patent/EP3634597B1/en"
CASTING_ASSESSMENT = (
    "https://portal.cenia.cz/eiasea/download/"
    "RUlBX1pMSzgwNV9vem5hbWVuaURPQ18xMTMzNzc1MjgzODE0Mzk4OTg0LnBkZg/ZLK805_oznameni.pdf"
)
WASTEWATER = _native("Treatment, sewage, to wastewater treatment, class 3", "CH", "cubic meter")
RARE_EARTH = _native("Neodymium oxide, at plant", "CN", "kilogram")

WORKBOOK_SODIUM_BATTERIES = (
    (
        "b1e3b7026beb4577a6987a6807ce92e23d8b42be5a97b7446f567a1b681f8e6a",
        (
            "market for battery capacity, Sodium-Nickel-Chloride, Na-NiCl",
            "electricity storage capacity",
            "GLO",
            "kilowatt hour",
        ),
        None,
    ),
    (
        "1ed0fc61a23f27c0277307f937fb152fee7ebda127f9aa2d63db90bd191400e0",
        (
            "market for battery capacity, Sodium-Nickel-Chloride, Na-NiCl, stationary",
            "electricity storage capacity",
            "GLO",
            "kilowatt hour",
        ),
        None,
    ),
)

# Premise preserves each source activity code during the UVEK supplier review.
CASES = {
    "bp-607f324065d6487f": (
        "clic-2b1585015ee6405985eae9df6dd95c09",
        ("holmium production, calcium reduction", "holmium", "GLO", "kilogram"),
        3694,
    ),
    "bp-082cc2361b7e427d": (
        "clic-8e4be536f0764b13b9c6a4b2cdd763d3",
        ("terbium production, calcium reduction", "terbium", "GLO", "kilogram"),
        3695,
    ),
    "bp-9dba49829fbe9454": (
        "fe948acb16f3b3d5c408d124905496c5",
        ("pack packaging, for Li-O2 battery", "pack packaging", "RER", "kilogram"),
        1140,
    ),
    "bp-bd607c2b482c81a5": (
        "aa01a1b9c4910720cb689189ec3de76d",
        (
            "trifluoromethanesulphonyl fluoride (CF3SO2F) production, for LiS battery",
            "trifluoromethanesulphonyl fluoride (CF3SO2F)",
            "GLO",
            "kilogram",
        ),
        1156,
    ),
    "bp-d79552cf92e20874": (
        "8679530e2ba74c38ab4fdeeb10d6cdb7",
        (
            "cobalt hydroxide, via hydrometallurigcal ore procesing, economic allocation",
            "cobalt hydroxide",
            "CD",
            "kilogram",
        ),
        1824,
    ),
    "bp-73b5b823540eb127": (
        "9896afa77453c6fc97b177e7cb0e65e6",
        ("gasket production, FKM, for VRFB system", "gasket, FKM", "RER", "kilogram"),
        1388,
    ),
    "bp-3e11dbba3332ecb2": (
        "c1de89169b332e52f6ea7ab2c55ee723",
        ("cathode, NMC955, for Li-ion battery", "cathode, NMC955, for Li-ion battery", "GLO", "kilogram"),
        1293,
    ),
    "bp-effadcf67d6cad91": (
        "clic-ae9ca1428d8440eab3cc5b27155f7d51",
        ("barium titanate production, for capacitors", "barium titanate, for capacitors", "GLO", "kilogram"),
        3660,
    ),
    "bp-4535df8ba0d2a220": (
        "4537e18c918a2b1900ac12d4881c9ea8",
        ("NMC955 hydroxide", "NMC955 hydroxide", "GLO", "kilogram"),
        1295,
    ),
    "bp-2aa95f1013b806b9": (
        "9e2afd2e4994ad62c66640524d19608c",
        (
            "market for battery capacity, lead acid, rechargeable, stationary",
            "electricity storage capacity",
            "GLO",
            "kilowatt hour",
        ),
        1442,
    ),
    "bp-10799085709611fb": (
        "19b8495a074e0d84094ddacb36ba99cc",
        ("motorbike, battery electric, 11-35kW", "Motorbike, battery electric, 11-35kW", "CH", "unit"),
        3088,
    ),
    "bp-de7bbb22092c2263": (
        "19b8495a074e0d84094ddacb36ba99cc",
        ("motorbike, battery electric, 11-35kW", "Motorbike, battery electric, 11-35kW", "CH", "unit"),
        3088,
    ),
    "bp-e235ec08e7729377": (
        "61c88b7cbbbf3525a52f2acb16013504",
        (
            "transport, motorbike, battery electric, 11-35kW",
            "transport, Motorbike, battery electric, 11-35kW",
            "CH",
            "kilometer",
        ),
        3089,
    ),
}


def _recipe(name, product, location, inputs, reason, evidence, *, unit="kilogram"):
    return {
        "name": name,
        "reference product": product,
        "location": location,
        "unit": unit,
        "inputs": [{**supplier, "type": "technosphere", "amount": amount} for supplier, amount in inputs],
        "rationale": reason,
        "evidence": evidence,
    }


def provisional_endpoints():
    """Describe provisional substitutes using native inventories and public quantities."""
    rare_reason = (
        "Use Chinese neodymium oxide by mass to represent a separated rare-earth oxide burden. "
        "Its bastnasite ore, beneficiation, yields and allocation can differ substantially from "
        "the holmium and terbium routes. Retain the actual oxide demand and foreground chemistry."
    )
    rare_evidence = [ARCHIVE, "https://doi.org/10.1016/j.resconrec.2025.108709"]
    casting_reason = (
        "Represent the forming service using Czech plant inputs from the Alucast design. "
        "Use raw kaolin and silica as proxies for processed shell ingredients, paraffin for the "
        "pattern materials, and generic sewage and inert landfill for reported wastes. Retain the "
        "separate foreground alloy and infrastructure. The shell balance and actual treatment are incomplete."
    )
    casting_evidence = [ARCHIVE, CASTING_ASSESSMENT]
    casting_inputs = (
        (_native("Electricity, medium voltage, production CZ, at grid", "CZ", "kilowatt hour"), 11),
        (_native("Natural gas, burned in industrial furnace 1MW", "CH", "megajoule"), 11.88),
        (_native("Kaolin, at plant", "RER", "kilogram"), 1.17),
        (_native("Silica sand, at plant", "DE", "kilogram"), 0.3936),
        (_native("Zircon, 50% zirconium, at plant", "AU", "kilogram"), 0.175),
        (_native("Paraffin, at plant", "RER", "kilogram"), 0.30),
        (_native("Disposal, inert waste, 5% water, to construction waste landfill", "CH", "kilogram"), 1.30),
        (_native("Disposal, hazardous waste, 25% water, to hazardous waste incineration", "CH", "kilogram"), 0.01),
        (WASTEWATER, 0.006),
    )
    msa_reason = (
        "Represent methanesulfonic acid made by direct methane sulfonation. Use near-stoichiometric "
        "fresh reactants, with natural gas on a fuel-energy basis as the methane source. Electricity "
        "and gas heat for purification are screening assumptions. The model omits purge treatment "
        "and claims no recovered acid credit."
    )
    msa_evidence = [ARCHIVE, MSA_PATENT, "https://doi.org/10.1126/science.aav0177"]
    msa_inputs = (
        (_native("Sulphur trioxide, at plant", "RER", "kilogram"), 0.88),
        (_native("Natural gas, high pressure, at consumer", "DE", "megajoule"), 9.0),
        (_native("Hydrogen peroxide, 50% in H2O, at plant", "RER", "kilogram"), 0.014),
        (_native("Electricity, medium voltage, production DE, at grid", "DE", "kilowatt hour"), 0.4),
        (_native("Heat, natural gas, at industrial furnace 1MW", "CH", "megajoule"), 2.0),
    )
    return {
        **_provisional_312_endpoints(),
        **_provisional_scooter_endpoints(),
        "bp-2aa95f1013b806b9": _provisional_stationary_lead_acid(),
        "bp-607f324065d6487f": {"target": RARE_EARTH, "factor": 1, "reason": rare_reason, "evidence": rare_evidence},
        "bp-082cc2361b7e427d": {"target": RARE_EARTH, "factor": 1, "reason": rare_reason, "evidence": rare_evidence},
        "bp-9dba49829fbe9454": {
            "target": {"recipe_ref": "clic-provisional-aluminium-lost-wax"},
            "factor": 1,
            "reason": casting_reason,
            "evidence": casting_evidence,
            "recipe": _recipe(
                "Aluminium lost-wax casting, provisional",
                "casting, aluminium, lost-wax",
                "CZ",
                casting_inputs,
                casting_reason,
                casting_evidence,
            ),
        },
        "bp-bd607c2b482c81a5": {
            "target": {"recipe_ref": "clic-provisional-methanesulfonic-acid"},
            "factor": 1,
            "reason": msa_reason,
            "evidence": msa_evidence,
            "recipe": _recipe(
                "Methanesulfonic acid production, provisional",
                "methanesulfonic acid",
                "DE",
                msa_inputs,
                msa_reason,
                msa_evidence,
            ),
        },
        "bp-d79552cf92e20874": {
            "target": _native("Disposal, sulfidic tailings, off-site", "GLO", "kilogram"),
            "factor": -1,
            "reason": (
                "Use a global sulfidic tailings impoundment at the recorded wet mass. Its groundwater "
                "release factors can materially change metal toxicity results for this cobalt chain."
            ),
            "evidence": [ARCHIVE, "https://www.doka.ch/SulfidicTailingsDisposalDoka.pdf"],
        },
    }


def _provisional_scooter_endpoints():
    """Keep the scooter manufacture, lifetime servicing and dismantling roles separate."""
    dismantling_id = "clic-provisional-scooter-dismantling-facility"
    dismantling_reason = (
        "The archived glider and powertrain dismantling rows use their discarded masses as the number "
        "of declared units. Use one kilogram of the native manual treatment plant's lifetime throughput "
        "per declared unit. Compute it from 2,500 tonnes per year and a 25-year plant lifetime. Keep "
        "each recorded amount and the separate treatment of components. The helper covers plant "
        "infrastructure only. Labour, operating power and downstream disposal stay outside this exchange."
    )
    dismantling_evidence = [
        f"{ARCHIVE} (CLIC record 3088, glider and powertrain mass-based dismantling)",
        "UVEK 2025 Manual treatment plant, WEEE scrap, plant lifetime and throughput",
    ]
    return {
        "bp-10799085709611fb": {
            "target": _native("Glider, for electric scooter", "RER", "kilogram"),
            "factor": 1,
            "reason": (
                "Use the same electric-scooter glider by kilogram, including the native end-of-life "
                "boundary. Retain the separately reported dismantling workload. Native treatment "
                "assumes incineration for the plastics and differs from the archived waste routes."
            ),
            "evidence": [f"{ARCHIVE} (CLIC record 3088)", "Exact UVEK 2025 electric scooter glider inventory"],
        },
        "bp-de7bbb22092c2263": {
            "target": {"recipe_ref": dismantling_id},
            "factor": 1,
            "reason": dismantling_reason,
            "evidence": dismantling_evidence,
            "recipe": _recipe(
                "Manual dismantling of electric scooter, facility only",
                "manual dismantling of electric scooter",
                "GLO",
                ((_native("Manual treatment plant, WEEE scrap", "GLO", "unit"), 1 / (2_500 * 1_000 * 25)),),
                dismantling_reason,
                dismantling_evidence,
                unit="unit",
            ),
        },
        "bp-e235ec08e7729377": {
            "target": _native("Maintenance, electric scooter, without battery", "CH", "unit"),
            "factor": 1,
            "reason": (
                "Use native lifetime servicing excluding the battery. The foreground specifies "
                "maintenance per vehicle-kilometre and the target retains the same replacement materials. "
                "The treatment route for replaced rubber remains a modelling difference."
            ),
            "evidence": [f"{ARCHIVE} (CLIC record 3089)", "Exact UVEK 2025 electric scooter maintenance inventory"],
        },
    }


def _provisional_sodium_nickel_battery():
    """Represent a commercial sodium–nickel chloride pack and its recycling workload."""
    study = "https://www.atlantis-press.com/article/125987285.pdf"
    workbook = "Premise premise-CLIC-UVEK 3227bdbd, lci-battery-capacity.xlsx, sodium–nickel chloride capacity records"
    pack_mass = 443.08
    cell_mass = 344.21
    ferronickel = 12.04 + 0.28 + 3.08
    refined_nickel = 128.76 - 0.25 * ferronickel
    salt = cell_mass - (refined_nickel + ferronickel + 49.84 + 11.20 + 7 + 0.39)
    assembly_power = (56.20 * 2.861 + 49.84 * 2.0 + 42.96 * 0.106) / pack_mass
    melt_heat = 70 * 2.4 * 3.6 / pack_mass
    production_id = "premise-provisional-sodium-nickel-chloride-battery"
    production_reason = (
        "Use the published commercial tubular sodium–nickel chloride pack balance. Represent chloride "
        "salts as industrial sodium chloride, beta-alumina as native alumina, and insulation as bulk silica. "
        "Account for the published nickel content, structural metals and control hardware once. Use the "
        "published rolling, sintering and salt-melt energy. Proprietary salts and additives, atomisation "
        "and plant-level assembly losses and utilities remain unquantified."
    )
    production_evidence = [workbook, f"{study} (Nikolic et al., sections 3.2.1 and Table 2)"]
    production_inputs = tuple(
        (supplier, amount / pack_mass)
        for supplier, amount in (
            (_native("Nickel, 99.5%, at plant", "GLO", "kilogram"), refined_nickel),
            (_native("Ferronickel, 25% Ni, at plant", "GLO", "kilogram"), ferronickel),
            (_native("Aluminium oxide, at plant", "RER", "kilogram"), 49.84),
            (_native("Steel, electric, chromium steel 18/8, at plant", "RER", "kilogram"), 38.91 + 11.20),
            (_native("Aluminium, production mix, wrought alloy, at plant", "RER", "kilogram"), 7),
            (_native("Silica sand, at plant", "DE", "kilogram"), 42.96 + 3.88 + 0.39),
            (_native("Battery BoP", "GLO", "kilogram"), 13.11),
            (_native("Synthetic rubber, at plant", "RER", "kilogram"), 0.01),
            (_native("Sodium chloride, powder, at plant", "RER", "kilogram"), salt),
        )
    ) + (
        (_native("Electricity, medium voltage, at grid", "CH", "kilowatt hour"), assembly_power),
        (_native("Natural gas, burned in industrial furnace 1MWth", "CH", "megajoule"), melt_heat),
    )
    retirement_id = "premise-provisional-sodium-nickel-chloride-battery-recovery"
    retirement_reason = (
        "Represent retired sodium–nickel chloride packs with separate collection, dismantling and "
        "electric remelting of their cells for recovery. Apply a screening haul of 100 km and "
        "0.5 kWh of electricity per kilogram of cell material. Treat the small separated plastic "
        "fraction. Use the cut-off convention without displacement credits. Recovery emissions, "
        "downstream mineral residue handling and supplier-specific transport remain unquantified."
    )
    retirement_evidence = [workbook, f"{study} (Nikolic et al., sections 3.2.3 and Figure 6)"]
    retirement_inputs = (
        (_native("Transport, freight, lorry, 16t-32t gross weight, fleet average", "RER", "ton kilometer"), 0.1),
        (_native("Manual treatment plant, WEEE scrap", "GLO", "unit"), 1 / (2_500 * 1_000 * 25)),
        (_native("Electricity, medium voltage, at grid", "RER", "kilowatt hour"), 0.5 * cell_mass / pack_mass),
        (
            _native("Disposal, plastics, mixture, 15.3% water, to municipal incineration", "CH", "kilogram"),
            0.53 / pack_mass,
        ),
    )
    return (
        {
            "target": {"recipe_ref": production_id},
            "factor": 1,
            "reason": production_reason,
            "evidence": production_evidence,
            "recipe": _recipe(
                "Sodium–nickel chloride battery manufacturing, provisional",
                "battery, Na-NiCl, rechargeable",
                "CH",
                production_inputs,
                production_reason,
                production_evidence,
            ),
        },
        {
            "target": {"recipe_ref": retirement_id},
            "reason": retirement_reason,
            "evidence": retirement_evidence,
            "recipe": _recipe(
                "Treatment of used sodium–nickel chloride battery, provisional",
                "used sodium–nickel chloride battery",
                "RER",
                retirement_inputs,
                retirement_reason,
                retirement_evidence,
            ),
        },
    )


def _provisional_stationary_lead_acid():
    """Use stationary UPS materials with native assembly utilities as a proxy."""
    reason = (
        "Use the UPS Product Environmental Footprint rules' bill of materials for stationary lead-acid "
        "battery hardware. Use native primary and secondary lead, native glass fibre as an AGM separator "
        "proxy, and only the electricity and heat from the native lead-acid battery manufacturing inventory "
        "to estimate assembly and formation. Preserve the recorded battery mass per kWh and the separate "
        "scrap handoff. The plant utilities, alloying supply, separator conversion, process lead releases "
        "and finished delivery remain uncertain."
    )
    evidence = [
        f"{ARCHIVE} (CLIC record 1442, stationary battery mass and separate scrap handoff)",
        "https://www.sazp.sk/dokument/f/ups-plynule-dodavky-energie.pdf (UPS rules, Tables 24 and 45)",
        "UVEK 2026 Lead acid battery, for lorry, electricity and heat exchanges",
    ]
    inputs = (
        (_native("Lead, primary, at plant", "GLO", "kilogram"), 0.12),
        (_native("Lead, secondary, at plant", "RER", "kilogram"), 0.48),
        (_native("Polypropylene, granulate, at plant", "RER", "kilogram"), 0.10),
        (_native("Sulphuric acid, liquid, at plant", "RER", "kilogram"), 0.10),
        (_native("Water, deionised, at plant", "CH", "kilogram"), 0.162),
        (_native("Glass fibre, at plant", "RER", "kilogram"), 0.020),
        (_native("Antimony, at refinery", "CN", "kilogram"), 0.018),
        (_native("Electricity, low voltage, production ENTSO-E, at grid", "ENTSO-E", "kilowatt hour"), 1.33),
        (_native("Heat, at cogen 1MWe lean burn, allocation heat", "RER", "megajoule"), 1.67),
    )
    return {
        "target": {"recipe_ref": "clic-provisional-stationary-lead-acid-battery"},
        "factor": 1,
        "reason": reason,
        "evidence": evidence,
        "recipe": _recipe(
            "Stationary lead-acid battery manufacturing, provisional",
            "battery, lead acid, rechargeable, stationary",
            "RER",
            inputs,
            reason,
            evidence,
        ),
    }


def _provisional_312_endpoints():
    """Build scoped material supply models for the remaining 3.12 uses."""
    fluoropolymer = "https://www.rsc.org/suppdata/d5/se/d5se00717h/d5se00717h1.pdf#page=5"
    vinylidene_reason = (
        "Model vinylidene fluoride from HFC-152a via chlorination and dehydrochlorination. Use the "
        "ideal net feed and caustic balance for neutralising both hydrogen chloride streams. Use the "
        "EPA reaction heat and the published screening electricity and deionised water inputs. "
        "No coproduct credit is assigned. The model omits unquantified catalyst turnover, purge and "
        "halogenated releases. Generic sewage treatment represents the saline effluent workload only."
    )
    vinylidene_evidence = [
        ARCHIVE,
        "https://patents.google.com/patent/US2722558A/en (precursor chlorination and VDF production)",
        "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=91016B1I.TXT (process 23 and reaction heat)",
        f"{fluoropolymer} (Table S8, screening electricity, water and wastewater)",
    ]
    vinylidene_id = "clic-provisional-vinylidene-fluoride"
    vinylidene_inputs = (
        (_native("1,1-difluoroethane, HFC-152a, at plant", "US", "kilogram"), 66.05 / 64.03),
        (_native("Chlorine, liquid, production mix, at plant", "RER", "kilogram"), 70.90 / 64.03),
        (_native("Sodium hydroxide, 50% in H2O, membrane cell, at plant", "RER", "kilogram"), 80 / 64.03 / 0.50),
        (_native("Water, deionised, water balance according to MoeK 2013, at plant", "US", "kilogram"), 4.278),
        (_native("Natural gas, burned in industrial furnace 1MWth", "CH", "megajoule"), 83.68 / 64.03),
        (_native("Electricity, medium voltage, at grid", "US", "kilowatt hour"), 1.230),
        (WASTEWATER, 0.008941),
    )
    pvdf_reason = (
        "Use the published polymerisation balance for one kilogram of polyvinylidene fluoride and the "
        "scoped vinylidene fluoride monomer helper. Represent the small peroxide initiator by the generic "
        "organic chemical supply and wax by paraffin. The industrial grade, monomer recovery, catalyst "
        "burden, unmeasured releases and freight are approximations or unquantified."
    )
    pvdf_evidence = [ARCHIVE, f"{fluoropolymer} (Table S7, PVDF polymerisation balance)", *vinylidene_evidence[1:]]
    pvdf_id = "clic-provisional-polyvinylidene-fluoride"
    pvdf_recipe = _recipe(
        "Polyvinylidene fluoride polymer, provisional",
        "polyvinylidene fluoride",
        "GLO",
        (
            (_native("Chemicals organic, at plant", "GLO", "kilogram"), 0.0084),
            (_native("Water, deionised, at plant", "CH", "kilogram"), 3.0458),
            (_native("Paraffin, at plant", "RER", "kilogram"), 0.0017),
            (_native("Electricity, medium voltage, at grid", "GLO", "kilowatt hour"), 12.3691),
            (WASTEWATER, 0.0031211),
        ),
        pvdf_reason,
        pvdf_evidence,
    )
    pvdf_recipe["inputs"].insert(0, {"recipe": vinylidene_id, "amount": 1.0652})
    barium_reason = (
        "Represent barium carbonate by thermal reduction of barite followed by soda ash precipitation. "
        "Use theoretical fresh feed per kilogram of dry carbonate and assume 90% fixed carbon in the coke. "
        "The screening process heat represents kiln and drying demand. Account for stoichiometric fossil "
        "carbon dioxide from the reductant. Ore losses, sulfide liquor handling and actual kiln energy "
        "remain unquantified. No coproduct credit is assigned."
    )
    barium_evidence = [
        ARCHIVE,
        "https://archive.epa.gov/epawaste/hazard/web/pdf/barium.pdf (section 3.1, barite and coke reduction)",
        "https://hpvchemicals.oecd.org/UI/handler.axd?id=7618b672-b87f-4cb7-b7ed-1e3a268d16e0 (soda ash precipitation)",
    ]
    barium_id = "clic-provisional-barium-carbonate"
    barium_recipe = _recipe(
        "Barium carbonate from barite, provisional",
        "barium carbonate",
        "GLO",
        (
            (_native("Barite, at plant", "RER", "kilogram"), 233.39 / 197.34),
            (_native("Petroleum coke, at refinery", "RER", "kilogram"), 24.02 / 197.34 / 0.90),
            (
                _native("Sodium carbonate from ammonium chloride production, at plant", "GLO", "kilogram"),
                105.99 / 197.34,
            ),
            (_native("Natural gas, burned in industrial furnace 1MWth", "CH", "megajoule"), 4.0),
        ),
        barium_reason,
        barium_evidence,
    )
    barium_recipe["inputs"].append(
        {
            "name": "Carbon dioxide, fossil",
            "categories": ["air"],
            "type": "biosphere",
            "unit": "kilogram",
            "amount": 88.02 / 197.34,
        }
    )
    return {
        "bp-73b5b823540eb127": {
            "target": {"recipe_ref": vinylidene_id},
            "factor": 1,
            "reason": vinylidene_reason,
            "evidence": vinylidene_evidence,
            "recipe": _recipe(
                "Vinylidene fluoride from HFC-152a, provisional",
                "vinylidene fluoride",
                "US",
                vinylidene_inputs,
                vinylidene_reason,
                vinylidene_evidence,
            ),
        },
        "bp-3e11dbba3332ecb2": {
            "target": {"recipe_ref": pvdf_id},
            "factor": 1,
            "reason": pvdf_reason,
            "evidence": pvdf_evidence,
            "recipe": pvdf_recipe,
        },
        "bp-effadcf67d6cad91": {
            "target": {"recipe_ref": barium_id},
            "factor": 1,
            "reason": barium_reason,
            "evidence": barium_evidence,
            "recipe": barium_recipe,
        },
        "bp-4535df8ba0d2a220": {
            "target": _native("Cobalt sulfate", "GLO", "kilogram"),
            "factor": 1,
            "reason": (
                "Use native cobalt sulfate per kilogram of dry salt for the specified hydroxide synthesis. "
                "Keep the CLIC sulfate dose and precipitation stage. The native inventory uses elemental "
                "cobalt feed and different process inputs and credits from the Chinese hydroxide refining route."
            ),
            "evidence": [ARCHIVE, "Exact UVEK 2025 cobalt sulfate reference and inventory"],
        },
    }


def _experimental_cases(decisions, include_38):
    """Only add fallbacks that cannot displace a reviewed supplier or purchase."""
    endpoints = provisional_endpoints()
    cases = {key: [owner] for key, owner in CASES.items()}
    retained = {}
    # Older snapshots lack the paired mass check. Preserve it wherever it
    # exists, including when generating a separate experimental checkout.
    pack, disposal = "bp-7a38e8a58e458e09", "bp-11eb77f35655db2a"
    if not any(
        item["recipe_id"] == "clic-sodium-nickel-chloride-battery-recovery"
        and any("paired_input" in group for group in item.get("reviewed_purchases", ()))
        for item in reviewed_recipe_alternatives(decisions[disposal])
    ):
        production, retirement = _provisional_sodium_nickel_battery()
        cases.update({key: WORKBOOK_SODIUM_BATTERIES for key in (pack, disposal)})
        endpoints[pack] = production
        retained[disposal] = retirement
    if include_38:
        for key, (owners, endpoint) in older_fallbacks().items():
            cases[key] = owners
            if endpoint.get("retain_reviewed"):
                retained[key] = endpoint
            else:
                endpoints[key] = endpoint
    for key in list(cases):
        decision = decisions[key]
        if decision["disposition"] != "keep":
            continue
        # Replacing a rule would also discard its other buyers and their evidence.
        # A retained rule may add an experimental owner only outside all existing
        # scopes. Match either identifier so an edited buyer cannot bypass them.
        if key in retained and decision.get("foregrounds"):
            approvals = (decision, *reviewed_native_alternatives(decision), *reviewed_recipe_alternatives(decision))
            cases[key] = [
                row
                for row in cases[key]
                if not any(
                    _reserved_buyer(
                        {"code": row[0], "identity": list(row[1])},
                        approval["foregrounds"],
                        approval.get("runtime_foreground_codes"),
                    )
                    for approval in approvals
                )
            ]
            if cases[key]:
                continue
        del cases[key]
        endpoints.pop(key, None)
        retained.pop(key, None)
    return cases, endpoints, retained


def write_experimental_resources(checkout, *, include_38=False):
    """Write a separately fingerprinted, scoped set of experimental resources."""
    root = checkout / "brightpath/data/migrations"
    crosswalk = root / "uvek/ecoinvent-to-uvek-2025.json"
    quality = root / "uvek/ecoinvent-3.12-to-uvek-2025-quality.json"
    manifest_path = root / "RESOURCE_MANIFEST.json"
    manifest = json.loads(manifest_path.read_bytes())
    resource = json.loads(crosswalk.read_bytes())
    review = json.loads(quality.read_bytes())
    review["experimental"] = True
    cases, endpoints, retained = _experimental_cases(review["decisions"], include_38)
    for endpoint in retained.values():
        if "recipe" in endpoint:
            resource["recipes"][endpoint["target"]["recipe_ref"]] = endpoint["recipe"]
    for endpoint in endpoints.values():
        endpoint["clear_shared_loss"] = True
    apply_clic_supplier_endpoints(resource, endpoints)
    for rule in resource["replace"]:
        if rule["id"] in endpoints:
            endpoint = endpoints[rule["id"]]
            rule.update(
                confidence=0.3,
                mapping_method="provisional_clic_supplier",
                classification="proxy",
                review_ref=intern_review(resource, {"rationale": endpoint["reason"], "evidence": endpoint["evidence"]}),
            )
    refresh_forward_coverage(resource)
    selected = select_profile_sign_rules(resource, UVEK_IMPORT_SOURCE)
    rules = {rule["id"]: rule for rule in selected["replace"]}
    for rule_id, owner_rows in cases.items():
        rule = rules[rule_id]
        foregrounds = [{"code": code, "identity": list(identity)} for code, identity, _ in owner_rows]
        if rule_id in retained:
            endpoint = retained[rule_id]
            decision = review["decisions"][rule_id]
            decision["provisional_foregrounds"] = foregrounds
            decision["provisional_reason"] = endpoint["reason"]
            if "recipe" in endpoint:
                alternate_rule = {**rule, "target": endpoint["target"]}
                decision["provisional_recipe"] = {
                    "recipe_id": endpoint["target"]["recipe_ref"],
                    "fingerprint": compatibility_rule_fingerprint(
                        resource, "replace", alternate_rule, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
                    ),
                    "foregrounds": foregrounds,
                    "reason": endpoint["reason"],
                    "evidence": endpoint["evidence"],
                }
            continue
        endpoint = endpoints[rule_id]
        fields = ("name", "reference product", "location", "unit")
        witnesses = {"source": {"identity": [rule["source"][field] for field in fields]}}
        if "recipe_ref" not in rule["target"]:
            witnesses["target"] = {"identity": [rule["target"][field] for field in fields]}
        review["decisions"][rule_id] = {
            "confidence": "low",
            "disposition": "keep",
            "fingerprint": compatibility_rule_fingerprint(
                resource, "replace", rule, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
            ),
            "foregrounds": foregrounds,
            "foreground_scope_evidence": [
                *(f"{ARCHIVE} (record {record_id})" for _, _, record_id in owner_rows if record_id is not None),
                *endpoint["evidence"],
            ],
            "reason": endpoint["reason"],
            "witnesses": witnesses,
        }
    for path, payload in ((crosswalk, resource), (quality, review)):
        previous = path.read_bytes()
        contents = (json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n").encode()
        (entry,) = (item for item in manifest["resources"] if item["path"] == path.relative_to(root).as_posix())
        if entry["sha256"] != hashlib.sha256(previous).hexdigest():
            raise ValueError(f"{path.name} does not match the committed manifest.")
        entry.update(sha256=hashlib.sha256(contents).hexdigest(), size=len(contents))
        path.write_bytes(contents)
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path, help="New directory outside the BrightPath working tree.")
    parser.add_argument("--include-38", action="store_true", help="Include the ecoinvent 3.8 cohort fallbacks.")
    args = parser.parse_args()
    source = Path(__file__).resolve().parents[1]
    destination = args.destination.resolve()
    if destination.is_relative_to(source):
        parser.error("The experimental checkout must be outside the working tree.")
    destination.mkdir()
    with subprocess.Popen(["git", "archive", "HEAD", "brightpath"], cwd=source, stdout=subprocess.PIPE) as process:
        with tarfile.open(fileobj=process.stdout, mode="r|") as archive:
            archive.extractall(destination, filter="data")
        if process.wait():
            raise RuntimeError("Could not extract the committed BrightPath checkout.")
    write_experimental_resources(destination, include_38=args.include_38)
    print(f"Prepared low-confidence CLIC supplier fallbacks in {destination}.")


if __name__ == "__main__":
    main()
