"""Public supply estimate for the two etheramine collectors used at Germano.

Cooling utilities adapted from the ChemE-as-Code process library, Process Intelligence
Research, Delft University of Technology, © 2026 Artur Schweidtmann (CC BY 4.0).
Scale make-up, blowdown and electricity to the circulating flow.
"""

if __package__:
    from scripts.clic_chemical_utilities import UTILITY_EVIDENCE, material, release, utilities
    from scripts.review_clic_quinoline_phenols import _nickel_balance
else:
    from clic_chemical_utilities import UTILITY_EVIDENCE, material, release, utilities
    from review_clic_quinoline_phenols import _nickel_balance

RULE = "bp-820e87227aaea38c"
COLLECTORS = "clic-samarco-ether-amine-collectors"
_SURFACE = ("water", "surface water")


def reviewed_collectors():
    """Supply one kg of commercial collectors, weighted by purchases before on-site dilution."""
    mono_share = (25.5 + 4.21) / (25.5 + 4.21 + 91.0)
    # kg/kmol. Each added aminopropyl group takes one acrylonitrile and two H2.
    # 30% neutralisation per amine group, with water in the 98% acid retained.
    addition = 53.064 + 2 * 2.016
    acetate = 0.30 * 60.052
    mono_mass = 158.28 + addition
    di_mass = 186.34 + 2 * addition
    mono = mono_share / (mono_mass + acetate / 0.98)
    di = (1 - mono_share) / (di_mass + 2 * acetate / 0.98)
    acid = acetate * (mono + 2 * di)
    bases = mono_mass * mono + di_mass * di

    # Work back from the finished bases, using the molar yields for each
    # isolated intermediate. Only the C12 stream passes through both cycles.
    second = di / 0.83
    intermediate = second / 0.87
    first_c10 = mono / 0.85
    first_c12 = intermediate / 0.85
    c10, c12 = first_c10 / 0.90, first_c12 / 0.90
    alcohol = 158.28 * c10 + 186.34 * c12
    nitrile = (c10 + c12) * 1.04 + intermediate * 1.226 / 1.20
    charged = nitrile * 53.064
    purchased = charged / (1 - (0.00531 + 0.238) / 1000)
    hydrogen = 2 * 2.016 * (first_c10 + first_c12 + second)
    first_feed = first_c10 * (158.28 + 53.064) + first_c12 * (186.34 + 53.064)
    second_feed = second * (di_mass - 2 * 2.016)
    precursor = intermediate * (186.34 + addition)
    throughput = first_feed + bases + precursor + second_feed

    # Return filtered nickel to service. Allow for net catalyst make-up and
    # activation. Neutralise the KOH catalyst and discharge the dissolved salts.
    ni = _nickel_balance(0.0031 * (first_feed + second_feed) / 0.9652)
    koh = 2 * (c10 + c12) + 0.002 * first_feed
    hcl = koh / 56.106 * 36.461 + ni["acid"]
    fresh = ni["rinse"] + koh + 0.01 * precursor
    wastewater = fresh + ni["caustic"] + hcl * 0.70 / 0.30 + 18.01528 * (koh / 56.106 - 2 * ni["sodium"] / 22.990)
    # Recycle ammonia. Send captured salt solution and spent metal to
    # external recovery, without credits. Destroy unrecovered organic material.
    ammonia = 0.008 * di * di_mass
    captured = ammonia * 0.99
    scrub_acid = captured * 98.079 / (2 * 17.031)
    scrub_water = (captured + scrub_acid) * 0.85 / 0.15
    residue = alcohol + charged + hydrogen - bases
    lost_nitrile = nitrile - mono - 2 * di
    lost_carbon = 10 * (c10 - mono) + 12 * (c12 - di) + 3 * lost_nitrile
    # The native treatment already reports NOx and ammonia per kg burnt.
    lost_nitrogen = lost_nitrile - residue * (0.000181 / 46.006 + 0.00001 / 17.031)

    drum = 18.1 / 200 * (mono_share / 0.85 + (1 - mono_share) / 0.87)
    freight = (
        alcohol
        + purchased
        + hydrogen
        + acid / 0.98
        + 2 * koh
        + hcl / 0.30
        + ammonia
        + scrub_acid
        + ni["nickel"] / 0.995
        + ni["aluminium"]
        + 2 * ni["caustic"]
    )
    inputs = [
        material("Fatty alcohol, petrochemical, at plant", alcohol),
        material("Acrylonitrile from Sohio process, at plant", purchased),
        material("Hydrogen production, steam methane reforming of natural gas, 25 bar", hydrogen, "CH"),
        material("Acetic acid, 98% in H2O, at plant", acid),
        material("Potassium hydroxide, at regional storage", koh),
        material("Hydrochloric acid, 30% in H2O, at plant", hcl),
        material("Nickel, 99.5%, at plant", ni["nickel"] / 0.995, "GLO"),
        material("Aluminium, primary, at plant", ni["aluminium"]),
        material("Sodium hydroxide, 50% in H2O, membrane cell, at plant", ni["caustic"]),
        material("Ammonia, steam reforming, liquid, at plant", ammonia),
        material("Sulphuric acid, liquid, at plant", scrub_acid),
        material("Disposal, hazardous waste, 0% water, to underground deposit", ni["precipitate"], "DE"),
        material("Process-specific burdens, hazardous waste incineration plant", residue, "CH"),
        material("Hazardous waste incineration plant", residue / (20_000_000 * 40), "CH", "unit"),
        *utilities(
            annual=30_000,
            power=0.7 / 3.6 * throughput,
            heat=1.2 * 2.75 * throughput + 3 * (ni["nickel"] + ni["aluminium"]),
            cooling=70 * throughput,
            fresh=fresh + scrub_water,
            wastewater=wastewater,
            nitrogen=0.06 * throughput,
            region="US",
            heat_source="Heat, from natural gas",
        ),
        material("Steel sheet, uncoated, recycling share 2000 (37% Rec.)", drum, "CH"),
        material("Transport, freight, rail", 0.240 * freight, unit="ton kilometer"),
        material("Transport, barge", 0.270 * freight, unit="ton kilometer"),
        material(
            "Transport, freight, lorry, fleet average",
            0.130 * freight + (1.430 + 0.690) * (1 + drum),
            unit="ton kilometer",
        ),
        material("Transport, transoceanic container ship", 9.342 * (1 + drum), "OCE", "ton kilometer"),
        release("Acrylonitrile", purchased - charged, ("air",)),
        release("Ammonia", ammonia - captured),
        release("Hydrogen", ni["hydrogen_evolved"]),
        release("Carbon dioxide, fossil", lost_carbon * 44.0095),
        release("Nitrogen", lost_nitrogen * 14.007),
        release("Potassium I", koh / 56.106 * 39.098, _SURFACE),
        release("Sodium I", ni["sodium"], _SURFACE),
        release("Chloride", hcl / 36.461 * 35.453, _SURFACE),
    ]
    recipe = {
        "name": "Etheramine collectors for iron ore flotation, 30% neutralised, delivered",
        "reference product": "etheramine flotation collectors",
        "location": "BR",
        "unit": "kilogram",
        "inputs": inputs,
        "rationale": (
            "Only CLIC 4575, exchange 8. Ferreira reports 25.5 and 4.21 g of monoamines and 91 g of diamine "
            "per tonne of concentrate. The sum rounds to the recorded 121 g. Guedes confirms the 25/75 split "
            "and 30% neutralisation at Samarco. Preserve the purchase mass. Model both monoamines as PA-14 F "
            "and the diamine as Tomah DA-16, partially neutralised with acetic acid. Include manufacture, "
            "waste treatment, steel drums and delivery to Germano. The mine prepares the dilute solution. "
            "The alcohol grades, production yields, energy and US supply route are estimates. "
            "This review does not cover actual amine oxides."
        ),
        "evidence": [
            "https://zenodo.org/records/15075067/files/Fe_LCIs_BW_Final_v1.xlsx (PR1_CrudeSteel_BR, rows 17–22)",
            "https://www.repositorio.ufop.br/handle/123456789/3508 (Ferreira, p. 66 and Table 4.7, Germano)",
            "https://repositorio.ufmg.br/bitstream/1843/BUOS-9C9FSA/1/monografia_thiago_santos_guedes.pdf#page=57 "
            "(Guedes, Samarco deliveries, Table 3.5, 3% dilution at the mine and Eq. 3.20)",
            "https://repositorio.ufmg.br/server/api/core/bitstreams/b2c0ffb2-14dd-4cfa-99f1-cfab8525fe33/content#page=70 "
            "(Matos, pp. 69–72, PA14F-30 identity, acetate, densities. M73 is a comparable diamine only.)",
            "https://patentimages.storage.googleapis.com/fc/05/f4/d10f0ec0fc6079/US20040167044A1.pdf#page=4 "
            "(Tomah DA-16, isododecyloxypropyl-1,3-diaminopropane)",
            "https://patents.google.com/patent/US20180251603A1/en (Examples 1a and 2, C8 etheramine process proxy. "
            "Use molar ratios and isolated yields for both chains.)",
            "https://patents.google.com/patent/US3253040A/en (Example IV, C10 hydrogenation yield check)",
            "https://patents.google.com/patent/US6232488B1/en (Table 1, 3.1 kg Ni per tonne of nitrile as replacement proxy)",
            "https://nopr.niscpr.res.in/bitstream/123456789/30843/1/IJCT%205%284%29%20199-208.pdf#page=3 "
            "(Choudhary and Sane, Ni-Al precursor and Table 5 RN1 aluminium)",
            "https://www.sciencedirect.com/science/article/pii/S0926860X02006014 (alloy leaching and hydrogen)",
            "https://atlas.cheme-as-code.org/processes/fatty-amines-1/ (fatty amine proxy, capacity and net ammonia only)",
            "https://emis.vito.be/en/bat/tools-overview/sheets/acid-scrubber (99% capture, 15% ammonium sulfate)",
            "https://www.epa.gov/sites/default/files/2020-09/documents/acrylonitrile.pdf#page=26 "
            "(EPA Table 6, controlled storage and fugitive losses as a proxy for handling at the amine plant)",
            "https://www.dora.lib4ri.ch/eawag/islandora/object/eawag%3A17353/datastream/PDF/"
            "Geisler-2004-Production_of_fine_and_speciality_chemicals-%28published_version%29.pdf#page=6 "
            "(Geisler et al., Table 2, low utilities per kg of each step output for a solvent-free route)",
            "https://img.uline.com/is/content/uline/TS-25832pdf#page=4 (steel drum mass proxy, assume 200 L fill)",
            "https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng (reagent freight proxy)",
            "https://investors.airproducts.com/node/19081 (Wisconsin amine plant, possible origin only)",
            "https://www.travelmath.com/distance/from/Janesville%2C%2BWI/to/Newark%2C%2BNJ (road proxy, 1,430 km)",
            "https://mfcova.com/ports/distances/newark-to-santos/ (sea freight scenario, 9,342 km)",
            "https://www.rome2rio.com/pt/s/Porto-de-Santos/Ouro-Preto (road proxy to Germano, 690 km)",
            *UTILITY_EVIDENCE[1:],
        ],
    }
    return {
        "target": {"recipe_ref": COLLECTORS},
        "factor": 1,
        "recipe": recipe,
        "reason": "Only Samarco's recorded purchase of flotation collectors under the amine oxides label.",
        "evidence": recipe["evidence"][:5],
    }
