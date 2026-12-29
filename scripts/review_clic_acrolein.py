"""Rebuild the delivered acrolein scenario for the SHIFT6m quinoline purchase.

Adapted data © 2026 Artur Schweidtmann, ChemE-as-Code process library,
Process Intelligence Research, Delft University of Technology (CC BY 4.0).
The original design is an unreviewed concept. The UVEK implementation,
auxiliary models and estimates of additional releases are BrightPath's.
"""

if __package__:
    from scripts.clic_chemical_utilities import PLANT_EVIDENCE, plant_units
else:
    from clic_chemical_utilities import PLANT_EVIDENCE, plant_units

ACROLEIN = "clic-shift6m-acrolein"
RULE = "bp-2704d0618401b3d9"
_LIBRARY = "https://raw.githubusercontent.com/ChemE-as-Code/process-library/147b2e556f090af3690f60ad8bde6ba5cdd536af/"
_STACK = "non-urban air or from high stacks"
_GROUND = "urban air close to ground"
_PRODUCT = 7500.01
_TOWERS = 22936.29 / 10000
_CATALYST = 1.09375
_INHIBITOR = 11.25
_COAT = _CATALYST * (1.0 * 0.37 + 1.7 * 0.42) / 2.7

_RATIONALE = (
    "Supply 1 kg inhibited commercial acrolein, about 97% by mass, delivered in bulk. Use the isolated propylene "
    "oxidation concept with heat recovery. Incinerate the acid side stream on site and buy only support gas supply. "
    "Count combustion carbon once in the stack balance. Charge all burdens to acrolein. There is no recovered acid "
    "or exported heat credit. The separate lean-water purge receives biological treatment. Include evaporative "
    "cooling, hydroquinone, catalyst replacement, disposal, plant and regional freight. Stack losses are modelled. "
    "Leaks, vapour return, treatment, catalyst composition and utilities use industrial analogues. Plant, market, "
    "abatement and co-product assumptions are uncertain. This is a screening scenario for the SHIFT6m purchase only. "
    "Test the sensitivity of toxicity scores to acrolein emissions. Adapted data © 2026 Artur Schweidtmann, "
    "ChemE-as-Code process library, Process Intelligence Research, Delft University of Technology, CC BY 4.0. "
    "BrightPath adds UVEK supplies, auxiliary production, waste management, delivery and estimated emissions."
)

_EVIDENCE = (
    _LIBRARY
    + "processes/acrolein-1/lca/dataset.yaml (Unreviewed 60 kt/a concept v0.3.0, one hour, streams S20, S23, S26 and S32)",
    _LIBRARY
    + "processes/acrolein-1/DESIGN.md (D-008 to D-016, recovery, inhibition, heat integration and acid incineration)",
    _LIBRARY + "processes/utility-cooling-tower/lca/dataset.yaml (10 MW tower v0.2.0, water and energy)",
    _LIBRARY + "LICENSE-DATA (Data attribution and scope)",
    "https://creativecommons.org/licenses/by/4.0/ (CC BY 4.0)",
    "https://www.ncbi.nlm.nih.gov/sites/books/NBK589593/ (IARC, commercial acrolein and inhibitor concentrations)",
    "https://patentimages.storage.googleapis.com/70/ed/da/6c163563c11ec2/CN110357189A.pdf#page=8 "
    "(Puyang Huaxing, paragraph 0060, treated outlet benchmark)",
    "https://atlas.cheme-as-code.org/lci/proxy/hydroquinone/ (Hock feed estimate, mass allocation with acetone)",
    "https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2019-11/JRC109279_LVOC_Bref.pdf#page=447 "
    "(JRC LVOC Table 8.5, phenol plant utility analogy for inhibitor)",
    "https://patents.google.com/patent/US5821390A/en (Example A, two catalyst loadings)",
    "https://patents.google.com/patent/DE2909597A1/de (Example 1a, supported oxide constituents and wet preparation)",
    "https://patents.google.com/patent/US4298763A/en (Example 1, mixed oxide formula)",
    "https://19january2017snapshot.epa.gov/sites/production/files/2015-04/documents/solder_ch2.pdf#page=19 "
    "(US EPA solder LCA, primary lead and copper proxy for bismuth, 14 to 1)",
    "https://eur-lex.europa.eu/legal-content/EN/TXT/PDF/?uri=CELEX%3A32022D2427#page=26 "
    "(EU 2022/2427, thermal oxidation NOx range, engineering proxy)",
    "https://www.epa.gov/toxics-release-inventory-tri-program/tri-basic-data-files-calendar-years-1987-present "
    "(Alabama 2022–2025, TRIFD 36590DGSSCDEGUS, acrolein, fugitive to stack ratio only)",
    "https://www.epa.gov/sites/default/files/2020-09/documents/5.2_transportation_and_marketing_of_petroleum_liquids.pdf#page=5 "
    "(US EPA AP-42 5.2, dedicated tank vapour balance loading analogy)",
    "https://www.atsdr.cdc.gov/toxprofiles/tp124.pdf#page=146 " "(ATSDR, vapour pressure and density)",
    "https://enky-afina.ru/f/323_handbook_on_biodegradation_and_biological_treatment_of_hazardous_organic_compounds_martin_h.pdf#page=24 "
    "(Biological treatment of acrolein, Knowles and Wyatt and Kincannon et al.)",
    "https://doi.org/10.1016/j.scitotenv.2020.140323 (High-strength acrylic acid wastewater COD removal analogue)",
    "https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2019-11/PP_revised_BREF_2015.pdf#page=783 "
    "(JRC, aerobic electricity per BOD removed, oxygen demand analogy)",
    "https://www.cnhu.com/productChemicalsInfo/163/zh-cn (Commercial bulk delivery)",
    "https://euromcontact.org/wp-content/uploads/2025/11/EuromContact_LCA_Guidance_v3-2-1.pdf#page=36 "
    "(Table 17, European bulk freight defaults from PEF guidance)",
    *PLANT_EVIDENCE,
)


def _buy(name, amount, location="RER", unit="kilogram"):
    return {
        "type": "technosphere",
        "name": name,
        "reference product": name,
        "unit": unit,
        "location": location,
        "amount": amount / _PRODUCT,
    }


def _release(name, amount, categories=("air", _STACK), unit="kilogram"):
    return {
        "type": "biosphere",
        "name": name,
        "categories": list(categories),
        "amount": amount / _PRODUCT,
        "unit": unit,
    }


def _catalyst_inputs():
    # Two lengths of coated bed at equal bulk density. Use the documented
    # Mo12Ni8.5Fe2BiP0.06K0.06Si10 composition as an analogue for the shell.
    coat = _COAT
    core = _CATALYST - coat
    oxide_mass = 12 * 143.95 + 8.5 * 74.692 + 159.69 + 0.5 * 465.96 + 0.03 * (141.94 + 94.196) + 10 * 60.084
    formula = coat / oxide_mass
    bismuth = formula * 208.98
    # The patent specifies a magnesium silicate carrier. Use MgSiO3.
    # The US EPA inventory proxy assigns half the scaled load to each metal.
    # Native nitric acid is expressed per kg of pure acid in solution.
    acid = 63.012 * (2 * 8.5 + 3 * 2 + 3) * formula + coat * 0.02805
    return [
        {"recipe": "clic-reformer-technical-molybdenum-oxide", "amount": 12 * 143.95 * formula / _PRODUCT},
        {"recipe": "clic-dry-magnetite-for-ammonia-catalysts", "amount": 2 * 55.845 * formula / 0.714 / _PRODUCT},
        _buy("Nickel, 99.5%, at plant", formula * 8.5 * 58.693 / 0.995, "GLO"),
        _buy("Copper, primary, at refinery", 7 * bismuth, "GLO"),
        _buy("Lead, primary, at plant", 7 * bismuth, "GLO"),
        _buy("Phosphoric acid, industrial grade, 85% in H2O, at plant", formula * 0.06 * 97.994),
        _buy("Potassium hydroxide, at regional storage", formula * 0.06 * 56.106),
        _buy("Magnesium oxide, at plant", core * 40.304 / 100.388),
        _buy("Silica sand, at plant", core * 60.084 / 100.388 + formula * 10 * 60.084, "DE"),
        _buy("Nitric acid, 50% in H2O, at plant", acid),
        _buy("Ammonia, steam reforming, liquid, at plant", (12 * 6 / 7 * 17.031 * formula) + coat * 0.113),
        # Approximate one kilogram of mixed oxides per patent batch.
        # Allow 4.5 MJ/kg evaporated and 3 MJ/kg for carrier firing and calcination.
        _buy("Heat, natural gas, at industrial furnace 1MW", 4.5 * 4.56 * coat + 3 * _CATALYST, "CH", "megajoule"),
        _buy("Disposal, hazardous waste, 0% water, to underground deposit", _CATALYST, "DE"),
    ]


def _air_emissions():
    # Neither nitrogen nor excess oxygen is a pollutant. Use them to
    # reconstruct the normal dry exhaust volume and bracket thermal NOx.
    dry_volume = 22.414 * (36593.32827 / 28.0134 + 2240.071568 / 31.999 + 3939.495761 / 44.0095)
    acrolein = 0.09708802429
    # Aggregate the four pairs of TRI results (lb/lb). This uses only the
    # split, never the unreported amount of acrolein made at this mixed site.
    ratio = (65 + 75.9 + 70.7 + 93.8) / (158 + 132.6 + 212.8 + 152.9)
    # One bulk loading displacement at saturation, followed by a closed
    # vapour return to the same 99.9% oxidiser as the process off-gas.
    vapour = (274 / 760 * 101325) * (_PRODUCT / 840) * 0.056064 / (8.31446 * 298.15)
    return [
        _release("Acrylic acid", 0.05292023282),
        _release("Acetaldehyde", 0.2464013816),
        _release("Acrolein", acrolein + 0.001 * vapour),
        _release("Acrolein", acrolein * ratio, ("air", _GROUND)),
        _release("Propylene", 0.6925942055),
        _release("Propane", 0.1336184805),
        _release("Methane, fossil", 0.04038197961),
        _release("Carbon monoxide, fossil", 0.6201882801),
        _release("Carbon dioxide, fossil", 3939.495761 + 0.999 * vapour * 3 * 44.0095 / 56.064),
        _release("Acetic acid", 0.005894750567),
        _release("Nitrogen oxides", dry_volume * (5 + 130) / 2 * 1e-6),
        _release("Water", (5514.415318 + 12008.503 * _TOWERS) / 1000, ("air",), "cubic meter"),
    ]


def _purge():
    # Use the S20 mass fractions. The stream table contains the two
    # acids, not the acetaldehyde mentioned in the general treatment note.
    water = 1889.52
    acrolein = water * 0.000010292
    acrylic = water * 0.001407395
    acetic = water * 0.001641949
    cod_acrolein = acrolein * 3.5 * 32 / 56.064
    cod_acrylic = acrylic * 3 * 32 / 72.063
    cod_acetic = acetic * 2 * 32 / 60.052
    # Conservative removal of acrolein, near-complete degradation of the
    # readily biodegradable acids. Assume aerobic mineralisation of removed
    # carbon. The native unpolluted treatment supplies only hydraulic services.
    abated = 0.80 * cod_acrolein + 0.99 * (cod_acrylic + cod_acetic)
    carbon = 0.8 * acrolein * 3 / 56.064 + 0.99 * (acrylic * 3 / 72.063 + acetic * 2 / 60.052)
    releases = [
        _release("Carbon dioxide, fossil", carbon * 44.0095, ("air", _GROUND)),
        _release("Acrolein", 0.20 * acrolein, ("water",)),
        _release("Acetic acid", 0.01 * acetic, ("water",)),
        _release("COD, Chemical Oxygen Demand", 0.01 * cod_acrylic, ("water", "surface water")),
        _release("Water", (water * 0.996940363 + 5875.05 * _TOWERS) / 1000, ("water",), "cubic meter"),
    ]
    return abated, releases


def reviewed_acrolein():
    """Return the inhibited, isolated commercial chemical at the European user."""
    abated, water_releases = _purge()
    return {
        "name": "Acrolein, commercial grade, inhibited, by propylene oxidation, delivered",
        "reference product": "acrolein, inhibited",
        "unit": "kilogram",
        "location": "RER",
        "inputs": [
            _buy("Propylene, at plant", 6376.66 + _INHIBITOR * 0.3735),
            _buy("Benzene, at plant", _INHIBITOR * 0.3457),
            _buy("Oxygen, liquid, at plant", _INHIBITOR * 0.2838),
            # The steam supplier already buys feed water. The 1070.3 kW is
            # the reboiler deficit after use of internally generated steam.
            _buy("Steam, for chemical processes, at plant", 3193.62 + 1070.3 * 3.6 / 2.75 + _INHIBITOR * 2.55),
            _buy("Natural gas, high pressure, at consumer", 403.82 * 50, unit="megajoule"),
            _buy(
                "Electricity, medium voltage, at grid",
                1379.4352 + _TOWERS * 193.97 + _INHIBITOR * 0.19 + abated,
                unit="kilowatt hour",
            ),
            _buy("Tap water, water balance according to MoeK 2013, at user", _TOWERS * 17883.56),
            _buy("Water, deionised, water balance according to MoeK 2013, at plant", _COAT * 4.56),
            _buy(
                "Treatment, sewage, unpolluted, to wastewater treatment, class 3",
                (1889.52 + _TOWERS * 5875.05) / 1000,
                "CH",
                "cubic meter",
            ),
            _buy("Chemical plant, organics", _PRODUCT * plant_units(60_000.08), unit="unit"),
            _buy(
                "Transport, freight, lorry, 32t-40t gross weight, fleet average", _PRODUCT * 0.13, unit="ton kilometer"
            ),
            _buy("Transport, freight, rail", _PRODUCT * 0.24, unit="ton kilometer"),
            _buy("Transport, barge tanker", _PRODUCT * 0.27, unit="ton kilometer"),
            *_catalyst_inputs(),
            *_air_emissions(),
            *water_releases,
        ],
        "rationale": _RATIONALE,
        "evidence": list(_EVIDENCE),
    }


def reviewed_quinoline_acrolein():
    """Bind the delivered product to the original SHIFT6m acrolein purchase."""
    return {
        "target": {"recipe_ref": ACROLEIN},
        "recipe": reviewed_acrolein(),
        "factor": 1,
        "reason": (
            "The SHIFT6m 8-hydroxyquinoline process buys 0.5862 kg acrolein per 0.8 kg of output without an assay. "
            "Use inhibited commercial product on the recorded mass basis only for this purchase. The public "
            "propylene oxidation design isolates acrolein and burns the acid side stream. No acid sale, fuel "
            "credit or second combustion burden is included. Regional transport, catalyst, wastewater performance "
            "and non-stack emissions are estimates. Toxicity scores depend strongly on the release scenario. "
            "A plant-specific measurement or a pure-acrolein requirement would require reassessment."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC 4055, publication 6256, index 5)",
            "https://data.mendeley.com/datasets/w3gyzc4x5s/1 (SHIFT6m, LP:8-hydroquinoline)",
            *_EVIDENCE,
        ],
    }
