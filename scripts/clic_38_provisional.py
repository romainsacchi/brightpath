"""Scoped screening substitutes for CLIC inventories that enter from ecoinvent 3.8."""

ARCHIVE = "https://zenodo.org/records/24278693"
CRENNA = "https://ars.els-cdn.com/content/image/1-s2.0-S0921344921002287-mmc2.xlsx"
BACKFILL = "https://doi.org/10.1016/j.scitotenv.2023.162038"
FLOTATION = "https://clic.psi.ch/datasets/treatment-of-sulfidic-tailings-flocculation-flotation-process/"
PALM = "https://clic.psi.ch/datasets/farming-and-supply-of-fresh-fruit-bunches-ffbs-for-palm-oil/"
GREET = "https://afdc.energy.gov/files/u/publication/cradle_to_grave_report.pdf#page=108"
PALM_FERTILISERS = "https://doi.org/10.1111/gcbb.12618"

FOILS = (
    ("833a5adc620142afbacfb60e9b478396", "copper collector foil, for Li-ion battery", 1221),
    ("8bfb4c21da1b227c7216d3d25222ce7e", "aluminium collector foil, for Li-ion battery", 1222),
)
SULFATES = (
    ("0d99268527c69a5be285db833ded7b6f", "NMC111 hydroxide", 1218),
    ("5a4cc0809eb041f32d14ea69eca5fd08", "NMC811 hydroxide", 1228),
    ("4537e18c918a2b1900ac12d4881c9ea8", "NMC955 hydroxide", 1295),
)
BACKFILL_OWNER = (
    "cc64a55064944ea3ee02d0b7e14d3c38",
    "treatment of sulfidic tailings, generic, backfilling",
    "sulfidic tailings, generic",
    "GLO",
    2731,
)
FLOTATION_OWNER = (
    "67780eb3b201f2ca4f73e17d005d5fcf",
    "treatment of sulfidic tailings, flocculation-flotation process",
    "sulfidic tailings, generic",
    "GLO",
    2732,
)
PALM_OWNER = (
    "bf8663827716cb01263382b5eab52f97",
    "farming and supply of fresh fruit bunches (FFBs) for palm oil",
    "Fresh Fruit Bunches (FFBs) production",
    "ID",
    1599,
)
VINYL_OWNER = ("a4173814fdaff92b50538363e2b2abf1", "vinyl carbonate", "vinyl carbonate", "GLO", 1229)


def _scopes(entries):
    return [(code, (name, product, location, "kilogram"), record) for code, name, product, location, record in entries]


def _direct(name, location, reason, *evidence, unit="kilogram", factor=1):
    return {
        "target": {"name": name, "reference product": name, "location": location, "unit": unit},
        "factor": factor,
        "reason": reason,
        "evidence": [ARCHIVE, *evidence],
    }


def _helper(key, name, product, reason, evidence, inputs, *, factor=1):
    return {
        "target": {"recipe_ref": f"clic-provisional-38-{key}"},
        "factor": factor,
        "reason": reason,
        "evidence": [ARCHIVE, *evidence],
        "recipe": {
            "name": name,
            "reference product": product,
            "location": "GLO",
            "unit": "kilogram",
            "rationale": reason,
            "evidence": [ARCHIVE, *evidence],
            "inputs": [
                {
                    "name": supplier,
                    "reference product": supplier,
                    "location": location,
                    "unit": unit,
                    "type": "technosphere",
                    "amount": amount,
                }
                for supplier, location, unit, amount in inputs
            ],
        },
    }


def fallbacks():
    """Return the archived owners and their provisional supplier definitions."""
    acid = "Sulphuric acid, liquid, at plant"
    power = "Electricity, medium voltage, production CN, at grid"
    heat = "Heat, natural gas, at industrial furnace 1MW"
    sewage = "Treatment, sewage, to wastewater treatment, class 3"
    kg, kwh, mj = "kilogram", "kilowatt hour", "megajoule"
    foil_scope = _scopes((code, name, name, "GLO", record) for code, name, record in FOILS)
    sulfate_scope = _scopes((code, name, name, "GLO", record) for code, name, record in SULFATES)
    backfill = _scopes((BACKFILL_OWNER,))
    flotation = _scopes((FLOTATION_OWNER,))
    palm = _scopes((PALM_OWNER,))
    foil = _helper(
        "foil-rinse",
        "Treatment of foil pretreatment residue, provisional",
        "foil pretreatment residue",
        "Treat the documented acid-and-caustic residue as aqueous pretreatment waste. Use one litre per "
        "kilogram and a generic sewage plant as a screening burden. Bulk neutralisation, dissolved metals "
        "and salt removal are unspecified.",
        [CRENNA],
        [(sewage, "CH", "cubic meter", 0.001)],
        factor=-1,
    )
    return {
        **{
            rule: (foil_scope, {**foil, "retain_reviewed": True})
            for rule in ("bp-6e3f61d03dd09ea6", "bp-bce58f1fed0f56b1", "bp-58981d0406fe685b")
        },
        "bp-8fa6bb43a07f3b4e": (
            sulfate_scope,
            _helper(
                "manganese-sulfate",
                "Manganese sulfate, provisional",
                "manganese sulfate, dry equivalent",
                "Represent the published metal dissolution route for dry-equivalent sulfate. Fresh metal and "
                "acid use the molecular balance and a 97 percent recovery. Use screening utility allowances "
                "for purification. The route omits impurity-treatment burdens and uses representative metal.",
                ["https://company-announcements.afr.com/asx/emn/5eafcfbd-347b-11ed-a4b1-da7fa416e624.pdf", GREET],
                [
                    ("Manganese, at regional storage", "RER", kg, 54.94 / 151.0 / 0.97),
                    (acid, "RER", kg, 98.08 / 151.0 / 0.97),
                    (power, "CN", kwh, 0.45),
                    (heat, "CH", mj, 2),
                ],
            ),
        ),
        "bp-656e502f8a1766b9": (
            flotation,
            _helper(
                "pam",
                "Polyacrylamide flocculant, provisional",
                "polyacrylamide",
                "Use the stoichiometric acrylonitrile feed for dry polyacrylamide and screening polymer "
                "manufacturing utilities. Commercial polymer grade and wastewater handling are unspecified.",
                [
                    FLOTATION,
                    "https://environmentclearance.nic.in/writereaddata/Online/TOR/02_Mar_2017_200739483PNJUITDKPFR.pdf",
                ],
                [
                    ("Acrylonitrile from Sohio process, at plant", "RER", kg, 53.06 / 71.08),
                    (power, "CN", kwh, 0.5),
                    (heat, "CH", mj, 3),
                ],
            ),
        ),
        "bp-14c85826881a6371": (
            flotation,
            {
                "retain_reviewed": True,
                "reason": "Keep the recorded plant-gate treatment volume using the existing generic treatment helper. "
                "Mineral flotation reagents, acidity and pretreatment are unknown.",
                "evidence": [FLOTATION],
            },
        ),
        "bp-15948a5ae97a4177": (
            backfill,
            _helper(
                "pet-fibre",
                "Polyester fibre, provisional",
                "fibre, polyester",
                "Use one kilogram of native PET resin and native PET fleece conversion as a fibre-forming "
                "proxy. The source gives no spinning technology, finishing or delivery model.",
                [BACKFILL],
                [
                    ("Polyethylene terephthalate, granulate, amorphous, at plant", "RER", kg, 1),
                    ("Fleece production, polyethylene terephthalate", "RER", kg, 1),
                ],
            ),
        ),
        "bp-2636fda034da7300": (
            backfill,
            _direct(
                "CEM I cement, at plant",
                "CH",
                "Use native Portland cement for the separately purchased "
                "ordinary Portland cement. Keep its mass. The European source market includes delivery.",
                BACKFILL,
            ),
        ),
        "bp-17a0829ff4fde55d": (
            backfill,
            _direct(
                "CEM III, B cement, GGBFS with burdens, at plant",
                "CH",
                "Use the native high-slag cement "
                "as a Type S blend proxy. It contains 73 percent slag and significant clinker. The precise "
                "slag content, upstream blast furnace allocation and grinding differ from the US inventory.",
                BACKFILL,
            ),
        ),
        "bp-fc047c72b6020ab2": (
            _scopes((VINYL_OWNER,)),
            _helper(
                "vinylene-carbonate",
                "Vinylene carbonate, provisional",
                "vinyl carbonate",
                "Use the documented ethylene carbonate feedstock and a representative demand for process "
                "utilities. Chlorinated intermediates, net amine use, product yield and purge treatment are "
                "incomplete. Keep this process estimate separate from the ethylene carbonate used as electrolyte solvent.",
                [
                    "https://www.yongtaitech.com/upload/202207/22/202207221035361743.pdf",
                    "https://reportdocs.static.szse.cn/UpFiles/rasinfodisc1/202303/RAS_202303_60DBAE1EEC174B3C8B4CE3BD334A9BCE.pdf",
                ],
                [("Ethylene carbonate, at plant", "CN", kg, 1.15), (power, "CN", kwh, 1), (heat, "CH", mj, 5)],
            ),
        ),
        "bp-ae632332ea38e930": (
            palm,
            _direct(
                "xx Compost, at plant",
                "CH",
                "Use native fresh-weight compost as a screening supply. "
                "Its green-waste feedstock, climate, water content and handling differ from oil-palm residues.",
                PALM,
                "https://jurnal.uns.ac.id/arj/article/view/40784",
            ),
        ),
        "bp-ab4e383b592be518": (
            palm,
            _direct(
                "Urea, as N, at regional storehouse",
                "RER",
                "Use field-documented urea as the representative "
                "nitrogen carrier per kilogram of N. Native manufacturing and delivery represent Europe.",
                PALM,
                PALM_FERTILISERS,
            ),
        ),
        "bp-342b0acc67aa560e": (
            palm,
            _direct(
                "Phosphate rock, as P2O5, beneficiated, dry, at plant",
                "MA",
                "Use field-documented rock phosphate "
                "per kilogram of P2O5. The native mine geography and omitted finished delivery are proxy assumptions.",
                PALM,
                PALM_FERTILISERS,
            ),
        ),
        "bp-498d9c2e6fa6b060": (
            palm,
            _direct(
                "Potassium chloride, as K2O, at regional storehouse",
                "RER",
                "Use field-documented muriate of potash "
                "per kilogram of K2O. Native supply and delivery represent Europe.",
                PALM,
                PALM_FERTILISERS,
            ),
        ),
        "bp-afd07e4d1223d368": (
            palm,
            _direct(
                "Irrigation, sprinkler",
                "CH",
                "Use sprinkler irrigation as a volume-based supply scenario. "
                "The published inventory provides no irrigation equipment or water-source details.",
                PALM,
                unit="cubic meter",
            ),
        ),
    }
