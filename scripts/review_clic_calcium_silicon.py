"""Calcium–silicon stock and unbaked electrode paste for the Australian ferronickel case."""

ALLOY = "clic-ferronickel-calcium-silicon"
PASTE = "clic-calcium-silicon-electrode-paste"
CALCINED_COKE = "clic-anode-grade-calcined-petroleum-coke"
_NEELIS = (
    "https://dspace.library.uu.nl/bitstream/handle/1874/20683/NW%26SE-2005-74.pdf?sequence=1#page=19 "
    "(Neelis et al., Table 7, calcium silicon electrode composition and separate carbon factors)"
)
_LANGIS = "https://gq.mines.gouv.qc.ca/documents/examine/GM71550/GM71550RAP001.pdf"
_BREF = (
    "https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2020-01/JRC107041_NFM_bref2017.pdf"
)
_POWER = "Electricity, medium voltage, at grid"
_TAP = "Tap water, water balance according to MoeK 2013, at user"
_STACK = "non-urban air or from high stacks"
_NMVOC = "NMVOC, non-methane volatile organic compounds"


def _supply(name, location, amount, unit="kilogram"):
    return {
        "type": "technosphere",
        "name": name,
        "reference product": name,
        "amount": amount,
        "location": location,
        "unit": unit,
    }


def _flow(name, amount, categories=("air",), unit="kilogram"):
    return {"type": "biosphere", "name": name, "amount": amount, "unit": unit, "categories": list(categories)}


def _soft_pitch(kg):
    # The public soft-binder process already reviewed for Bell Bay, per kg of pitch.
    # Only this distillation stage transfers. Anthracite calcination and shipment do not.
    return [
        _supply("Tar, at coke plant", "GLO", kg * 1.015286182608222),
        _supply("Soda, powder, at plant", "RER", kg * 0.000507643091304111),
        _supply("Lubricating oil, at plant", "RER", kg * 9.419599583087393e-5),
        _supply("Coke oven gas, at plant", "GLO", kg * 0.8647300443724055, "megajoule"),
        _supply("Steam, for chemical processes, at plant", "RER", kg * 0.11659546521072822),
        _supply(_POWER, "RER", kg * 0.04821317822803098, "kilowatt hour"),
        _supply(_TAP, "RER", kg * 0.953922285731381),
        _flow("Dinitrogen monoxide", kg * 8.647300443724055e-8),
        _flow(_NMVOC, kg * 4.233856191052132e-6),
        _flow("Benzene", kg * 3.3789288205080857e-7),
        _flow("Phenol", kg * 4.731233610954315e-7),
        _flow("Ammonia", kg * 3.94833515458753e-10),
    ]


def _paste():
    # Fiskaa residual site power excludes anthracite calcination. The process model
    # for petroleum coke already includes calcination and recovered energy.
    return {
        "name": "Söderberg paste, petroleum coke and soft pitch, unbaked, at plant",
        "reference product": "Söderberg paste, petroleum coke and soft pitch, unbaked",
        "location": "NO",
        "unit": "kilogram",
        "inputs": [
            {"recipe": CALCINED_COKE, "amount": 0.85},
            *_soft_pitch(0.15),
            _supply(_POWER, "NO", 1.1217623845769178 - 0.75 * 1000 / 950, "kilowatt hour"),
            _supply(_TAP, "NO", 0.7325),
            _flow("Benzo(a)pyrene", 1.290218636334576e-9),
            _flow("Benzo(a)pyrene", 4.789463004949141e-9, ("water",)),
        ],
        "rationale": (
            "Use 85% petroleum coke and 15% pitch from the calcium–silicon electrode estimate. The Vizag rotary "
            "calciner represents the first input. Use the soft-binder distillation stage from the public "
            "Bell Bay review. Use the Fiskaa residual site power after removing anthracite calcination for mixing, "
            "casting and shared duties, and the annual benzo[a]pyrene emissions per unit of paste. Use the separate "
            "Shizuishan cooling-loss proxy. These operating data cover other blends. Exclude the anthracite, "
            "its calciner, Australian delivery and electrode use in the furnace."
        ),
        "evidence": [
            _NEELIS,
            "https://niva.brage.unit.no/niva-xmlui/bitstream/handle/11250/212862/5042_200dpi.pdf?isAllowed=y&sequence=2#page=87 (Fiskaa production and water circuits)",
            "https://www.norskeutslipp.no/no/Diverse/Virksomhet/?CompanyID=6262 (2019–2023 Fiskaa releases, electricity and output tables)",
            "https://doi.org/10.3389/fceng.2025.1695423 (section 2.1, anthracite calciner feed, product and power)",
            "https://19562085.s21i.faiusr.com/61/ABUIABA9GAAg6NeAjgYo4bazzQc.pdf#page=19 (Table 3-6, cooling-water make-up and blowdown)",
            "https://wiredspace.wits.ac.za/server/api/core/bitstreams/912629dc-1e2d-4eea-ba4b-965d6d0aa5ff/content#page=94 (Table 8-4, observed binder grade)",
            "https://wiredspace.wits.ac.za/server/api/core/bitstreams/912629dc-1e2d-4eea-ba4b-965d6d0aa5ff/content#page=113 (Table 8-20, soft pitch and coproducts)",
            "https://qxb-img-osscache.qixin.com/qianlima/2022%E5%B9%B47%E6%9C%8813%E6%97%A5%E6%8B%9F%E5%8F%97%E7%90%86%E7%9A%84%E5%BB%BA%E8%AE%BE%E9%A1%B9%E7%9B%AE%E7%8E%AF%E5%A2%83%E5%BD%B1%E5%93%8D%E6%8A%A5%E5%91%8A%E4%B9%A6%E5%85%AC%E7%A4%BA%28%E6%B2%B3%E5%8D%97%E5%8D%9A%E6%B5%B7%E5%8C%96%E5%B7%A5%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%29-%E6%B2%B3%E5%8D%97%E5%8D%9A%E6%B5%B7%E5%8C%96%E5%B7%A5%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%E7%84%A6%E6%B2%B9%E5%8A%A0%E5%B7%A5%E6%89%A9%E8%83%BD%E6%8A%80%E6%94%B9%E9%A1%B9%E7%9B%AE%E7%8E%AF%E5%A2%83%E5%BD%B1%E5%93%8D%E6%8A%A5%E5%91%8A%E4%B9%A6%EF%BC%88%E9%80%81%E5%AE%A1%E7%89%88%EF%BC%89.pdf#page=144 (Figures 2-10 to 2-12 and Table 2-60, distillation utilities analogue)",
            "https://qxb-img-osscache.qixin.com/qianlima/2022%E5%B9%B47%E6%9C%8813%E6%97%A5%E6%8B%9F%E5%8F%97%E7%90%86%E7%9A%84%E5%BB%BA%E8%AE%BE%E9%A1%B9%E7%9B%AE%E7%8E%AF%E5%A2%83%E5%BD%B1%E5%93%8D%E6%8A%A5%E5%91%8A%E4%B9%A6%E5%85%AC%E7%A4%BA%28%E6%B2%B3%E5%8D%97%E5%8D%9A%E6%B5%B7%E5%8C%96%E5%B7%A5%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%29-%E6%B2%B3%E5%8D%97%E5%8D%9A%E6%B5%B7%E5%8C%96%E5%B7%A5%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%E7%84%A6%E6%B2%B9%E5%8A%A0%E5%B7%A5%E6%89%A9%E8%83%BD%E6%8A%80%E6%94%B9%E9%A1%B9%E7%9B%AE%E7%8E%AF%E5%A2%83%E5%BD%B1%E5%93%8D%E6%8A%A5%E5%91%8A%E4%B9%A6%EF%BC%88%E9%80%81%E5%AE%A1%E7%89%88%EF%BC%89.pdf#page=165 (Tables 2-74–2-77, refining releases)",
            "https://qxb-img-osscache.qixin.com/qianlima/2022%E5%B9%B47%E6%9C%8813%E6%97%A5%E6%8B%9F%E5%8F%97%E7%90%86%E7%9A%84%E5%BB%BA%E8%AE%BE%E9%A1%B9%E7%9B%AE%E7%8E%AF%E5%A2%83%E5%BD%B1%E5%93%8D%E6%8A%A5%E5%91%8A%E4%B9%A6%E5%85%AC%E7%A4%BA%28%E6%B2%B3%E5%8D%97%E5%8D%9A%E6%B5%B7%E5%8C%96%E5%B7%A5%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%29-%E6%B2%B3%E5%8D%97%E5%8D%9A%E6%B5%B7%E5%8C%96%E5%B7%A5%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%E7%84%A6%E6%B2%B9%E5%8A%A0%E5%B7%A5%E6%89%A9%E8%83%BD%E6%8A%80%E6%94%B9%E9%A1%B9%E7%9B%AE%E7%8E%AF%E5%A2%83%E5%BD%B1%E5%93%8D%E6%8A%A5%E5%91%8A%E4%B9%A6%EF%BC%88%E9%80%81%E5%AE%A1%E7%89%88%EF%BC%89.pdf#page=173 (Table 2-78 and sections 2.6.2 and 6.2, analogue wastewater treatment)",
        ],
    }


def _alloy():
    # Allocate the tapped alloy by mass across saleable crushed grades. Only
    # the material lost during crushing needs replacement after tapping.
    crushing_dust = 0.0004
    tapped = 1 / (1 - crushing_dust)
    furnace = 9.5
    auxiliary = furnace * 63668 / 645071
    # Table 52 gives daily cooling losses and maximum active power. Match that
    # design point to the process and auxiliary energy per kg of tapped metal.
    days = (furnace + auxiliary) / (101.5 * 1000 * 24)
    evaporated = 1100 * days
    blowdown = 305 * days
    # BREF Table 8.34 (plant R, furnace C) supplies periodic concentrations in mg/Nm³,
    # except PCDD/F in ng/Nm³. China's inventory guide supplies a volume proxy.
    gas = 60
    stack = ("air", _STACK)
    coke = 7122 * 3.6 / 1000
    paste = 0.12
    # Count the limestone CO2 once. Partition the default carbon estimate between
    # CO2, CO and methane on a carbon basis, retaining measured VOCs separately.
    coke_and_paste_co2 = 2.39 + 0.32
    carbonate_co2 = 0.9 * 0.97 * 44.009 / 100.086
    carbon_monoxide = 0.02334
    methane = 0.001
    fossil_co2 = coke_and_paste_co2 + carbonate_co2 - 44.009 * (carbon_monoxide / 28.010 + methane / 16.043)
    inputs = [
        _supply("Silica sand, at plant", "DE", 1.50),
        _supply("Limestone, crushed, for mill", "CH", 0.90),
        _supply("Hard coal coke, at plant", "RER", coke, "megajoule"),
        {"recipe": PASTE, "amount": paste},
        _supply("Steel, low-alloyed, at plant", "RER", paste * 389 / 5368),
        _supply("Electricity, high voltage, at grid", "RER", furnace + auxiliary, "kilowatt hour"),
        _supply("Electric arc furnace converter", "RER", 4e-11, "unit"),
        _supply("Water, decarbonised, at plant", "RER", (evaporated + blowdown) * 1000),
        _supply("Treatment, sewage, unpolluted, to wastewater treatment, class 3", "CH", blowdown, "cubic meter"),
        _flow("Water", evaporated, unit="cubic meter"),
        _flow("Carbon dioxide, fossil", fossil_co2, stack),
        _flow("Carbon monoxide, fossil", carbon_monoxide, stack),
        _flow("Methane, fossil", methane, stack),
        _flow("Nitrogen oxides", gas * 34.3e-6, stack),
        _flow("Sulfur dioxide", gas * 48.3e-6, stack),
        _flow(_NMVOC, gas * 8.57e-6, stack),
        _flow("PAH, polycyclic aromatic hydrocarbons", gas * 0.00001e-6, stack),
        _flow("Dioxins, measured as 2,3,7,8-tetrachlorodibenzo-p-dioxin", gas * 0.0008e-12, stack),
        _flow("Particulate Matter, < 2.5 um", gas * 22e-6, stack),
        _flow("Particulate Matter, < 2.5 um", 0.0004 + crushing_dust),
    ]
    return {
        "name": "Calcium–silicon alloy, 30/60, cast and crushed, at plant",
        "reference product": "Calcium–silicon alloy, 30/60, cast and crushed",
        "location": "RER",
        "unit": "kilogram",
        "inputs": [{**entry, "amount": tapped * entry["amount"]} for entry in inputs],
        "rationale": (
            "Represent bulk crushed alloy at a European plant. Use the European limestone and coke charge with "
            "internal slag return. Use silica sand for quartzite and unburned coke at its reported fuel value. "
            "Apply the Langis FeSi75 ratio of auxiliary to process power for handling, collection, cooling, casting "
            "and crushing. Its casing-to-paste ratio and closed-loop cooling losses at design power are analogues. "
            "Model non-contact purge with the Swiss unpolluted treatment and leave out domestic water. Use a generic "
            "furnace service. Use 97% CaCO₃ as a high-purity stone scenario. Use the independent electrode and reductant carbon factors, "
            "partitioning CO and methane using FeSi estimates. Combine European furnace concentrations with 60 "
            "normal cubic metres per kilogram as a gas-volume proxy. Model the reported plant dust value despite "
            "its exceedance of the reported limit, separate building and crusher losses, and treat particles as "
            "fine for screening. Allocate all smelting burdens to alloy and share by mass across crushed sizes. "
            "Assume separated fume is usable at the gate with no avoided-product credit. Exclude wire manufacture, "
            "fine grinding, packaging and final delivery. Plant, grade, haul and fume outlet are uncertain."
        ),
        "evidence": [
            "https://doi.org/10.1016/j.jclepro.2012.08.010 (Haque and Norgate, Table 7, Australian scenario)",
            "https://zenodo.org/records/15075067/files/Ni_LCIs_BW_Final_v2.xlsx (PR9_FeNi_AU_Laterites)",
            "https://doi.org/10.5151/1982-9345-30882 (Barro Alto, section 3.2, coarse and fine CaSi in ferronickel)",
            _BREF + "#page=873 (European Commission, Table 8.7, liquid alloy charge and coke energy)",
            _BREF + "#page=888 (Tables 8.12 and 8.25, building and crusher dust, internal slag return)",
            _BREF + "#page=906 (Table 8.34, plant R, furnace C, periodic concentrations)",
            _LANGIS + "#page=243 (Canadian Metals, Table 47, auxiliary electricity, steel casing and paste)",
            _LANGIS + "#page=268 (Table 52 and section 18.5.3, maximum power and cooling water)",
            _NEELIS,
            "https://nora.nerc.ac.uk/id/eprint/15887/1/Reconnaissance_assessment_of_high-purity_limestone_plus_references.pdf#page=2 "
            "(British Geological Survey, Table 1, lower edge of the high-purity class)",
            "https://eprints.nmlindia.org/id/eprint/5785/1/6.01-6.17.PDF#page=1 "
            "(National Metallurgical Laboratory, sections I and II.2, quartzite grade)",
            "https://siroka.ofz.company/prilohy/msds-casi-en.pdf#page=3 (OFZ CaSi 30/60, section 3.1)",
            "https://siroka.ofz.company/prilohy/TL-009-EN.pdf#page=1 (OFZ fume capture, specification and outlets)",
            "https://www.enviroportal.sk/eia/dokument/276365#page=5 (Široká casting and crushing)",
            "https://www.mee.gov.cn/uplodfile/3140%E9%93%81%E5%90%88%E9%87%91%E8%A1%8C%E4%B8%9A%E7%B3%BB%E6%95%B0%E6%89%8B%E5%86%8C.pdf#page=12 "
            "(Chinese Ministry of Ecology and Environment, silico-calcium exhaust volume only)",
            "https://files.sciengine.com/pdfs/1007-7545/9DE56A51D4D84BB28DD9947A31C0A471.pdf#page=3 "
            "(Table 4, FeSi direct CO estimate)",
            "https://archive.ipcc-nggip.iges.or.jp/public/2006gl/pdf/3_Volume3/V3_4_Ch4_Metal_Industry.pdf#page=39 "
            "(IPCC, Table 4.7, FeSi75 methane)",
            "UVEK 2025 furnace capital proxy as in the reviewed ferro-silicon inventory",
        ],
    }


def reviewed_calcium_silicon_recipes():
    """Rebuild the two public plant-gate models for the ferronickel review."""
    return {PASTE: _paste(), ALLOY: _alloy()}


def reviewed_ferronickel_alloy():
    """Return the supplier used only for the scoped two-gram ferronickel purchase."""
    recipe = _alloy()
    return {
        "target": {"recipe_ref": ALLOY},
        "recipe": recipe,
        "factor": 1,
        "reason": (
            "Haque and Norgate Table 7 names calcium–silicon for refining ferronickel. The Australian RAWCLIC "
            "workbook uses the same amount of sodium silicate as a proxy. Only the exact 0.002 kg alloy purchase "
            "in record 4727 uses this route. Preserve the separate ferrosilicon and electrode purchases. Use a "
            "European plant-gate supply of cast, crushed 30/60 alloy at medium confidence. The supplier, size "
            "and delivery are unknown. The power mix strongly affects ionising radiation. The European estimate "
            "raises that EF 3.1 score by about 29% of the eight matched positive inputs. This approval does not "
            "cover purchases of sodium silicate."
        ),
        "evidence": recipe["evidence"][:4]
        + [
            "https://zenodo.org/records/24278693 (CLIC record 4727, publication 6928, index 7)",
            "See the calcium–silicon and electrode paste helpers for utilities, materials, releases and boundaries.",
        ],
    }
