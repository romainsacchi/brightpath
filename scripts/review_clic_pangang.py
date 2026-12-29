"""Pangang residue receipts and oxide exhaust treatment for RAWCLIC.

The blast furnace row has a positive recovered-product reference.
The converter and extraction rows have negative waste references.
All helpers supply one positive kilogram of stock or receiving service.
"""

from math import pi

if __package__:
    from scripts.clic_chemical_utilities import material, release
else:
    from clic_chemical_utilities import material, release


EXHAUST = "clic-xichang-oxide-exhaust"
IRON = "clic-pangang-blast-furnace-slag-to-yard"
STEEL = "clic-pangang-converter-slag-to-yard"
TAILINGS = "clic-pangang-extraction-tailings-receipt"
_WORKBOOK = "https://zenodo.org/records/15075067/files/V_LCIs_BW_Final_v1.xlsx"
_SELECTION = "https://ars.els-cdn.com/content/image/1-s2.0-S0921344925005865-mmc3.xlsx"
_PARALLEL = "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx"
_IRON_REPORT = "https://www.pzhsteel.com.cn/Uploads/Huanjing/f730aa62bda24a229448ae0965f87a1d.pdf"
_STEEL_REPORT = "https://www.pzhsteel.com.cn/Uploads/Huanjing/4bc2d9c8e64944edb8a5dcf59757878e.pdf"
_RAIL = "Transport, freight, rail, diesel, without particle filter"
_RAIL_SOURCE = (
    "https://api.xch3.com/Resource/BPPfile/2022-11-24/20221124171600634.pdf#page=12 "
    "(Panzhihua city plan, section on the Pangang freight locomotive fleet)"
)
_STORAGE = (
    "https://doi.org/10.3390/su13084540 (Xie et al., Tables 1–2, loader fuel proxy)",
    "https://www.asa-inc.org.au/uploads/default/files/asa_qrg_3_steel_furnace_slag_guide.pdf#page=1 "
    "(Australasian Slag Association, steel furnace slag loose bulk density)",
    "https://www.fhwa.dot.gov/publications/research/infrastructure/structures/97148/ssa2.cfm (steel slag storage)",
)


def _records(rows):
    return [
        f"{_WORKBOOK} (PR3_V2O5_CN_PanSteel, rows {rows})",
        f"{_SELECTION} (LCI_Review&Analysis_Details, row 149, Chen et al.)",
        "https://www.energy.ca.gov/sites/default/files/2021-12/CEC-500-2021-051.pdf#page=110 "
        "(Figure B-1 and Table B-1, crude steel and separate pentoxide production)",
    ]


def _storage(fraction):
    # The same initial storage allowance used for the Brazilian steel receipt.
    # Xie reports loader fuel in mineral extraction. Use one pass as a proxy.
    return [
        material(
            "Diesel, burned in building machine, with particle filter",
            fraction * 0.19 * 35.8 / 1000,
            "GLO",
            "megajoule",
        ),
        release(
            "Occupation, industrial area",
            fraction * 0.5 / (2 * 1650),
            ("natural resource", "land"),
            "square meter-year",
        ),
    ]


def _rail(km):
    return material(_RAIL, km / 1000, "CH", "ton kilometer")


def _iron():
    return {
        "name": "Blast furnace slag at the receiving yard, Pangang",
        "reference product": "blast furnace slag at recovery handoff",
        "unit": "kilogram",
        "location": "CN",
        "inputs": [
            {
                "recipe": "cutoff-stock-23009c697573b89d369f",
                "amount": 1.0,
                "zero_burden_supplier": {
                    "rule_id": "bp-d45620b85ed56ffc",
                    "source_profile": {"family": "ecoinvent", "version": "3.12", "system_model": "cutoff"},
                    "profile_review_sha256": "7000597a5bfade2d8da91655a61ce745b7e4da12ed6b4000973524da29d77595",
                },
            },
            _rail(3),
        ],
        "rationale": (
            "Keep the positive cut-off product reference and model one transfer to the West yard. "
            "Zhang's VTM iron inventory lists slag as an output. Its coal, ore, coke and slag rates "
            "reproduce the four PR3 amounts on the same 1080 kg pig iron basis before allocation. "
            "Count the recorded mass once as recovered stock at the yard. Pangang reports pots moved "
            "by rail and a haul exceeding 2 km. Assume 3 km with Swiss diesel freight as a proxy. "
            "The exact distance, traction and shunting effort are unknown. Stop before cooling and "
            "processing. Do not charge ironmaking, grant a credit or add a second slag disposal."
        ),
        "evidence": [
            *_records("26–49, 128"),
            f"{_PARALLEL} (Zhang et al., inventory_chemical, rows 153–168)",
            f"{_IRON_REPORT}#page=149 (Pangang ironworks, printed p. 27, rail to West slag yard)",
            "https://patents.google.com/patent/CN113060947A/zh#description (Pangang haul in the background section)",
            _RAIL_SOURCE,
            "UVEK 2025 Swiss diesel freight and the existing verified positive blast furnace slag cut-off stock.",
        ],
    }


def _steel():
    recovery = 0.15
    return {
        "name": "Receipt of converter slag at Baguanghe, Pangang",
        "reference product": "receipt of steel converter slag",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            _rail(12),
            {"recipe": "steel-312-recovery-handoff-f30d412c1215c5b3", "amount": recovery},
            *_storage(1 - recovery),
        ],
        "rationale": (
            "Receive the outgoing steel slag separately from the vanadium slag product and the ironworks slag. "
            "Use the reported 12 km converter-to-yard journey and Swiss diesel rail as a proxy. "
            "Use the regional 2016 estimate of 15% use of vanadium-bearing steel slag. "
            "Assign 85% to initial storage at the historic yard with one loader pass, six months, "
            "2 m depth and 1650 kg/m³ loose density. The later combined plant recovery figure covers "
            "several streams. Actual recovery, storage duration and traction are uncertain. "
            "Exclude downstream processing, avoided products, pile releases and final disposal. "
            "Review vanadium and chromium fate separately before interpreting toxicity."
        ),
        "evidence": [
            *_records("29, 43–49, 128"),
            "https://www.safehoo.com/Essay/Metallurgy/202406/5738930.shtml "
            "(Qian, Sichuan Metallurgy 39(5), 2017, converter haul and Baguanghe, pp. 46–48)",
            "https://www.pzhsteel.com.cn/Uploads/Huanjing/2f5626d4191e455eb6c33e7e3f69055d.pdf#page=4 "
            "(steelworks report, rail transport)",
            "https://m.fx361.com/news/2016/1218/20967282.html (Panzhihua steel slag utilization, introduction)",
            "https://xbzrkx.cdut.edu.cn/cn/article/pdf/preview/8ab73f4d-8d6e-4470-9bdf-539a36134598.pdf#page=2 "
            "(section 4, historical disposal at Baguanghe)",
            f"{_STEEL_REPORT}#page=22 (Table 2.9-3, later combined recovery)",
            "https://doi.org/10.19741/j.issn.1673-4831.2022.1063 (environmental measurements near the yard)",
            _RAIL_SOURCE,
            *_STORAGE,
            "UVEK 2025 Swiss diesel freight, diesel machinery and the reviewed recovery handoff for converter slag.",
        ],
    }


def _tailings():
    return {
        "name": "Receipt and staging of sodium-route extraction tailings, Pangang",
        "reference product": "receipt of vanadium extraction tailings",
        "location": "CN",
        "unit": "kilogram",
        "inputs": _storage(1),
        "rationale": (
            "Use the mass sent out of the pentoxide stage as the tailings received. The same allocation "
            "factor gives 25.44 parts of residue per 28 of vanadium slag feed. Pangang reported about 16 "
            "parts of tailings per 20 of slag. Zhuoyue documents purchases from Pangang in 2013 and 2014. "
            "Model initial staging for storage or sale with one loader pass, six months, 2 m depth and "
            "1650 kg/m³ as a steel residue proxy. No furnace landfill, freight after handoff or recovery "
            "credit. Net purge, moisture, residence and buyer are uncertain. If gross recirculation is "
            "included, the mass handled is overstated. Review leaching and permanent disposal separately. "
            "The helper does not estimate site toxicity."
        ),
        "evidence": [
            *_records("69–82, 123–129"),
            "https://patents.google.com/patent/CN101838743B/zh#description "
            "(Pangang, annual slag and extraction tailings volumes and storage)",
            "https://pdf.dfcfw.com/pdf/H2_AN201512080011817311_01.pdf#page=74 "
            "(Zhuoyue 2015 filing, pp. 3, 52 and 73–74, supplies and completed tailings contracts)",
            "https://www.chinagygfw.com/article/show.php?itemid=226 "
            "(Panzhihua industrial waste demonstration base, Pangang tailings in vanadium products)",
            "https://static.cninfo.com.cn/finalpage/2023-04-01/1216304065.PDF#page=36 "
            "(Pangang, sodium route leach recycle)",
            *_STORAGE,
            "UVEK 2025 diesel machinery and industrial land occupation.",
        ],
    }


def xichang_exhaust():
    """Model the final oxide vent per kg of carrier gas on the mass basis of Table S3."""
    # Use the joint PM rate per actual m³ of C-8 exhaust. No allocation by
    # tonnes of flake versus trioxide, and no claim that both run all year.
    flow = pi * (1.65 / 2) ** 2 * (6.28 + 1.44) * 3_600
    volume = 353 / 273.15 * 1_013.25 / 837.87 / 1.293
    fine = (0.203 + 0.0475) * volume / flow
    coarse = (0.406 + 0.095) * volume / flow - fine
    # Replacement media only. Production of PET fleece is a processing
    # service. Charge the polymer separately, as for drainage geotextiles.
    felt = volume / (0.7 * 60 * 8_280 * 2) * 0.5
    return {
        "name": "Filtration of final vanadium oxide exhaust, Xichang",
        "reference product": "filtration of vanadium oxide exhaust",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            material("Polyethylene terephthalate, granulate, amorphous, at plant", felt),
            material("Fleece production, polyethylene terephthalate", felt),
            release("Particulate Matter, < 2.5 um", fine, ("air",)),
            release("Particulate Matter, > 2.5 um and < 10um", coarse, ("air",)),
        ],
        "rationale": (
            "For PR1 row 23 only, use 20.53 kg of process exhaust per kg of oxide. The recorded "
            "1019.3145 MJ equals 20.53 times 49.65. Zhang reports 20.5 waste gas on a tonne basis "
            "and a separate gas purchase. No exhaust heating value is evidenced. Model the booked "
            "vent with Xichang flake furnace bag filtration, air density at local conditions and "
            "the combined C-8 outlet PM rates. Treat fan power, cleaning and internal dust return "
            "as included in the stage utilities. Charge replacement polyester felt. No flare, fuel "
            "offset, dust credit or added upstream kiln. The gas basis, dust composition, utility "
            "coverage and filter specification are uncertain. Exclude particles above 10 µm, "
            "unreported gaseous releases, filter disposal and capital. Check fuel volumes separately."
        ),
        "evidence": [
            f"{_WORKBOOK} (PR1_V2O5_CN_CaRoasting, rows 9–23, especially D20:D23)",
            "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923000630-mmc1.pdf#page=11 "
            "(Zhang et al., section S1, Tables S3 and S8, Equation S3 and model assumptions)",
            "https://sthjt.sc.gov.cn/sthjt/c103939/2022/9/30/70b4670ddb8947cbb7"
            "d1501cb867dd4b/files/fb76264dcad647b5a5377414d06ed3ff.pdf#page=185 "
            "(Xichang assessment, PDF pp. 60–61, 77, 172 and 180–186, C-8 outlets 115 and 116)",
            "https://www.mee.gov.cn/ywgz/fgbz/bz/bzwb/shjbh/swrwpfbz/201104/W020130206493271651074.pdf#page=8 "
            "(GB 26452, standard reference conditions for dry gas)",
            "https://www.mee.gov.cn/ywgz/fgbz/bz/bzwb/other/hjbhgc/201210/W020121023554837220222.pdf#page=25 "
            "(HJ 2020, sections 6.6–6.7 and 6.10, sizing, two-year bag life, air density and pressure drop)",
            "https://www.mee.gov.cn/gkml/hbb/bgth/201012/W020221215579221314732.pdf#page=18 "
            "(aluminium dry filtration design study, Figs. 6–7, needle felt 0.6–0.8 m/min as a proxy)",
            "https://senhomedustcollect.com/products/polyester-needle-felt-dust-collector-filter-bag "
            "(polyester needle felt option at 500 g/m²)",
            "https://www.refineryproject.atlanticltd.com.au/Schedule%209%20-%20Specifications%20List/"
            "6033-G-00-F-002_0%20-%20Area%2000.pdf#page=24 "
            "(Windimurra project, fusion and flake production, bag filter 40DEX502 and internal powder return)",
            "UVEK 2025, RER amorphous PET and PET fleece processing, separate resin and manufacturing.",
        ],
    }


def reviewed_pangang_recipes():
    """Yield the separately scoped Pangang receipts and vent service."""
    yield IRON, _iron()
    yield STEEL, _steel()
    yield TAILINGS, _tailings()
    yield EXHAUST, xichang_exhaust()


def pangang_auxiliary():
    """Document the statistical proxy used alongside named converter supplies."""
    return {
        "reason": (
            "Preserve the workbook's generic inorganic auxiliary as a statistical allowance. The source "
            "market supplies an unweighted twenty-substance proxy for an unspecified chemical. UVEK "
            "has the same average concept at the plant gate. Retain the kilogram amount, the separate "
            "fluorspar and limestone, and the original warning. The salt nutrient bases, grades and "
            "supply mixes differ. The mill lists alloys, slag formers and internal dust recycling. "
            "No specific additive is identified. Check this assumption if the material becomes known."
        ),
        "evidence": [
            *_records("36–49"),
            f"{_STEEL_REPORT}#page=15 (Tables 2.5-1, 2.9-3 and section 2.7, supplies and dust recovery)",
            "Ecoinvent cut-off 3.10 and 3.12, global inorganic chemical market and production metadata. "
            "UVEK 2025, Chemicals inorganic, at plant, global average proxy.",
        ],
    }
