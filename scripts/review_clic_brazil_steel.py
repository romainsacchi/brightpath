"""Supplier scenarios for the three remaining purchases and services in RAWCLIC PR1.

The unit of manganese is kg Mn in steelmaking alloys. The ore market
is expressed in kg contained U. The slag service is per kg received.
All three apply only to the matching CLIC 4576 inventory.
"""

if __package__:
    from scripts.clic_chemical_utilities import material, release
else:
    from clic_chemical_utilities import material, release

MANGANESE = "clic-brazil-steel-alloy-manganese"
ORE = "clic-brazil-steel-delivered-ore-as-u"
SLAG = "clic-brazil-steel-slag-receipt"
_WORKBOOK = "https://zenodo.org/records/15075067/files/Fe_LCIs_BW_Final_v1.xlsx"
_PUBLICATION = "https://clic.psi.ch/datasets/steel-production-and-refining-in-brazil/"
_REVIEW = "https://ars.els-cdn.com/content/image/1-s2.0-S0921344925005865-mmc3.xlsx"
_PEF = "https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng"
_MME = (
    "https://www.gov.br/mme/pt-br/assuntos/secretarias/geologia-mineracao-e-transformacao-mineral/"
    "relatorios-de-apoio-ao-pnm-2030-projeto-estal-1/"
)
_ALLOYS = _MME + "a-transformacao-mineral-no-brasil/documentos/p34_rt60_perfil_de_ferroligas.pdf/%40%40download/file"
_MINE = _MME + "a-mineracao-brasileira/documentos/p11_rt19_perfil_da_mineraxo_de_manganxs.pdf/%40%40download/file"
_BREF = "https://emis.vito.be/sites/emis/files/study/BREF-non-ferrometaalindustrie_versie_2017.pdf"
_ROAD = "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul"
_AIR = ("air",)


def _evidence(row):
    return [
        f"{_WORKBOOK} (PR1_CrudeSteel_BR rows {row}, 93–95, one kg of steel)",
        f"{_PUBLICATION} (CLIC 4576, publication 6777)",
        f"{_REVIEW} (Liu et al., source selection row 185, no specific furnace)",
    ]


def alloy_balance():
    """Calculate material demands per kg of contained manganese delivered in alloys."""
    # MME RT60, Tables A1.1 and 3.4. Use the low end of the high-carbon grade range.
    basis = 3.5 * 0.74 + 0.6 * 0.80 + 4.5 * 0.65
    iron = (3.5 + 0.6) / basis
    silicon = 4.5 / basis
    total = iron + silicon
    # Annex 1 treats the medium-carbon alloy on its high-carbon precursor basis.
    # Rich slag is transferred within the combined system. No external ore or credit for it.
    rich = 91_227 / (136_000 + 58_100) * iron
    return {
        "ferromanganese": iron,
        "silicomanganese": silicon,
        "alloys": total,
        "internal_rich_slag": rich,
        "high_grade": 0.93 * iron,
        "low_grade": 1.16 * iron + 1.664 * silicon,
        "coke": 0.52 * iron + 0.43 * silicon,
        "petroleum_coke": 0.10 * silicon,
        "quartz": 0.33 * silicon,
        "limestone": 0.228 * silicon,
        "power": 2.4 * iron + 3.8 * silicon,
        "carbon_dioxide": 1.27 * iron + 1.49 * silicon,
        "particulate": 82 / (136_000 + 58_100 + 225_400) * total,
        "electrode_paste": 0.019 * iron + 0.030 * silicon,
        "make_up_water": 1225.68 * 12 / (60_000 * 0.174) * total,
    }


def _furnace_air(balance):
    # BREF 8.19. Midpoints in kg/t alloy. Trace metals describe composition.
    iron, silicon = balance["ferromanganese"], balance["silicomanganese"]
    for name, femn, simn in (
        ("Sulfur dioxide", 0.15, 0.101),
        ("Mercury II", 0.000125, 0.000365),
        ("Lead II", 0.0003, 0.00045),
        ("Arsenic ion", 0.00002, 0.00002),
        ("Cadmium II", 0.000005, 0.0000525),
        ("Chromium III", 0.00002, 0.00051),
        ("Copper ion", 0.00008, 0.0002),
    ):
        yield release(name, (iron * femn + silicon * simn) / 1000, _AIR)
    dust = balance["particulate"]
    # Reuse the filtered hot dust assumptions of the Shandong comparison.
    fine = 0.70 * 0.01 / (0.70 * 0.01 + 0.20 * 0.005)
    yield release("Particulate Matter, < 2.5 um", fine * dust, _AIR)
    yield release("Particulate Matter, > 2.5 um and < 10um", (1 - fine) * dust, _AIR)
    yield release("Manganese II", 0.13 * dust, _AIR)
    yield release("Carbon dioxide, fossil", balance["carbon_dioxide"], _AIR)


def _alloy_delivery(balance):
    # Representative Pará and Colombian seaborne supplies via Itaguaí. Use a regional
    # rail corridor for the mill and a general truck proxy for smaller local inputs.
    high, coke = balance["high_grade"], balance["coke"]
    local = sum(balance[k] for k in ("low_grade", "quartz", "limestone", "petroleum_coke", "electrode_paste"))
    plant = 109 + 328
    rail = (900 + plant) * high + (200 + plant) * coke + 328 * balance["alloys"]
    sea = 3794 * high + 7251 * coke
    return [
        material("Transport, freight, rail, diesel", rail / 1000, "US", "ton kilometer"),
        material("Transport, transoceanic freight ship", sea / 1000, "OCE", "ton kilometer"),
        material(_ROAD, local * 0.13, unit="ton kilometer"),
    ]


def _manganese():
    b = alloy_balance()
    return {
        "name": "Manganese in steelmaking alloys, delivered to Brazilian steelworks",
        "reference product": "manganese in steelmaking alloys, as Mn",
        "unit": "kilogram",
        "location": "BR",
        "inputs": [
            material("Manganese concentrate, at beneficiation", b["high_grade"] + b["low_grade"], "GLO"),
            material("Silica sand, at plant", b["quartz"], "DE"),
            material("Limestone, crushed, washed", b["limestone"], "CH"),
            material("Hard coal coke, at plant", 28.6 * b["coke"], "GLO", "megajoule"),
            material("Petroleum coke, at refinery", b["petroleum_coke"]),
            material("Electricity, medium voltage, at grid", b["power"], "BR", "kilowatt hour"),
            {"recipe": "clic-calcium-silicon-electrode-paste", "amount": b["electrode_paste"]},
            material("Electric arc furnace converter", 4e-11 * b["alloys"], unit="unit"),
            material("Tap water, water balance according to MoeK 2013, at user", b["make_up_water"], "BR"),
            release("Water", b["make_up_water"] / 1000, _AIR, "cubic meter"),
            {"recipe": "clic-bell-bay-silicomanganese-slag-stockpiling", "amount": 1.049 * b["silicomanganese"]},
            *_alloy_delivery(b),
            *_furnace_air(b),
        ],
        "rationale": (
            "PR1 buys elemental manganese in an integrated steel inventory. The specialty metal inventory "
            "excludes bulk steelmaking. Preserve the purchased kg of Mn as alloying service. Use Brazilian "
            "consumption rates of 3.5, 0.6 and 4.5 kg of high-carbon, refined and silicon alloys, containing "
            "74%, 80% and 65% Mn. Apply RT60 Annex 1 furnace estimates with internal transfer of rich slag. "
            "Use the high-carbon precursor for refined alloy, Brazilian grid power and a delivered alloy mix. "
            "Use the Ouro Preto water and storage scenario with a Bell Bay proxy for final alloy slag. "
            "The original grade, carrier, freight, units before compilation and losses are uncertain. "
            "Check the high dose and possible overlap with upstream resources. No credit for carrier iron. "
            "Water scarcity is unreliable with the supplied Brazilian reservoir power record. It reports "
            "25 m³ of evaporation per kWh where the hydropower study gives 25 kg (about 0.025 m³). "
            "The helper preserves the native grid. See the separate water sensitivity before interpreting."
        ),
        "evidence": [
            *_evidence(59),
            f"{_ALLOYS} (Brazilian MME RT60, Tables 3.4, 3.9, 3.10, A1.1, pp. 29–30 and 58–78)",
            f"{_MINE} (MME RT19, section 3.1, pp. 23–24 and Table 12)",
            "https://sistemas.meioambiente.mg.gov.br/reunioes/uploads/H6NeURLajsGvPbcMpvOzom2ErSkNekXZ.pdf#page=8 "
            "(Minas Gerais, Nexus Ligas Ouro Preto, review 3162/2020, pp. 8–11)",
            f"{_BREF}#page=874 (JRC 2017, Tables 8.8, 8.13, 8.18–19, 8.25–26)",
            "https://esu-services.ch/fileadmin/download/publicLCI/flury-2012-hydroelectric-power-generation.pdf#page=46 "
            "(Flury and Frischknecht, section 6.2, Brazilian reservoir evaporation basis)",
            "https://doi.org/10.1007/s11367-015-0995-3 (Hatch and IMnI, Tables 1 and 3, independent benchmarks)",
            "https://www.sciencedirect.com/science/article/pii/S0959652612004179 (Haque and Norgate, Tables 4 and 5, final alloy slag)",
            "https://www.miljodirektoratet.no/globalassets/publikasjoner/M704/M704.pdf "
            "(Norwegian inventory, limited nitrogen oxides from manganese furnaces)",
            "https://sthjj.xlgl.gov.cn/sthjj/hjgl/hpsp/xmslqk/2024050817153813025/2024050817102365087.pdf "
            "(Huaxing, section 2.4, manganese in dust, see Shandong silicomanganese)",
            "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=P101H8DZ.TXT (foundry protocol, Tables 3-3 and 3-9)",
            "https://www.sec.gov/Archives/edgar/vprr/0204/02048983.pdf#page=43 "
            "(CSN, Casa de Pedra to Presidente Vargas, regional railway proxy)",
            "https://s3.amazonaws.com/mz-filemanager/29633c00-23f7-4765-9594-926012179477/"
            "5d33ccdb-2667-49c8-8b6f-71f5918a21de_CSN_20F_2019_EN.pdf (CSN, 109 km port connection)",
            "https://pypi.org/project/searoute/1.6.2/ (Ponta da Madeira and Puerto Bolívar to Itaguaí)",
            f"{_PEF} (section 4.4.3.4, road proxy)",
            "UVEK 2025, global ore and coke, Brazilian power and water, European furnace materials and transport.",
        ],
    }


def _ore():
    return {
        "name": "Uranium ore supply, as U, with generic regional delivery",
        "reference product": "uranium ore, as U, delivered",
        "unit": "kilogram",
        "location": "GLO",
        "inputs": [
            material("Uranium natural, at mine", 1, "GLO"),
            material(_ROAD, 0.13, unit="ton kilometer"),
            material("Transport, freight, rail", 0.24, unit="ton kilometer"),
            material("Transport, barge", 0.27, unit="ton kilometer"),
        ],
        "rationale": (
            "PR1 explicitly purchases the global ore market by kg of contained U. The native global mining mix "
            "supplies the same pre-processing stage. Add the PEF regional freight defaults for other products "
            "per kg of reference flow. This is a generic LCA distribution allowance. The older mining mix, "
            "actual delivery and upstream energy boundary are uncertain. Keep the 3.51080208 mg per kg of "
            "steel as recorded. Check for overlap with embodied energy before interpretation. Do not assign "
            "an electricity output or infer use at the steelworks."
        ),
        "evidence": [
            *_evidence(66),
            f"{_PEF} (Annex I, section 4.4.3.4, European supplier-to-factory freight proxy for other products)",
            "UVEK 2025, global natural uranium at mine and regional lorry, rail and barge services.",
        ],
    }


def _slag():
    # Peixoto et al., historical Brazilian steelmaking slag. The destinations
    # refer to gross generation. End before use or later removal from storage.
    recovered, stored = 0.44, 0.56
    return {
        "name": "Collection and storage of steelmaking slag in Brazil",
        "reference product": "receipt of steelmaking slag",
        "unit": "kilogram",
        "location": "BR",
        "inputs": [
            {"recipe": "steel-312-recovery-handoff-f30d412c1215c5b3", "amount": recovered},
            material(
                "Transport, freight, lorry, 16t-32t gross weight, fleet average", recovered * 0.1, unit="ton kilometer"
            ),
            material(
                "Diesel, burned in building machine, with particle filter",
                stored * 0.19 * 35.8 / 1000,
                "GLO",
                "megajoule",
            ),
            release(
                "Occupation, industrial area",
                stored * 0.5 / (2 * 1650),
                ("natural resource", "land"),
                "square meter-year",
            ),
        ],
        "rationale": (
            "The PR1 worksheet names basic oxygen furnace slag and sends the full mass to a market. "
            "Use historical Brazilian steelmaking slag destinations. Allow 44% to leave for recovery "
            "and 56% to enter storage. Use the reviewed steel slag assumptions of 100 km to external "
            "users, one loader pass for storage and six months in a two-metre pile at 1650 kg/m³. Stop "
            "at cut-off and initial storage without recovery credit. The mass of 871 kg per tonne is "
            "exceptionally high. Verify the unit, possible combined slag and fate before interpreting. "
            "The actual furnace split, further storage, releases from the pile and final disposal are unknown."
        ),
        "evidence": [
            *_evidence(68),
            "https://abmproceedings.com.br/en/article/download-pdf/"
            "proposal-for-aplication-of-steel-slag-in-the-production-of-cement-portland-concrete#page=2 "
            "(Peixoto et al., section 1, Brazilian steelmaking slag recovery and storage)",
            "https://monografias.ufop.br/bitstream/35400000/7447/3/MONOGRAFIA_EstudoUtiliza%C3%A7%C3%A3oEsc%C3%B3ria.pdf#page=21 "
            "(UFOP, section 3.1, Brazilian oxygen converter prevalence and typical slag mass)",
            "https://www.acobrasil.org.br/site/wp-content/uploads/2019/06/2018_relatorio-de-sustentabilidade.pdf#page=56 "
            "(Brazil Steel Institute, section 6.6, aggregate and residue totals)",
            "https://doi.org/10.3390/su13084540 (Xie et al., Tables 1–2, loader and freight scenarios)",
            "https://www.asa-inc.org.au/uploads/default/files/asa_qrg_3_steel_furnace_slag_guide.pdf#page=1 "
            "(Australasian Slag Association, loose bulk density)",
            "https://www.fhwa.dot.gov/publications/research/infrastructure/structures/97148/ssa2.cfm "
            "(steel slag stockpile guidance)",
            "UVEK 2025 diesel machinery, freight lorry and reviewed cut-off stock for recovery.",
        ],
    }


def reviewed_brazil_steel_recipes():
    """Yield the three recipes for the exact RAWCLIC PR1 foreground."""
    yield MANGANESE, _manganese()
    yield ORE, _ore()
    yield SLAG, _slag()


def reviewed_brazil_ore_endpoint():
    """Replace the rejected mine-gate endpoint while requiring the reviewed foreground."""
    ore = _ore()
    return {
        "target": {"recipe_ref": ORE},
        "factor": 1,
        "reason": "Only the paired PR1 Brazilian steel inventory qualifies for the delivered ore scenario.",
        "evidence": ore["evidence"],
        "recipe": ore,
    }
