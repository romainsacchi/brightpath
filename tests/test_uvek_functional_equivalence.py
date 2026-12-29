"""Check physical service, dose, sign and the evidence needed to reuse each approval."""

import json
from collections import Counter
from copy import deepcopy
from math import pi

import pytest

from brightpath.background import PackageCatalogProvider, execute_background_migration
from brightpath.background import uvek_quality as quality
from brightpath.background.migration import UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
from brightpath.exceptions import MigrationError
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as clic
from scripts import prepare_clic_provisional_uvek as experimental
from scripts import review_clic_functional_equivalence as services
from scripts.audit_uvek_2025_quality import _approval_cases

# Expected endpoints independent of the packaged rule selector. Negative factors
# connect negative-reference waste to a positive treatment service.
GENERAL_SUPPLIERS = {
    ("delivered-hdpe-granulate-rer", "RER", "kilogram", 1): ("bp-8b0b137161accffe",),
    ("delivered-hdpe-granulate-us", "US", "kilogram", 1): ("bp-5d694fe15cea6b20",),
    ("delivered-hdpe-granulate-jp", "JP", "kilogram", 1): (
        "bp-79d5c94884fad96e",
        "bp-6cf0d4b822fe100a",
        "bp-43885bd65975b3ae",
    ),
    ("delivered-hdpe-granulate-glo", "GLO", "kilogram", 1): ("bp-95f6d31801263014",),
    ("delivered-ldpe-granulate-rer", "RER", "kilogram", 1): ("bp-34edf668d9203c6d",),
    ("delivered-ldpe-granulate-us", "US", "kilogram", 1): ("bp-e6c0494c59f30a9a",),
    ("delivered-ldpe-granulate-jp", "JP", "kilogram", 1): ("bp-dc15e7975dcb2364", "bp-a4bc31958488c3a2"),
    ("delivered-ldpe-granulate-glo", "GLO", "kilogram", 1): ("bp-c0d7c6c294f74d24",),
    ("delivered-pp-granulate-rer", "RER", "kilogram", 1): ("bp-2e95468160171f94",),
    ("delivered-pp-granulate-us", "US", "kilogram", 1): ("bp-35a32a80b9b0f7f2",),
    ("delivered-pp-granulate-jp", "JP", "kilogram", 1): ("bp-5cefe08656dc1f08", "bp-441edc9ec2eb8247"),
    ("delivered-pp-granulate-glo", "GLO", "kilogram", 1): (
        "bp-c7a321dfc3d7235c",
        "bp-509f9817c34db38d",
        "bp-28feeb139604cb8e",
    ),
    ("clic-delivered-liquid-co2-for-suppression", "RER", "kilogram", 1): ("bp-ad7ab151d7c7bcdf",),
    ("clic-delivered-european-sulfuric-acid", "RER", "kilogram", 1): ("bp-7532c17fac15ff33",),
    ("Diesel, fossil, at regional storage", "CH", "kilogram", 1): ("bp-565489cccf0b67ff",),
    ("Petrol, fossil, at regional storage", "CH", "kilogram", 1): ("bp-ec3106bc66684767",),
    ("clic-lorry-brake-wear-emep", "RER", "kilogram", -1): ("bp-35217cf5e68b84a0",),
    ("clic-passenger-car-brake-wear-emep", "RER", "kilogram", -1): ("bp-c80ed69558d40dae", "bp-e4846f25fbe74153"),
    ("clic-lorry-tyre-wear-chromium-iii", "RER", "kilogram", -1): ("bp-ea86145d413de309",),
    ("clic-passenger-car-tyre-wear-chromium-iii", "RER", "kilogram", -1): (
        "bp-a5a942eb1f77463a",
        "bp-eeab173462697d8e",
    ),
    ("Disposal, internal combustion engine, for passenger car", "RER", "kilogram", -1): ("bp-bdf3ceb8feaee3b9",),
    ("Chemical plant, organics", "RER", "unit", 1): ("bp-5b8c937d3fb21468", "bp-32d329d5cd56c9d8"),
    ("Liquid storage tank, chemicals, organics", "CH", "unit", 1): ("bp-c291034cfcb83f1c",),
    ("clic-road-construction-and-removal", "RER", "meter-year", 1): ("bp-f3e2b8a4dc2df13f", "bp-34ba86add143613d"),
    ("clic-delivered-electronics-plastic-incineration", "CH", "kilogram", -1): ("bp-ab1d27770658d83e",),
    ("decarbonised-water-treatment-br", "BR", "kilogram", 1): ("bp-7431264e8037a627",),
    ("decarbonised-water-treatment-ca", "CA", "kilogram", 1): ("bp-be3d5782d2d74037",),
    ("decarbonised-water-treatment-ch", "CH", "kilogram", 1): ("bp-9b6b68753c5e8cb5",),
    ("decarbonised-water-treatment-cn", "CN", "kilogram", 1): ("bp-2c87af773f68847e",),
    ("decarbonised-water-treatment-de", "DE", "kilogram", 1): ("bp-b2ae35d1623aa77f",),
    ("decarbonised-water-treatment-es", "ES", "kilogram", 1): ("bp-6983448ac196d4e1",),
    ("decarbonised-water-treatment-fr", "FR", "kilogram", 1): ("bp-295a2857acc1f338",),
    ("decarbonised-water-treatment-gb", "GB", "kilogram", 1): ("bp-c4181fc2830439b1",),
    ("decarbonised-water-treatment-in", "IN", "kilogram", 1): ("bp-a55991d52eed7e95",),
    ("decarbonised-water-treatment-ru", "RU", "kilogram", 1): ("bp-735f825c980b81f7",),
    ("decarbonised-water-treatment-row", "RoW", "kilogram", 1): ("bp-c5ad7d30b2b18c4c",),
    ("decarbonised-water-treatment-us", "US", "kilogram", 1): ("bp-fac4a1f43671b603",),
    ("decarbonised-water-treatment-za", "ZA", "kilogram", 1): ("bp-f15e4a6a029e8ddb",),
    ("Water, deionised, at plant", "CH", "kilogram", 1): (
        "bp-813e89e197b90e26",
        "bp-603ffa52668e2ab6",
        "bp-89b0ace02c127879",
        "bp-b53187b24a160299",
    ),
    ("Water, ultrapure, at plant", "GLO", "kilogram", 1): ("bp-a5b388c79ed5bcac", "bp-b1f751c6264edb23"),
    ("Sheet rolling, aluminium", "RER", "kilogram", 1): ("bp-8d83e6b7c6fd6e59", "bp-10933fd2fb8219d9"),
    ("Wire drawing, copper", "RER", "kilogram", 1): ("bp-6600e85513001ede", "bp-f5bb4fd2f8c87a5a"),
    ("Polycarbonate, at plant", "RER", "kilogram", 1): (
        "bp-1ab26622b3d27a56",
        "bp-4e46ab1a3e23dc25",
        "bp-ff666595c742d8bf",
        "bp-988f8bc391a1e057",
        "bp-6bacb339c888d393",
        "bp-e9b2b6b6312d6dd0",
        "bp-374adbf07a0ef554",
        "bp-5ab9bc60e7aa5f8a",
        "bp-0dd64e468b775af7",
        "bp-8723611509cd9298",
        "bp-cf21cc3742c0d6db",
    ),
    ("Compressed air, average installation, >30kW, 7 bar gauge, at supply network", "RER", "cubic meter", 1): (
        "bp-ad43c87e102ce339",
    ),
    ("Compressed air, average installation, >30kW, 8 bar gauge, at supply network", "RER", "cubic meter", 1): (
        "bp-35e8d84ba4ab0fe1",
        "bp-0e0e697c8c606fbf",
    ),
    ("clic-delivered-european-refrigerant-r134a", "RER", "kilogram", 1): ("bp-6e0cbc978287095d",),
    ("Electricity, low voltage, at grid", "DE", "kilowatt hour", 1): ("bp-c5787d3324b33a1c",),
    ("Electricity, medium voltage, at grid", "DE", "kilowatt hour", 1): ("bp-4d54ff618e5e5e23",),
    ("Electricity, medium voltage, at grid", "RNA", "kilowatt hour", 1): ("bp-a819b95a8342323b",),
    ("Electricity, medium voltage, at grid", "JP", "kilowatt hour", 1): ("bp-aa17a8203063bba2",),
    ("Electricity, low voltage, at grid", "IT", "kilowatt hour", 1): ("bp-02a7b829ce8d862e",),
    ("Electricity, low voltage, at grid", "JP", "kilowatt hour", 1): ("bp-9ad9f4f342f15f12",),
    ("Electricity, low voltage, at grid", "ES", "kilowatt hour", 1): ("bp-21a8cdffff013d1f",),
    ("Electricity, low voltage, at grid", "ZA", "kilowatt hour", 1): ("bp-3e5f6625beee2bab",),
    ("Electricity, medium voltage, at grid", "NZ", "kilowatt hour", 1): ("bp-f1e0f62720d0e814",),
    ("Electricity, medium voltage, at grid", "RAF", "kilowatt hour", 1): ("bp-c87d2c64f3d8d973",),
    ("Electricity, low voltage, at grid", "KR", "kilowatt hour", 1): ("bp-33120325c5f49bb0",),
    ("Transport, freight, lorry, diesel, 26t gross weight, 2002, EURO-III, long haul", "RER", "ton kilometer", 1): (
        "bp-a495345865fe3041",
    ),
    (
        "Transport, freight, lorry, diesel, 26t gross weight, 2002, EURO-III, regional delivery",
        "RER",
        "ton kilometer",
        1,
    ): ("bp-ca48c4b546f70f2e", "bp-0cd9ee651d87f3d0"),
    (
        "Transport, freight, lorry, diesel, 26t gross weight, 2006, EURO-IV, regional delivery",
        "RER",
        "ton kilometer",
        1,
    ): ("bp-7002e6264367bba3",),
    ("Transport, freight, lorry, diesel, 26t gross weight, 2010, EURO-V, long haul", "RER", "ton kilometer", 1): (
        "bp-f86b39e701278bc4",
    ),
    ("Transport, freight, lorry, diesel, 32t gross weight, 2006, EURO-IV, long haul", "RER", "ton kilometer", 1): (
        "bp-8524eaa651699c01",
    ),
    ("Transport, freight, lorry, diesel, 40t gross weight, 2002, EURO-III, long haul", "RER", "ton kilometer", 1): (
        "bp-2fec29dcd42e8b41",
    ),
    ("Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul", "RER", "ton kilometer", 1): (
        "bp-e60ab9718aa97a3e",
        "bp-877cc4cbfc8868c8",
    ),
    (
        "Transport, freight, lorry, diesel, 40t gross weight, 2010, EURO-V, regional delivery",
        "RER",
        "ton kilometer",
        1,
    ): ("bp-1f834d1b8505de21",),
    (
        "Transport, freight, lorry, diesel, 7.5t gross weight, 2020, EURO-VI, regional delivery",
        "RER",
        "ton kilometer",
        1,
    ): ("bp-55f74a52cc0c5217",),
    ("Transport, freight, lorry, 3.5t gross weight, fleet average", "RER", "ton kilometer", 1): (
        "bp-79d515ca38792132",
    ),
    ("Cadmium sulphide, semiconductor-grade, at plant", "US", "kilogram", 1): ("bp-ebd7c279dbf36002",),
    ("Silicon, electronic grade, at plant", "DE", "kilogram", 1): ("bp-62c56bf9797d2742",),
    ("Lubricating oil, at plant", "RER", "kilogram", 1): ("bp-76e87e8f3896d4a9",),
    ("Electronics for control units", "RER", "kilogram", 1): ("bp-c712c8a159d0bec5",),
    ("Printed wiring board, surface mounted, unspec., Pb free, at plant", "GLO", "kilogram", 1): (
        "bp-99faa5629490252a",
    ),
    ("Resistor, SMD type, surface mounting, at plant", "GLO", "kilogram", 1): ("bp-612859ed6ea4236c",),
    ("Capacitor, film, through-hole mounting, at plant", "GLO", "kilogram", 1): ("bp-14d8fca280d9c0bb",),
    ("Inductor, ring core choke type, at plant", "GLO", "kilogram", 1): ("bp-caa0d550d47e54ec",),
    ("Transistor, SMD type, surface mounting, at plant", "GLO", "kilogram", 1): ("bp-2a2c48b3e3925513",),
    ("Integrated circuit, IC, logic type, at plant", "GLO", "kilogram", 1): ("bp-8282cb27172d524b",),
    ("Electronic component, passive, unspecified, at plant", "GLO", "kilogram", 1): ("bp-e04dd26659a50b64",),
    ("Inductor, miniature RF chip type, MRFI, at plant", "GLO", "kilogram", 1): ("bp-b1b0530d12f8b303",),
    ("Diode, glass-, SMD type, surface mounting, at plant", "GLO", "kilogram", 1): ("bp-9c31099652a27a68",),
    ("Tantalum, powder, capacitor-grade, at regional storage", "GLO", "kilogram", 1): ("bp-b71da2d46fa8d8de",),
    ("Capacitor, SMD type, surface-mounting, at plant", "GLO", "kilogram", 1): ("bp-e5d364b47c7b470f",),
    ("Capacitor, Tantalum-, through-hole mounting, at plant", "GLO", "kilogram", 1): ("bp-4ff01e6c2ffb529d",),
    ("Solder, bar, Sn95.5Ag3.9Cu0.6, for electronics industry, at plant", "GLO", "kilogram", 1): (
        "bp-d9521ecfbb6552d6",
    ),
    ("Printed wiring board, through-hole mounted, unspec., Pb free, at plant", "GLO", "kilogram", 1): (
        "bp-c55c10b7983cff8d",
    ),
    ("Capacitor, electrolyte type, > 2cm height, at plant", "GLO", "kilogram", 1): (
        "bp-9631689d95e48031",
        "bp-c9306b1b2db40dd6",
    ),
    ("Diode, glass-, through-hole mounting, at plant", "GLO", "kilogram", 1): ("bp-0ac55c2e2b94f03e",),
    ("Electronic component, active, unspecified, at plant", "GLO", "kilogram", 1): ("bp-2e0c95916f857944",),
    ("Resistor, metal film type, through-hole mounting, at plant", "GLO", "kilogram", 1): ("bp-efc6fb577e7b61ae",),
    ("Connector, PCI bus, at plant", "GLO", "kilogram", 1): ("bp-848f2edb14b80a03",),
    ("Capacitor, electrolyte type, < 2cm height, at plant", "GLO", "kilogram", 1): ("bp-54f7c1e279a292d9",),
    ("Inductor, low value multilayer chip type, LMCI, at plant", "GLO", "kilogram", 1): ("bp-86e14c4f2b1be80d",),
    ("Integrated circuit, IC, memory type, at plant", "GLO", "kilogram", 1): ("bp-0219a82088b2fc58",),
    ("Printed wiring board, surface mounted, unspec., Pb containing, at plant", "GLO", "kilogram", 1): (
        "bp-ed7db5cfaf535dd3",
    ),
    ("Chemicals inorganic, at plant", "GLO", "kilogram", 1): ("bp-1dcdeeb013b32a77", "bp-1d21220403ae07ee"),
    ("Heat, unspecific, in chemical plant", "RER", "megajoule", 1): ("bp-9f7197c47047750a", "bp-46a8f88f9ecae2d1"),
    ("Flat glass, uncoated, at plant", "RER", "kilogram", 1): ("bp-2be1399569d5de28",),
    ("Pellets, iron, at plant", "GLO", "kilogram", 1): ("bp-2f63c1e3aad0336e",),
    ("Limestone, crushed, for mill", "CH", "kilogram", 1): ("bp-b7a1aa51acf41a9e",),
    ("Naphtha, at regional storage", "RER", "kilogram", 1): ("bp-ee5f7ed1ceecb6c5",),
    ("Ammonia, liquid, at regional storehouse", "RER", "kilogram", 1): ("bp-c050583a8ee4b3d7",),
    ("Calcium chloride, CaCl2, at regional storage", "CH", "kilogram", 1): ("bp-995a85c7009a9601",),
    ("Sugar beet seed IP, at regional storehouse", "CH", "kilogram", 1): ("bp-6dc688e961ea71df",),
    ("Structural timber, average glue mix, at plant", "RER", "cubic meter", 1): ("bp-898be691cfdfaa80",),
    ("Chlorine, gaseous, membrane cell, at plant", "RER", "kilogram", 1): ("bp-d48eb25095b39fa4",),
    ("Phosphoryl chloride, at plant", "RER", "kilogram", 1): ("bp-514e743104a28b8f",),
    ("Refrigerant R134a, at plant", "RER", "kilogram", 1): ("bp-e3a420c9df6e4b09",),
    ("Printed wiring board mounting plant", "GLO", "unit", 1): ("bp-a2a9c9fc60f13bd7",),
    ("cutoff-stock-25e08207ecf10a8e5a62", "GLO", "kilogram", 1): ("bp-f538bbeedc48b671",),
    ("Disposal, used mineral oil, 10% water, to hazardous waste incineration", "CH", "kilogram", -1): (
        "bp-4bcf22902e6261d9",
    ),
    ("Printed wiring board, surface mount, lead-free surface, at plant", "GLO", "square meter", 1): (
        "bp-0d1fada13a96a314",
    ),
    ("Printed wiring board, through-hole, lead-free surface, at plant", "GLO", "square meter", 1): (
        "bp-60b0673da5bb6e7b",
    ),
    ("Printed wiring board, through-hole, lead-containing surface, at plant", "GLO", "square meter", 1): (
        "bp-6a28470ccbdeb181",
    ),
    ("Switch, toggle type, at plant", "GLO", "kilogram", 1): ("bp-6fd62020eca3508d",),
    ("Fan, at plant", "GLO", "kilogram", 1): ("bp-6616982eceb98971",),
    ("clic-delivered-abs-granulate-europe", "RER", "kilogram", 1): ("bp-e1c5c137f358792d",),
    ("Disposal, Li-ions batteries, mixed technology", "GLO", "kilogram", -1): ("bp-11eb77f35655db2a",),
    ("clic-delivered-european-ferric-chloride", "RER", "kilogram", 1): ("bp-3643250abdbf0263",),
    ("clic-delivered-european-monoethanolamine", "RER", "kilogram", 1): ("bp-a50439c1a11df652",),
    ("clic-southwest-china-medium-voltage-electricity", "CN-SWG", "kilowatt hour", 1): ("bp-31566bfe80c3a485",),
    ("clic-western-us-medium-voltage-electricity", "US-WECC", "kilowatt hour", 1): ("bp-7cb1bc0d031575e5",),
    ("clic-zambia-medium-voltage-electricity-2022", "ZM", "kilowatt hour", 1): ("bp-08d2535dc9b4532d",),
    ("clic-delivered-european-liquid-nitrogen", "RER", "kilogram", 1): (
        "bp-7ab29bd4ae95bc4a",
        "bp-c536e3fc733a22e3",
        "bp-6f86cbd6961fdfc9",
        "bp-d0d4b74627896ca6",
        "bp-6b3e4af23a81b434",
    ),
    ("clic-delivered-european-caustic-soda", "RER", "kilogram", 1): (
        "bp-d7d358d48a007a28",
        "bp-c7663e128351eb8f",
    ),
    ("clic-delivered-passenger-car-nmc622-battery", "RER", "kilogram", 1): ("bp-8c81d7f44cf4e235",),
    ("clic-conventional-railway-track-life-cycle", "CH", "meter-year", 1): ("bp-11b03a904a2b8cdd",),
    ("clic-swiss-ready-mix-concrete-delivery", "CH", "cubic meter", 1): ("bp-0704116935e37da8",),
}


@pytest.fixture(scope="module")
def resources():
    resource = load_uvek_technosphere_resource()
    decisions = quality.load_uvek_quality_review()["decisions"]
    candidates = quality.reviewed_candidates(resource, UVEK_IMPORT_SOURCE)
    return resource, decisions, candidates


@pytest.mark.parametrize("include_38", [False, True])
def test_private_fallback_generator_cannot_downgrade_an_approved_supplier(resources, include_38):
    decisions = resources[1]
    cases, endpoints, retained = experimental._experimental_cases(decisions, include_38)
    assert set(cases) == set(endpoints) == {"bp-082cc2361b7e427d", "bp-607f324065d6487f"}
    assert all(decisions[key]["disposition"] == "reject" for key in cases)
    assert not retained


def reviewed_supply(resources, rule_id, buyer, exchange):
    resource, decisions, candidates = resources
    source = tuple(decisions[rule_id]["witnesses"]["source"]["identity"])
    return quality.supplier_review(
        resource,
        candidates[source],
        decisions,
        UVEK_IMPORT_SOURCE,
        UVEK_IMPORT_TARGET,
        foreground=buyer,
        exchange=exchange,
    )


def demand(resources, rule_id):
    _, decisions, candidates = resources
    source = tuple(decisions[rule_id]["witnesses"]["source"]["identity"])
    ((operation, rule),) = candidates[source]
    assert rule["id"] == rule_id and operation == "replace"
    return {**rule["source"], "type": "technosphere"}


def migrate(activities, version="3.12"):
    source = clic.TechnosphereProfile("ecoinvent", version, "cutoff")
    document = clic.document(activities, clic.BackgroundContext(source, clic.OUTPUT_BIOSPHERE))
    original = deepcopy(document.data)
    result = execute_background_migration(document, clic.TARGET, PackageCatalogProvider(), clic.POLICY)
    assert document.data == original and document.context.background.technosphere == source
    if not result.succeeded:
        assert result.value is document and not result.report.changes
    return result


def with_output(buyer):
    identity = {k: buyer[k] for k in clic.FIELDS}
    reference = {**identity, "type": "production", "amount": 1}
    return {**buyer, "exchanges": [reference, *buyer["exchanges"]]}


@pytest.mark.parametrize("amount", [2.75, -1])
def test_supplier_level_matches_keep_their_endpoint_without_any_clic_buyer(resources, amount):
    _, decisions, _ = resources
    expected = {key: service for service, keys in GENERAL_SUPPLIERS.items() for key in keys}
    assert len(expected) == 164
    requests = []
    for key in expected:
        assert decisions[key]["supplier_evidence"] and "foregrounds" not in decisions[key]
        requests.append({**demand(resources, key), "amount": amount, "comment": "Independent purchase"})
    buyer = {
        "name": "Independent inventory",
        "reference product": "service",
        "location": "BE",
        "unit": "unit",
        "exchanges": requests,
    }
    result = migrate([with_output(buyer)])
    assert result.succeeded, result.report.to_json()
    output, *helpers = result.value.data
    mapped = {quality._identity(h): h["brightpath_conversion"]["recipe_id"] for h in helpers}
    for purchase, (target, location, unit, factor) in zip(output["exchanges"][1:], expected.values(), strict=True):
        name = mapped.get(quality._identity(purchase), purchase["name"])
        assert (name, purchase["location"], purchase["unit"], purchase["amount"]) == (
            target,
            location,
            unit,
            amount * factor,
        )
    issues = [i for i in result.report.issues if i.code == "migration.uvek_supplier_quality_approved"]
    assert {i.details["rule_id"] for i in issues} == set(expected)
    assert {(i.details["approval_scope"], i.details["confidence"]) for i in issues} == {("supplier", "medium")}


@pytest.mark.parametrize(
    "key, buyers",
    [
        ("bp-6e0cbc978287095d", 2),  # Monomer purchases recorded as a refrigerant.
        ("bp-1d21220403ae07ee", 2),  # Polyacrylamide recorded as a generic inorganic input.
        ("bp-2f63c1e3aad0336e", 1),  # Iron input recorded as pellets.
        ("bp-ad7ab151d7c7bcdf", 1),  # An LCD climate indicator recorded as a physical purchase.
    ],
)
def test_known_mislabelled_inputs_cannot_use_a_general_supplier_approval(resources, key, buyers):
    _, decisions, _ = resources
    exceptions = decisions[key]["excluded_foregrounds"]
    assert len({tuple(row["identity"]) for row in exceptions}) == buyers
    assert len(exceptions) == buyers * 2
    for owner in exceptions:
        line = {**demand(resources, key), "amount": 0.1, "comment": "Edited precursor"}
        buyer = {**dict(zip(clic.FIELDS, owner["identity"], strict=True)), "code": owner["code"], "exchanges": [line]}
        result = migrate([with_output(buyer)])
        assert not result.succeeded
        assert any(
            issue.details.get("rule_id") == key and issue.details.get("disposition") == quality.OUTSIDE_FOREGROUND_SCOPE
            for issue in result.report.issues
        )
        for field in ("code", "name"):
            edited = {**buyer, field: "edited-buyer"}
            assert reviewed_supply(resources, key, edited, line)[0] == quality.OUTSIDE_FOREGROUND_SCOPE
        independent = {**buyer, "code": "independent-user", "name": "independent use of the named product"}
        assert reviewed_supply(resources, key, independent, line)[0] == "keep"


@pytest.mark.parametrize(
    "key",
    [
        "bp-f3e2b8a4dc2df13f",
        "bp-0e0e697c8c606fbf",
        "bp-3643250abdbf0263",
        "bp-a50439c1a11df652",
        "bp-11eb77f35655db2a",
        "bp-e1c5c137f358792d",
        "bp-8c81d7f44cf4e235",
        "bp-d7d358d48a007a28",
        "bp-c7663e128351eb8f",
    ],
)
def test_general_route_never_masks_a_changed_special_purchase(resources, key):
    _, decisions, _ = resources
    decision = decisions[key]
    assert decision["preserve_base_for_other_foregrounds"]
    alternatives = (*quality.reviewed_native_alternatives(decision), *quality.reviewed_recipe_alternatives(decision))
    for approval in alternatives:
        buyer, line = next(_approval_cases(approval, demand(resources, key)))
        assert reviewed_supply(resources, key, buyer, line) == ("keep", key, approval["reason"])
        if line is None:
            line = {**demand(resources, key), "amount": 1}
            buyer = {**buyer, "exchanges": [line]}
            assert reviewed_supply(resources, key, buyer, line) == ("keep", key, approval["reason"])
        change = {**line, "amount": -line["amount"]}
        changed = {**buyer, "exchanges": [change, *buyer["exchanges"][1:]]}
        if "exchange_match" in approval or "reviewed_purchases" in approval:
            assert reviewed_supply(resources, key, changed, change)[0] == quality.OUTSIDE_FOREGROUND_SCOPE
        else:
            assert reviewed_supply(resources, key, changed, change) == ("keep", key, approval["reason"])
        for field in ("code", "name"):
            edited = {**changed, field: "edited-buyer"}
            assert reviewed_supply(resources, key, edited, change)[0] == quality.OUTSIDE_FOREGROUND_SCOPE
        unrelated = {**changed, "code": "unrelated", "name": "independent demand"}
        assert reviewed_supply(resources, key, unrelated, change) == (
            "keep",
            key,
            decision["reason"],
        )


def test_mixed_exceptions_require_a_separate_approval_for_other_buyers(resources):
    _, decisions, _ = resources
    for key, validate in (
        ("bp-3643250abdbf0263", quality._valid_native_alternative),
        ("bp-11eb77f35655db2a", quality._valid_recipe_alternative),
    ):
        decision = deepcopy(decisions[key])
        assert validate(decision)
        assert not validate({**decision, "supplier_evidence": []})
        assert not validate({**decision, "preserve_base_for_other_foregrounds": False})


@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_sodium_nickel_retirement_requires_the_paired_pack_and_the_signed_workbook_quantity(resources, version):
    key = "bp-11eb77f35655db2a"
    _, decisions, _ = resources
    decision = decisions[key]
    (approval,) = [
        entry
        for entry in quality.reviewed_recipe_alternatives(decision)
        if entry["recipe_id"] == "clic-sodium-nickel-chloride-battery-recovery"
    ]
    assert len(approval["foregrounds"]) == 2
    assert not quality._valid_reviewed_purchases(approval, ())
    for buyer in approval["foregrounds"]:
        identity = dict(zip(clic.FIELDS, buyer["identity"], strict=True), code=buyer["code"])
        pack = demand(resources, "bp-7a38e8a58e458e09")
        if version == "3.10":
            pack.update({"name": "market for battery, NaCl", "reference product": "battery, NaCl"})
        mass = 8.620689655172413
        purchase = {
            **pack,
            "amount": mass,
            "uncertainty type": 5,
            "loc": mass,
            "minimum": mass * 0.75,
            "maximum": mass * 1.25,
        }
        retirement = {
            **demand(resources, key),
            "amount": -mass,
            "uncertainty type": 5,
            "loc": -mass,
            "minimum": -mass * 1.25,
            "maximum": -mass * 0.75,
            "negative": True,
        }
        original = with_output({**identity, "exchanges": [purchase, retirement]})
        migrated = migrate([original], version)
        assert migrated.succeeded, migrated.report.to_json()
        converted, *helpers = migrated.value.data
        by_id = {h["code"]: h["brightpath_conversion"]["recipe_id"] for h in helpers}
        _, new, used = converted["exchanges"]
        assert new["amount"] == used["amount"] == mass
        assert by_id[used["input"][1]] == approval["recipe_id"]
        for changes in (
            [],
            [purchase, purchase],
            [{**purchase, "amount": mass + 1}],
            [{**purchase, "formula": "other"}],
        ):
            altered = with_output({**identity, "exchanges": [*changes, retirement]})
            assert not migrate([altered], version).succeeded


def test_unrelated_buyer_gets_one_service_per_plant_and_grid(resources):
    resource, decisions, candidates = resources
    expected = {}
    for region, (market, plant) in services.WATER_SOURCES.items():
        for key, activity in ((market, "market for water, decarbonised"), (plant, "water production, decarbonised")):
            source = (activity, "water, decarbonised", region, "kilogram")
            assert candidates[source][0][1]["id"] == key
            expected[key] = f"decarbonised-water-treatment-{region.lower()}"
        assert {"role": "source", **decisions[plant]["witnesses"]["source"]} in decisions[market][
            "dependency_witnesses"
        ]
    expected.update(
        {
            "bp-fa6694540aee637f": "rock-crushing-with-power-glo",
            "bp-acb935c5b7f088ec": "rock-crushing-with-power-glo",
            "bp-98d34aa5afb3f58b": "rock-crushing-with-power-rer",
        }
    )
    assert len(expected) == 29
    services_by_id = services.reviewed_industrial_endpoints()
    assert services_by_id.keys() == expected.keys()
    for key, recipe in expected.items():
        assert decisions[key]["confidence"] == "medium"
        assert decisions[key]["supplier_evidence"] and "foregrounds" not in decisions[key]
        assert services_by_id[key]["target"] == {"recipe_ref": recipe}
        assert services_by_id[key]["recipe"] == resource["recipes"][recipe]
    amounts = [(-1 if j % 2 else 1) * (j + 1) for j in range(len(expected))]
    buyer = with_output(
        {
            "name": "Independent industrial plant",
            "location": "DE",
            "unit": "unit",
            "reference product": "industrial equipment",
            "exchanges": [
                {**demand(resources, key), "amount": qty} for key, qty in zip(expected, amounts, strict=True)
            ],
        }
    )
    result = migrate([buyer])
    assert result.succeeded, result.report.to_json()
    converted, *helpers = result.value.data
    assert len(helpers) == 15
    models = {v["code"]: v["brightpath_conversion"]["recipe_id"] for v in helpers}
    for link, recipe, amount in zip(converted["exchanges"][1:], expected.values(), amounts, strict=True):
        assert models[link["input"][1]] == recipe
        assert link["unit"] == "kilogram" and link["amount"] == amount


def test_delivered_granulate_keeps_the_grade_and_adds_exactly_one_distribution_scenario(resources):
    resource, decisions, _ = resources
    half = 66_488_000_000 / 103_657_000 * 1.609344 / 2_000
    expected = {
        "RER": [("lorry", "RER", 0.13), ("rail", "RER", 0.24), ("barge", "RER", 0.27)],
        "US": [("lorry", "RER", half), ("rail", "US", half)],
        "JP": [("lorry", "RER", 0.5)],
        "GLO": [("lorry", "RER", 0.68)],
    }
    plants = {
        "HDPE": "Polyethylene, HDPE, granulate, at plant",
        "LDPE": "Polyethylene, LDPE, granulate, at plant",
        "PP": "Polypropylene, granulate, at plant",
    }
    authored = services.reviewed_resin_markets()
    assert len(authored) == 18 and len({v["target"]["recipe_ref"] for v in authored.values()}) == 12
    for key, spec in authored.items():
        recipe = resource["recipes"][spec["target"]["recipe_ref"]]
        assert spec["recipe"] == recipe
        activity, grade, location, unit = decisions[key]["witnesses"]["source"]["identity"]
        assert activity == "market for " + grade and recipe["reference product"] == grade
        assert recipe["unit"] == unit == "kilogram"
        route = recipe["location"]
        if location in {"IN", "JP", "KR", "Asia without China", "CN"}:
            assert route == "JP"
        elif location in {"US", "RNA"}:
            assert route == "US"
        else:
            assert route == ("RER" if location == "RER" else "GLO")
        plant, *freight = recipe["inputs"]
        polymer = {
            "polypropylene, granulate": "PP",
            "polyethylene, high density, granulate": "HDPE",
            "polyethylene, low density, granulate": "LDPE",
        }[grade]
        assert plant["name"] == plants[polymer] and plant["location"] == "RER"
        assert plant["amount"] == 1 and plant["unit"] == "kilogram"
        for leg, (mode, region, amount) in zip(freight, expected[route], strict=True):
            assert mode in leg["name"] and leg["location"] == region
            assert leg["unit"] == "ton kilometer" and leg["amount"] == pytest.approx(amount)


def test_granulate_factory_gate_requires_the_complete_separate_freight_record(resources):
    _, decisions, _ = resources
    for key, spec in services.reviewed_resin_markets().items():
        decision = decisions[key]
        source = demand(resources, key)
        (gate,) = (alt for alt in quality.reviewed_native_alternatives(decision) if "reviewed_purchases" in alt)
        assert gate["confidence"] == "medium"
        assert tuple(gate["target_witness"]["identity"]) == quality._identity(spec["recipe"]["inputs"][0])
        assert all(group["separate_freight"] for group in gate["reviewed_purchases"])
        assert not quality._valid_reviewed_purchases(gate, ())
        broken = deepcopy(gate)
        broken["reviewed_purchases"][0]["separate_freight"][0]["amount"] = -1
        assert not quality._valid_reviewed_purchases(broken, decision["dependency_witnesses"])
        for buyer, line in _approval_cases(gate, source):
            rows = buyer["exchanges"]
            freight = next(e for e in rows if e["unit"] == "ton kilometer")
            expected = ("keep", key, gate["reason"])
            assert reviewed_supply(resources, key, {**buyer, "exchanges": rows[::-1]}, line) == expected
            for change in (
                {"amount": freight["amount"] * 1.01},
                {"location": "other"},
                {"type": "substitution"},
                {"formula": "unreviewed"},
            ):
                edited = [{**freight, **change} if row is freight else row for row in rows]
                assert (
                    reviewed_supply(resources, key, {**buyer, "exchanges": edited}, line)[0]
                    == quality.OUTSIDE_FOREGROUND_SCOPE
                )
            for edited in ([e for e in rows if e is not freight], [*rows, freight], [*rows, line]):
                assert (
                    reviewed_supply(resources, key, {**buyer, "exchanges": edited}, line)[0]
                    == quality.OUTSIDE_FOREGROUND_SCOPE
                )
            for field in ("name", "code"):
                assert (
                    reviewed_supply(resources, key, {**buyer, field: "other"}, line)[0]
                    == quality.OUTSIDE_FOREGROUND_SCOPE
                )


def test_decarbonisation_charges_only_extra_lime_and_disposal(resources):
    resource, _, _ = resources
    for region in services.WATER_SOURCES:
        recipe = resource["recipes"]["decarbonised-water-treatment-" + region.lower()]
        native, power, lime, residue, road, rail = recipe["inputs"]
        assert native["name"] == "Water, decarbonised, at plant" and native["amount"] == 1
        assert power["name"] == "Electricity, medium voltage, at grid"
        assert power["location"] == ("GLO" if region == "RoW" else region)
        assert power["unit"] == "kilowatt hour"
        assert power["amount"] * 3_785_411.784 == pytest.approx(350)
        assert lime["name"] == "Lime, hydrated, packed, at plant"
        assert residue["name"] == "Disposal, decarbonising waste, 30% water, to residual material landfill"
        lime_mol = (lime["amount"] + 2.06e-7) * 1000 / 74.093
        wet_kg = residue["amount"] + 5.55e-7
        carbonate_mol = wet_kg * 700 / 100.087
        assert carbonate_mol == pytest.approx(2 * lime_mol)
        assert wet_kg * 0.70 == pytest.approx(0.0004738)
        assert road["unit"] == rail["unit"] == "ton kilometer"
        assert road["amount"] * 1000 == pytest.approx(100 * lime["amount"] + 50 * wet_kg)
        assert rail["amount"] * 1000 == pytest.approx(600 * lime["amount"])


def test_crusher_charges_drive_electricity_once_using_short_tons(resources):
    resource, _, _ = resources
    for grid in ("GLO", "RER"):
        recipe = resource["recipes"]["rock-crushing-with-power-" + grid.lower()]
        machine, power = recipe["inputs"]
        assert machine["name"] == "Crushing, rock" and machine["amount"] == 1
        assert power["name"] == "Electricity, medium voltage, at grid"
        assert power["unit"] == "kilowatt hour" and power["location"] == grid
        annual_kg = 500 * 5_000 * 2_000 * 0.45359237
        assert power["amount"] * annual_kg == pytest.approx(1_625_000)


@pytest.mark.parametrize(
    "chemical,assay", [("ferric-chloride", 0.4), ("monoethanolamine", 0.995), ("caustic-soda", 0.5)]
)
def test_active_chemical_markets_transport_the_carrier_once(resources, chemical, assay):
    resource, _, _ = resources
    recipe = resource["recipes"]["clic-delivered-european-" + chemical]
    raw, road, rail = recipe["inputs"]
    assert raw["amount"] == 1 and raw["unit"] == "kilogram"
    assert road["unit"] == rail["unit"] == "ton kilometer"
    assert "lorry" in road["name"] and "rail" in rail["name"]
    assert road["amount"] == pytest.approx(0.1 / assay)
    assert rail["amount"] == pytest.approx(0.6 / assay)


def test_regional_deliveries_and_track_life_cycle_keep_their_independent_service_units(resources):
    recipes = resources[0]["recipes"]
    nitrogen, tanker = recipes["clic-delivered-european-liquid-nitrogen"]["inputs"]
    assert (nitrogen["name"], nitrogen["unit"], nitrogen["amount"]) == ("Nitrogen, liquid, at plant", "kilogram", 1)
    assert "lorry" in tanker["name"] and tanker["unit"] == "ton kilometer"
    assert tanker["amount"] == pytest.approx(84.4 / 1000)
    concrete, truck = recipes["clic-swiss-ready-mix-concrete-delivery"]["inputs"]
    assert (concrete["name"], concrete["unit"], concrete["amount"]) == ("Concrete, normal, at plant", "cubic meter", 1)
    assert truck["amount"] == pytest.approx(20 * 2.38) and truck["unit"] == "ton kilometer"
    track = recipes["clic-conventional-railway-track-life-cycle"]["inputs"]
    assert [(item["name"], item["unit"], item["amount"]) for item in track] == [
        ("Railway track", "meter-year", 1),
        ("Operation, maintenance, railway track", "meter-year", 1),
        ("Disposal, railway track", "meter-year", 1),
    ]


def reviewed_buyers(resources, rule_id, approval):
    """Exercise every code, retaining one physical purchase set per identified buyer."""
    buyers = {}
    for buyer, line in _approval_cases(approval, demand(resources, rule_id)):
        assert reviewed_supply(resources, rule_id, buyer, line) == ("keep", rule_id, approval["reason"])
        purchases = tuple(e["amount"] for e in buyer["exchanges"] if e["type"] == "technosphere")
        previous = buyers.setdefault(quality._identity(buyer), buyer)
        assert purchases == tuple(e["amount"] for e in previous["exchanges"] if e["type"] == "technosphere")
    return list(buyers.values())


def amounts(buyers):
    return sorted(e["amount"] for buyer in buyers for e in buyer["exchanges"] if e["type"] == "technosphere")


def process_links(helper):
    return {e["name"]: e["amount"] for e in helper["exchanges"] if e["type"] == "technosphere"}


@pytest.mark.parametrize("version", ["3.9", "3.12"])
def test_rwgs_archive_and_workbook_agree_only_for_the_reviewed_hydrogen_purchases(resources, version):
    merchant = "bp-8dd9eafe3bba7d6f"
    producer = "bp-cfb19d8a48e3b922"
    plant = resources[1][producer]["witnesses"]["target"]["identity"]
    assert plant[0] == "Hydrogen production, steam methane reforming of natural gas, 25 bar"
    cases = (
        (
            "syngas, RWGS, production, for fischer tropsch process, market-average hydrogen",
            "Syngas, RWGS, Production, for Fischer Tropsch process, market-average hydrogen",
            0.125,
            ("88031f77cf4ea8b41666c84a7acf8c3c", "clic-29073846c21d4639b52d38eb97da4c2f"),
        ),
        (
            "carbon monoxide, from RWGS, for fischer tropsch process, market-average hydrogen",
            "Carbon monoxide, from RWGS",
            0.07,
            ("0614af51f84b11271b6584790b5d4e54", "clic-f2effbaa769e4648b52828844dc17247"),
        ),
    )
    for name, product, amount, codes in cases:
        owner = {"name": name, "reference product": product, "location": "RER", "unit": "kilogram"}
        post_migration = {**demand(resources, merchant), "amount": amount}
        archived = (
            {**post_migration, "name": "market for hydrogen, liquid", "reference product": "hydrogen, liquid"}
            if version == "3.9"
            else post_migration
        )
        for code in codes:
            buyer = with_output({**owner, "code": code, "exchanges": [archived]})
            result = migrate([buyer], version)
            assert result.succeeded, result.report.to_json()
            (converted,) = result.value.data
            supply = converted["exchanges"][1]
            assert quality._identity(supply) == tuple(plant)
            assert supply["amount"] == amount
            (approval,) = [
                i.details for i in result.report.issues if i.code == "migration.uvek_supplier_quality_approved"
            ]
            assert approval["rule_id"] == merchant
            assert approval["approval_scope"] == "reviewed_purchases"
            assert approval["confidence"] == "medium"
            if version == "3.9":
                continue
            prepared = with_output(
                {**owner, "code": code, "exchanges": [{**demand(resources, producer), "amount": amount}]}
            )
            original = migrate([prepared])
            assert original.succeeded, original.report.to_json()
            restored = original.value.data[0]["exchanges"][1]
            assert (quality._identity(restored), restored["amount"]) == (quality._identity(supply), amount)
            output, line = buyer["exchanges"]
            for edits in (
                {"code": "another-buyer"},
                {"name": name + " modified"},
                {"exchanges": [{**output, "amount": 2}, line]},
                {"exchanges": [output, line, deepcopy(line)]},
                {"exchanges": [output, {**line, "amount": -amount}]},
                {"exchanges": [output, {**line, "amount": 0.07 if amount == 0.125 else 0.125}]},
                {"exchanges": [output, {**line, "formula": "hydrogen"}]},
                {"exchanges": [output, {**line, "comment": "requires 200 bar"}]},
            ):
                changed = {**buyer, **edits}
                assert (
                    reviewed_supply(resources, merchant, changed, changed["exchanges"][1])[0]
                    == "outside_foreground_scope"
                )
        changed = with_output({**owner, "code": codes[0], "exchanges": [{**archived, "amount": amount * 2}]})
        rejected = migrate([changed], version)
        assert not rejected.succeeded
        assert any(i.code == "migration.uvek_supplier_quality_blocked" for i in rejected.report.issues)


def test_cellulase_preserves_the_us_protein_and_brazilian_formulation_bases(resources):
    rule_id = services.ENZYME
    decision = resources[1][rule_id]
    (formulation,) = quality.reviewed_recipe_alternatives(decision)
    us = reviewed_buyers(resources, rule_id, decision)
    br = reviewed_buyers(resources, rule_id, formulation)
    assert (len(us), len(br)) == (16, 3)
    # Workbook US g/gal to kg/kg ethanol, then energy, economic or system expansion.
    unit_dose = 106.73 / 1000 / (3.785 * 0.789)
    assert amounts(us) == pytest.approx(
        sorted(
            [unit_dose] * 6
            + [unit_dose * 0.8628898469985208] * 4
            + [unit_dose * 0.9323028309308138] * 4
            + [0.033416059322956174, 0.03220092989303049]
        )
    )
    # Separate product dose, two allocated HHV rows and the unallocated LHV row.
    assert amounts(br) == pytest.approx(
        [0.00085 * 29.7 * 0.7349961583618917, 0.00085 * 29.7 * 0.8585418933623504, 0.00085 * 26.8]
    )
    result = migrate(us + br)
    assert result.succeeded, result.report.to_json()
    helpers = {h["brightpath_conversion"]["recipe_id"]: h for h in result.value.data[19:]}
    assert "clic-cellulase-fermentation-preparation" not in helpers
    protein, product = (helpers[key] for key in (services.PROTEIN, services.FORMULATION))
    for original, actual, service in zip(us + br, result.value.data[:19], [protein] * 16 + [product] * 3, strict=True):
        (line,) = [e for e in actual["exchanges"] if e["type"] == "technosphere"]
        assert quality._identity(line) == quality._identity(service)
        assert amounts([actual]) == amounts([original])
    integrated = process_links(protein)
    purchased = process_links(product)
    # Net A400 protein, excluding internally recycled inoculum. Net plant power is already in the foreground.
    assert integrated[helpers[services.DEXTROSE]["name"]] == pytest.approx(2418 / 490)
    assert integrated[helpers[services.STEEP]["name"]] == pytest.approx(164 / 490)
    assert not any(name.startswith(("Electricity,", "Heat,")) for name in integrated)
    assert purchased[helpers[services.DEXTROSE]["name"]] == pytest.approx(1.26)
    assert purchased[helpers[services.STEEP]["name"]] == pytest.approx(0.18)
    assert purchased["Electricity, medium voltage, at grid"] == pytest.approx(3.44 * 1055.05585262 / 907.18474 / 3.6)
    assert purchased["Sodium chloride, powder, at plant"] == pytest.approx(0.2)


def test_metered_katanga_power_includes_the_network_and_one_generation_loss(resources):
    decision = resources[1][services.POWER]
    buyers = reviewed_buyers(resources, services.POWER, decision)
    assert len(buyers) == 4
    assert amounts(buyers) == pytest.approx(
        [1.690980229427831, 1.8, 2.9208724102412598, 6.007377485394173, 6.007377485394173]
    )
    result = migrate(buyers)
    assert result.succeeded, result.report.to_json()
    *plants, grid = result.value.data
    assert len(plants) == 4 and grid["brightpath_conversion"]["recipe_id"] == services.MINE_POWER
    assert (grid["location"], grid["unit"]) == ("CD", "kilowatt hour")
    assert amounts(plants) == amounts(buyers)
    assert all(
        quality._identity(e) == quality._identity(grid)
        for b in plants
        for e in b["exchanges"]
        if e["type"] == "technosphere"
    )
    links = process_links(grid)
    assert links["Transmission network, electricity, medium voltage"] == pytest.approx(1.86e-8)
    assert links["Transmission network, electricity, high voltage"] == pytest.approx(1.01478779501836 * 6.82e-9)
    assert links["Reservoir hydropower plant"] / 8.888888889e-14 == pytest.approx(1 / 0.79)
    assert not any(name.startswith("Electricity,") for name in links)
    flows = {(e["name"], e["categories"][0]): e["amount"] for e in grid["exchanges"] if e["type"] == "biosphere"}
    assert flows["Water", "water"] == flows["Water, turbine use, unspecified natural origin", "natural resource"]
    assert flows["Water", "air"] == pytest.approx(0.26465783124)
    # Four sites, surface in square kilometres and annual generation in MWh.
    area_km2 = 2.1121281676303503 + 194.97011329899343 + 2.9783295708129907 + 161.15720629307563
    delivered_mwh = 0.79 * (1487461.23 + 577376.47 + 262355.84 + 526605.2)
    assert flows["Occupation, lake, artificial", "natural resource"] == pytest.approx(1000 * area_km2 / delivered_mwh)


def test_siasteragi_storage_cannot_be_split_or_reinterpreted_as_a_generic_disposal_operation(resources):
    key = "bp-464583e0d19e85ed"
    (approval,) = [
        a for a in quality.reviewed_recipe_alternatives(resources[1][key]) if a["recipe_id"] == services.SLUDGE
    ]
    buyer, sludge = next(_approval_cases(approval, demand(resources, key)))
    _, ore, output = buyer["exchanges"]
    assert (sludge["amount"], ore["amount"], output["amount"]) == (-0.00576, -190, 1)
    for code in [buyer["code"], *approval["runtime_foreground_codes"]]:
        approved = {**buyer, "code": code}
        result = migrate([approved])
        assert result.succeeded, result.report.to_json()
        plant, *helpers = result.value.data
        assert amounts([plant]) == [0.00576, 190]
        models = {h["brightpath_conversion"]["recipe_id"]: h for h in helpers}
        assert set(models) == {services.SLUDGE, services.ORE, services.PAD}
        pad = models[services.PAD]
        for stream in (services.SLUDGE, services.ORE):
            assert process_links(models[stream]) == {pad["name"]: 1}

        # Each footprint is allocated exactly once over three years of cathode output.
        def footprint(helper):
            (area,) = [e["amount"] for e in helper["exchanges"] if e["name"] == "Occupation, dump site"]
            return area

        annual_cathode = 2_000_000
        assert footprint(models[services.ORE]) * 190 * annual_cathode == pytest.approx(pi * (165 / 2) ** 2)
        assert footprint(pad) * (190 + 0.00576) * annual_cathode == pytest.approx(pi * 58**2)
        assert process_links(pad)["Polyethylene, HDPE, granulate, at plant"] == pytest.approx(
            footprint(pad) / 3 * 0.080 * 0.0254 * 940
        )
        for orders in (
            [sludge, output],
            [ore, output],
            [sludge, ore, ore, output],
            [sludge, ore, {**output, "amount": 2}],
            [sludge, {**ore, "amount": 190}, output],
            [{**sludge, "amount": -5.76}, ore, output],
        ):
            assert not migrate([{**approved, "exchanges": orders}]).succeeded


@pytest.mark.parametrize(
    "key,alternative",
    [
        ("bp-15cba0ab8cf2223b", True),  # injection coal
        ("bp-0d8a6f1f99941aa5", True),  # standard coal equivalent
        ("bp-6d6bd5e2524913cf", False),  # sulfite
        ("bp-439a18b149445111", False),  # aniline
        ("bp-b740cb9f662ab94f", False),  # feed credit
        ("bp-7d1cbd89fff74546", True),
        ("bp-aea1107403f82694", False),  # recovered energy
        ("bp-919665db57ff4e83", False),
        ("bp-85c10e8456182e5a", False),
        (services.ENZYME, False),
        (services.POWER, False),
        ("bp-1104956dff1c701e", False),  # nickel
        ("bp-dd3e07b2dd28af80", False),  # flue gas sorbent
        ("bp-ffac8bafb0f3a460", False),  # ferric chloride recorded as sulfate
        ("bp-63feb1a58a3e75b7", False),  # active binder recorded as a wet product
        ("bp-62e49214293d700c", False),  # nitrogen recorded as the mass of urea
        ("bp-7deb6e9c067dacdd", False),  # nylon 6 recorded as nylon 66
        ("bp-7274189a0c647a23", False),  # a generic diode recorded as an LED
        ("bp-646012c1e3a5e346", False),  # calcined lime recorded as limestone
    ],
)
def test_reconstructed_intent_binds_complete_signed_purchases_and_reference_output(resources, key, alternative):
    decision = resources[1][key]
    approval = quality.reviewed_native_alternatives(decision)[0] if alternative else decision
    assert quality.approval_scope(approval) == "reviewed_purchases"
    for buyer, line in _approval_cases(approval, demand(resources, key)):
        expected = ("keep", key, approval["reason"])
        original = deepcopy(buyer)
        orders = buyer["exchanges"]
        assert reviewed_supply(resources, key, buyer, line) == expected
        assert reviewed_supply(resources, key, {**buyer, "exchanges": orders[::-1]}, line) == expected
        assert reviewed_supply(resources, key, {**buyer, "code": "unreviewed-user"}, line) != expected
        assert reviewed_supply(resources, key, {**buyer, "name": "another process"}, line) != expected
        for fields in (
            {"amount": line["amount"] * 1.02},
            {"amount": -line["amount"]},
            {"comment": "different purpose"},
            {"type": "substitution"},
            {"formula": "other_basis"},
        ):
            edited = {**line, **fields}
            modified = [edited if e is line else e for e in orders]
            assert reviewed_supply(resources, key, {**buyer, "exchanges": modified}, edited)[0] != "keep"
        for modified in (
            [*orders, line.copy()],
            [*orders, {**line, "amount": 0.33, "comment": "another line"}],
            [*orders[:-1], {**orders[-1], "amount": 2 * orders[-1]["amount"]}],
            [*orders[:-1], {**orders[-1], "formula": "new denominator"}],
            [*orders[:-1], {**orders[-1], "unit": "different unit"}],
            [*orders[:-1], {**orders[-1], "reference product": "unreviewed co-product"}],
            [*orders[:-1], {**orders[-1], "location": "unreviewed site"}],
            [*orders, orders[-1].copy()],
            orders[:-1],
            [e for e in orders if e is not line],
        ):
            assert reviewed_supply(resources, key, {**buyer, "exchanges": modified}, line)[0] != "keep"
        assert buyer == original


def test_delivered_acid_does_not_override_the_liaoning_procurement_or_the_lcd_exclusion(resources):
    resource, decisions, _ = resources
    key = "bp-7532c17fac15ff33"
    default = resource["recipes"]["clic-delivered-european-sulfuric-acid"]
    producer, road, rail = default["inputs"]
    assert producer["amount"] == 1 and producer["name"] == "Sulphuric acid, liquid, at plant"
    assert [road["amount"], rail["amount"]] == pytest.approx([0.1 / 0.98, 0.6 / 0.98])
    regional = resource["recipes"]["clic-sulfuric-acid-delivery-liaoning-borates"]
    acid, truck = regional["inputs"]
    assert acid == producer and truck["amount"] == pytest.approx(0.2 / 0.925)
    local = next(
        v
        for v in quality.reviewed_recipe_alternatives(decisions[key])
        if v["recipe_id"] == "clic-sulfuric-acid-delivery-liaoning-borates" and "reviewed_purchases" in v
    )
    assert len({tuple(o["identity"]) for o in local["foregrounds"]}) == 34
    buyer, line = next(_approval_cases(local, demand(resources, key)))
    result = migrate([buyer])
    assert result.succeeded, result.report.to_json()
    parent, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == local["recipe_id"]
    assert parent["exchanges"][0]["amount"] == line["amount"]
    altered = {**line, "amount": -line["amount"]}
    edited = {**buyer, "exchanges": [altered if e is line else e for e in buyer["exchanges"]]}
    for customer in (edited, {**buyer, "code": "unrecognised"}, {**buyer, "name": "new name"}):
        assert not migrate([customer]).succeeded
    gas = resource["recipes"]["clic-delivered-liquid-co2-for-suppression"]
    recovered, freight = gas["inputs"]
    assert recovered["name"] == "Carbon dioxide liquid, at plant" and recovered["amount"] == 1
    assert freight["amount"] == 0.2 and freight["unit"] == "ton kilometer"
    excluded = decisions["bp-ad7ab151d7c7bcdf"]["excluded_foregrounds"]
    assert any(o["code"] == "clic-c3946796caff431b9dcafd82ff994c84" for o in excluded)


@pytest.mark.parametrize(
    "key,field",
    [
        ("bp-1240bf1e5820731a", "published_product"),
        ("bp-3cecf2e64b5b1f44", "published_loc"),
        ("bp-d954f07e666d8132", "published_loc"),
    ],
)
def test_published_output_metadata_cannot_change_the_denominator(resources, key, field):
    decision = resources[1][key]
    group = next(v for v in decision["reviewed_purchases"] if field in v)
    buyer, line = next(
        (b, e) for b, e in _approval_cases(decision, demand(resources, key)) if b["code"] in group["codes"]
    )
    *orders, reference = buyer["exchanges"]
    if field == "published_product":
        assert reference["reference product"] != buyer["reference product"]
        assert reference["reference product"].casefold() == buyer["reference product"].casefold()
    else:
        assert reference["loc"] == 1000 and reference["amount"] == 1
    assert reviewed_supply(resources, key, buyer, line)[0] == "keep"
    for change in [{"amount": 1000}, {"loc": 0.75}, {"uncertainty type": 2}, {"reference product": "unrelated"}]:
        altered = {**buyer, "exchanges": [*orders, {**reference, **change}]}
        assert reviewed_supply(resources, key, altered, line)[0] == quality.OUTSIDE_FOREGROUND_SCOPE
    broken = deepcopy(decision)
    info = next(v for v in broken["reviewed_purchases"] if field in v)
    info[field] = "unrelated" if field == "published_product" else float("nan")
    assert not quality._valid_reviewed_purchases(broken)


def test_report_uses_rating_for_the_matching_purchase_not_the_general_decision(resources):
    key = "bp-0ec9a2bc21703b32"
    decision = resources[1][key]
    assert decision["confidence"] == "high"
    (specific,) = quality.reviewed_native_alternatives(decision)
    assert specific["confidence"] == "medium"
    buyer, line = next(_approval_cases(specific, demand(resources, key)))
    report, native, _ = quality.audit_uvek_supplier_quality(
        [buyer], resources[0], UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET, set()
    )
    (issue,) = report.issues
    assert issue.code == "migration.uvek_supplier_quality_approved"
    assert issue.details["rule_id"] == key and issue.details["confidence"] == "medium"
    assert issue.details["approval_scope"] == "exchange"
    assert native[0, 0][0] == tuple(specific["target_witness"]["identity"])
    assert reviewed_supply(resources, key, buyer, line) == ("keep", key, specific["reason"])


def test_no_public_approval_can_inherit_confidence_or_hide_a_duplicate_field(resources, tmp_path, monkeypatch):
    payload = {"schema_version": 1, "source_id": "ecoinvent-3.12-cutoff", "target_id": "uvek-2025-cutoff"}
    monkeypatch.setattr(quality, "DATA_DIR", tmp_path)
    monkeypatch.setattr(quality, "_verify_manifest_entry", lambda *a: None)
    path = tmp_path / "migrations" / "uvek" / quality.REVIEW_FILE
    path.parent.mkdir(parents=True)
    load = quality.load_uvek_quality_review.__wrapped__
    for key, kind in [
        ("bp-0ec9a2bc21703b32", "native_alternative"),
        (services.ENZYME, "recipe_alternative"),
        (services.POWER, None),
    ]:
        decision = deepcopy(resources[1][key])
        payload["decisions"] = {key: decision}
        path.write_text(json.dumps(payload))
        assert load() == payload
        entry = decision if not kind else decision[kind]
        if isinstance(entry, list):
            entry = entry[0]
        entry.pop("confidence")
        for wrong in [None, "low", "unknown"]:
            if wrong:
                entry["confidence"] = wrong
            path.write_text(json.dumps(payload))
            with pytest.raises(MigrationError, match=key):
                load()
    path.write_text('{"decisions":{"rule":{"dependency_witnesses":[],"dependency_witnesses":[]}}}')
    with pytest.raises(MigrationError, match="Could not load") as exc:
        load()
    assert "Duplicate key" in str(exc.value.__cause__)


def test_clic_summary_counts_each_purchase_and_separates_incomplete_consumers(resources):
    key = "bp-565489cccf0b67ff"
    request = {**demand(resources, key), "amount": 2}
    customer = {
        "name": "Independent use",
        "reference product": "delivered service",
        "location": "ES",
        "unit": "unit",
        "exchanges": [request, {**request, "amount": -0.33}],
    }
    report, _, _ = quality.audit_uvek_supplier_quality(
        [with_output(customer)], resources[0], UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET, set()
    )
    (issue,) = report.issues
    supplier = clic.supplier_purchase_counts(report.issues)
    assert supplier == {"supplier": {"medium": 2}}
    with pytest.raises(ValueError, match="Duplicate UVEK supplier approval"):
        clic.supplier_purchase_counts([issue, issue])
    key = services.POWER
    buyer, _ = next(_approval_cases(resources[1][key], demand(resources, key)))
    report, _, _ = quality.audit_uvek_supplier_quality(
        [buyer], resources[0], UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET, set()
    )
    specific = clic.supplier_purchase_counts(report.issues)
    n = len(amounts([buyer]))
    assert specific == {"reviewed_purchases": {"medium": n}}
    records = {
        1: {"dependency_coverage": {"passed": True}, "dry_run": {"supplier_purchases": supplier}},
        2: {"dependency_coverage": {"passed": False}, "dry_run": {"supplier_purchases": specific}},
        3: {"dependency_coverage": {"passed": True}, "dry_run": {"status": "validated"}},
    }
    assert clic.summarize_supplier_purchases(records, complete_only=False) == {
        "direct_buyers": 2,
        "purchases": 2 + n,
        "buyer_specific": n,
        "by_scope": {"supplier": 2, "reviewed_purchases": n},
        "by_confidence": {"medium": 2 + n},
    }
    assert clic.summarize_supplier_purchases(records, complete_only=True) == {
        "direct_buyers": 1,
        "purchases": 2,
        "buyer_specific": 0,
        "by_scope": {"supplier": 2},
        "by_confidence": {"medium": 2},
    }
