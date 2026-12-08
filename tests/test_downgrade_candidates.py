from brightpath.background.catalogs import BiosphereCatalog, TechnosphereCatalog
from brightpath.background.downgrade_candidates import DowngradeCandidates
from brightpath.core.context import BiosphereProfile, TechnosphereProfile


def test_supplier_fallback_preserves_activity_product_and_unit():
    target = TechnosphereCatalog(
        TechnosphereProfile("ecoinvent", "3.11", "consequential"),
        {
            ("market for steel", "steel", "GLO", "kilogram"),
            ("market for steel", "steel", "RoW", "kilogram"),
            ("steel production", "steel", "CH", "kilogram"),
        },
    )
    candidates = DowngradeCandidates(technosphere=target)
    match = candidates.supplier(("market for steel", "steel", "CH", "kilogram"))
    assert match.identity == ("market for steel", "steel", "RoW", "kilogram")
    assert match.basis == "same_activity_broader_geography"
    exact = candidates.supplier(("market for steel", "steel", "GLO", "kilogram"))
    assert exact.identity[2] == "GLO" and exact.basis == "exact_identity"
    assert candidates.supplier(("market for steel", "steel", "CH", "ton")) is None
    assert candidates.supplier(("market for steel", "some other product", "CH", "kilogram")) is None
    market = candidates.supplier(("market group for steel", "steel", "CH", "kilogram"))
    assert market.identity == ("market for steel", "steel", "RoW", "kilogram")
    assert market.basis == "same_product_generic_market"
    producer = candidates.supplier(("special steel production", "steel", "CH", "kilogram"))
    assert producer.identity == ("market for steel", "steel", "RoW", "kilogram")
    assert producer.basis == "production_replaced_by_product_market"
    assert candidates.supplier(("treatment of steel scrap", "steel", "CH", "kilogram")) is None
    assert candidates.supplier(("steel production, import from CN", "steel", "CH", "kilogram")) is None


def test_flow_renames_and_parent_compartments_cannot_change_medium_or_unit():
    old_name = ("old name", ("water", "surface water"), "kilogram")
    identifier = "29c4536d-87d9-4ab6-8ba9-f0197c2bb4e8"
    parent = ("same substance", ("water",), "kilogram")
    target = BiosphereCatalog(
        BiosphereProfile("ecoinvent", "3.11"), {parent, old_name}, references={old_name: identifier}
    )
    candidates = DowngradeCandidates(biosphere=target)
    renamed = candidates.flow(("new name", old_name[1], old_name[2]), source_uuid=identifier)
    assert renamed.identity == old_name and renamed.basis == "same_uuid_compartment_unit"
    broader = candidates.flow(("same substance", ("water", "surface water"), "kilogram"))
    assert broader.identity == parent and broader.basis == "same_name_parent_compartment"
    assert candidates.flow(("same substance", ("soil", "agricultural"), "kilogram")) is None
    assert candidates.flow(("same substance", ("water", "surface water"), "gram")) is None
    assert candidates.flow(("new name", ("air",), "kilogram"), source_uuid=identifier) is None


def test_stable_product_uuid_can_recover_a_supplier_with_a_renamed_output():
    activity = "e0e1543f-7bcb-492f-8048-b4ba421448ab"
    product = "43963479-f599-4ff8-b2b7-b84fb3221243"
    other_activity = "47bb22a6-1701-4f26-9074-d1126ed66ba5"
    producer = ("old production", "old product", "CH", "kilogram")
    market = ("market for old product", "old product", "RoW", "kilogram")
    target = TechnosphereCatalog(
        TechnosphereProfile("ecoinvent", "3.11", "cutoff"),
        {producer, market},
        references={producer: (activity, product), market: (other_activity, product)},
    )
    candidates = DowngradeCandidates(technosphere=target)
    assert candidates.supplier(("new production", "new product", "CH", "kilogram")) is None
    renamed = candidates.supplier(
        ("new production", "new product", "CH", "kilogram"), source_reference=(activity, product)
    )
    assert renamed.identity == producer and renamed.basis == "same_activity_and_product_uuid"
    market_fallback = candidates.supplier(
        ("market for new product", "new product", "DE", "kilogram"), source_reference=(activity, product)
    )
    assert market_fallback.identity == market and market_fallback.basis == "same_product_uuid_generic_market"
    assert (
        candidates.supplier(
            ("market for new product", "new product", "DE", "ton"), source_reference=(activity, product)
        )
        is None
    )


def test_unique_child_is_eligible_only_within_the_same_compartment_and_not_long_term():
    child = ("emission", ("water", "surface water"), "kilogram")
    ambiguous = ("two choices", ("air", "urban air close to ground"), "kilogram")
    alternate = ("two choices", ("air", "non-urban air or from high stacks"), "kilogram")
    long_term = ("only long-term", ("air", "low population density, long-term"), "kilogram")
    target = BiosphereCatalog(BiosphereProfile("ecoinvent", "3.11"), {child, ambiguous, alternate, long_term})
    candidates = DowngradeCandidates(biosphere=target)
    matched = candidates.flow(("emission", ("water",), "kilogram"))
    assert matched.identity == child and matched.basis == "same_name_unique_child_compartment"
    assert candidates.flow(("emission", ("air",), "kilogram")) is None
    assert candidates.flow(("emission", ("water",), "gram")) is None
    assert candidates.flow(("two choices", ("air",), "kilogram")) is None
    assert candidates.flow(("only long-term", ("air",), "kilogram")) is None


def test_documented_grid_rollup_keeps_voltage_and_excludes_other_grids():
    prod = "electricity, medium voltage"
    name = f"market for {prod}"
    china_grid = (name, prod, "CN-SGCC", "kilowatt hour")
    global_market = (name, prod, "GLO", "kilowatt hour")
    different_voltage = ("market for electricity, low voltage", "electricity, low voltage", "CN", "kilowatt hour")
    target = TechnosphereCatalog(
        TechnosphereProfile("ecoinvent", "3.8", "cutoff"),
        {china_grid, global_market, different_voltage},
    )
    index = DowngradeCandidates(technosphere=target)
    historical = index.supplier((name, prod, "CN-SWG", "kilowatt hour"))
    assert historical.identity == china_grid
    assert historical.basis == "same_activity_containing_electricity_region"
    for different_area in ("CN-CSG", "CN-NOT-A-GRID", "DE"):
        assert index.supplier((name, prod, different_area, "kilowatt hour")).identity == global_market
    assert index.supplier((name, prod, "CN-SWG", "megajoule")) is None


def test_only_the_documented_grid_can_use_the_national_market():
    prod = "electricity, high voltage"
    market = f"market for {prod}"
    group = f"market group for {prod}"
    country = (market, prod, "IN", "kilowatt hour")
    index = DowngradeCandidates(
        technosphere=TechnosphereCatalog(TechnosphereProfile("ecoinvent", "3.8", "cutoff"), {country})
    )
    assert index.supplier((group, prod, "IN-North-eastern grid", "kilowatt hour")).identity == country
    assert index.supplier((group, prod, "IN-other", "kilowatt hour")) is None


def test_truncated_legacy_market_requires_a_literal_prefix_and_unique_exact_product():
    prod = "transport, freight, refrigerated lorry, R744, liquid refrigerant, freezing"
    short = f"market for {prod[:51]}(...)_2"
    target = (short, prod, "GLO", "ton kilometer")
    unrelated = ("market for unrelated product with a very long(...)_3", prod, "GLO", target[3])
    index = DowngradeCandidates(
        technosphere=TechnosphereCatalog(TechnosphereProfile("ecoinvent", "3.8", "cutoff"), {target, unrelated})
    )
    source = (f"market for {prod}", prod, "GLO", target[3])
    candidate = index.supplier(source)
    assert candidate.identity == target and candidate.basis == "same_product_legacy_truncated_market"
    assert index.supplier((source[0], "another product", "GLO", target[3])) is None
    assert index.supplier((source[0], prod, "GLO", "kilogram")) is None
    duplicate = (f"market for {prod[:52]}(...)_3", *target[1:])
    ambiguous = DowngradeCandidates(
        technosphere=TechnosphereCatalog(TechnosphereProfile("ecoinvent", "3.8", "cutoff"), {target, duplicate})
    )
    assert ambiguous.supplier(source) is None


def test_gas_unit_label_recovery_requires_the_documented_flow_and_unit():
    flow_id = "7c337428-fb1b-45c7-bbb2-2ee4d29e17ba"
    medium = ("natural resource", "in ground")
    historical = ("Gas, natural, in ground", medium, "cubic meter")
    modern = ("Gas, natural", medium, "standard cubic meter")
    candidates = DowngradeCandidates(
        biosphere=BiosphereCatalog(BiosphereProfile("ecoinvent", "3.8"), {historical}, references={historical: flow_id})
    )
    assert candidates.flow(modern) is None
    result = candidates.flow(modern, source_uuid=flow_id)
    assert result is not None
    assert result.basis == "documented_gas_unit_label" and result.identity == historical
    assert candidates.flow((*modern[:2], "normal cubic meter"), source_uuid=flow_id) is None
    assert candidates.flow(("Unrelated", *modern[1:]), source_uuid=flow_id) is None


def test_legacy_resource_label_requires_a_unique_older_flow_and_preserves_medium():
    ground = ("natural resource", "in ground")
    water = ("natural resource", "in water")
    iron = ("Iron, 46% in ore, 25% in crude ore, in ground", ground, "kilogram")
    gold = ("Gold, Au 1.0E-4%, in ore, in ground", ground, "kilogram")
    another = ("Gold, Au 2.0E-4%, in ore, in ground", ground, "kilogram")
    candidate = DowngradeCandidates(
        biosphere=BiosphereCatalog(BiosphereProfile("ecoinvent", "3.1"), {iron, gold, another})
    )
    match = candidate.flow(("Iron", ground, "kilogram"))
    assert match.identity == iron and match.basis == "same_element_legacy_concentration"
    assert candidate.flow(("Iron", water, "kilogram")) is None
    assert candidate.flow(("Iron", ground, "gram")) is None
    assert candidate.flow(("Gold", ground, "kilogram")) is None
    recent = DowngradeCandidates(biosphere=BiosphereCatalog(BiosphereProfile("ecoinvent", "3.6"), {iron}))
    assert recent.flow(("Iron", ground, "kilogram")) is None


def test_documented_transport_renames_preserve_service_role_fuel_class_and_unit():
    lorry = "transport, freight, lorry, 3.5-7.5 metric ton, diesel, EURO 3"
    legacy_lorry = "transport, freight, lorry 3.5-7.5 metric ton, EURO3"
    local = (legacy_lorry, legacy_lorry, "RER", "ton kilometer")
    market = (f"market for {legacy_lorry}", legacy_lorry, "RoW", "ton kilometer")
    rail = ("transport, passenger train, high-speed", "transport, passenger train", "FR", "person kilometer")
    target = TechnosphereCatalog(TechnosphereProfile("ecoinvent", "3.10.1", "cutoff"), {local, market, rail})
    index = DowngradeCandidates(technosphere=target)
    direct = index.supplier((lorry, lorry, "RER", "ton kilometer"))
    assert direct.identity == local and direct.basis == "documented_transport_rename"
    wider = index.supplier((f"market for {lorry}", lorry, "RER", "ton kilometer"))
    assert wider.identity == market and wider.basis == "documented_transport_rename_broader_geography"
    for unrelated in (lorry.replace("diesel", "electric"), lorry.replace("EURO 3", "EURO 6")):
        assert index.supplier((unrelated, unrelated, "RER", "ton kilometer")) is None
    assert index.supplier((lorry, lorry, "RER", "kilometer")) is None
    assert index.supplier((lorry, lorry, "US", "ton kilometer")) is None
    assert (
        index.supplier(
            (
                "transport, passenger, train, electric high-speed",
                "transport, passenger, train, fleet average",
                "FR",
                "person kilometer",
            )
        ).identity
        == rail
    )
    recent = DowngradeCandidates(
        technosphere=TechnosphereCatalog(TechnosphereProfile("ecoinvent", "3.11", "cutoff"), {local})
    )
    assert recent.supplier((lorry, lorry, "RER", "ton kilometer")) is None


def test_documented_metal_waste_rename_keeps_treatment_and_feedstock():
    old_steel = ("treatment of scrap steel, inert material landfill", "scrap steel", "RoW", "kilogram")
    old_leachate = (
        "treatment of leachate, SLF, scrap tin sheet, wastewater treatment",
        "leachate, SLF, scrap tin sheet",
        "EC",
        "cubic meter",
    )
    old_sludge_output = (
        "treatment of sewage sludge, 97% water, WWT-SLF, scrap tin sheet, landfarming",
        "organic nitrogen fertiliser, as N",
        "GLO",
        "kilogram",
    )
    old_recycling = ("treatment of scrap steel, recycling", "scrap steel", "RoW", "kilogram")
    scrap_market = ("market for scrap aluminium", "scrap aluminium", "CH", "kilogram")
    waste_market = ("market for waste aluminium", "waste aluminium", "RoW", "kilogram")
    previously_named = {old_steel, old_leachate, old_sludge_output, old_recycling, scrap_market, waste_market}
    index = DowngradeCandidates(
        technosphere=TechnosphereCatalog(TechnosphereProfile("ecoinvent", "3.10.1", "cutoff"), previously_named)
    )
    leachate = tuple(part.replace("scrap tin sheet", "waste tin sheet") for part in old_leachate)
    assert index.supplier(leachate).identity == old_leachate
    assert index.supplier(leachate).basis == "documented_metal_waste_rename"
    sludge = tuple(part.replace("scrap tin sheet", "waste tin sheet") for part in old_sludge_output)
    assert index.supplier(sludge).identity == old_sludge_output
    steel = ("treatment of waste steel, inert material landfill", "waste steel", "CH", "kilogram")
    proxy = index.supplier(steel)
    assert proxy.identity == old_steel and proxy.basis == "documented_metal_waste_rename_broader_geography"
    assert index.supplier((steel[0].replace("inert material landfill", "recycling"), *steel[1:])) is None
    assert index.supplier((steel[0].replace("inert material", "sanitary"), *steel[1:])) is None
    assert index.supplier((steel[0], "iron scrap, unsorted", *steel[2:])) is None
    assert index.supplier((*steel[:3], "cubic meter")) is None
    assert index.supplier((*waste_market[:2], "CH", "kilogram")).identity == waste_market
    recent = DowngradeCandidates(
        technosphere=TechnosphereCatalog(TechnosphereProfile("ecoinvent", "3.11", "cutoff"), previously_named)
    )
    assert recent.supplier(leachate) is None


def test_documented_cold_transport_renames_keep_refrigerant_and_temperature_service():
    old = "transport, freight, lorry with refrigeration machine, 3.5-7.5 ton, EURO6, carbon dioxide, liquid refrigerant, freezing"
    new = "transport, freight, lorry with refrigeration machine, 3.5-7.5 ton, diesel, EURO 6, CO2, liq. ref., freezing"
    short = f"market for {old[:75]}(...)_13"
    target = (short, old, "RER", "ton kilometer")
    different_service = (short, old.replace("freezing", "cooling"), "CH", "ton kilometer")
    profile = TechnosphereProfile("ecoinvent", "3.10.1", "cutoff")
    index = DowngradeCandidates(technosphere=TechnosphereCatalog(profile, {target, different_service}))
    match = index.supplier((f"market for {new}", new, "RER", "ton kilometer"))
    assert match.identity == target and match.basis == "documented_transport_rename"
    assert index.supplier((f"market for {new}", new, "CH", "ton kilometer")) is None
    assert index.supplier((new, new, "RER", "ton kilometer")) is None
    group = f"market group for {new}"
    assert index.supplier((group, new, "RER", "ton kilometer")) is None
    ambiguous = (f"market for {old[:75]}(...)_14", *target[1:])
    index = DowngradeCandidates(technosphere=TechnosphereCatalog(profile, {target, ambiguous}))
    assert index.supplier((f"market for {new}", new, "RER", "ton kilometer")) is None


def test_supplier_formatting_keeps_spelling_geography_unit_and_known_product_uuid():
    old = ("procédé\u00a0 de purification", "produit", "RER", "kilogram")
    new = ("proce\u0301de\u0301 de purification", "produit", "RER", "kilogram")
    ref = ("62a535ce-4df6-4ed9-870c-e5cac30cb59a", "4404d32c-0a30-4428-985b-4ebc332c19c3")
    profile = TechnosphereProfile("ecoinvent", "3.10.1", "cutoff")
    target = TechnosphereCatalog(profile, {old}, references={old: ref})
    index = DowngradeCandidates(technosphere=target)
    match = index.supplier(new, source_reference=("4a11dc53-3f47-4b01-9f88-c34d45ef6041", ref[1]))
    assert match.identity == old and match.basis == "same_supplier_label_format"
    assert index.supplier(new, source_reference=(ref[0], "05a1c7b6-7796-4205-a3e3-552d4bd45ee9")) is None
    assert index.supplier((*new[:2], "CH", new[-1])) is None
    assert index.supplier((*new[:3], "gram")) is None
    assert index.supplier(("PROCÉDÉ de purification", *new[1:])) is None
    other = ("procédé de purification", *new[1:])
    ambiguous = DowngradeCandidates(technosphere=TechnosphereCatalog(profile, {old, other}))
    assert ambiguous.supplier(new) is None


def test_documented_passenger_car_reordering_preserves_fuel_class_size_and_role():
    source = "transport, passenger, car, natural gas, small size, EURO 4"
    older = "transport, passenger car, small size, natural gas, EURO 4"
    producer = (older, older, "RER", "kilometer")
    market = (f"market for {older}", *producer[1:])
    candidates = DowngradeCandidates(
        technosphere=TechnosphereCatalog(TechnosphereProfile("ecoinvent", "3.10.1", "cutoff"), {producer, market})
    )
    assert candidates.supplier((source, source, "RER", "kilometer")).identity == producer
    assert candidates.supplier((f"market for {source}", source, "RER", "kilometer")).identity == market
    for different in (
        "petrol, small size, EURO 4",
        "natural gas, large size, EURO 4",
        "natural gas, small size, EURO 5",
    ):
        changed = "transport, passenger, car, " + different
        assert candidates.supplier((changed, changed, "RER", "kilometer")) is None
    assert candidates.supplier((source, source, "RER", "person kilometer")) is None
    same_release = DowngradeCandidates(
        technosphere=TechnosphereCatalog(TechnosphereProfile("ecoinvent", "3.11", "cutoff"), {producer})
    )
    assert same_release.supplier((source, source, "RER", "kilometer")) is None


def test_documented_small_refrigerated_aggregation_keeps_refrigerant_and_freezing_mode():
    old_name = "transport, freight, small lorry with refrigeration machine, EURO3, R134a refrigerant, freezing to generic market"
    new_name = old_name.replace("EURO3", "EURO 3")
    old_product = "transport, freight, lorry with refrigeration machine, freezing"
    new_product = "transport, freight, lorry with refrigeration machine, diesel, freezing, fleet average"
    older = (old_name, old_product, "GLO", "ton kilometer")
    candidates = DowngradeCandidates(
        technosphere=TechnosphereCatalog(TechnosphereProfile("ecoinvent", "3.10.1", "cutoff"), {older})
    )
    assert candidates.supplier((new_name, new_product, "GLO", "ton kilometer")).identity == older
    assert candidates.supplier((new_name, new_product.replace("freezing", "cooling"), "GLO", "ton kilometer")) is None
    assert candidates.supplier((new_name.replace("R134a", "CO2"), new_product, "GLO", "ton kilometer")) is None
    assert candidates.supplier((new_name.replace("EURO 3", "EURO 4"), new_product, "GLO", "ton kilometer")) is None


def test_documented_helicopter_labels_cannot_mix_hours_with_landing_takeoff_cycles():
    hours = ("transport, helicopter", "transport, helicopter", "GLO", "hour")
    cycle_name = "transport, helicopter, LTO cycle"
    cycles = (cycle_name, cycle_name, "GLO", "unit")
    candidates = DowngradeCandidates(
        technosphere=TechnosphereCatalog(TechnosphereProfile("ecoinvent", "3.10.1", "cutoff"), {hours, cycles})
    )
    source = "transport, helicopter, kerosene"
    assert candidates.supplier((source, source, "GLO", "hour")).identity == hours
    assert candidates.supplier((source, source, "GLO", "unit")) is None
    assert candidates.supplier((source + ", LTO cycle", source + ", LTO cycle", "GLO", "unit")).identity == cycles


def test_documented_lorry_rename_tolerates_punctuation_only_in_the_service_labels():
    new_name = (
        "transport, freight, lorry with refrigeration machine, 7.5-16 ton, diesel, EURO 3,CO2, liq. ref., cooling"
    )
    new_product = new_name.replace(",CO2,", ", CO2,")
    old = "transport, freight, lorry with refrigeration machine, 7.5-16 ton, EURO3, carbon dioxide, liquid refrigerant, cooling"
    identity = (old, old, "GLO", "ton kilometer")
    candidates = DowngradeCandidates(
        technosphere=TechnosphereCatalog(TechnosphereProfile("ecoinvent", "3.10.1", "cutoff"), {identity})
    )
    assert candidates.supplier((new_name, new_product, "GLO", "ton kilometer")).identity == identity
    assert candidates.supplier((new_name, new_product.replace("cooling", "freezing"), "GLO", "ton kilometer")) is None
