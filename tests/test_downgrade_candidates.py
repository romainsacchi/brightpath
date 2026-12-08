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
