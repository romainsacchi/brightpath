from brightpath.background import PackageCatalogProvider, execute_background_migration
from brightpath.core.context import FormatProfile, InventoryContext
from brightpath.core.policies import MigrationPolicy
from brightpath.models import InventoryDocument
from scripts.review_downgrade_battery_packs import build_scenario


def test_pack_scenario_keeps_chemistry_supply_role_and_mass_units():
    provider = PackageCatalogProvider()
    recent, stats = build_scenario("3.12", "cutoff", provider)
    older, gaps = build_scenario("3.10.1", "cutoff", provider)
    oldest, oldest_gaps = build_scenario("3.8", "cutoff", provider)
    assert stats["added_by_assumption"] == 36
    assert gaps["added_by_assumption"] == 24 and gaps["no_matching_chemistry_and_role"] == 12
    assert oldest_gaps["added_by_assumption"] == 18 and oldest_gaps["no_matching_chemistry_and_role"] == 18
    for rule in recent.replacements:
        name, product, _region, unit = rule.source
        chemistry = product.split(", ")[1].removesuffix("-G")
        assert product.startswith("battery pack, ")
        assert rule.target[1] == f"battery, Li-ion, {chemistry}, rechargeable"
        assert rule.target[0].startswith("market for ") == name.startswith("market for ")
        assert rule.target[-1] == unit == "kilogram"
        assert rule.amount_factor is None
        assert "does not preserve nominal capacity" in rule.rationale
    assert all(rule.target[1].endswith(", prismatic") for rule in older.replacements)
    assert all(not any(chem in rule.source[1] for chem in ("NMC532", "NMC622")) for rule in older.replacements)
    assert any(rule.target[0].startswith("battery production, NCA, Li-ion") for rule in oldest.replacements)


def test_pack_scenario_preserves_exchanges_through_forced_migration():
    provider = PackageCatalogProvider()
    scenario, _ = build_scenario("3.12", "cutoff", provider)
    owner = {"name": "test process", "reference product": "service", "location": "CH", "unit": "unit"}
    original = [{**owner, "type": "production", "amount": 1}]
    for index, rule in enumerate(scenario.replacements, start=1):
        original.append(
            {
                **dict(zip(("name", "reference product", "location", "unit"), rule.source, strict=True)),
                "type": "technosphere",
                "amount": index / 7,
                "scale": 0.17,
            }
        )
    document = InventoryDocument(
        data=[{**owner, "exchanges": original}],
        context=InventoryContext(FormatProfile("brightway_excel"), scenario.source),
    )
    strict = MigrationPolicy(force_ecoinvent_downgrade=True, require_complete_downgrade=True)
    assert not execute_background_migration(document, scenario.target, provider, strict).succeeded
    policy = MigrationPolicy(
        force_ecoinvent_downgrade=True, require_complete_downgrade=True, downgrade_overrides=scenario
    )
    result = execute_background_migration(document, scenario.target, provider, policy)
    assert result.succeeded
    written = result.value.data[0]["exchanges"]
    assert [row["amount"] for row in written] == [row["amount"] for row in original]
    assert [row["scale"] for row in written[1:]] == [row["scale"] for row in original[1:]]
    assert [tuple(row[key] for key in ("name", "reference product", "location", "unit")) for row in written[1:]] == [
        rule.target for rule in scenario.replacements
    ]
    assert document.data[0]["exchanges"] == original
