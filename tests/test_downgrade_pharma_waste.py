from brightpath.background import PackageCatalogProvider, execute_background_migration
from brightpath.core.context import FormatProfile, InventoryContext
from brightpath.core.policies import MigrationPolicy
from brightpath.models import InventoryDocument
from scripts.review_downgrade_pharma_waste import build_scenario


def test_pharma_waste_scenario_preserves_scope_and_marks_hazardous_incineration_separately():
    provider = PackageCatalogProvider()
    average, _ = build_scenario("cutoff", provider)
    expanded, stats = build_scenario("cutoff", provider, hazardous_solvent=True)
    original = {rule.source: rule for rule in average.replacements}
    extras = [rule for rule in expanded.replacements if rule.source not in original]
    assert stats["added_by_assumption"] == len(expanded.replacements)
    assert stats["already_matched"] == 0
    assert extras and all(rule.source[1] == "waste solvent" for rule in extras)
    assert all(rule.target[1] == "spent solvent mixture" for rule in extras)
    assert all("deliberately changes the disposal route" in rule.rationale for rule in extras)
    assert all("unsanitary landfill" not in rule.source[0] for rule in expanded.replacements)
    assert not any(
        "wastewater from pharmaceutical production, wastewater treatment" in rule.source[0]
        and rule.source[1].startswith("heat")
        for rule in expanded.replacements
    )
    assert all(rule.source[-1] == rule.target[-1] and rule.amount_factor is None for rule in expanded.replacements)

    wanted = (
        "treatment of sewage sludge, 97% water, WWT, WW from pharmaceutical production, landfarming",
        "organic nitrogen fertiliser, as N",
        "RER",
        "kilogram",
    )
    match = original[wanted]
    assert match.target == (
        "treatment of sewage sludge, 97% water, WWT, WW, average, landfarming",
        wanted[1],
        "Europe without Switzerland",
        wanted[-1],
    )


def test_pharma_waste_scenario_runs_transactionally_without_changing_exchange_amounts():
    provider = PackageCatalogProvider()
    scenario, _ = build_scenario("cutoff", provider, hazardous_solvent=True)
    foreground = {"name": "test process", "reference product": "service", "location": "CH", "unit": "unit"}
    exchanges = [{**foreground, "type": "production", "amount": 1}]
    for index, rule in enumerate(scenario.replacements, start=1):
        exchanges.append(
            {
                **dict(zip(("name", "reference product", "location", "unit"), rule.source, strict=True)),
                "type": "technosphere",
                "amount": -index / 3,
                "scale": 0.17,
            }
        )
    document = InventoryDocument(
        data=[{**foreground, "exchanges": exchanges}],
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
    assert [row["amount"] for row in written] == [row["amount"] for row in exchanges]
    assert [row["scale"] for row in written[1:]] == [row["scale"] for row in exchanges[1:]]
    assert [tuple(row[key] for key in ("name", "reference product", "location", "unit")) for row in written[1:]] == [
        rule.target for rule in scenario.replacements
    ]
    assert document.data[0]["exchanges"] == exchanges
