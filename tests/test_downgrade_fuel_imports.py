import pytest

from brightpath.background import InMemoryCatalogProvider, TechnosphereCatalog, execute_background_migration
from brightpath.core.context import (
    BackgroundContext,
    BiosphereProfile,
    FormatProfile,
    InventoryContext,
    TechnosphereProfile,
)
from brightpath.core.policies import MigrationPolicy
from brightpath.models import InventoryDocument
from scripts.review_downgrade_fuel_imports import build_scenario

GAS = "natural gas, high pressure"
COAL = "hard coal"


def _context(version):
    return BackgroundContext(TechnosphereProfile("ecoinvent", version, "cutoff"), BiosphereProfile("ecoinvent", "3.11"))


def _fixture():
    source, target = _context("3.11"), _context("3.10.1")
    gas = (f"{GAS}, import from BE", GAS, "FI", "cubic meter")
    coal = (f"{COAL}, import from CN", COAL, "JP", "kilogram")
    keep = (f"{GAS}, import from DK", GAS, "FI", "cubic meter")
    no_market = (f"{GAS}, import from DE", GAS, "NL", "cubic meter")
    unrelated = (
        ("natural gas, low pressure, import from DE", "natural gas, low pressure", "FI", "cubic meter"),
        ("hard coal, run-of-mine, import from CN", "hard coal, run-of-mine", "JP", "kilogram"),
        ("evaporation of natural gas, import from BE", GAS, "FI", "cubic meter"),
        (gas[0], gas[1], gas[2], "standard cubic meter"),
    )
    provider = InMemoryCatalogProvider(
        technosphere=[
            TechnosphereCatalog(source.technosphere, {gas, coal, keep, no_market, *unrelated}),
            TechnosphereCatalog(
                target.technosphere,
                {
                    keep,
                    (f"market for {GAS}", *gas[1:]),
                    (f"market for {GAS}", GAS, "GLO", "cubic meter"),
                    (f"market for {COAL}", *coal[1:]),
                },
            ),
        ]
    )
    return source, target, provider, gas, coal


def test_fuel_imports_use_only_missing_routes_and_exact_receiving_markets():
    source, target, provider, gas, coal = _fixture()
    bundle, counts, by_fuel = build_scenario(source, target, provider)
    assert counts == {
        "import_routes_screened": 4,
        "already_matched": 1,
        "no_exact_receiving_market": 1,
        "added_by_assumption": 2,
    }
    assert by_fuel == {COAL: 1, GAS: 1}
    assert {r.source for r in bundle.replacements} == {gas, coal}
    for rule in bundle.replacements:
        assert rule.source[1:] == rule.target[1:] and rule.amount_factor is None
        assert rule.target[0] == f"market for {rule.source[1]}"
        assert "does not preserve the specific exporter" in rule.rationale


def test_fuel_import_proxies_are_opt_in_and_preserve_signed_amounts_and_uncertainty():
    source, target, provider, gas, coal = _fixture()
    bundle, _, _ = build_scenario(source, target, provider)
    owner = {"name": "foreground", "reference product": "service", "location": "CH", "unit": "unit"}
    exchanges = [
        dict(
            zip(("name", "reference product", "location", "unit"), key, strict=True),
            type="technosphere",
            amount=amount,
            scale=0.25,
            **{"uncertainty type": 3},
        )
        for key, amount in ((gas, -3), (coal, 1))
    ]
    original = InventoryDocument(
        data=[{**owner, "exchanges": exchanges}],
        context=InventoryContext(FormatProfile("brightway_excel"), source),
    )
    rejected = execute_background_migration(
        original, target, provider, MigrationPolicy(force_ecoinvent_downgrade=True, require_complete_downgrade=True)
    )
    assert not rejected.succeeded and rejected.value is original
    applied = execute_background_migration(
        original,
        target,
        provider,
        MigrationPolicy(force_ecoinvent_downgrade=True, require_complete_downgrade=True, downgrade_overrides=bundle),
    )
    assert applied.succeeded and applied.lossy
    after = applied.value.data[0]["exchanges"]
    assert [e["name"] for e in after] == [f"market for {GAS}", f"market for {COAL}"]
    assert [(e["amount"], e["scale"], e["uncertainty type"]) for e in after] == [(-3, 0.25, 3), (1, 0.25, 3)]
    assert {loss.code for loss in applied.report.losses} == {"migration.forced_reviewed_override"}
    assert original.data[0]["exchanges"] == exchanges
    with pytest.raises(ValueError, match="adjacent"):
        build_scenario(source, _context("3.10"), provider)
