import json
from itertools import combinations

import pytest

from brightpath.background import (
    BiosphereCatalog,
    InMemoryCatalogProvider,
    PackageCatalogProvider,
    TechnosphereCatalog,
    execute_background_migration,
    plan_background_migration,
)
from brightpath.background.catalogs import DirectoryCatalogProvider
from brightpath.core.context import (
    BackgroundContext,
    BiosphereProfile,
    FormatProfile,
    InventoryContext,
    TechnosphereProfile,
)
from brightpath.core.policies import MigrationPolicy
from brightpath.models import InventoryDocument

FORCE = MigrationPolicy(force_ecoinvent_downgrade=True)


def context(version, model="consequential", family="ecoinvent"):
    return BackgroundContext(TechnosphereProfile(family, version, model), BiosphereProfile(family, version))


def tech(name, product, location, amount, **fields):
    return {
        "type": "technosphere",
        "name": name,
        "reference product": product,
        "location": location,
        "unit": "kilogram",
        "amount": amount,
        **fields,
    }


def bio(name, categories, amount):
    return {"type": "biosphere", "name": name, "categories": categories, "unit": "kilogram", "amount": amount}


def document(source, *exchanges):
    owner = {"name": "foreground", "reference product": "widget", "location": "CH", "unit": "kilogram"}
    return InventoryDocument(
        data=[{**owner, "exchanges": [{**owner, "type": "production", "amount": 1}, *exchanges]}],
        context=InventoryContext(FormatProfile("brightway_excel"), source),
    )


def test_forced_downgrade_accounts_for_every_exchange_without_guessing_an_unrelated_target():
    source, target = context("3.13"), context("3.10.1")
    provider = InMemoryCatalogProvider(
        technosphere=[
            TechnosphereCatalog(
                target.technosphere,
                {("same activity", "product", "GLO", "kilogram"), ("shared", "other", "CH", "kilogram")},
            ),
        ],
        biosphere=[BiosphereCatalog(target.biosphere, {("same substance", ("water",), "kilogram")})],
    )
    original = document(
        source,
        tech("same activity", "product", "IN", -2, input=("newer", "supplier"), scale=0.2),
        tech("shared", "other", "CH", 1),
        tech("missing", "unknown", "GLO", 3, comment="Keep this in the report"),
        tech("foreground", "widget", "CH", 4, input=("local", "foreground")),
        bio("same substance", ("water", "surface water"), 5),
        bio("same substance", ("air",), 6),
    )
    snapshot = original.data
    assert not plan_background_migration(source, target).executable
    assert not execute_background_migration(original, target, provider, MigrationPolicy.permissive()).succeeded
    plan = plan_background_migration(source, target, FORCE)
    assert plan.executable
    assert {(s.source_version, s.target_version) for s in plan.steps} == {("3.13", "3.10.1")}

    result = execute_background_migration(original, target, provider, FORCE)
    assert result.succeeded and result.lossy
    assert result.value.context.background == target and original.data == snapshot
    production, changed, shared, foreground, flow = result.value.data[0]["exchanges"]
    assert production == snapshot[0]["exchanges"][0]
    assert (changed["location"], changed["amount"], changed["scale"]) == ("GLO", -2, 0.2)
    assert "input" not in changed
    assert (shared["name"], shared["amount"]) == ("shared", 1)
    assert foreground == snapshot[0]["exchanges"][4]
    assert (tuple(flow["categories"]), flow["amount"]) == (("water",), 5)
    omissions = [loss for loss in result.report.losses if loss.code == "migration.forced_unmatched_omission"]
    assert [loss.details["source_exchange"]["amount"] for loss in omissions] == [3, 6]
    assert omissions[0].details["source_exchange"]["comment"] == "Keep this in the report"
    stats = result.report.stages[-1].metrics["coverage"]
    assert [stats["technosphere"][field] for field in ("examined", "mapped", "omitted")] == [3, 2, 1]
    assert [stats["biosphere"][field] for field in ("examined", "mapped", "omitted")] == [2, 1, 1]


@pytest.mark.parametrize("target", [context("3.14"), context("3.11", "cutoff"), context("2025", family="uvek")])
def test_force_refuses_upgrades_model_switches_and_cross_family_requests(target):
    source = context("3.13")
    original = document(source)
    result = execute_background_migration(original, target, InMemoryCatalogProvider(), FORCE)
    assert not result.succeeded and result.value is original
    assert result.report.issues[0].code == "migration.forced_downgrade_scope"


def test_force_requires_an_exact_target_catalog_and_remains_opt_in():
    source, target = context("3.13"), context("3.11")
    original = document(source)
    result = execute_background_migration(original, target, InMemoryCatalogProvider(), FORCE)
    assert not result.succeeded and result.value is original
    assert {issue.code for issue in result.report.issues} >= {"migration.forced_target_catalog_unavailable"}
    assert "force_ecoinvent_downgrade" not in MigrationPolicy.strict().to_dict()
    assert MigrationPolicy.from_json(FORCE.to_json()) == FORCE


def test_forced_inference_records_a_unique_older_supplier_as_a_loss():
    source = context("3.10", "cutoff")
    target = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9", "cutoff"), source.biosphere)
    product = "sodium tetrahydridoborate"
    original = document(source, tech(f"{product} production, Brown-Schlesinger process", product, "GLO", 4))
    result = execute_background_migration(original, target, PackageCatalogProvider(), FORCE)
    assert result.succeeded
    supplier = result.value.data[0]["exchanges"][1]
    assert (supplier["name"], supplier["amount"]) == ("Brown-Schlesinger process", 4)
    assert any(loss.details.get("basis") == "unique_inferred_supplier" for loss in result.report.losses)


def test_force_uses_a_local_catalog_for_an_unbundled_model_and_release(tmp_path):
    source, target = context("3.6", "apos"), context("3.5", "apos")
    (tmp_path / "ecoinvent__3.5__apos.json").write_text(
        json.dumps(
            {
                "profile": {"family": "ecoinvent", "version": "3.5", "system_model": "apos"},
                "technosphere": [
                    {"name": "shared", "reference_product": "product", "location": "CH", "unit": "kilogram"}
                ],
                "biosphere": [{"name": "shared flow", "categories": ["air"], "unit": "kilogram"}],
            }
        ),
        encoding="utf-8",
    )
    provider = DirectoryCatalogProvider(tmp_path)
    original = document(source, tech("shared", "product", "CH", 4), bio("shared flow", ("air",), 0.25))
    result = execute_background_migration(original, target, provider, FORCE)
    assert result.succeeded, result.report.to_dict()
    assert result.value.context.background == target and not result.report.losses


@pytest.mark.parametrize(("model", "pair_count"), [("cutoff", 45), ("consequential", 28)])
def test_force_executes_every_packaged_older_destination(model, pair_count):
    provider = PackageCatalogProvider()
    profiles = sorted(
        (
            profile
            for profile in provider.technosphere_profiles()
            if profile.family == "ecoinvent" and profile.system_model == model
        ),
        key=lambda profile: tuple(map(int, profile.version.split("."))),
    )
    pairs = tuple(combinations(profiles, 2))
    assert len(pairs) == pair_count
    for older, newer in pairs:
        source, target = context(newer.version, model), context(older.version, model)
        source_tech = provider.load_technosphere(newer).identities
        dest_tech = provider.load_technosphere(older).identities
        source_bio = provider.load_biosphere(source.biosphere).identities
        dest_bio = provider.load_biosphere(target.biosphere).identities
        exchanges = []
        for group in (source_tech & dest_tech, source_tech - dest_tech):
            if group:
                name, product, location, unit = min(group)
                exchanges.append(tech(name, product, location, 1, unit=unit))
        for group in (source_bio & dest_bio, source_bio - dest_bio):
            if group:
                name, compartments, unit = min(group)
                exchanges.append({**bio(name, compartments, 1), "unit": unit})
        result = execute_background_migration(document(source, *exchanges), target, provider, FORCE)
        assert result.succeeded, result.report.to_dict()
        assert result.value.context.background == target
        stats = result.report.stages[-1].metrics["coverage"]
        assert sum(stats[axis]["examined"] for axis in stats) == len(exchanges)
        assert sum(stats[axis]["omitted"] for axis in stats) == len(exchanges) + 1 - len(
            result.value.data[0]["exchanges"]
        )


def test_force_distinguishes_historical_3_01_from_3_1():
    source, target = context("3.1"), context("3.01")
    assert plan_background_migration(source, target, FORCE).executable
    assert not plan_background_migration(target, source, FORCE).executable
