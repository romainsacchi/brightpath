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


def test_reviewed_overrides_can_complete_a_route_and_rebase_export_uuids():
    from brightpath.core.downgrade import DowngradeOverride, DowngradeOverrides

    source, target = context("3.13", "apos"), context("3.01", "apos")
    before = ("new supplier", "product", "CH", "kilogram")
    after = ("older supplier", "product", "CH", "gram")
    flow_before = ("unsupported emission", ("water", "surface water"), "kilogram")
    flow_after = ("older emission", ("water",), "kilogram")
    references = ("00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002")
    flow_uuid = "00000000-0000-4000-8000-000000000003"
    provider = InMemoryCatalogProvider(
        technosphere=[TechnosphereCatalog(target.technosphere, {after}, references={after: references})],
        biosphere=[BiosphereCatalog(target.biosphere, {flow_after}, references={flow_after: flow_uuid})],
    )
    policy = MigrationPolicy(
        force_ecoinvent_downgrade=True,
        require_complete_downgrade=True,
        downgrade_overrides=DowngradeOverrides(
            source,
            target,
            (
                DowngradeOverride("technosphere", before, after, "Convert kg to grams.", 1000),
                DowngradeOverride("biosphere", flow_before, flow_after, "Only the broader flow is available."),
            ),
        ),
    )
    assert MigrationPolicy.from_json(policy.to_json()) == policy
    equipment = tech(
        *before[:3],
        -2,
        activity="old-activity-id",
        flow="old-product-id",
        ecospold2={"id": "keep", "unit_id": "wrong-unit-id"},
        formula="material",
        **{"uncertainty type": 3, "loc": -2, "scale": 0.4},
    )
    emission = bio(*flow_before[:2], 0.125)
    emission.update(flow="old-flow-id", ecospold2={"subcompartment_id": "old-compartment-id"})
    original = document(source, equipment, emission)
    result = execute_background_migration(original, target, provider, policy)
    assert result.succeeded and result.lossy
    new_equipment, new_emission = result.value.data[0]["exchanges"][1:]
    assert (new_equipment["name"], new_equipment["unit"], new_equipment["amount"]) == (after[0], after[-1], -2000)
    assert (new_equipment["loc"], new_equipment["scale"], new_equipment["formula"]) == (
        -2000,
        400,
        "(material) * (1000.0)",
    )
    assert (new_equipment["activity"], new_equipment["flow"]) == references
    assert new_equipment["ecospold2"] == {"id": "keep"}
    assert new_emission["flow"] == flow_uuid and new_emission["ecospold2"] == {}
    assert original.data[0]["exchanges"][1]["amount"] == -2
    assert [x.details["rationale"] for x in result.report.losses] == [
        "Convert kg to grams.",
        "Only the broader flow is available.",
    ]
    assert all(
        axis["omitted"] == 0 and axis["reviewed_override"] == 1
        for axis in result.report.stages[-1].metrics["coverage"].values()
    )


@pytest.mark.parametrize("bad_target", (False, True))
def test_override_profiles_and_targets_are_checked_before_any_change(bad_target):
    from brightpath.core.downgrade import DowngradeOverride, DowngradeOverrides

    source, target = context("3.13"), context("3.11")
    old = ("new supplier", "product", "CH", "kilogram")
    new = ("old supplier", "product", "CH", "kilogram")
    document_ = document(source, tech(*old[:3], 1))
    provider = InMemoryCatalogProvider(
        technosphere=[TechnosphereCatalog(target.technosphere, set() if bad_target else {new})],
        biosphere=[BiosphereCatalog(target.biosphere, set())],
    )
    policy = MigrationPolicy(
        force_ecoinvent_downgrade=True,
        downgrade_overrides=DowngradeOverrides(
            source, target if bad_target else context("3.10.1"), [DowngradeOverride("technosphere", old, new, "Proof")]
        ),
    )
    result = execute_background_migration(document_, target, provider, policy)
    assert not result.succeeded and result.value is document_
    expected = (
        "migration.downgrade_override_target_not_found" if bad_target else "migration.downgrade_override_route_mismatch"
    )
    assert any(issue.code == expected for issue in result.report.issues)


def test_required_complete_downgrade_keeps_the_original_when_a_link_cannot_be_replaced():
    source, target = context("3.13"), context("3.11")
    provider = InMemoryCatalogProvider(
        technosphere=[TechnosphereCatalog(target.technosphere, set())],
        biosphere=[BiosphereCatalog(target.biosphere, set())],
    )
    doc = document(source, tech("no match", "unknown", "CH", 7))
    result = execute_background_migration(
        doc, target, provider, MigrationPolicy(force_ecoinvent_downgrade=True, require_complete_downgrade=True)
    )
    assert not result.succeeded and result.value is doc
    assert any(i.code == "migration.forced_unmatched_omissions" for i in result.report.issues)
    assert result.report.losses[0].details["source_exchange"]["amount"] == 7


@pytest.mark.parametrize("factor", (None, 0, -1, True, float("inf"), float("nan")))
def test_override_unit_changes_require_a_finite_positive_factor(factor):
    from brightpath.core.downgrade import DowngradeOverride

    with pytest.raises(ValueError, match="amount_factor"):
        DowngradeOverride("biosphere", ("flow", ("air",), "kg"), ("flow", ("air",), "g"), "unit change", factor)
