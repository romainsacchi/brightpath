import json
from itertools import combinations, pairwise
from uuid import UUID

import pytest
from bw2io import ExcelImporter

from brightpath.adapters import default_adapter_registry
from brightpath.background import (
    BiosphereCatalog,
    InMemoryCatalogProvider,
    PackageCatalogProvider,
    TechnosphereCatalog,
    execute_background_migration,
    plan_background_migration,
)
from brightpath.background.catalogs import DirectoryCatalogProvider
from brightpath.background.downgrade_candidates import forced_downgrade_contexts
from brightpath.background.validation import validate_background_links
from brightpath.core.biosphere_carry import SOURCE_BIOSPHERE
from brightpath.core.context import (
    BackgroundContext,
    BiosphereProfile,
    FormatProfile,
    InventoryContext,
    TechnosphereProfile,
)
from brightpath.core.pipeline import InventoryPipeline
from brightpath.core.policies import MigrationPolicy
from brightpath.formats.brightway_delimited import load_brightway_delimited
from brightpath.formats.brightway_excel import load_brightway_excel, write_brightway_excel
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


def test_retains_verified_source_biosphere_as_a_separate_brightway_key(tmp_path):
    source, target = context("3.13"), context("3.12")
    older = BackgroundContext(target.technosphere, context("3.11").biosphere)
    old_flow = ("matched emission", ("air",), "kilogram")
    source_only = ("source-only emission", ("water", "surface water"), "kilogram")
    uuid = "cf72b3b5-0489-47b4-ae58-22a4f78c1d8e"
    database = "ecoinvent-3.13-bio"
    provider = InMemoryCatalogProvider(
        biosphere=[
            BiosphereCatalog(source.biosphere, {old_flow, source_only}, references={source_only: uuid}),
            BiosphereCatalog(target.biosphere, {old_flow}),
            BiosphereCatalog(older.biosphere, {old_flow}),
        ],
    )
    first = {**bio(source_only[0], source_only[1], 0.03), "unit": "kg", "uncertainty type": 3, "scale": 0.2}
    original = document(
        BackgroundContext(target.technosphere, source.biosphere), first, bio(old_flow[0], old_flow[1], 2)
    )
    strict = MigrationPolicy(force_ecoinvent_downgrade=True, require_complete_downgrade=True)
    assert not execute_background_migration(original, target, provider, strict).succeeded

    policy = MigrationPolicy(
        force_ecoinvent_downgrade=True, require_complete_downgrade=True, retain_source_biosphere_in=database
    )
    result = execute_background_migration(original, target, provider, policy)
    assert result.succeeded and not result.lossy and original.data[0]["exchanges"][1] == first
    carried, native = result.value.data[0]["exchanges"][1:]
    assert carried["input"] == (database, uuid)
    assert carried["unit"] == "kilogram"
    assert carried[SOURCE_BIOSPHERE] == "ecoinvent:3.13"
    assert (carried["amount"], carried["scale"]) == (first["amount"], first["scale"])
    assert SOURCE_BIOSPHERE not in native and "input" not in native
    counts = result.report.stages[-1].metrics["coverage"]["biosphere"]
    assert [counts[key] for key in ("mapped", "carried_source", "omitted")] == [1, 1, 0]

    path = write_brightway_excel(result.value, tmp_path / "retained-flow.xlsx")
    imported = ExcelImporter(path)
    imported.apply_strategies()
    assert imported.data[0]["exchanges"][1]["input"] == (database, uuid)
    assert "input" not in imported.data[0]["exchanges"][2]
    reread = load_brightway_excel(path)
    validation = validate_background_links(reread.data, target, provider)
    assert not validation.has_errors
    assert validation.metrics["biosphere"]["coverage"] == 0.5
    assert validation.metrics["biosphere"]["carried_source_links"] == 1
    pipeline = InventoryPipeline(default_adapter_registry(), provider)
    for suffix in ("csv", "tsv"):
        serialized = pipeline.write(reread, tmp_path / f"retained-flow.{suffix}", target_format=f"brightway_{suffix}")
        assert serialized.succeeded
        assert load_brightway_delimited(serialized.value).data[0]["exchanges"][1]["input"] == (database, uuid)
    unavailable = pipeline.write(reread, tmp_path / "should-not-exist.csv", target_format="simapro_csv")
    assert unavailable.report.issues[0].code == "format.source_biosphere_binding_unsupported"
    assert not (tmp_path / "should-not-exist.csv").exists()

    tampered = reread.data
    tampered[0]["exchanges"][1]["input"] = (database, "c192dbab-c35a-4a57-9c10-61eb717e8be6")
    assert validate_background_links(tampered, target, provider).has_errors

    repeated = execute_background_migration(reread, older, provider, policy)
    assert repeated.succeeded and repeated.value.data[0]["exchanges"][1]["input"] == (database, uuid)


def test_retaining_source_flow_cannot_guess_a_uuid_or_write_in_an_unsupported_format():
    source, target = context("3.13"), context("3.12")
    key = ("source-only emission", ("air",), "kilogram")
    provider = InMemoryCatalogProvider(
        biosphere=[BiosphereCatalog(source.biosphere, {key}), BiosphereCatalog(target.biosphere, set())]
    )
    original = document(BackgroundContext(target.technosphere, source.biosphere), bio(key[0], key[1], 0.2))
    policy = MigrationPolicy(
        force_ecoinvent_downgrade=True, require_complete_downgrade=True, retain_source_biosphere_in="original flows"
    )
    result = execute_background_migration(original, target, provider, policy)
    assert not result.succeeded and result.value is original
    other_format = original.replace(context=InventoryContext(FormatProfile("simapro_csv"), original.context.background))
    result = execute_background_migration(other_format, target, provider, policy)
    assert result.report.issues[0].code == "migration.source_biosphere_export_unavailable"


def test_forced_downgrade_accounts_for_every_exchange_without_guessing_an_unrelated_target():
    source, target = context("3.13"), context("3.12")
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
    plan = plan_background_migration(source, target, FORCE)
    assert plan.executable
    assert {(s.source_version, s.target_version) for s in plan.steps} == {("3.13", "3.12")}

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
    target = BackgroundContext(TechnosphereProfile("ecoinvent", "3.9.1", "cutoff"), source.biosphere)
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


# Publisher release list, including patch releases and model availability.
PUBLISHED_ECOINVENT = ("3.5", "3.6", "3.7", "3.7.1", "3.8", "3.9", "3.9.1", "3.10", "3.10.1", "3.11", "3.12", "3.13")


@pytest.mark.parametrize("model", ["cutoff", "consequential", "apos", "en15804"])
def test_force_never_skips_a_published_release_for_any_endpoint_pair(model):
    available = {
        "cutoff": PUBLISHED_ECOINVENT,
        "consequential": PUBLISHED_ECOINVENT,
        "apos": tuple(v for v in PUBLISHED_ECOINVENT if v != "3.9"),
        "en15804": PUBLISHED_ECOINVENT[4:],
    }[model]
    supplier = ("shared supplier", "product", "CH", "kilogram")
    flow = ("shared flow", ("air",), "kilogram")
    product_id = str(UUID(int=1))
    activity_ids = {v: str(UUID(int=i)) for i, v in enumerate(available, 2)}
    flow_ids = {v: str(UUID(int=i)) for i, v in enumerate(PUBLISHED_ECOINVENT, 50)}
    provider = InMemoryCatalogProvider(
        technosphere=[
            TechnosphereCatalog(context(v, model).technosphere, {supplier}, references={supplier: (a, product_id)})
            for v, a in activity_ids.items()
        ],
        biosphere=[
            BiosphereCatalog(context(v, model).biosphere, {flow}, references={flow: f}) for v, f in flow_ids.items()
        ],
    )
    policy = MigrationPolicy(force_ecoinvent_downgrade=True, require_complete_downgrade=True)
    for older, newer in combinations(available, 2):
        source, target = context(newer, model), context(older, model)
        route = forced_downgrade_contexts(source, target)
        original = document(
            source,
            tech(*supplier[:3], -2, activity=activity_ids[newer], flow=product_id),
            {**bio(flow[0], flow[1], 0.5), "uuid": flow_ids[newer]},
        )
        result = execute_background_migration(original, target, provider, policy)
        assert result.succeeded and not result.lossy
        assert result.value.context.background == target
        supplier_out, flow_out = result.value.data[0]["exchanges"][1:]
        assert (supplier_out["activity"], supplier_out["amount"]) == (activity_ids[older], -2)
        assert (flow_out["uuid"], flow_out["amount"]) == (flow_ids[older], 0.5)
        stages = [
            stage.metrics["step"] for stage in result.report.stages if stage.label == "forced ecoinvent downgrade"
        ]
        for axis, expected in (("technosphere", available), ("biosphere", PUBLISHED_ECOINVENT)):
            sequence = expected[expected.index(older) : expected.index(newer) + 1][::-1]
            assert tuple(dict.fromkeys(getattr(c, axis).version for c in route)) == sequence
            assert [(step[axis]["source"], step[axis]["target"]) for step in stages if axis in step] == list(
                pairwise(sequence)
            )


@pytest.mark.parametrize(("model", "pair_count"), [("cutoff", 45), ("consequential", 28)])
def test_force_executes_every_packaged_adjacent_pair(model, pair_count):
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
    tested = 0
    for older, newer in pairs:
        source, target = context(newer.version, model), context(older.version, model)
        route = forced_downgrade_contexts(source, target)
        if len(route) != 2:
            continue
        tested += 1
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
    assert tested >= 5


def test_force_plans_and_executes_each_intermediate_in_order():
    source, first, second, target = (context(v, "cutoff") for v in ("3.13", "3.12", "3.11", "3.10.1"))
    plan = plan_background_migration(source, target, FORCE)
    expected = [("3.13", "3.12"), ("3.12", "3.11"), ("3.11", "3.10.1")]
    for steps in (plan.technosphere_steps, plan.biosphere_steps):
        assert [(s.source_version, s.target_version) for s in steps] == expected
    key = ("shared supplier", "product", "CH", "kilogram")
    original = document(source, tech(*key[:3], 1))
    # A valid final match does not excuse a missing intermediate catalog.
    incomplete = InMemoryCatalogProvider(
        technosphere=[TechnosphereCatalog(c.technosphere, {key}) for c in (source, first, target)],
        biosphere=[BiosphereCatalog(c.biosphere, set()) for c in (source, first, target)],
    )
    stopped = execute_background_migration(original, target, incomplete, FORCE)
    assert not stopped.succeeded and stopped.value is original
    assert any("3.11" in issue.message for issue in stopped.report.issues)
    # A final match cannot bypass an intermediate release without that supplier.
    provider = InMemoryCatalogProvider(
        technosphere=[
            TechnosphereCatalog(c.technosphere, {key} if c != second else set())
            for c in (source, first, second, target)
        ],
        biosphere=[BiosphereCatalog(c.biosphere, set()) for c in (source, first, second, target)],
    )
    strict = MigrationPolicy(force_ecoinvent_downgrade=True, require_complete_downgrade=True)
    result = execute_background_migration(original, target, provider, strict)
    assert not result.succeeded and result.value is original
    assert result.report.stages[-1].metrics["step"]["technosphere"]["target"] == "3.11"
    permissive = execute_background_migration(original, target, provider, FORCE)
    assert permissive.succeeded and len(permissive.value.data[0]["exchanges"]) == 1
    assert [stage.metrics["step"]["technosphere"]["target"] for stage in permissive.report.stages[1:]] == [
        "3.12",
        "3.11",
        "3.10.1",
    ]


def test_force_accepts_an_override_only_on_its_adjacent_step():
    from brightpath.core.downgrade import DowngradeOverride, DowngradeOverrides

    source, middle, target = (context(v) for v in ("3.13", "3.12", "3.11"))
    old = ("new supplier", "product", "CH", "kilogram")
    new = ("old supplier", "product", "CH", "kilogram")
    original = document(source, tech(*old[:3], 2))
    provider = InMemoryCatalogProvider(
        technosphere=[
            TechnosphereCatalog(middle.technosphere, {old}),
            TechnosphereCatalog(target.technosphere, {new}),
        ],
        biosphere=[BiosphereCatalog(c.biosphere, set()) for c in (middle, target)],
    )
    rule = DowngradeOverride("technosphere", old, new, "Reviewed difference in the reference output.", 2)

    def migrate(override_source):
        return execute_background_migration(
            original,
            target,
            provider,
            MigrationPolicy(
                force_ecoinvent_downgrade=True,
                require_complete_downgrade=True,
                downgrade_overrides=DowngradeOverrides(override_source, target, [rule]),
            ),
        )

    direct = migrate(source)
    assert not direct.succeeded and direct.value is original
    assert any(i.code == "migration.downgrade_override_route_mismatch" for i in direct.report.issues)
    chained = migrate(middle)
    assert chained.succeeded and chained.value.data[0]["exchanges"][1]["amount"] == 4
    assert not chained.report.stages[1].losses
    assert chained.report.stages[2].losses[0].code == "migration.forced_reviewed_override"


def test_force_does_not_attach_intermediate_only_flow_to_original_biosphere():
    source, middle, target = (context(v) for v in ("3.13", "3.12", "3.11"))
    broad = ("test emission", ("water",), "kilogram")
    specific = ("test emission", ("water", "surface water"), "kilogram")
    first_id = "cf72b3b5-0489-47b4-ae58-22a4f78c1d8e"
    second_id = "60062861-386f-4b45-8393-34d19589b272"
    provider = InMemoryCatalogProvider(
        biosphere=[
            BiosphereCatalog(source.biosphere, {specific}, references={specific: first_id}),
            BiosphereCatalog(middle.biosphere, {broad}, references={broad: second_id}),
            BiosphereCatalog(target.biosphere, set()),
        ]
    )
    original = document(BackgroundContext(target.technosphere, source.biosphere), bio(*specific[:2], 5))
    policy = MigrationPolicy(
        force_ecoinvent_downgrade=True,
        require_complete_downgrade=True,
        retain_source_biosphere_in="source biosphere",
    )
    failed = execute_background_migration(
        original, BackgroundContext(target.technosphere, target.biosphere), provider, policy
    )
    assert not failed.succeeded and failed.value is original
    assert failed.report.stages[1].metrics["coverage"]["biosphere"]["mapped"] == 1
    assert failed.report.stages[2].metrics["coverage"]["biosphere"]["omitted"] == 1


def test_force_can_retain_flows_in_each_step_source_database(tmp_path):
    source, middle, target = (context(v) for v in ("3.13", "3.12", "3.11"))
    first_only = ("first source emission", ("air",), "kilogram")
    specific = ("test emission", ("water", "surface water"), "kilogram")
    broad = ("test emission", ("water",), "kilogram")
    first_id = "cf72b3b5-0489-47b4-ae58-22a4f78c1d8e"
    second_id = "60062861-386f-4b45-8393-34d19589b272"
    provider = InMemoryCatalogProvider(
        biosphere=[
            BiosphereCatalog(source.biosphere, {specific, first_only}, references={first_only: first_id}),
            BiosphereCatalog(middle.biosphere, {broad}, references={broad: second_id}),
            BiosphereCatalog(target.biosphere, set()),
        ]
    )
    base = target.technosphere
    original = document(BackgroundContext(base, source.biosphere), bio(*first_only[:2], 2), bio(*specific[:2], 5))
    destination = BackgroundContext(base, target.biosphere)
    policy = MigrationPolicy(
        force_ecoinvent_downgrade=True,
        require_complete_downgrade=True,
        retain_source_biosphere_at=(("3.13", "first biosphere"), ("3.12", "second biosphere")),
    )
    assert MigrationPolicy.from_json(policy.to_json()) == policy
    result = execute_background_migration(original, destination, provider, policy)
    assert result.succeeded and not validate_background_links(result.value.data, destination, provider).has_errors
    x, y = result.value.data[0]["exchanges"][1:]
    assert (x["input"], x[SOURCE_BIOSPHERE], x["amount"]) == (("first biosphere", first_id), "ecoinvent:3.13", 2)
    assert (y["input"], y[SOURCE_BIOSPHERE], y["amount"]) == (("second biosphere", second_id), "ecoinvent:3.12", 5)
    reread = load_brightway_excel(write_brightway_excel(result.value, tmp_path / "carried-two-steps.xlsx"))
    assert [ex["input"] for ex in reread.data[0]["exchanges"][1:]] == [x["input"], y["input"]]
    issue = next(
        issue
        for issue in result.report.stages[-1].issues
        if issue.code == "migration.forced_source_biosphere_dependency"
    )
    assert {dep["database"]: dep["exchanges"] for dep in issue.details["dependencies"]} == {
        "first biosphere": 1,
        "second biosphere": 1,
    }
    invalid = MigrationPolicy(force_ecoinvent_downgrade=True, retain_source_biosphere_at={"3.11": "not a source"})
    refused = execute_background_migration(original, destination, provider, invalid)
    assert not refused.succeeded and refused.value is original
    assert any(i.code == "migration.source_biosphere_route_mismatch" for i in refused.report.issues)


def test_scoped_source_biosphere_requires_force_and_rejects_duplicates():
    with pytest.raises(ValueError, match="requires force_ecoinvent_downgrade"):
        MigrationPolicy(retain_source_biosphere_at={"3.12": "source biosphere"})
    with pytest.raises(ValueError, match="Multiple databases"):
        MigrationPolicy(
            force_ecoinvent_downgrade=True,
            retain_source_biosphere_at=(("3.12", "first"), ("3.12", "second")),
        )


def test_catalog_audit_reports_missing_neighbor_without_comparing_farther_endpoint():
    from scripts.audit_forced_downgrade_coverage import coverage

    source, target = context("3.12"), context("3.10.1")
    provider = InMemoryCatalogProvider(
        technosphere=[TechnosphereCatalog(c.technosphere, set()) for c in (source, target)],
        biosphere=[BiosphereCatalog(c.biosphere, set()) for c in (source, target)],
    )
    audited = [row for row in coverage(provider) if row["source"] == "3.12"]
    assert {row["axis"] for row in audited} == {"biosphere", "technosphere"}
    assert {row["target"] for row in audited} == {"3.11"}
    assert {row["status"] for row in audited} == {"missing_adjacent_catalog"}


def test_force_pinpoints_model_specific_release_boundaries():
    start, finish = context("3.9.1", "apos"), context("3.8", "apos")
    plan = plan_background_migration(start, finish, FORCE)
    assert [s.target_version for s in plan.technosphere_steps] == ["3.8"]
    assert [s.target_version for s in plan.biosphere_steps] == ["3.9", "3.8"]
    route = forced_downgrade_contexts(start, finish)
    assert route[1].technosphere.version == "3.8" and route[1].biosphere.version == "3.9"
    assert not plan_background_migration(context("3.1", "cutoff"), context("3.01", "cutoff"), FORCE).executable


@pytest.mark.parametrize("policy", [MigrationPolicy.strict(), MigrationPolicy.permissive(), FORCE])
@pytest.mark.parametrize("axis", ["both", "technosphere", "biosphere"])
@pytest.mark.parametrize("newer", [context("3.5", "cutoff"), context("2025", "cutoff", family="uvek")])
def test_earliest_ecoinvent_conversion_release_is_35_in_all_modes(policy, axis, newer):
    older = context("3.4", "cutoff")
    if axis == "technosphere":
        older = BackgroundContext(older.technosphere, newer.biosphere)
    elif axis == "biosphere":
        older = BackgroundContext(newer.technosphere, older.biosphere)
    for source, target in ((newer, older), (older, newer)):
        original = document(source)
        plan = plan_background_migration(source, target, policy)
        assert not plan.executable and not plan.steps
        assert plan.report.issues[0].code == "migration.ecoinvent_release_below_minimum"
        result = execute_background_migration(original, target, InMemoryCatalogProvider(), policy)
        assert not result.succeeded and result.value is original
        assert result.report.issues[0].code == "migration.ecoinvent_release_below_minimum"


def test_35_remains_a_valid_endpoint_and_older_exact_noop_is_unchanged():
    older, newer = context("3.5", "cutoff"), context("3.6", "cutoff")
    assert plan_background_migration(newer, older, FORCE).executable
    assert plan_background_migration(older, newer).executable
    historical = context("3.4", "cutoff")
    assert plan_background_migration(historical, historical, FORCE).executable
    assert not plan_background_migration(historical, historical, FORCE).requires_migration


def test_reviewed_overrides_can_complete_a_route_and_rebase_export_uuids():
    from brightpath.core.downgrade import DowngradeOverride, DowngradeOverrides

    source, target = context("3.6", "apos"), context("3.5", "apos")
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

    source, target = context("3.13"), context("3.12")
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
    source, target = context("3.13"), context("3.12")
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


@pytest.mark.parametrize("conflicting_uuid", [False, True])
def test_force_carries_last_verified_identity_through_catalog_without_uuids(conflicting_uuid):
    tech = TechnosphereProfile("ecoinvent", "3.7", "cutoff")
    start, middle, end = (
        BackgroundContext(tech, BiosphereProfile("ecoinvent", version)) for version in ("3.7", "3.6", "3.5")
    )
    flow = ("test flow", ("water", "surface water"), "kilogram")
    uuid = "cf72b3b5-0489-47b4-ae58-22a4f78c1d8e"
    conflicting = "60062861-386f-4b45-8393-34d19589b272"
    provider = InMemoryCatalogProvider(
        biosphere=[
            BiosphereCatalog(start.biosphere, {flow}, references={flow: uuid}),
            BiosphereCatalog(middle.biosphere, {flow}, references={flow: conflicting} if conflicting_uuid else {}),
            BiosphereCatalog(end.biosphere, set()),
        ]
    )
    data = {**bio(*flow[:2], 5), "uncertainty type": 3, "scale": 0.25}
    original = document(start, data)
    policy = MigrationPolicy(
        force_ecoinvent_downgrade=True,
        require_complete_downgrade=True,
        retain_source_biosphere_at={"3.7": "verified-3.7-biosphere"},
    )
    result = execute_background_migration(original, end, provider, policy)
    assert result.report.stages[1].metrics["step"]["biosphere"]["target"] == "3.6"
    assert result.report.stages[1].metrics["coverage"]["biosphere"]["exact_identity"] == 1
    if conflicting_uuid:
        assert not result.succeeded and result.value is original
        assert result.report.stages[-1].metrics["coverage"]["biosphere"]["omitted"] == 1
        return
    assert result.succeeded
    assert not validate_background_links(result.value.data, end, provider).has_errors
    retained = result.value.data[0]["exchanges"][1]
    assert retained["input"] == ("verified-3.7-biosphere", uuid)
    assert retained[SOURCE_BIOSPHERE] == "ecoinvent:3.7"
    assert (retained["amount"], retained["scale"]) == (5, 0.25)
    assert result.report.stages[-1].changes[0].details["retention_basis"] == "last_verified_adjacent_identity"
    assert result.report.stages[-1].changes[0].details["last_native_version"] == "3.6"


def test_force_cannot_reuse_last_verified_key_after_a_compartment_approximation():
    tech = TechnosphereProfile("ecoinvent", "3.7", "cutoff")
    source, middle, target = (
        BackgroundContext(tech, BiosphereProfile("ecoinvent", version)) for version in ("3.7", "3.6", "3.5")
    )
    flow = ("test flow", ("water", "surface water"), "kilogram")
    broader = (flow[0], ("water",), flow[-1])
    catalog = [
        BiosphereCatalog(source.biosphere, {flow}, references={flow: "cf72b3b5-0489-47b4-ae58-22a4f78c1d8e"}),
        BiosphereCatalog(middle.biosphere, {broader}),
        BiosphereCatalog(target.biosphere, set()),
    ]
    original = document(source, bio(*flow[:2], 5))
    result = execute_background_migration(
        original,
        target,
        InMemoryCatalogProvider(biosphere=catalog),
        MigrationPolicy(
            force_ecoinvent_downgrade=True,
            require_complete_downgrade=True,
            retain_source_biosphere_at={"3.7": "verified-3.7-biosphere"},
        ),
    )
    assert not result.succeeded and result.value is original
    assert result.report.stages[1].metrics["coverage"]["biosphere"]["same_name_parent_compartment"] == 1
    assert result.report.stages[-1].metrics["coverage"]["biosphere"]["omitted"] == 1


def test_forced_correspondence_cannot_borrow_a_rule_for_the_wrong_patch(monkeypatch):
    from brightpath.background.forced_downgrade import _correspondence_maps

    source = context("3.8", "cutoff").technosphere
    patch = context("3.7.1", "cutoff").technosphere
    older = context("3.7", "cutoff").technosphere
    before = {"name": "before", "reference product": "test", "location": "CH", "unit": "kilogram"}
    after = {**before, "name": "after"}
    rule = {
        "source_profiles": [{"family": older.family, "version": older.version, "system_model": older.system_model}],
        "target_profile": {"family": "ecoinvent", "version": "3.8", "system_model": "cutoff"},
        "replace": [{"source": before, "target": after}],
        "disaggregate": [],
        "reverse_policy": "infer_with_policy",
    }
    monkeypatch.setattr(
        "brightpath.background.forced_downgrade.load_technosphere_resources",
        lambda _: {("3.7", "3.8"): rule},
    )
    assert _correspondence_maps(source, patch, "technosphere", adjacent_only=True) == ()
    assert _correspondence_maps(source, older, "technosphere", adjacent_only=True) == ()
    rule["source_profiles"][0]["version"] = "3.7.1"
    assert _correspondence_maps(source, patch, "technosphere", adjacent_only=True) == (
        ({("after", "test", "CH", "kilogram"): ("before", "test", "CH", "kilogram")}, "unique_inferred_supplier"),
    )
