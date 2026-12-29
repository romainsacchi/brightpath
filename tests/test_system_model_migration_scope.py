"""System models cannot change through direct or composed migration routes."""

import json
from copy import deepcopy

import pytest

from brightpath.background import InMemoryCatalogProvider, PackageCatalogProvider
from brightpath.background.execution import execute_background_migration
from brightpath.background.migration import plan_background_migration
from brightpath.background.reference_signs import select_profile_sign_rules
from brightpath.capabilities import migration_capabilities
from brightpath.core import (
    BackgroundContext,
    BiosphereProfile,
    FormatProfile,
    InventoryContext,
    MigrationPolicy,
    TechnosphereProfile,
)
from brightpath.exceptions import MigrationError
from brightpath.migrations.resources import load_migration_resource, load_uvek_technosphere_resource
from brightpath.models import InventoryDocument
from scripts.generate_migration_manifest import build_manifest
from scripts.scope_uvek_system_models import cutoff_uvek_resource

VERSIONS = ("3.6", "3.7", "3.8", "3.9", "3.9.1", "3.10", "3.10.1", "3.11", "3.12")
POLICIES = (MigrationPolicy.strict(), MigrationPolicy.permissive())


def context(family, version, model):
    return BackgroundContext(TechnosphereProfile(family, version, model), BiosphereProfile("ecoinvent", "3.10"))


PAIRS = [
    (context("ecoinvent", version, "consequential"), context("uvek", release, "cutoff"))
    for version in VERSIONS
    for release in ("2025", "2026")
] + [(context("ecoinvent", version, "cutoff"), context("ecoinvent", "3.12", "consequential")) for version in VERSIONS]
PAIRS += [(target, source) for source, target in PAIRS]


@pytest.mark.parametrize("source,target", PAIRS)
@pytest.mark.parametrize("policy", POLICIES)
def test_cross_model_routes_are_unavailable_before_any_hub_or_resource_selection(source, target, policy):
    plan = plan_background_migration(source, target, policy)
    assert not plan.executable
    assert plan.technosphere_steps == ()
    assert plan.source is source and plan.target is target
    assert {i.code for i in plan.report.issues} == {"migration.technosphere_cross_system_model_unavailable"}


@pytest.mark.parametrize("source,target", PAIRS[:4])
@pytest.mark.parametrize("validate_source", (True, False))
def test_cross_model_execution_rolls_back_without_creating_helpers(source, target, validate_source):
    class NoCatalogReads(InMemoryCatalogProvider):
        def load_technosphere(self, profile):
            raise AssertionError("An unsupported model route must not read catalogs.")

        def load_biosphere(self, profile):
            raise AssertionError("An unsupported model route must not read catalogs.")

    data = [
        {"name": "owned foreground", "reference product": "service", "location": "CH", "unit": "unit", "exchanges": []}
    ]
    document = InventoryDocument(data=data, context=InventoryContext(FormatProfile("brightway_excel"), source))
    before = deepcopy(document.data)
    policy = MigrationPolicy.permissive()
    # Source validation is an independent option; the planner must reject even
    # when no catalog validation can intercept this request.
    from dataclasses import replace

    result = execute_background_migration(
        document, target, NoCatalogReads(), replace(policy, validate_source=validate_source)
    )
    assert result.report.has_errors
    assert result.value is document and document.data == before
    assert result.value.context.background == source


@pytest.mark.parametrize("release", ("2025", "2026"))
@pytest.mark.parametrize("version", VERSIONS)
@pytest.mark.parametrize("reverse", (False, True))
def test_compatible_cutoff_routes_remain_available(version, release, reverse):
    source, target = context("ecoinvent", version, "cutoff"), context("uvek", release, "cutoff")
    if reverse:
        source, target = target, source
    assert plan_background_migration(source, target, MigrationPolicy.permissive()).executable


@pytest.mark.parametrize("patch,base", [("3.9.1", "3.9"), ("3.10.1", "3.10")])
@pytest.mark.parametrize("release", ("2025", "2026"))
def test_supported_patch_validates_the_exact_release_before_using_the_hub(patch, base, release):
    source = context("ecoinvent", patch, "cutoff")
    target = context("uvek", release, "cutoff")
    plan = plan_background_migration(source, target, MigrationPolicy.permissive())
    assert plan.executable and plan.source.technosphere.version == patch
    legs = [(step.source_version, step.target_version) for step in plan.technosphere_steps]
    assert legs[0] == (patch, base)
    assert [leg for leg in legs if leg[1] == "2025"] == [("3.12", "2025")]
    assert legs[-1] == (("3.12", "2025") if release == "2025" else ("2025", "2026"))


@pytest.mark.parametrize("patch,release", [("3.9.1", "2025"), ("3.10.1", "2026")])
def test_supported_patch_runtime_uses_the_reviewed_hub_supplier(patch, release):
    source = context("ecoinvent", patch, "cutoff")
    target = context("uvek", release, "cutoff")
    identity = {"name": "Patch check", "reference product": "service", "location": "CH", "unit": "unit"}
    demand = {
        "name": "market for electricity, low voltage",
        "reference product": "electricity, low voltage",
        "location": "CH",
        "unit": "kilowatt hour",
        "amount": 1.25,
        "type": "technosphere",
    }
    data = [{**identity, "exchanges": [{**identity, "amount": 1, "type": "production"}, demand]}]
    document = InventoryDocument(data=data, context=InventoryContext(FormatProfile("brightway_excel"), source))
    original = deepcopy(document.data)
    result = execute_background_migration(document, target, PackageCatalogProvider(), MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    output = converted["exchanges"][1]
    assert (output["name"], output["amount"], output["unit"]) == (
        "Electricity, low voltage, at grid",
        1.25,
        "kilowatt hour",
    )
    assert any(
        issue.code == "migration.uvek_supplier_quality_approved"
        and issue.details.get("rule_id") == "bp-fe65c4020c8f8f4b"
        for issue in result.report.issues
    )
    assert result.value.context.background == target and document.data == original


@pytest.mark.parametrize("patch", ("3.9.2", "3.10.2", "3.12.1"))
def test_unreviewed_patches_do_not_borrow_the_supported_uvek_route(patch):
    source = context("ecoinvent", patch, "cutoff")
    target = context("uvek", "2025", "cutoff")
    document = InventoryDocument(data=[], context=InventoryContext(FormatProfile("brightway_excel"), source))
    policy = MigrationPolicy.permissive()
    plan = plan_background_migration(source, target, policy)
    assert not plan.executable and not plan.technosphere_steps
    assert plan.source.technosphere.version == patch

    result = execute_background_migration(document, target, InMemoryCatalogProvider(), policy)
    assert not result.succeeded and result.value is document and not result.report.changes


def test_packaged_forward_scope_and_capabilities_contain_only_cutoff_routes():
    resource = load_uvek_technosphere_resource()
    assert {p["system_model"] for p in resource["source_profiles"]} == {"cutoff"}
    for rule in resource["replace"]:
        assert all(
            p["source_profile"]["system_model"] == "cutoff"
            for p in rule.get("reference_flow_sign_review", {}).get("profiles", [])
        )
    assert not any("industrial-gas" in key for key in resource["recipes"])
    assert all(
        c.system_model == "cutoff"
        for c in migration_capabilities()
        if c.axis == "technosphere" and c.target_family == "uvek"
    )
    with pytest.raises(ValueError, match="system models"):
        select_profile_sign_rules(resource, TechnosphereProfile("ecoinvent", "3.12", "consequential"))


def test_manifest_valid_resource_still_cannot_declare_cross_model_routes(tmp_path, migration_resource, monkeypatch):
    import brightpath.migrations.resources as resources

    resource = deepcopy(migration_resource)
    resource["source_profiles"][0]["system_model"] = "consequential"
    directory = tmp_path / "migrations"
    directory.mkdir()
    path = directory / "mixed-model.json"
    path.write_text(json.dumps(resource))
    (directory / "RESOURCE_MANIFEST.json").write_text(json.dumps(build_manifest(directory)))
    monkeypatch.setattr(resources, "DATA_DIR", tmp_path)
    resources._load_resource_manifest.cache_clear()
    try:
        with pytest.raises(MigrationError, match="cannot cross system models"):
            load_migration_resource(path)
    finally:
        resources._load_resource_manifest.cache_clear()


def test_cutoff_projection_preserves_approved_coefficients_and_prunes_only_unused_recipes(tmp_path, migration_resource):
    resource = deepcopy(migration_resource)
    resource["target_profile"] = {"family": "uvek", "version": "2025", "system_model": "cutoff"}
    cutoff = resource["source_profiles"][0]
    consequential = {**cutoff, "system_model": "consequential"}
    resource["source_profiles"].append(consequential)
    rule = resource["replace"][0]
    target = deepcopy(rule["target"])
    rule["reference_flow_sign_review"] = {
        "status": "unresolved",
        "evidence": ["synthetic"],
        "profiles": [
            {
                "source_profile": cutoff,
                "review": {"status": "verified"},
                "target": {"recipe_ref": "keep"},
                "conversion_factor": -1,
            },
            {
                "source_profile": consequential,
                "review": {"status": "verified"},
                "target": {"recipe_ref": "retire"},
                "conversion_factor": 1,
            },
        ],
    }
    recipe = {"inputs": [{"recipe": "nested", "amount": 0.123456789}]}
    resource["recipes"] = {
        "keep": recipe,
        "nested": {"inputs": [{**target, "type": "technosphere", "amount": -2.75}]},
        "retire": {"inputs": []},
    }
    before = deepcopy(resource)
    catalog = {
        "technosphere": [
            {
                "name": r["source"]["name"],
                "reference_product": r["source"]["reference product"],
                "location": r["source"]["location"],
                "unit": r["source"]["unit"],
            }
            for r in resource["replace"]
        ]
    }
    from scripts.scope_uvek_system_models import VERSIONS as SERIES

    for version in SERIES:
        (tmp_path / f"ecoinvent__{version}__cutoff.json").write_text(json.dumps(catalog))
    result = cutoff_uvek_resource(resource, tmp_path)
    assert resource == before
    assert result["source_profiles"] == [cutoff]
    assert set(result["recipes"]) == {"keep", "nested"}
    assert result["recipes"]["keep"] == recipe
    assert result["recipes"]["nested"] == resource["recipes"]["nested"]
    assert result["replace"][0]["target"] == {"recipe_ref": "keep"}
    assert result["replace"][0]["conversion_factor"] == -1
    assert cutoff_uvek_resource(result, tmp_path) == result


@pytest.mark.parametrize(
    "family,version",
    [
        (family, version)
        for family in ("industrial_gas", "feed", "recovery", "coal_tar")
        for version in ("3.6", "3.7", "3.8", "3.9", "3.10", "3.11", "3.12")
        if family != "coal_tar" or version in ("3.6", "3.7", "3.8", "3.9")
    ],
)
@pytest.mark.parametrize("release", ("2025", "2026", "native2026"))
@pytest.mark.parametrize("amount", (-10, 0, 10))
def test_retired_consequential_exchange_families_reject_conversion_without_omitting_or_rewriting_inputs(
    family, version, release, amount
):
    from test_uvek_coal_tar_omissions import coal_inventory
    from test_uvek_feed_substitution_omissions import feed_data
    from test_uvek_industrial_gas import batch
    from test_uvek_recovery_credits import credit_data
    from test_uvek_reference_signs import contexts
    from test_uvek_refrigerant_disposal import target_context

    from brightpath import BrightwayInventory

    data = {
        "industrial_gas": lambda: batch(amount),
        "coal_tar": lambda: coal_inventory(amount),
        "feed": lambda: feed_data(amount),
        "recovery": lambda: credit_data(amount, version),
    }[family]()
    before = deepcopy(data)
    inventory = BrightwayInventory.from_data(data, context=contexts("ecoinvent", version, "consequential"))
    with pytest.raises(MigrationError, match="system models"):
        inventory.migrate_background(target_context(release), policy=MigrationPolicy.permissive())
    assert inventory.data == data == before
    assert inventory.context.background.technosphere.system_model == "consequential"


def test_exact_uvek_hub_replaces_retired_operating_cable_and_titanium_rules():
    from uvek_review_helpers import historical_forward_resource

    from brightpath import DATA_DIR
    from brightpath.background.migration import UVEK_IMPORT_TARGET
    from brightpath.background.uvek_quality import load_uvek_quality_review, supplier_review
    from scripts.archive_uvek_unreferenced_reviews import (
        LEGACY_TITANIUM_RULES,
        RETIRED_OPERATING_AND_CABLE_RULES,
        remove_retired_operating_and_cable_reviews,
        remove_retired_titanium_reconstruction,
    )
    from scripts.generate_uvek_migration_resources import apply_pilot_reviews
    from scripts.review_clic_supplier_endpoints import (
        apply_clic_supplier_endpoints,
        apply_electric_road_cable,
        reviewed_clic_endpoints,
        reviewed_electric_road_cable,
        reviewed_priority_materials,
    )

    historical = cutoff_uvek_resource(historical_forward_resource(), DATA_DIR / "export/reference_catalogs")
    apply_pilot_reviews(historical)
    active = load_uvek_technosphere_resource()
    fields = ("name", "reference product", "location", "unit")
    context = TechnosphereProfile("ecoinvent", "3.12", "cutoff")
    catalog = json.loads((DATA_DIR / "export/reference_catalogs/ecoinvent__3.12__cutoff.json").read_text())
    available = {
        (row["name"], row["reference_product"], row["location"], row["unit"]) for row in catalog["technosphere"]
    }
    before, after = (select_profile_sign_rules(resource, context) for resource in (historical, active))
    old_rules, new_rules = (
        {rule["id"]: rule for rule in resource["replace"] if tuple(rule["source"][f] for f in fields) in available}
        for resource in (before, after)
    )
    cable_rule_id, cable = reviewed_electric_road_cable()
    cable_recipe = cable["target"]["recipe_ref"]
    reviewed_successors = {
        key
        for key, review in reviewed_clic_endpoints().items()
        if key in RETIRED_OPERATING_AND_CABLE_RULES and review.get("new_source")
    }
    assert reviewed_successors
    priority = reviewed_priority_materials()
    retired_rules = (RETIRED_OPERATING_AND_CABLE_RULES - reviewed_successors) | LEGACY_TITANIUM_RULES
    decisions = load_uvek_quality_review()["decisions"]
    assert (old_rules.keys() - retired_rules) | {cable_rule_id} | priority.keys() <= new_rules.keys()
    assert old_rules[cable_rule_id] != new_rules[cable_rule_id]
    for key in (RETIRED_OPERATING_AND_CABLE_RULES | LEGACY_TITANIUM_RULES) & new_rules.keys():
        if key in retired_rules:
            assert new_rules[key]["target"] != old_rules[key]["target"], key
        outcome, _, reason = supplier_review(
            active, [("replace", new_rules[key])], decisions, context, UVEK_IMPORT_TARGET
        )
        assert outcome in {"reject", "outside_foreground_scope"}, (key, reason)

    # The historical projection predates later exact replacements of retired IDs.
    historical_successors = {
        key
        for key in reviewed_successors & old_rules.keys()
        if supplier_review(historical, [("replace", old_rules[key])], decisions, context, UVEK_IMPORT_TARGET)[0]
        == "outside_foreground_scope"
    }
    historical_retired = (RETIRED_OPERATING_AND_CABLE_RULES - historical_successors) | LEGACY_TITANIUM_RULES
    historical_decisions = {key: decision for key, decision in decisions.items() if key not in historical_retired}
    compiled = remove_retired_operating_and_cable_reviews(
        historical, {key: decision for key, decision in historical_decisions.items() if key != cable_rule_id}
    )
    projected = remove_retired_titanium_reconstruction(
        compiled, {key: decision for key, decision in historical_decisions.items() if key not in priority}
    )
    assert not (historical_retired & {rule["id"] for rule in projected["replace"]})
    for rule in select_profile_sign_rules(projected, context)["replace"]:
        if rule["id"] in historical_successors:
            assert rule == new_rules[rule["id"]]
    apply_clic_supplier_endpoints(projected, priority)
    for rule in select_profile_sign_rules(projected, context)["replace"]:
        if rule["id"] in priority:
            assert rule == new_rules[rule["id"]]
    regenerated = deepcopy(active)
    regenerated["replace"] = [entry for entry in regenerated["replace"] if entry["id"] != cable_rule_id]
    del regenerated["recipes"][cable_recipe]
    apply_electric_road_cable(regenerated)
    assert regenerated == active
    retired_cable = {key for key in historical["recipes"] if key.startswith("cable-39-")}
    removed_recipes = compiled["recipes"].keys() - projected["recipes"].keys()
    assert "ferrosilicon-39-final-0281677fb9d20241" in removed_recipes
    assert retired_cable and len(removed_recipes) == 35
    assert not (retired_cable | removed_recipes) & active["recipes"].keys()


def test_exact_uvek_hub_changes_since_archive_have_bound_quality_decisions():
    from brightpath.background.catalogs import PackageCatalogProvider
    from brightpath.background.migration import UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
    from brightpath.background.uvek_quality import (
        load_uvek_quality_review,
        reviewed_native_alternatives,
        reviewed_recipe_alternatives,
        supplier_review,
    )
    from brightpath.migrations.resources import load_uvek_technosphere_history
    from brightpath.migrations.schema import IDENTITY_FIELDS

    archived, active = load_uvek_technosphere_history(), load_uvek_technosphere_resource()
    source, target = UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
    available = PackageCatalogProvider().load_technosphere(source).identities
    decisions = load_uvek_quality_review()["decisions"]
    before, after = (select_profile_sign_rules(resource, source) for resource in (archived, active))

    def exact_rules(resource, operation):
        return {
            rule["id"]: rule
            for rule in resource[operation]
            if tuple(rule["source"][field] for field in IDENTITY_FIELDS) in available
        }

    old_rules, new_rules = (exact_rules(resource, "replace") for resource in (before, after))
    # New candidates need a bound decision too, including candidates recorded only to block their use.
    assert old_rules.keys() <= new_rules.keys()
    for operation in ("disaggregate", "delete"):
        assert exact_rules(before, operation) == exact_rules(after, operation)

    # A recipe can change without changing the rule that points to it. Recheck the bound decision in both cases.
    changed_recipes = {
        recipe_id for recipe_id, recipe in active["recipes"].items() if archived["recipes"].get(recipe_id) != recipe
    }
    reviewed_recipes = set()
    for rule_id, new_rule in new_rules.items():
        old_rule = old_rules.get(rule_id)
        decision = decisions.get(rule_id, {})
        alternatives = [item for item in reviewed_recipe_alternatives(decision) if item["recipe_id"] in changed_recipes]
        recipe = new_rule["target"].get("recipe_ref")
        if old_rule == new_rule and recipe not in changed_recipes and not alternatives:
            continue
        if old_rule is not None:
            assert new_rule["source"] == old_rule["source"], rule_id
        disposition, _, reason = supplier_review(active, [("replace", new_rule)], decisions, source, target)
        if decision["disposition"] == "reject":
            assert disposition == "reject", (rule_id, reason)
            # A retained historical recipe can have a bound rejection. This counts as reviewed,
            # not executable. supplier_review verifies the fingerprint of the current recipe graph.
            if recipe:
                reviewed_recipes.add(recipe)
        elif decision["disposition"] == "pending":
            # A recorded sign review doesn't approve an otherwise unresolved supplier.
            # Require the same endpoint and factor, and a bound, non-executable decision.
            assert old_rule is not None, rule_id
            assert new_rule["target"] == old_rule["target"], rule_id
            assert new_rule.get("conversion_factor", 1) == old_rule.get("conversion_factor", 1), rule_id
            assert recipe not in changed_recipes and not alternatives, rule_id
            assert disposition == "pending" and reason == decision["reason"], (rule_id, reason)
        else:
            assert decision["disposition"] == "keep" and decision["confidence"] in {"medium", "high"}, rule_id
            assert disposition in {"keep", "outside_foreground_scope"}, (rule_id, reason)
            if disposition == "outside_foreground_scope":
                scope = decision.get("foregrounds")
                exchange = None
                if not scope:
                    scoped_alternatives = (
                        *reviewed_native_alternatives(decision),
                        *reviewed_recipe_alternatives(decision),
                    )
                    assert scoped_alternatives and (
                        decision.get("alternatives_only")
                        or all("exchange_match" in item for item in scoped_alternatives)
                    ), rule_id
                    alternative = scoped_alternatives[0]
                    scope = alternative["foregrounds"]
                    exchange = {**new_rule["source"], "type": "technosphere"}
                    if alternative.get("recorded_waste_demand"):
                        exchange.update(amount=1, categories=["Waste to treatment"])
                    exchange.update(alternative.get("exchange_match", {}))
                owner = scope[0]
                foreground = dict(zip(IDENTITY_FIELDS, owner["identity"], strict=True), code=owner["code"])
                if exchange is not None:
                    foreground["exchanges"] = [exchange, *alternative.get("required_inputs", ())]
                assert (
                    supplier_review(
                        active,
                        [("replace", new_rule)],
                        decisions,
                        source,
                        target,
                        foreground=foreground,
                        exchange=exchange,
                    )[0]
                    == "keep"
                ), rule_id
            if recipe:
                reviewed_recipes.add(recipe)
            for alternative in alternatives:
                owner = alternative["foregrounds"][0]
                foreground = dict(zip(IDENTITY_FIELDS, owner["identity"], strict=True), code=owner["code"])
                exchange = {**new_rule["source"], **alternative.get("exchange_match", {}), "type": "technosphere"}
                foreground["exchanges"] = [exchange, *alternative.get("required_inputs", ())]
                assert (
                    supplier_review(
                        active,
                        [("replace", new_rule)],
                        decisions,
                        source,
                        target,
                        foreground=foreground,
                        exchange=exchange,
                    )[0]
                    == "keep"
                ), rule_id
                reviewed_recipes.add(alternative["recipe_id"])

    # A verified root fingerprint binds its complete recipe graph, including child inputs.
    pending = list(reviewed_recipes)
    while pending:
        for exchange in active["recipes"][pending.pop()]["inputs"]:
            if (child := exchange.get("recipe")) and child not in reviewed_recipes:
                reviewed_recipes.add(child)
                pending.append(child)
    assert changed_recipes <= reviewed_recipes, sorted(changed_recipes - reviewed_recipes)
