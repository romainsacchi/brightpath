"""Recent ecoinvent cut-off and biosphere migration resources."""

import json
import math
from dataclasses import replace

import pytest

from brightpath import DATA_DIR, BrightwayInventory
from brightpath.background import PackageCatalogProvider, plan_background_migration
from brightpath.core.context import (
    BackgroundContext,
    BiosphereProfile,
    FormatProfile,
    InventoryContext,
    TechnosphereProfile,
)
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.exceptions import MigrationError
from brightpath.migrations.resources import load_biosphere_resources, load_technosphere_resources
from brightpath.units import normalize_unit


def context(version: str) -> BackgroundContext:
    return BackgroundContext(
        TechnosphereProfile("ecoinvent", version, "cutoff"), BiosphereProfile("ecoinvent", version)
    )


def inventory(version: str, *exchanges: dict) -> BrightwayInventory:
    return BrightwayInventory.from_data(
        [
            {
                "name": "synthetic foreground process",
                "reference product": "synthetic product",
                "location": "CH",
                "unit": "unit",
                "comment": "synthetic",
                "exchanges": [
                    {
                        "name": "synthetic foreground process",
                        "reference product": "synthetic product",
                        "location": "CH",
                        "unit": "unit",
                        "amount": 1.0,
                        "type": "production",
                    },
                    *exchanges,
                ],
            }
        ],
        context=InventoryContext(format=FormatProfile("brightway_excel"), background=context(version)),
    )


def technosphere(name, product, location, unit, amount=1.0):
    return {
        "name": name,
        "reference product": product,
        "location": location,
        "unit": unit,
        "amount": amount,
        "type": "technosphere",
    }


def biosphere(name, categories, unit="kilogram", amount=1.0):
    return {"name": name, "categories": tuple(categories), "unit": unit, "amount": amount, "type": "biosphere"}


def identity(side: dict) -> tuple[str, str, str, str]:
    return side["name"], side["reference product"], side["location"], normalize_unit(side["unit"])


def test_every_rule_identity_exists_in_the_exact_catalogs():
    provider = PackageCatalogProvider()
    source = provider.load_technosphere(TechnosphereProfile("ecoinvent", "3.12", "cutoff")).identities
    target = provider.load_technosphere(TechnosphereProfile("ecoinvent", "3.13", "cutoff")).identities
    resource = load_technosphere_resources("cutoff")[("3.12", "3.13")]
    for rule in resource["replace"]:
        assert identity(rule["source"]) in source
        assert identity(rule["target"]) in target
    for rule in resource["disaggregate"]:
        assert identity(rule["source"]) in source
        assert identity(rule["source"]) not in target
        assert all(identity(item) in target for item in rule["targets"])
        assert math.isclose(sum(item["allocation"] for item in rule["targets"]), 1.0, abs_tol=1e-9)

    bio_source = provider.load_biosphere(BiosphereProfile("ecoinvent", "3.12")).references
    bio_target = provider.load_biosphere(BiosphereProfile("ecoinvent", "3.13")).references
    resource = load_biosphere_resources()[("3.12", "3.13")]
    for operation in ("replace", "delete"):
        for rule in resource[operation]:
            key = (rule["source"]["name"], tuple(rule["source"]["categories"]), rule["source"]["unit"])
            assert bio_source[key] == rule["source"]["uuid"]
            if operation == "replace":
                target = rule["target"]
                key = (
                    target.get("name", key[0]),
                    tuple(target.get("categories", key[1])),
                    target.get("unit", key[2]),
                )
                assert bio_target[key] == target["uuid"]


def test_catalog_manifest_counts_for_313():
    manifest = json.loads((DATA_DIR / "export/reference_catalogs/RESOURCE_MANIFEST.json").read_text(encoding="utf-8"))
    entry = next(item for item in manifest["resources"] if item["file"] == "ecoinvent__3.13__cutoff.json")
    assert entry["technosphere_identities"] == entry["technosphere_uuid_references"] == 27400
    assert entry["biosphere_identities"] == entry["biosphere_uuid_references"] == 9893


def test_strict_migration_replaces_disaggregates_and_renames():
    source = inventory(
        "3.12",
        technosphere("calcined petroleum coke production", "calcined petroleum coke", "CN", "kilogram", 2.0),
        technosphere("market for acetaldehyde", "acetaldehyde", "GLO", "kilogram", 10.0),
        biosphere("2-Propen-1-ol", ("air",), amount=0.5),
        biosphere("2-Propen-1-ol", ("water",), amount=0.25),
        biosphere("Carbon dioxide, fossil", ("air",), amount=7.0),
    )
    migrated = source.migrate_background(context("3.13"))
    exchanges = migrated.data[0]["exchanges"][1:]

    coke = [item for item in exchanges if item.get("reference product") == "calcined petroleum coke"]
    assert [item["name"] for item in coke] == ["calcined petroleum coke production, vertical shaft"]
    acetaldehyde = [item for item in exchanges if item.get("reference product") == "acetaldehyde"]
    assert len(acetaldehyde) > 1
    assert math.isclose(sum(item["amount"] for item in acetaldehyde), 10.0)
    flows = {(item["name"], tuple(item["categories"])) for item in exchanges if item["type"] == "biosphere"}
    assert flows == {
        ("Allyl alcohol", ("air",)),
        ("Allyl alcohol", ("water",)),
        ("Carbon dioxide, fossil", ("air",)),
    }
    assert not migrated.validate().has_errors


def test_still_valid_row_heat_supplier_is_not_redistributed():
    exchange = technosphere(
        "heat and power co-generation, wood chips, 6667 kW",
        "heat, district or industrial, other than natural gas",
        "RoW",
        "megajoule",
        7.0,
    )
    source = inventory("3.12", exchange)
    migrated = source.migrate_background(context("3.13"))
    assert migrated.data[0]["exchanges"][1:] == [exchange]
    assert not migrated.validate().has_errors


@pytest.mark.parametrize(
    "exchange",
    [
        technosphere("market for seed-cotton", "seed-cotton", "GLO", "kilogram"),
        technosphere("market for seed-cotton, organic", "seed-cotton, organic", "GLO", "kilogram"),
        biosphere("2-Propen-1-ol", ("water", "surface water")),
        biosphere("2-Propen-1-ol", ("air", "non-urban air or from high stacks")),
    ],
)
def test_unverified_targets_are_not_applied_under_strict_policy(exchange):
    source = inventory("3.12", exchange)
    before = source.data
    with pytest.raises(MigrationError):
        source.migrate_background(context("3.13"))
    assert source.data == before


@pytest.mark.parametrize("release", ["2025", "2026"])
def test_new_ecoinvent_release_does_not_add_a_uvek_import_route(release):
    source = context("3.13")
    target = BackgroundContext(TechnosphereProfile("uvek", release, "cutoff"), source.biosphere)
    assert not plan_background_migration(source, target, MigrationPolicy.permissive()).executable


def test_313_to_312_uses_explicit_rules_under_strict_policy():
    plan = plan_background_migration(context("3.13"), context("3.12"))
    assert plan.executable
    for steps in (plan.technosphere_steps, plan.biosphere_steps):
        assert [(s.source_version, s.target_version, s.direction) for s in steps] == [("3.13", "3.12", "forward")]

    renamed = technosphere(
        "calcined petroleum coke production, vertical shaft", "calcined petroleum coke", "CN", "kilogram", -2
    )
    shared = technosphere("market for electricity, low voltage", "electricity, low voltage", "CH", "kilowatt hour", 4)
    shared.update(input=("ecoinvent-3.13", "stale-code"), database="ecoinvent-3.13")
    flow = biosphere("Allyl alcohol", ("air",), amount=0.25)
    source = inventory("3.13", renamed, shared, flow)
    before = source.data
    migrated = source.migrate_background(context("3.12"))
    changed, retained, unchanged_flow = migrated.data[0]["exchanges"][1:]
    assert changed["name"] == "calcined petroleum coke production" and changed["amount"] == -2
    assert identity(retained) == identity(shared) and retained["amount"] == 4
    assert "input" not in retained and "database" not in retained
    assert unchanged_flow == flow
    assert source.data == before
    assert not migrated.validate().has_errors


@pytest.mark.parametrize(
    "exchange",
    [
        technosphere("spodumene concentrate production", "spodumene concentrate", "AU", "kilogram"),
        biosphere("Thionyl chloride", ("water",)),
    ],
)
def test_downgrade_refuses_ambiguous_or_unmatched_links_even_under_permissive_policy(exchange):
    source = inventory("3.13", exchange)
    before = source.data
    with pytest.raises(MigrationError):
        source.migrate_background(context("3.12"), policy=MigrationPolicy.permissive())
    assert source.data == before


@pytest.mark.parametrize("use", ["knitting", "weaving"])
def test_312_downgrade_accepts_the_documented_yarn_rename(use):
    source = inventory(
        "3.12", technosphere(f"yarn production, cotton, spinning, for {use}", "yarn, cotton", "GLO", "kilogram", 3)
    )
    result = source.migrate_background(context("3.11"))
    exchange = result.data[0]["exchanges"][1]
    assert exchange["name"] == f"yarn production, cotton, ring spinning, for {use}"
    assert exchange["amount"] == 3
    assert not result.validate().has_errors


@pytest.mark.parametrize(
    "exchange",
    [
        technosphere("polybutadiene production, solution polymerization", "polybutadiene", "RER", "kilogram"),
        technosphere(
            "aluminium production, primary, ingot",
            "aluminium, primary, ingot",
            "IAI Area, Western and Central Europe",
            "kilogram",
        ),
        biosphere("1,1,2,2-Tetrafluoroethene", ("air",)),
    ],
)
def test_312_downgrade_does_not_use_unverified_replacements_or_proxies(exchange):
    source = inventory("3.12", exchange)
    before = source.data
    with pytest.raises(MigrationError):
        source.migrate_background(context("3.11"), policy=MigrationPolicy.permissive())
    assert source.data == before


def test_two_reviewed_downgrades_compose_in_strict_mode():
    source = inventory("3.13", biosphere("Carbon dioxide, fossil", ("air",), amount=1))
    plan = plan_background_migration(context("3.13"), context("3.11"))
    assert plan.executable
    for steps in (plan.technosphere_steps, plan.biosphere_steps):
        assert [(s.source_version, s.target_version, s.direction) for s in steps] == [
            ("3.13", "3.12", "forward"),
            ("3.12", "3.11", "forward"),
        ]
    assert source.migrate_background(context("3.11")).data == source.data


def test_native_uvek_biosphere_retains_its_existing_312_handoff():
    technosphere = TechnosphereProfile("uvek", "2026", "cutoff")
    native = BackgroundContext(technosphere, BiosphereProfile("uvek", "2026"))
    source = BackgroundContext(technosphere, BiosphereProfile("ecoinvent", "3.12"))
    plan = plan_background_migration(source, native, MigrationPolicy.permissive())
    assert plan.executable
    first = plan.biosphere_steps[0]
    assert (first.source_version, first.target_version, first.direction) == ("3.12", "3.11", "backward")


@pytest.mark.parametrize("policy", [MigrationPolicy.strict(), MigrationPolicy.permissive()])
def test_ordinary_reverse_visits_the_patch_before_the_base_release(policy):
    plan = plan_background_migration(context("3.13"), context("3.10"), policy)
    assert plan.executable
    for steps in (plan.technosphere_steps, plan.biosphere_steps):
        assert [(s.source_version, s.target_version) for s in steps] == [
            ("3.13", "3.12"),
            ("3.12", "3.11"),
            ("3.11", "3.10.1"),
            ("3.10.1", "3.10"),
        ]


@pytest.mark.parametrize("policy", [MigrationPolicy.strict(), MigrationPolicy.permissive()])
def test_ordinary_reverse_refuses_to_skip_patch_when_adjacent_rule_is_absent(policy):
    plan = plan_background_migration(context("3.8"), context("3.7"), policy)
    assert not plan.executable
    assert not plan.technosphere_steps
    assert any("3.8 to 3.7.1" in issue.message for issue in plan.report.issues)


def test_311_to_exact_3101_preserves_approved_suppliers_and_biosphere_quantities():
    coke = technosphere("hard coal, import from AU", "hard coal", "IN", "kilogram", 2)
    halon = biosphere("Bromochlorodifluoromethane", ("air", "urban air close to ground"), amount=0.25)
    carbon = biosphere(
        "Carbon, organic, decrease in soil or biomass stock", ("natural resource", "in ground"), amount=-3
    )
    source = inventory("3.11", coke, halon, carbon)
    plan = plan_background_migration(context("3.11"), context("3.10.1"))
    assert plan.executable
    for steps in (plan.technosphere_steps, plan.biosphere_steps):
        assert [(s.source_version, s.target_version, s.direction) for s in steps] == [
            ("3.11", "3.10.1", "forward"),
        ]
    migrated = source.migrate_background(context("3.10.1"))
    assert migrated.context.background == context("3.10.1")
    coal, renamed_halon, renamed_carbon = migrated.data[0]["exchanges"][1:]
    assert (coal["name"], coal["location"], coal["amount"]) == ("hard coal, import from Australia", "IN", 2)
    assert renamed_halon["name"] == "Methane, bromochlorodifluoro-, Halon 1211"
    assert tuple(renamed_halon["categories"]) == halon["categories"] and renamed_halon["amount"] == halon["amount"]
    assert renamed_carbon["name"] == "Carbon, organic, in soil or biomass stock"
    assert tuple(renamed_carbon["categories"]) == carbon["categories"] and renamed_carbon["amount"] == carbon["amount"]
    assert not migrated.validate().has_errors


@pytest.mark.parametrize(
    "exchange",
    [
        technosphere("diesel, import from Europe without Switzerland", "diesel", "CH", "kilogram"),
        biosphere("Carbon, organic, increase in soil or biomass stock", ("natural resource", "in ground")),
    ],
)
def test_311_downgrade_refuses_scope_changes_even_under_permissive_policy(exchange):
    source = inventory("3.11", exchange)
    before = source.data
    with pytest.raises(MigrationError):
        source.migrate_background(context("3.10.1"), policy=MigrationPolicy.permissive())
    assert source.data == before


def test_311_downgrade_also_requires_the_exact_patch_catalog_under_permissive_policy():
    missing = ("Carbon dioxide, fossil", ("air",), "kilogram")

    class ChangedPatchCatalog(PackageCatalogProvider):
        def load_biosphere(self, profile):
            catalog = super().load_biosphere(profile)
            if profile.version != "3.10.1":
                return catalog
            return replace(
                catalog,
                identities=catalog.identities - {missing},
                references={identity: uuid for identity, uuid in catalog.references.items() if identity != missing},
            )

    source = inventory("3.11", biosphere("Carbon dioxide, fossil", ("air",)))
    with pytest.raises(MigrationError):
        source.migrate_background(
            context("3.10.1"), catalog_provider=ChangedPatchCatalog(), policy=MigrationPolicy.permissive()
        )


def test_existing_uvek_biosphere_export_can_append_the_313_step():
    technosphere = TechnosphereProfile("uvek", "2026", "cutoff")
    native = BackgroundContext(technosphere, BiosphereProfile("uvek", "2026"))
    target = BackgroundContext(technosphere, BiosphereProfile("ecoinvent", "3.13"))
    policy = MigrationPolicy.permissive()
    export = plan_background_migration(native, target, policy)
    assert export.executable and not export.technosphere_steps
    assert (export.biosphere_steps[-1].source_version, export.biosphere_steps[-1].target_version) == ("3.12", "3.13")
    assert not plan_background_migration(target, native).executable
    incoming = plan_background_migration(target, native, policy)
    assert incoming.executable and incoming.biosphere_steps[0].target_version == "3.12"
    assert any(step.inferred_reverse for step in incoming.biosphere_steps)


def test_biosphere_deletion_requires_explicit_policy():
    source = inventory("3.12", biosphere("2-Propen-1-ol", ("soil", "agricultural"), amount=0.01))
    with pytest.raises(MigrationError):
        source.migrate_background(context("3.13"))
    migrated = source.migrate_background(context("3.13"), policy=MigrationPolicy(on_deletion=PolicyAction.WARN))
    assert [item["type"] for item in migrated.data[0]["exchanges"]] == ["production"]


def test_chained_route_from_311_to_313():
    source = inventory(
        "3.11", technosphere("4-methyl-2-pentanone production", "4-methyl-2-pentanone", "RER", "kilogram")
    )
    migrated = source.migrate_background(context("3.13"))
    assert migrated.data[0]["exchanges"][1]["name"] == (
        "methyl isobutyl ketone production, one-step process, from acetone and hydrogen"
    )


def test_downgrade_generator_preserves_the_shipped_recycled_paper_review(tmp_path):
    import json

    from brightpath import DATA_DIR
    from scripts.generate_ecoinvent_downgrades import REVIEWED_311_FLOWS, REVIEWED_311_RENAMES, write_downgrade

    for kind in ("cutoff", "biosphere"):
        (tmp_path / "ecoinvent" / kind).mkdir(parents=True)
    write_downgrade(tmp_path, "3.11", "3.10", REVIEWED_311_RENAMES, approved_flows=REVIEWED_311_FLOWS, patch="3.10.1")
    for generated in tmp_path.rglob("*.json"):
        packaged = DATA_DIR / "migrations" / generated.relative_to(tmp_path)
        assert json.loads(generated.read_text(encoding="utf-8")) == json.loads(packaged.read_text(encoding="utf-8"))
