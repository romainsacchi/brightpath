"""The retired titanium reconstruction cannot be used by the active route."""

import pytest

from brightpath import BackgroundContext, BiosphereProfile, FormatProfile, InventoryContext
from brightpath.background import PackageCatalogProvider, execute_background_migration
from brightpath.background.migration import UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.migrations.resources import load_uvek_technosphere_resource
from brightpath.models import InventoryDocument
from scripts.review_clic_supplier_endpoints import reviewed_priority_materials


def test_packaged_route_has_no_titanium_reconstruction():
    resource = load_uvek_technosphere_resource()
    assert not any(key.startswith("deferred-titanium-") for key in resource["recipes"])
    assert not any(rule["id"] == "bp-375988c6d6244191" for rule in resource["replace"])
    (rule,) = [rule for rule in resource["replace"] if rule["id"] == "bp-49e229b952f6983c"]
    assert rule["target"] == {"recipe_ref": "clic-natural-rutile-titanium-ingot"}


def test_titanium_sponge_recipe_ends_before_remelting():
    resource = load_uvek_technosphere_resource()
    reviews = reviewed_priority_materials()
    ingot = resource["recipes"]["clic-natural-rutile-titanium-ingot"]
    assert ingot == reviews["bp-49e229b952f6983c"]["recipe"]
    rule_id = "bp-8234ce1d9d219725"
    review = reviews[rule_id]
    sponge = resource["recipes"][review["target"]["recipe_ref"]]
    assert sponge == review["recipe"]
    inputs = {item["name"]: item["amount"] for item in sponge["inputs"]}
    assert inputs["Electricity, medium voltage, at grid"] == 20
    assert set(inputs).isdisjoint({"Argon, liquid, at plant", "Tap water, at user"})
    decision = load_uvek_quality_review()["decisions"][rule_id]
    assert decision["confidence"] == "medium" and decision["alternatives_only"] is True
    assert [scope["foregrounds"][0]["code"] for scope in decision["recipe_alternative"]] == [
        "rawclic-reviewed-0654",
        "rawclic-reviewed-0655",
    ]


@pytest.mark.parametrize(
    "policy",
    [MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN), MigrationPolicy.permissive()],
    ids=["audit", "permissive"],
)
def test_global_titanium_demand_outside_review_remains_blocked(policy):
    biosphere = BiosphereProfile("ecoinvent", "3.10")
    source = BackgroundContext(UVEK_IMPORT_SOURCE, biosphere)
    target = BackgroundContext(UVEK_IMPORT_TARGET, biosphere)
    owner = {"name": "Titanium review probe", "reference product": "service", "location": "CH", "unit": "unit"}
    demand = {
        "name": "market for titanium",
        "reference product": "titanium",
        "location": "GLO",
        "unit": "kilogram",
        "amount": 1,
        "type": "technosphere",
    }
    original = InventoryDocument(
        data=[{**owner, "exchanges": [{**owner, "amount": 1, "type": "production"}, demand]}],
        context=InventoryContext(FormatProfile("brightway_excel"), source),
    )

    result = execute_background_migration(original, target, PackageCatalogProvider(), policy)

    assert not result.succeeded
    assert result.value is original
    assert not result.report.changes
    (issue,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_blocked"]
    assert issue.details["source"] == ("market for titanium", "titanium", "GLO", "kilogram")
    assert issue.details["rule_id"] == "bp-49e229b952f6983c"
