"""The retired titanium reconstruction cannot be used by the active route."""

import pytest

from brightpath import BackgroundContext, BiosphereProfile, FormatProfile, InventoryContext
from brightpath.background import PackageCatalogProvider, execute_background_migration
from brightpath.background.migration import UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.migrations.resources import load_uvek_technosphere_resource
from brightpath.models import InventoryDocument


def test_packaged_route_has_no_titanium_reconstruction():
    resource = load_uvek_technosphere_resource()
    assert not any(key.startswith("deferred-titanium-") for key in resource["recipes"])
    assert not any(rule["id"] == "bp-375988c6d6244191" for rule in resource["replace"])
    (rule,) = [rule for rule in resource["replace"] if rule["id"] == "bp-49e229b952f6983c"]
    assert rule["target"] == {"recipe_ref": "clic-natural-rutile-titanium-ingot"}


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
