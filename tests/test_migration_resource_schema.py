import hashlib
import json
from copy import deepcopy
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator

from brightpath import DATA_DIR
from brightpath.exceptions import MigrationError
from brightpath.migrations.resources import (
    load_biosphere_resources,
    load_technosphere_resources,
    load_uvek_release_resources,
)
from brightpath.migrations.schema import (
    SCHEMA_PATH,
    dumps_migration_resource,
    intern_review,
    normalize_migration_resource,
    rule_review,
    validate_migration_resource,
)


@pytest.mark.parametrize("confidence", [0, 1, 0.414702])
def test_confidence_preserves_its_exact_value(migration_resource, confidence):
    migration_resource["replace"][0]["confidence"] = confidence
    restored = normalize_migration_resource(migration_resource)
    assert restored["replace"][0]["confidence"] == confidence
    assert json.loads(dumps_migration_resource(restored))["replace"][0]["confidence"] == confidence


def test_missing_confidence_stays_missing_and_mean_uses_existing_scores(migration_resource):
    migration_resource["replace"][0]["confidence"] = 0
    migration_resource["replace"][1].pop("confidence")
    migration_resource["coverage"]["mean_confidence"] = 0
    restored = normalize_migration_resource(migration_resource)
    assert restored["replace"][0]["confidence"] == 0
    assert "confidence" not in restored["replace"][1]
    migration_resource["replace"][0].pop("confidence")
    with pytest.raises(MigrationError, match="confidence"):
        validate_migration_resource(migration_resource)


@pytest.mark.parametrize(
    "field,value",
    [
        ("confidence", -0.01),
        ("confidence", 1.01),
        ("confidence", True),
        ("confidence", None),
        ("confidence", float("nan")),
        ("confidence", float("inf")),
        ("conversion_factor", 0),
        ("conversion_factor", True),
        ("conversion_factor", None),
        ("conversion_factor", float("nan")),
        ("conversion_factor", float("inf")),
        ("mapping_method", ""),
        ("classification", "equivalent"),
        ("review_ref", "missing"),
        ("target", "t-legacy-reference"),
        ("target", {"name": "Incomplete"}),
        ("target", {"recipe_ref": "missing"}),
        ("factor", 1),
        ("recipe", "legacy"),
        ("review_provenance", {}),
    ],
)
def test_invalid_rule_values_are_rejected_without_mutating_inputs(migration_resource, field, value):
    migration_resource["replace"][0][field] = value
    before = repr(migration_resource)
    with pytest.raises(MigrationError):
        normalize_migration_resource(migration_resource)
    assert repr(migration_resource) == before


@pytest.mark.parametrize(
    "key",
    [
        "schema",
        "schema_version",
        "name",
        "source_profiles",
        "target_profile",
        "replace",
        "disaggregate",
        "delete",
        "recipes",
        "reviews",
        "coverage",
        "reverse_policy",
    ],
)
def test_missing_required_fields_are_rejected(migration_resource, key):
    migration_resource.pop(key)
    with pytest.raises(MigrationError):
        validate_migration_resource(migration_resource)


def test_technosphere_rule_cannot_declare_biosphere_information_loss(migration_resource):
    rule = migration_resource["replace"][0]
    rule["biosphere_information_loss"] = "Wrong background axis."
    rule["review_ref"] = intern_review(
        migration_resource, {"rationale": "Reviewed example.", "evidence": ["Example source."]}
    )
    with pytest.raises(MigrationError, match="only be declared on biosphere"):
        validate_migration_resource(migration_resource)


def test_biosphere_rule_cannot_declare_technosphere_information_loss():
    resource = deepcopy(load_uvek_release_resources("biosphere")[0])
    resource["replace"][0]["technosphere_information_loss"] = "Wrong background axis."
    with pytest.raises(MigrationError, match="only be declared on technosphere"):
        validate_migration_resource(resource)


@pytest.mark.parametrize(
    "change",
    [
        "duplicate_source",
        "duplicate_id",
        "duplicate_profile",
        "unsupported_version",
        "foreign_schema",
        "reverse_policy",
        "invalid_profile",
        "old_layout",
        "mapped_count",
        "source_count",
        "negative_count",
        "method_counts",
        "dispositions",
        "nonfinite_metadata",
    ],
)
def test_semantic_conflicts_are_rejected(migration_resource, change):
    if change == "duplicate_source":
        migration_resource["replace"][1]["source"] = deepcopy(migration_resource["replace"][0]["source"])
    elif change == "duplicate_id":
        migration_resource["replace"][1]["id"] = migration_resource["replace"][0]["id"]
    elif change == "duplicate_profile":
        migration_resource["source_profiles"].append(deepcopy(migration_resource["source_profiles"][0]))
    elif change == "unsupported_version":
        migration_resource["schema_version"] = 4
    elif change == "foreign_schema":
        migration_resource["schema"] = "other.migration"
    elif change == "reverse_policy":
        migration_resource["reverse_policy"] = "infer_with_policy"
    elif change == "invalid_profile":
        migration_resource["target_profile"].pop("system_model")
    elif change == "old_layout":
        migration_resource["rules"] = []
    elif change == "mapped_count":
        migration_resource["coverage"]["mapped_identities"] = 0
    elif change == "source_count":
        migration_resource["coverage"]["source_identities"] = 1
    elif change == "negative_count":
        migration_resource["coverage"]["unresolved_identities"] = -1
    elif change == "method_counts":
        migration_resource["coverage"]["mapping_methods"] = {}
    elif change == "dispositions":
        migration_resource["coverage"]["dispositions"] = {}
    elif change == "nonfinite_metadata":
        migration_resource["custom_metadata"]["unexpected"] = float("inf")
    with pytest.raises(MigrationError):
        normalize_migration_resource(migration_resource)


def recipe_for(migration_resource):
    return {
        **migration_resource["replace"][0]["target"],
        "rationale": "Synthetic recipe",
        "evidence": ["Synthetic evidence"],
        "inputs": [
            {
                **migration_resource["replace"][0]["target"],
                "type": "technosphere",
                "amount": 0.5,
                "uncertainty type": 3,
                "loc": 0.5,
                "scale": 0.1,
            }
        ],
    }


def test_recipe_reference_and_uncertainty_survive_round_trip(migration_resource):
    recipe = recipe_for(migration_resource)
    migration_resource["recipes"]["helper"] = recipe
    migration_resource["replace"][0]["target"] = {"recipe_ref": "helper"}
    assert json.loads(dumps_migration_resource(migration_resource)) == migration_resource
    assert migration_resource["recipes"]["helper"]["inputs"][0]["scale"] == 0.1


@pytest.mark.parametrize(
    "change",
    [
        "cycle",
        "dependency",
        "output_unit",
        "ambiguous_target",
        "zero_inputs",
        "amount",
        "uncertainty",
        "bounds",
        "unclear_exchange",
        "supplier",
        "biosphere",
    ],
)
def test_invalid_recipes_are_rejected(migration_resource, change):
    recipe = recipe_for(migration_resource)
    migration_resource["recipes"]["helper"] = recipe
    migration_resource["replace"][0]["target"] = {"recipe_ref": "helper"}
    if change == "cycle":
        recipe["inputs"] = [{"recipe": "helper", "amount": 1}]
    elif change == "dependency":
        recipe["inputs"] = [{"recipe": "unknown", "amount": 1}]
    elif change == "output_unit":
        recipe["unit"] = "megajoule"
    elif change == "ambiguous_target":
        migration_resource["replace"][0]["target"].update(
            {k: recipe[k] for k in ("name", "reference product", "location", "unit")}
        )
    elif change == "zero_inputs":
        recipe["inputs"] = []
    elif change == "amount":
        recipe["inputs"][0]["amount"] = float("inf")
    elif change == "uncertainty":
        recipe["inputs"][0]["scale"] = -0.1
    elif change == "bounds":
        recipe["inputs"][0].update(minimum=2, maximum=1)
    elif change == "unclear_exchange":
        recipe["inputs"][0]["type"] = "unknown"
    elif change == "supplier":
        recipe["inputs"][0].pop("reference product")
    elif change == "biosphere":
        recipe["inputs"] = [{"name": "Flow", "type": "biosphere", "amount": 1, "unit": "kilogram"}]
    with pytest.raises(MigrationError):
        normalize_migration_resource(migration_resource)


def test_documented_proxy_needs_evidence_but_never_invents_confidence(migration_resource):
    rule = migration_resource["replace"][0]
    rule.pop("confidence")
    rule["classification"] = "proxy"
    rule["review_ref"] = intern_review(
        migration_resource, {"rationale": "A documented proxy", "evidence": ["A citation"]}
    )
    restored = normalize_migration_resource(migration_resource)
    assert "confidence" not in restored["replace"][0]
    assert rule_review(restored, restored["replace"][0])["evidence"] == ["A citation"]
    migration_resource["reviews"][rule["review_ref"]].pop("evidence")
    with pytest.raises(MigrationError, match="evidence"):
        normalize_migration_resource(migration_resource)


def test_disaggregation_and_deletion_follow_ecoinvent_operations(migration_resource):
    source = migration_resource["replace"].pop()["source"]
    migration_resource["disaggregate"] = [
        {
            "source": source,
            "targets": [
                {**migration_resource["replace"][0]["target"], "allocation": 0.25},
                {**migration_resource["replace"][0]["target"], "location": "RER", "allocation": 0.75},
            ],
        }
    ]
    migration_resource["delete"] = [{"source": {**source, "name": "Deleted"}}]
    migration_resource["coverage"] = {}
    assert normalize_migration_resource(migration_resource) == migration_resource
    migration_resource["disaggregate"][0]["targets"][0]["allocation"] = -0.25
    with pytest.raises(MigrationError):
        validate_migration_resource(migration_resource)


@pytest.mark.parametrize("operation", ["replace", "disaggregate"])
def test_approved_omission_cannot_overlap_another_operation(migration_resource, operation):
    rule = migration_resource["replace"][0]
    if operation == "disaggregate":
        migration_resource["replace"].pop(0)
        migration_resource["disaggregate"] = [{"source": rule["source"], "targets": [rule["target"]]}]
    migration_resource["coverage"] = {}
    migration_resource["delete"] = [
        {
            "id": "approved-delete",
            "source": {**rule["source"], "name": "Independent omission"},
            "approved_omission": True,
            "review_ref": intern_review(migration_resource, {"rationale": "Reviewed cut-off", "evidence": ["Source"]}),
        },
        {"source": rule["source"]},
    ]
    validate_migration_resource(migration_resource)

    migration_resource["delete"] = [{**migration_resource["delete"][0], "source": rule["source"]}]
    with pytest.raises(MigrationError, match="An approved omission cannot also replace or disaggregate"):
        validate_migration_resource(migration_resource)


def test_exact_versions_and_unknown_metadata_survive_normalization(migration_resource):
    migration_resource["source_profiles"][0]["version"] = "3.10.1"
    migration_resource["target_profile"] = {"family": "ecoinvent", "version": "3.11.2", "system_model": "cutoff"}
    restored = normalize_migration_resource(migration_resource)
    assert restored == migration_resource
    assert restored["source_profiles"][0]["version"] == "3.10.1"
    assert restored["target_profile"]["version"] == "3.11.2"
    assert restored["replace"][0]["source"]["custom_field"] == [1, 2]


def test_offline_definition_and_all_upstream_resources_are_valid_without_rewriting():
    definition = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    Draft202012Validator.check_schema(definition)
    paths = list((DATA_DIR / "migrations/ecoinvent").rglob("*.json"))
    before = {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}
    for resources in (load_technosphere_resources("cutoff"), load_biosphere_resources()):
        for migration_resource in resources.values():
            validate_migration_resource(migration_resource)
            original = json.loads(Path(migration_resource["_path"]).read_text(encoding="utf-8"))
            for field in ("contributors", "licenses", "mapping", "version", "created", "homepage"):
                if field in original:
                    assert migration_resource[field] == original[field]
            for operation in ("replace", "disaggregate", "delete"):
                assert migration_resource[operation] == original.get(operation, [])
    assert before == {path: hashlib.sha256(path.read_bytes()).hexdigest() for path in paths}


def test_stable_rule_identifiers_ignore_unknown_source_metadata(migration_resource):
    from brightpath.migrations.schema import rule_identifier

    source = migration_resource["replace"][0]["source"]
    assert rule_identifier(migration_resource["name"], source) == rule_identifier(
        migration_resource["name"], {**source, "extra_note": "New metadata"}
    )


def test_unknown_underscore_metadata_is_serialized_but_internal_path_is_excluded(migration_resource):
    migration_resource["_custom"] = {"meaningful": [1, "é"]}
    migration_resource["_path"] = "/internal/resource.json"
    restored = json.loads(dumps_migration_resource(migration_resource))
    assert restored["_custom"] == migration_resource["_custom"]
    assert "_path" not in restored


@pytest.mark.parametrize("role,identifier", [("source", "ecoinvent-3.11-cutoff"), ("target", "uvek-2024-cutoff")])
def test_identifiers_cannot_contradict_profile_declarations(migration_resource, role, identifier):
    migration_resource[role + "_id"] = identifier
    with pytest.raises(MigrationError, match="profile"):
        normalize_migration_resource(migration_resource)


def test_legacy_alias_normalization_preserves_input_and_optional_scores(migration_resource):
    legacy = deepcopy(migration_resource)
    legacy.pop("schema")
    legacy["schema_version"] = 1
    legacy["source_profile"] = legacy.pop("source_profiles")[0]
    legacy["source_profile"].update(family="BAFU", version="2025")
    legacy["target_profile"] = {"family": "ecoinvent", "version": "3.12", "system_model": "cutoff"}
    legacy["replace"][0].pop("confidence")
    original = deepcopy(legacy)
    result = normalize_migration_resource(legacy)
    assert legacy == original
    assert result["source_profiles"][0]["family"] == "uvek"
    assert "confidence" not in result["replace"][0]


@pytest.mark.parametrize(
    "payload",
    [
        None,
        [],
        1,
        {"schema_version": 2},
        {"source_profile": None},
        {"source_profile": {"family": "ecoinvent", "versions": "3.12"}},
    ],
)
def test_malformed_legacy_resources_produce_domain_errors(payload):
    with pytest.raises(MigrationError):
        normalize_migration_resource(payload)


def hybrid_profile_resource(resource):
    """A native default and a same-source-unit helper are independently reviewed."""
    rule = resource["replace"][0]
    other_profile = {"family": "ecoinvent", "version": "3.11", "system_model": "cutoff"}
    resource["source_profiles"].append(other_profile)
    resource["recipes"]["profile-service"] = {
        "name": "Profile-specific source service",
        "reference product": "source service",
        "location": "GLO",
        "unit": rule["source"]["unit"],
        "inputs": [
            {
                "name": "Carbon dioxide, fossil",
                "categories": ["air"],
                "unit": "kilogram",
                "type": "biosphere",
                "amount": 1,
            }
        ],
        "rationale": "Synthetic complete source boundary.",
        "evidence": ["Synthetic independent boundary inspection"],
    }
    rule["reference_flow_sign_review"] = {
        "status": "unresolved",
        "reason": "Select an independently reviewed exact source profile.",
        "evidence": ["Synthetic evidence"],
        "profiles": [
            {
                "source_profile": deepcopy(resource["source_profiles"][0]),
                "target": {"recipe_ref": "profile-service"},
                "conversion_factor": 1,
                "review": {
                    "status": "verified",
                    "source_sign": 1,
                    "target_sign": 1,
                    "reason": "Same-source-unit generated service.",
                    "evidence": ["Synthetic evidence"],
                },
            },
            {
                "source_profile": other_profile,
                "conversion_factor": 0.1,
                "review": {
                    "status": "verified",
                    "source_sign": 1,
                    "target_sign": 1,
                    "reason": "Retain the reviewed literal supplier.",
                    "evidence": ["Synthetic evidence"],
                },
            },
        ],
    }
    return resource


def test_exact_profile_service_can_override_a_literal_default_without_mutation(migration_resource):
    from brightpath import TechnosphereProfile
    from brightpath.background.reference_signs import select_profile_sign_rules

    resource = hybrid_profile_resource(migration_resource)
    before = deepcopy(resource)
    validate_migration_resource(resource)
    generated = select_profile_sign_rules(resource, TechnosphereProfile("ecoinvent", "3.12", "cutoff"))["replace"][0]
    native = select_profile_sign_rules(resource, TechnosphereProfile("ecoinvent", "3.11", "cutoff"))["replace"][0]
    missing = select_profile_sign_rules(resource, TechnosphereProfile("ecoinvent", "3.10", "cutoff"))["replace"][0]
    assert generated["target"] == {"recipe_ref": "profile-service"} and generated["conversion_factor"] == 1
    assert native["target"] == before["replace"][0]["target"] and native["conversion_factor"] == 0.1
    assert missing["reference_flow_sign_review"]["status"] == "unresolved"
    assert resource == before


def test_recipe_omission_cannot_be_inherited_by_a_second_source(migration_resource):
    resource = hybrid_profile_resource(migration_resource)
    rule = resource["replace"][0]
    entry = rule["reference_flow_sign_review"]["profiles"][0]
    resource["recipes"]["profile-service"]["source_input_omissions"] = [
        {
            "source_profile": entry["source_profile"],
            "source_activity": rule["source"],
            "source_inventory_sha256": "0" * 64,
            "original_index": 1,
            "source_exchange": {**rule["source"], "type": "technosphere", "amount": 1},
            "rationale": "Synthetic example of an independently reviewed omission.",
        }
    ]
    validate_migration_resource(resource)

    second = deepcopy(rule)
    second["id"] = "second-source"
    second["source"]["name"] = "Another supplier"
    resource["replace"].append(second)
    with pytest.raises(MigrationError, match="Recipe source omissions cannot be shared"):
        validate_migration_resource(resource)


def test_returned_input_requires_separate_exact_cutoff_handoff(migration_resource):
    resource = hybrid_profile_resource(migration_resource)
    rule = resource["replace"][0]
    rule["review_ref"] = intern_review(resource, {"rationale": "Two roles", "evidence": ["Synthetic evidence"]})
    entry = rule["reference_flow_sign_review"]["profiles"][0]
    entry["conversion_factor"] = -1
    entry["review"].update(source_sign=-1, scoped_recovered_input={"recipe_ref": "returned"})
    handoff = resource["recipes"]["profile-service"]
    handoff.update(inputs=[], zero_burden=True, zero_burden_reason="Recycling transfer")
    resource["recipes"]["returned"] = {**handoff, "name": "Recovered material", "zero_burden_reason": "Return"}
    validate_migration_resource(resource)

    for field, value in (
        ("source_sign", 1),
        ("scoped_recovered_input", {"recipe_ref": "profile-service"}),
        ("scoped_recovered_input", {"recipe_ref": "missing"}),
        ("scoped_waste_handoff", {"recipe_ref": "returned"}),
    ):
        invalid = deepcopy(resource)
        invalid["replace"][0]["reference_flow_sign_review"]["profiles"][0]["review"][field] = value
        with pytest.raises(MigrationError):
            validate_migration_resource(invalid)
    resource["recipes"]["returned"]["unit"] = "tonne"
    with pytest.raises(MigrationError, match="same unit"):
        validate_migration_resource(resource)


@pytest.mark.parametrize(
    "problem", ["unit", "unverified", "undeclared", "factor", "missing_recipe", "credit", "omission", "duplicate"]
)
def test_literal_default_does_not_bypass_profile_helper_safety(migration_resource, problem):
    resource = hybrid_profile_resource(migration_resource)
    rule = resource["replace"][0]
    entry = rule["reference_flow_sign_review"]["profiles"][0]
    if problem == "unit":
        resource["recipes"]["profile-service"]["unit"] = "megajoule"
    if problem == "unverified":
        entry["review"]["status"] = "unresolved"
    if problem == "undeclared":
        entry["source_profile"]["version"] = "3.8"
    if problem == "factor":
        entry["conversion_factor"] = -1
    if problem == "missing_recipe":
        resource["recipes"].clear()
    if problem == "credit":
        entry["review"]["role_conversion"] = "recovery_credit"
    if problem == "omission":
        entry["operation"] = "delete"
    if problem == "duplicate":
        rule["reference_flow_sign_review"]["profiles"].append(deepcopy(entry))
    with pytest.raises(MigrationError):
        validate_migration_resource(resource)
