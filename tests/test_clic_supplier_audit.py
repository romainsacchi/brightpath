"""Check foreground references and helper evidence in the CLIC audit."""

import hashlib
import json
from types import SimpleNamespace

import pytest

from brightpath.background.catalogs import BiosphereCatalog, InMemoryCatalogProvider, TechnosphereCatalog
from scripts import audit_clic_uvek_2025 as audit
from scripts.audit_clic_uvek_2025 import archive_indices, dependency_coverage, inventory_fingerprint, locate_foreground


def test_archive_migration_uses_published_code_only_when_the_snapshot_has_no_code():
    snapshot = {"name": "Published component", "exchanges": []}
    row = {"activity_code": "clic-published-component", "inventory_snapshot": snapshot}

    assert audit.migration_snapshot(row) == {**snapshot, "code": row["activity_code"]}
    assert "code" not in snapshot
    assert audit.migration_snapshot({"inventory_snapshot": snapshot}) is snapshot

    snapshot["code"] = "original-import-code"
    assert audit.migration_snapshot(row) is snapshot
    assert snapshot["code"] == "original-import-code"


def test_selected_audit_closes_over_active_foreground_links(monkeypatch):
    def row(rid, version, exchanges):
        return {
            "dataset_id": rid,
            "background_family": "ecoinvent",
            "background_version": version,
            "background_system_model": "cutoff",
            "biosphere_family": "ecoinvent",
            "biosphere_version": version,
            "inventory_snapshot": {"exchanges": exchanges},
        }

    latest = {
        1: row(1, "3.8", [{"type": "technosphere", "amount": 1}]),
        2: row(2, "3.9", [{"type": "technosphere", "amount": 2}, {"type": "technosphere", "amount": 0}]),
        3: row(3, "3.9", [{"type": "substitution", "amount": 1}]),
        4: row(4, "3.12", []),
    }
    links = {(1, 0): 2, (2, 0): 3, (2, 1): 4, (3, 0): 1}

    def classify(owner, index, exchange, known_missing, codes, names, catalog, archive):
        assert archive is latest
        return "foreground", links[owner["dataset_id"], index]

    monkeypatch.setattr(audit, "classify_exchange", classify)
    provider = SimpleNamespace(load_technosphere=lambda profile: SimpleNamespace(identities=frozenset()))
    selected = audit.select_dependency_closure([1], latest, set(), {}, {}, provider, {})

    assert selected == {rid: latest[rid] for rid in (1, 2, 3)}


def test_reviewed_workbook_supplier_restores_the_migrated_pressure_and_keeps_the_demand(monkeypatch, tmp_path):
    proof = json.loads(audit.PREMISE_LINKS.read_bytes())
    (correction,) = proof["supplier_corrections"]
    archived = dict(zip(audit.FIELDS, correction["archived_supplier"], strict=True))
    workbook = dict(zip(audit.FIELDS, correction["workbook_supplier"], strict=True))
    owner = {
        "name": "Syngas blend",
        "reference product": "Syngas",
        "location": "RER",
        "unit": "kilogram",
    }
    exchange = {**archived, "type": "technosphere", "amount": 2.0, "uncertainty type": 3, "scale": 0.05}
    row = {
        "background_family": "ecoinvent",
        "background_version": "3.9",
        "background_system_model": "cutoff",
        "biosphere_family": "ecoinvent",
        "biosphere_version": "3.9",
        "inventory_snapshot": {**owner, "exchanges": [exchange]},
    }
    original = {**owner, "exchanges": [{**workbook, "type": "technosphere", "amount": 2.0}]}
    monkeypatch.setattr(audit, "read_premise_workbook", lambda *_: [original])
    evidence = {"supplier_corrections": [{**correction, "consumers": {"1": 0}}]}
    provider = audit.PackageCatalogProvider()

    restored = audit.restore_premise_suppliers(tmp_path, evidence, {1: row}, provider)[1]

    actual = restored["inventory_snapshot"]["exchanges"][0]
    assert actual == {**exchange, **dict(zip(audit.FIELDS, correction["release_supplier"], strict=True))}
    assert row["inventory_snapshot"]["exchanges"] == [exchange]
    assert restored["reviewed_supplier_corrections"][0]["hub_supplier"] == tuple(correction["hub_supplier"])

    original["exchanges"][0]["amount"] = 3.0
    with pytest.raises(ValueError, match="supplier or demand"):
        audit.restore_premise_suppliers(tmp_path, evidence, {1: row}, provider)


@pytest.mark.parametrize(
    "overrides,expected",
    [
        ({"allocation": 0, "normalization": 1000, "uncertainty type": 0}, True),
        ({"amount": -0.0}, True),
        ({"amount": 0.1}, False),
        ({"amount": False}, False),
        ({"formula": "rate * share"}, False),
        ({"uncertainty type": 5, "minimum": 0, "maximum": 1}, False),
        ({"parameterised demand": True}, False),
        ({"type": "biosphere"}, False),
        ({"type": "production"}, False),
    ],
)
def test_only_static_zero_supplier_demands_are_inactive(overrides, expected):
    exchange = {"type": "technosphere", "name": "Unused input", "amount": 0, **overrides}
    assert audit.inactive_zero_demand(exchange) is expected


def test_native_audit_keeps_original_positions_for_active_link_errors():
    provider = InMemoryCatalogProvider(
        technosphere=[TechnosphereCatalog(audit.TARGET.technosphere, frozenset())],
        biosphere=[BiosphereCatalog(audit.TARGET.biosphere, frozenset())],
    )
    fixed_zero = {
        "type": "technosphere",
        "name": "Optional supplier",
        "reference product": "Optional product",
        "location": "RER",
        "unit": "kilogram",
        "amount": 0,
    }
    row = {
        "id": 1,
        "dataset_id": 1,
        "name": "Native inventory",
        "semantic_version": "1.0.0",
        "background_family": "uvek",
        "background_version": "2025",
        "background_system_model": "cutoff",
        "biosphere_family": "ecoinvent",
        "biosphere_version": "3.10",
        "inventory_snapshot": {"exchanges": [fixed_zero, {**fixed_zero, "formula": "scenario_demand"}]},
    }
    rows, _ = audit.audit_native([row], {1: {"slug": "native"}}, {1: row}, set(), {}, {}, provider)

    assert rows[1]["inactive_zero_exchange_indices"] == [0]
    assert rows[1]["dry_run"]["status"] == "blocked"
    assert [finding["exchange_index"] for finding in rows[1]["dry_run"]["findings"]] == [1]
    assert len(row["inventory_snapshot"]["exchanges"]) == 2


@pytest.mark.parametrize(
    "database,doi,background,expected",
    [
        ("Original study workbook", "https://doi.org/10.1234/MODEL", False, ("foreground_by_citation", 1)),
        ("Original study workbook", "10.1234/other-model", False, ("background", None)),
        ("ecoinvent 3.8 cut-off", "10.1234/model", False, ("background", None)),
        ("Original study workbook", "10.1234/model", True, ("background", None)),
    ],
)
def test_recover_workbook_links_only_with_an_exact_identity_and_study(database, doi, background, expected):
    identity = ("Plant construction", "Plant", "GLO", "unit")
    supplier = {
        "dataset_id": 1,
        "original_doi": "10.1234/model",
        "inventory_snapshot": {
            **dict(zip(("name", "reference product", "location", "unit"), identity, strict=True)),
            "database": "Published CLIC collection",
        },
    }
    consumer = {"original_doi": doi, "inventory_snapshot": {"database": "Consumer collection"}}
    latest = {1: supplier}
    codes, names = archive_indices(latest, ())
    exchange = {**supplier["inventory_snapshot"], "database": database}
    catalog = {identity} if background else set()
    assert locate_foreground(consumer, exchange, codes, names, catalog, latest) == expected


def test_reviewed_rename_requires_the_archived_reference_and_supplier_revision():
    old_identity = ("Original component", "Component", "RER", "kilogram")
    new_identity = ("Renamed component", "Component", "RER", "kilogram")
    old_flow = dict(zip(audit.FIELDS, old_identity, strict=True))
    new_flow = dict(zip(audit.FIELDS, new_identity, strict=True))
    old_snapshot = {
        **old_flow,
        "database": "Original",
        "code": "supplier-code",
        "exchanges": [{**old_flow, "type": "production", "amount": 1}],
    }
    new_snapshot = {
        **new_flow,
        "database": "Revised",
        "code": "revised-supplier-code",
        "exchanges": [{**new_flow, "type": "production", "amount": 1}],
    }
    exchange = {**old_flow, "type": "technosphere", "amount": 2, "input": ["Original", "supplier-code"]}
    old = {"dataset_id": 1, "id": 10, "status": "superseded", "inventory_snapshot": old_snapshot}
    new = {"dataset_id": 1, "id": 11, "revision_of_id": 10, "status": "published", "inventory_snapshot": new_snapshot}
    consumer = {"dataset_id": 2, "id": 20, "inventory_snapshot": {**old_flow, "exchanges": [exchange]}}
    latest = {1: new, 2: consumer}
    codes, names = archive_indices(latest, [old, new])
    proof = {
        "renames": [
            {
                "consumer_id": 2,
                "consumer_publication": 20,
                "exchange_index": 0,
                "archived_key": exchange["input"],
                "archived_identity": old_identity,
                "supplier_id": 1,
                "supplier_publication": 11,
                "superseded_publication": 10,
                "supplier_identity": new_identity,
            }
        ]
    }

    assert audit.classify_exchange(consumer, 0, exchange, set(), codes, names, set(), latest) == (
        "foreground_mismatch",
        None,
    )
    names.update(audit.verified_foreground_renames(latest, codes, proof))
    assert audit.classify_exchange(consumer, 0, exchange, set(), codes, names, set(), latest) == (
        "foreground_by_reviewed_rename",
        1,
    )
    assert audit.classify_exchange(consumer, 1, exchange, set(), codes, names, set(), latest) == (
        "foreground_mismatch",
        None,
    )
    assert exchange == {**old_flow, "type": "technosphere", "amount": 2, "input": ["Original", "supplier-code"]}
    new_snapshot["exchanges"][0]["amount"] = -1
    with pytest.raises(ValueError, match="rename disagrees"):
        audit.verified_foreground_renames(latest, codes, proof)


def test_reviewed_foreground_reference_pins_the_workbook_and_exchange():
    identity = ("Cell separator", "Separator", "GLO", "kilogram")
    product = dict(zip(audit.FIELDS, identity, strict=True))
    input_key = ["Battery inventory", "separator"]
    reference = {
        **product,
        "database": input_key[0],
        "code": input_key[1],
        "exchanges": [{**product, "type": "production", "amount": 1}],
    }
    demand = {**product, "type": "technosphere", "amount": 2, "input": input_key}
    latest = {
        1: {"dataset_id": 1, "id": 11, "revision_of_id": 10, "status": "published", "inventory_snapshot": reference},
        2: {"dataset_id": 2, "id": 21, "revision_of_id": 20, "status": "published", "inventory_snapshot": reference},
        3: {
            "dataset_id": 3,
            "id": 31,
            "revision_of_id": 30,
            "status": "published",
            "inventory_snapshot": {"name": "Battery", "unit": "unit", "exchanges": [demand]},
        },
    }
    versions = [
        *latest.values(),
        {"id": 10, "status": "superseded", "inventory_snapshot": {}, "release_notes": "Import (cells.xlsx#2)"},
        {"id": 20, "status": "superseded", "inventory_snapshot": {}, "release_notes": "Import (other.xlsx#2)"},
        {"id": 30, "status": "superseded", "inventory_snapshot": {}, "release_notes": "Import (cells.xlsx#1)"},
    ]
    consumer = latest[3]
    codes, names = archive_indices(latest, versions)
    link = {
        "consumer_id": 3,
        "consumer_publication": 31,
        "exchange_index": 0,
        "archived_key": input_key,
        "identity": identity,
        "archived_candidate_ids": [1, 2],
        "supplier_id": 1,
        "supplier_publication": 11,
    }
    proof = {"reference_reviews": [{"shared_workbook": "cells.xlsx", "links": [link]}]}

    assert audit.classify_exchange(consumer, 0, demand, set(), codes, names, set(), latest) == (
        "foreground_ambiguous",
        None,
    )
    names.update(audit.verified_foreground_references(latest, versions, codes, names, proof))
    assert audit.classify_exchange(consumer, 0, demand, set(), codes, names, set(), latest) == (
        "foreground_by_reviewed_reference",
        1,
    )
    assert audit.classify_exchange(consumer, 1, demand, set(), codes, names, set(), latest) == (
        "foreground_ambiguous",
        None,
    )
    assert audit.classify_exchange(consumer, 0, demand, set(), codes, names, {identity}, latest) == (
        "foreground_ambiguous",
        None,
    )
    link.update(supplier_id=2, supplier_publication=21)
    with pytest.raises(ValueError, match="reference disagrees"):
        audit.verified_foreground_references(latest, versions, codes, names, proof)


def test_reviewed_unkeyed_cross_collection_reference_requires_exact_evidence():
    identity = ("Cable production", "Cable", "RER", "kilogram")
    product = dict(zip(audit.FIELDS, identity, strict=True))
    demand = {**product, "type": "technosphere", "amount": 2, "database": "Battery assembly"}
    supplier = {
        **product,
        "database": "Cable inventory",
        "code": "cable",
        "exchanges": [{**product, "type": "production", "amount": 1}],
    }
    latest = {
        1: {"dataset_id": 1, "id": 11, "status": "published", "inventory_snapshot": supplier},
        2: {
            "dataset_id": 2,
            "id": 21,
            "status": "published",
            "inventory_snapshot": {"name": "Assembly", "database": "Battery assembly", "exchanges": [demand]},
        },
    }
    versions = list(latest.values())
    codes, names = archive_indices(latest, versions)
    consumer = latest[2]
    link = {
        "consumer_id": 2,
        "consumer_publication": 21,
        "exchange_index": 0,
        "archived_key": [],
        "archived_database": "Battery assembly",
        "identity": identity,
        "archived_candidate_ids": [1],
        "supplier_id": 1,
        "supplier_publication": 11,
    }
    proof = {"reference_reviews": [{"links": [link]}]}

    assert audit.classify_exchange(consumer, 0, demand, set(), codes, names, set(), latest) == ("background", None)
    names.update(audit.verified_foreground_references(latest, versions, codes, names, proof))
    assert audit.classify_exchange(consumer, 0, demand, set(), codes, names, set(), latest) == (
        "foreground_by_reviewed_reference",
        1,
    )
    assert audit.classify_exchange(consumer, 1, demand, set(), codes, names, set(), latest) == ("background", None)
    assert audit.classify_exchange(consumer, 0, demand, set(), codes, names, {identity}, latest) == ("background", None)
    demand["database"] = "Different assembly"
    with pytest.raises(ValueError, match="reference disagrees"):
        audit.verified_foreground_references(latest, versions, codes, names, proof)


def test_premise_workbook_link_keeps_revised_demand_and_exact_position(tmp_path, monkeypatch):
    from bw2io.importers import excel

    supplier = dict(zip(audit.FIELDS, ("Published hydrogen", "Hydrogen", "RER", "kilogram"), strict=True))
    consumer = dict(zip(audit.FIELDS, ("Fuel plant", "Fuel", "RER", "kilogram"), strict=True))
    supply_reference = {**supplier, "type": "production", "amount": 1}
    equipment = dict(zip(audit.FIELDS, ("Equipment", "", "RER", "unit"), strict=True))
    original_input = {**equipment, "type": "technosphere", "amount": 0.1}
    supplier_workbook = {**supplier, "exchanges": [supply_reference, original_input]}
    supplier_snapshot = {**supplier, "exchanges": [supply_reference, {**original_input, "reference product": "Unit"}]}
    demand = {**supplier, "type": "technosphere", "amount": 2, "database": "ecoinvent"}
    production = {**consumer, "type": "production", "amount": 1}
    original_snapshot = {**consumer, "exchanges": [production, demand]}
    current_demand = {**demand, "amount": 3, "comment": "Approved revision to the amount."}
    current = {
        "id": 20,
        "dataset_id": 2,
        "revision_of_id": 10,
        "inventory_snapshot": {**consumer, "exchanges": [production, current_demand]},
    }
    original = {"id": 10, "dataset_id": 2, "status": "superseded", "inventory_snapshot": original_snapshot}
    latest = {1: {"id": 1, "dataset_id": 1, "inventory_snapshot": supplier_snapshot}, 2: current}
    proof = {
        "workbooks": {"original.xlsx": hashlib.sha256(b"test workbook").hexdigest()},
        "suppliers": {"1": "original.xlsx"},
        "workbook_label_updates": {
            "1": [
                {
                    "type": "technosphere",
                    "original": audit._identity(equipment),
                    "current_labels": ["Equipment", "Unit"],
                }
            ]
        },
        "links": [{"consumer_workbook": "original.xlsx", "supplier_id": 1, "consumers": {"2": 1}}],
        "revised_demands": [2],
    }
    (tmp_path / "original.xlsx").write_bytes(b"test workbook")
    monkeypatch.setattr(
        excel, "ExcelImporter", lambda path: SimpleNamespace(data=[supplier_workbook, original_snapshot])
    )

    names = audit.verify_premise_workbook_links(tmp_path, proof, latest, [original])
    assert original_input["reference product"] == ""
    assert audit.classify_exchange(current, 1, current_demand, set(), {}, names, set(), latest) == (
        "foreground_by_premise_workbook",
        1,
    )
    assert audit.classify_exchange(current, 2, current_demand, set(), {}, names, set(), latest) == ("background", None)
    assert audit.classify_exchange(current, 1, current_demand, {(20, 1)}, {}, names, set(), latest) == (
        "foreground_missing_documented",
        None,
    )
    assert audit.classify_exchange(current, 1, current_demand, set(), {}, names, {audit._identity(demand)}, latest) == (
        "background",
        None,
    )
    current_demand["database"] = "different namespace"
    with pytest.raises(ValueError, match="original Premise demand is ambiguous"):
        audit.verify_premise_workbook_links(tmp_path, proof, latest, [original])


def test_verified_workbook_alias_matches_an_exact_published_supplier():
    identity = ("Glider material", "Glider material", "GLO", "kilogram")
    snapshot = {
        **dict(zip(("name", "reference product", "location", "unit"), identity, strict=True)),
        "database": "Published supplier collection",
        "code": "original-activity-code",
    }
    supplier = {"dataset_id": 1, "semantic_version": "1.0.0", "status": "published", "inventory_snapshot": snapshot}
    aliases = {
        "aliases": [{"database": "Vehicle workbook", "identity": identity, "supplier_id": 1, "code": snapshot["code"]}]
    }
    latest = {1: supplier}
    codes, names = archive_indices(latest, [supplier], aliases)
    consumer = {"inventory_snapshot": {"database": "Vehicle workbook"}}
    exchange = {**snapshot, "database": "Vehicle workbook"}
    assert locate_foreground(consumer, exchange, codes, names, set(), latest) == ("foreground_by_workbook", 1)
    assert locate_foreground(consumer, exchange, codes, names, {identity}, latest) == ("background", None)
    unresolved_supplier = {"database": "Vehicle workbook", "identity": identity, "code": "workbook-only-code"}
    unresolved = {"aliases": [], "unresolved_suppliers": [unresolved_supplier]}
    missing_codes, missing_names = archive_indices(latest, [supplier], unresolved)
    assert locate_foreground(consumer, exchange, missing_codes, missing_names, set(), latest) == (
        "foreground_workbook_unresolved",
        None,
    )
    assert locate_foreground(consumer, exchange, missing_codes, missing_names, {identity}, latest) == (
        "background",
        None,
    )
    with pytest.raises(ValueError, match="both matched and unresolved"):
        archive_indices(latest, [supplier], {**aliases, "unresolved_suppliers": [unresolved_supplier]})

    aliases["aliases"][0]["code"] = "unrelated-activity-code"
    with pytest.raises(ValueError, match="disagrees with the archive"):
        archive_indices(latest, [supplier], aliases)

    snapshot["exchanges"] = [
        {k: snapshot[k] for k in ("name", "reference product", "location", "unit")}
        | {"type": "production", "amount": 1}
    ]
    aliases["aliases"][0].update(
        matched_publication=supplier["semantic_version"], inventory_sha256=inventory_fingerprint(snapshot["exchanges"])
    )
    codes, names = archive_indices(latest, [supplier], aliases)
    assert locate_foreground(consumer, exchange, codes, names, set(), latest) == ("foreground_by_workbook", 1)
    snapshot["exchanges"][0]["amount"] = 2
    with pytest.raises(ValueError, match="disagrees with the archive"):
        archive_indices(latest, [supplier], aliases)


def test_reviewed_workbook_alias_uses_its_recorded_rounding_precision():
    identity = ("Assembly", "Assembly", "RER", "kilogram")
    flow = dict(zip(("name", "reference product", "location", "unit"), identity, strict=True))
    production = {**flow, "type": "production", "amount": 1}
    demand = {**flow, "name": "Material", "type": "technosphere"}
    original = [production, {**demand, "amount": 0.123456741}]
    archived = [production, {**demand, "amount": 0.123456749}]
    snapshot = {**flow, "database": "CLIC", "exchanges": archived}
    supplier = {"dataset_id": 1, "semantic_version": "1.0.1", "status": "published", "inventory_snapshot": snapshot}
    alias = {
        "database": "Workbook",
        "identity": identity,
        "supplier_id": 1,
        "inventory_sha256": inventory_fingerprint(original, 7),
        "matched_publication": "1.0.1",
    }
    with pytest.raises(ValueError, match="disagrees with the archive"):
        archive_indices({1: supplier}, [supplier], {"aliases": [alias]})
    alias["inventory_significant_digits"] = 7
    codes, names = archive_indices({1: supplier}, [supplier], {"aliases": [alias]})
    consumer = {"inventory_snapshot": {"database": "Workbook"}}
    assert locate_foreground(consumer, {**flow, "database": "Workbook"}, codes, names, set(), {1: supplier}) == (
        "foreground_by_workbook",
        1,
    )


def test_dependency_coverage_groups_mapping_blockers_across_foregrounds():
    records = {
        index: {"background": "3.12", "declared_foreground_suppliers": dependencies, "direct_findings": findings}
        for index, dependencies, findings in (
            (1, (), {"reject": 1}),
            (2, (), {"pending": 1}),
            (3, (1, 2), {}),
            (4, (1, 2), {"foreground_missing": 1}),
            (5, (), {"unresolved": 1}),
            (6, (1, 2, 5), {}),
            (8, (1,), {}),
            (7, (1,), {}),
        )
    }
    priorities = [
        {"rule_id": name, "identity": (name, name, "GLO", "kilogram"), "outcome": outcome, "dataset_ids": [index]}
        for index, name, outcome in ((1, "A", "reject"), (2, "B", "pending"), (5, "C", "unresolved"))
    ]
    for index in (3, 4, 6, 8, 7):
        records[index]["dry_run"] = {"status": "migrated"} if index != 4 else {"status": "blocked"}

    coverage = dependency_coverage(records, priorities, "all")

    def supplier(name):
        return {"identity": (name, name, "GLO", "kilogram"), "rule_id": name}

    assert coverage["groups_of_two_or_three_observed_mapping_blockers"] == [
        {"suppliers": [supplier("A"), supplier("B")], "dataset_ids": [3]},
        {"suppliers": [supplier("A"), supplier("B"), supplier("C")], "dataset_ids": [6]},
    ]
    assert [row["systems_with_only_this_observed_blocker"] for row in priorities] == [3, 1, 1]
    assert [row["dataset_ids_with_only_this_observed_blocker"] for row in priorities] == [[1, 7, 8], [2], [5]]
    assert records[4]["dependency_coverage"]["other_observed_blockers"] == 1


@pytest.mark.parametrize("sign", [-1, 1])
def test_foreground_supplier_intent_review_requires_the_archived_exchange_sign(sign):
    reviews = json.loads(audit.FOREGROUND_RENAMES.read_bytes())["open_supplier_intent_reviews"]
    review = next(review for review in reviews if review["archived_amount_sign"] == sign)
    link = review["links"][0]
    exchange = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": float(sign),
    }
    latest = {
        link["consumer_id"]: {
            "id": link["consumer_publication"],
            "inventory_snapshot": {"exchanges": [{}] * link["exchange_index"] + [exchange]},
        }
    }
    proof = {"open_supplier_intent_reviews": [{**review, "links": [link]}]}
    (finding,) = audit.verified_foreground_supplier_intent_findings(latest, proof)[link["consumer_id"]]
    assert all(finding[key] == value for key, value in link.items())
    assert finding["basis"] == review["basis"]

    exchange["amount"] *= -1
    with pytest.raises(ValueError, match="supplier intent disagrees"):
        audit.verified_foreground_supplier_intent_findings(latest, proof)


@pytest.mark.parametrize("finding", [audit.FOREGROUND_QUANTITY_REVIEW, audit.FOREGROUND_SUPPLIER_INTENT_REVIEW])
def test_foreground_issue_stays_open_after_validating_the_supplier(finding):
    records = {
        1: {"background": "3.8", "declared_foreground_suppliers": [], "direct_findings": {finding: 1, "reject": 1}},
        2: {
            "background": "3.8",
            "declared_foreground_suppliers": [1],
            "direct_findings": {"foreground": 1},
            "dry_run": {"status": "migrated"},
        },
    }
    supplier = {"rule_id": "treatment", "identity": ("treatment", "water"), "outcome": "reject", "dataset_ids": [1]}
    dependency_coverage(records, [supplier], "all")
    assert records[2]["dependency_coverage"]["crosswalk_blockers"] == 1
    assert records[2]["dependency_coverage"]["other_observed_blockers"] == 1
    assert supplier["systems_with_only_this_observed_blocker"] == 0
    assert supplier["dataset_ids_with_only_this_observed_blocker"] == []

    records[1]["direct_findings"] = {finding: 1, "keep": 1}
    dependency_coverage(records, [], "all")
    assert records[2]["dependency_coverage"]["crosswalk_blockers"] == 0
    assert records[2]["dependency_coverage"]["other_observed_blockers"] == 1
    assert records[2]["dependency_coverage"]["blocking_foreground_ids"] == [1]
    assert not records[2]["dependency_coverage"]["passed"]


def test_workbook_dependency_affects_coverage_without_counting_as_a_publication():
    records = {
        -1: {"background": "3.8", "declared_foreground_suppliers": [], "direct_findings": {"reject": 1}},
        1: {
            "background": "3.12",
            "declared_foreground_suppliers": [-1],
            "direct_findings": {"foreground_by_workbook_dependency": 1},
            "dry_run": {"status": "migrated"},
        },
    }
    priorities = [{"rule_id": "supplier", "outcome": "reject", "dataset_ids": [-1]}]

    coverage = dependency_coverage(records, priorities, "all", published_ids={1})

    assert coverage["verified_individually"] == 1
    assert coverage["verified_with_dependencies"] == 0
    assert records[1]["dependency_coverage"]["blocking_foreground_ids"] == [-1]
    assert records[1]["dependency_coverage"]["crosswalk_blockers"] == 1
    assert records[1]["dependency_coverage"]["other_observed_blockers"] == 0
    assert priorities[0]["dependent_systems"] == 1
    assert priorities[0]["systems_with_only_this_observed_blocker"] == 1
    assert priorities[0]["dataset_ids_with_only_this_observed_blocker"] == [1]

    records[-1]["dry_run"] = {"status": "migrated"}
    completed = dependency_coverage(records, [], "all", published_ids={1})
    assert completed["verified_individually"] == completed["verified_with_dependencies"] == 1
    assert completed["verified_with_dependencies_by_background"] == {"3.12": 1}


def test_helper_provenance_uses_executed_recipes_and_exact_authored_inputs(monkeypatch):
    reviewed = {"inputs": [{"name": "Native supplier", "amount": 1}]}
    monkeypatch.setattr(
        audit,
        "reviewed_clic_endpoints",
        lambda: {recipe: {"target": {"recipe_ref": recipe}, "recipe": reviewed} for recipe in ("native", "changed")},
    )
    resource = {
        "recipes": {
            "native": reviewed,
            "changed": {"inputs": [{"name": "Native supplier", "amount": 2}]},
            "stock": {"zero_burden": True, "inputs": []},
            "legacy": {"zero_burden": True, "inputs": [], "source_input_omissions": [{"source_profile": {}}]},
            "safe_root": {"inputs": [{"recipe": "stock"}]},
            "unsafe_root": {"inputs": [{"recipe": "legacy"}]},
        }
    }
    result = SimpleNamespace(
        report=SimpleNamespace(stages=[SimpleNamespace(metrics={"generated_dataset_codes": ("a", "b", "c", "d")})]),
        value=SimpleNamespace(
            data=[
                {"code": code, "brightpath_conversion": {"recipe_id": recipe_id}}
                for code, recipe_id in (
                    ("a", "native"),
                    ("b", "changed"),
                    ("c", "stock"),
                    ("d", "legacy"),
                    ("e", "old"),
                )
            ]
        ),
    )
    provenance = audit.reviewed_helper_provenance(resource)
    assert audit.generated_helper_provenance(result, provenance) == {
        "native": "uvek_or_public",
        "changed": "unreviewed",
        "stock": "input_free_cutoff_stock",
        "legacy": "unreviewed",
    }
    provenance.update(safe_root="uvek_or_public", unsafe_root="uvek_or_public")
    assert audit.unreviewed_recipe_roots(resource, provenance) == {"changed", "legacy", "unsafe_root"}


def test_supplier_screen_respects_a_direct_approval_for_a_lossy_market():
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    market = (
        "market for cable, ribbon cable, 20-pin, with plugs",
        "cable, ribbon cable, 20-pin, with plugs",
        "GLO",
        "kilogram",
    )
    candidate = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[market]
    rule_id = "bp-4f9f0bb31d6d8487"
    scopes = decisions[rule_id]["native_alternative"]["foregrounds"]
    unreviewed = audit.unreviewed_recipe_roots(resource, audit.reviewed_helper_provenance(resource))

    assert audit.screen_uvek_supplier(resource, candidate, decisions, unreviewed) == (audit.INFORMATION_LOSS, rule_id)
    assert scopes
    for scope in scopes:
        feeder = {**dict(zip(audit.FIELDS, scope["identity"], strict=True)), "code": scope["code"]}
        assert audit.screen_uvek_supplier(resource, candidate, decisions, unreviewed, foreground=feeder) == (
            "keep",
            rule_id,
        )
        assert audit.screen_uvek_supplier(
            resource, candidate, decisions, unreviewed, foreground={**feeder, "code": "unreviewed"}
        ) == (audit.INFORMATION_LOSS, rule_id)


def test_workbook_supplier_rename_preserves_the_signed_inventory(tmp_path, monkeypatch):
    source = {"name": "Workbook tank", "reference product": "Tank", "location": "RER", "unit": "kilogram"}
    target = {**source, "name": "Archived tank assembly", "reference product": "Tank assembly"}
    material = {**source, "name": "Metal stock", "amount": 1.5, "type": "technosphere"}
    original_reference = {**source, "amount": 1, "type": "production"}
    archive_reference = {**original_reference, **target}
    workbook = tmp_path / "original.xlsx"
    workbook.write_bytes(b"original workbook content")
    registration = {
        "identity": list(audit._identity(target)),
        "workbook_identity": list(audit._identity(source)),
        "inventory_sha256": inventory_fingerprint([archive_reference, material]),
        "workbook": workbook.name,
        "workbook_sha256": hashlib.sha256(workbook.read_bytes()).hexdigest(),
    }
    imported = {**source, "exchanges": [original_reference, material]}
    monkeypatch.setattr("bw2io.importers.excel.ExcelImporter", lambda _: SimpleNamespace(data=[imported]))
    proof = {"aliases": [registration]}
    assert audit.verify_workbook_sources(tmp_path, proof) == (1, {})

    material["amount"] *= -1
    with pytest.raises(ValueError, match="inventory fingerprint differs"):
        audit.verify_workbook_sources(tmp_path, proof)


def test_original_workbook_dependency_requires_matching_checksum_identity_and_code(tmp_path, monkeypatch):
    component = {"name": "Component", "reference product": "Component", "location": "RER", "unit": "kilogram"}
    database = "Vehicle workbook"
    identity = audit._identity(component)
    workbook = tmp_path / "vehicles.xlsx"
    workbook.write_bytes(b"verified workbook bytes")
    imported = {**component, "code": "engine", "exchanges": [{**component, "amount": 1, "type": "production"}]}
    monkeypatch.setattr("bw2io.importers.excel.ExcelImporter", lambda _: SimpleNamespace(data=[imported]))
    registration = {
        "audit_dependency_id": -1,
        "identity": list(identity),
        "code": "engine",
        "database": database,
        "workbook": workbook.name,
        "workbook_sha256": hashlib.sha256(workbook.read_bytes()).hexdigest(),
    }
    proof = {
        "source": "https://example.org/original-workbook",
        "aliases": [],
        "unresolved_suppliers": [registration],
        "workbook_profiles": {workbook.name: {}},
    }
    count, dependencies = audit.verify_workbook_sources(tmp_path, proof)
    assert count == 1 and dependencies[-1]["inventory_snapshot"] == imported

    codes, names = archive_indices({}, (), proof, dependencies)
    consumer = {"inventory_snapshot": {"database": database}}
    exchange = {**component, "database": database}
    assert locate_foreground(consumer, exchange, codes, names, set(), dependencies) == (
        "foreground_by_workbook_dependency",
        -1,
    )
    keyed_exchange = {**exchange, "input": (database, "engine")}
    assert locate_foreground(consumer, keyed_exchange, codes, names, set(), dependencies) == (
        "foreground_by_workbook_dependency",
        -1,
    )
    assert locate_foreground(consumer, exchange, codes, names, {identity}, dependencies) == ("background", None)
    other_publication = {"dataset_id": 1, "inventory_snapshot": exchange}
    codes, names = archive_indices({1: other_publication}, (), proof, dependencies)
    assert locate_foreground(consumer, exchange, codes, names, set(), {1: other_publication, **dependencies}) == (
        "foreground_ambiguous",
        None,
    )

    imported["code"] = "different-engine"
    with pytest.raises(ValueError, match="activity code differs"):
        audit.verify_workbook_sources(tmp_path, proof)
    workbook.write_bytes(b"different workbook bytes")
    with pytest.raises(ValueError, match="checksum differs"):
        audit.verify_workbook_sources(tmp_path, proof)


def test_native_workbook_binding_checks_the_migrated_signed_demand():
    title = "Other components, for hybrid electric lorry"
    target = (title, title, "RER", "kilogram")
    original = {
        "name": title.casefold(),
        "reference product": title.casefold(),
        "location": "RER",
        "unit": "kilogram",
        "type": "technosphere",
        "amount": 2,
        "input": ("lci-buses", "original-workbook-code"),
    }
    provider = audit.PackageCatalogProvider()
    counterparts = {-2: {"identity": target}}
    links = [(original, -2)]
    migrated = [{"exchanges": [original.copy()]}]

    assert audit.validate_workbook_bindings(migrated, links, counterparts, provider) == set()
    assert migrated[0]["exchanges"][0] == original
    migrated[0]["exchanges"][0]["amount"] *= -1
    with pytest.raises(ValueError, match="signed demands"):
        audit.validate_workbook_bindings(migrated, links, counterparts, provider)


def test_workbook_emission_helper_keeps_native_engine_and_one_public_air_flow():
    label = "internal combustion engine, for lorry"
    title = "Internal combustion engine, for lorry"
    identity = (title, title, "RER", "kilogram")
    source = {"name": label, "location": "RER"}
    correction = {"id": "engine-air", "source_name": "Hydrogen chloride", "target_name": "Hydrochloric acid"}
    companion = (
        b"Process name\ninternal combustion engine, for lorry/RER U\n\n"
        b"Products\ninternal combustion engine, for lorry/RER U;kg;1\n\n"
        b"Emissions to air\nHydrogen chloride;;kg;0.025\n\nEnd\n"
    )

    helper = audit.workbook_emission_helper(companion, source, identity, correction)
    reference, engine, air = helper["exchanges"]
    assert (reference["type"], reference["amount"]) == ("production", 1)
    assert (audit._identity(engine), engine["amount"]) == (identity, 1)
    assert (air["name"], air["categories"], air["unit"], air["amount"]) == (
        "Hydrochloric acid",
        ("air",),
        "kilogram",
        0.025,
    )

    original = {**engine, "name": label, "reference product": label, "amount": 2}
    migrated = [{"exchanges": [original.copy()]}]
    counterparts = {-1: {"identity": identity, "helper_inventory": helper}}
    assert (
        audit.validate_workbook_bindings(migrated, [(original, -1)], counterparts, audit.PackageCatalogProvider())
        == set()
    )
    with pytest.raises(ValueError, match="unit, reference, compartment or sign"):
        audit.workbook_emission_helper(companion.replace(b";0.025", b";-0.025"), source, identity, correction)
