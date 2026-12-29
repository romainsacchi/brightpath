"""Check foreground references and helper evidence in the CLIC audit."""

import hashlib
import json
from copy import deepcopy
from types import SimpleNamespace

import pytest

from brightpath.background.catalogs import BiosphereCatalog, InMemoryCatalogProvider, TechnosphereCatalog
from brightpath.background.uvek_quality import native_alternative_factor
from scripts import audit_clic_uvek_2025 as audit
from scripts.audit_clic_uvek_2025 import archive_indices, dependency_coverage, inventory_fingerprint, locate_foreground
from scripts.compare_clic_uvek_coverage import compare_coverage
from scripts.plan_clic_uvek_replay import plan_replay


def independent_buyer(activity, code):
    """Change the activity identity and code together, including its production line."""
    buyer = deepcopy(activity)
    buyer["code"] = code
    buyer["name"] = f"Independent {activity['name']}"
    for line in buyer.get("exchanges", ()):
        if line["type"] == "production":
            line["name"] = buyer["name"]
    return buyer


def coverage_report(individual, complete):
    return {
        "scope": "all",
        "archive_sha256": "pinned-release",
        "migration_target": {"technosphere": "uvek-2025"},
        "dry_runs_requested": True,
        "profiles": {},
        "coverage": {"verified_individually": len(individual), "verified_with_dependencies": len(complete)},
        "datasets": {
            str(key): {
                "dry_run": {"status": "migrated"} if key in individual else None,
                "dependency_coverage": {"passed": key in complete},
            }
            for key in (1, 2, 10, 11)
        },
    }


def test_plan_replay_follows_downstream_consumers_and_workbook_cycles():
    baseline = coverage_report({1, 2, 10, 11}, {1, 2, 10, 11})
    baseline["migration_manifest_sha256"] = "pinned-manifest"
    baseline["workbook_dependencies"] = {"-1": {"declared_foreground_suppliers": [1]}}
    for key, suppliers in {"1": [-1], "2": [], "10": [1], "11": [10]}.items():
        baseline["datasets"][key]["declared_foreground_suppliers"] = suppliers
    baseline["priority_suppliers"] = [
        {"rule_id": "changed", "dataset_ids": [-1], "outcome": "keep"},
        {"rule_id": "changed", "dataset_ids": [10], "outcome": "outside_foreground_scope"},
        {"rule_id": "unchanged", "dataset_ids": [2], "outcome": "keep"},
    ]
    before = deepcopy(baseline)
    assert plan_replay(baseline, ["changed", "unseen"]) == {
        "archive_sha256": "pinned-release",
        "baseline_manifest_sha256": "pinned-manifest",
        "direct_dataset_ids": [-1, 10],
        "unseen_rule_ids": ["unseen"],
        "replay_dataset_ids": [1, 10, 11],
    }
    assert plan_replay(baseline, dataset_ids=[2])["replay_dataset_ids"] == [2]
    assert baseline == before
    with pytest.raises(ValueError, match="dataset IDs absent"):
        plan_replay(baseline, dataset_ids=[3])

    baseline["datasets"]["1"]["declared_foreground_suppliers"].append(3)
    with pytest.raises(ValueError, match="missing foreground"):
        plan_replay(baseline, ["changed"])

    baseline["scope"] = "selected"
    with pytest.raises(ValueError, match="full CLIC audit"):
        plan_replay(baseline, ["changed"])


def test_compare_coverage_detects_losses_hidden_by_unchanged_totals():
    before = coverage_report({1, 2, 11}, {1, 2})
    before.pop("dry_runs_requested")
    before["profiles"] = {"3.12": {"dry_runs": {"migrated": 3}}}
    after = coverage_report({1, 2, 10}, {2, 10})
    after["premise_workbook_evidence_sha256"] = "updated-evidence"
    comparison = compare_coverage(before, after)
    assert comparison["individual"] == {"before": 3, "after": 3, "gained_ids": [10], "lost_ids": [11]}
    assert comparison["with_dependencies"] == {"before": 2, "after": 2, "gained_ids": [10], "lost_ids": [1]}
    assert comparison["changed_evidence_inputs"] == ["premise_workbook_evidence_sha256"]


def test_compare_priority_coverage_reports_supplier_changes_hidden_by_equal_counts():
    before = coverage_report({1, 2}, {1})
    before["priority_cohort"] = {
        "total": 2,
        "by_status": {"supplier_review": 1, "resolved": 1},
        "identities": [
            {"identity": ["market for A", "A", "GLO", "3.12"], "status": "supplier_review"},
            {"identity": ["market for B", "B", "GLO", "3.12"], "status": "resolved"},
        ],
    }
    after = deepcopy(before)
    after["priority_cohort"]["identities"][0]["status"] = "resolved"
    after["priority_cohort"]["identities"][1]["status"] = "supplier_review"
    after["priority_cohort"]["resolved_identities_by_consumer_conversion"] = {"some": 1}
    comparison = compare_coverage(before, after)["priority_cohort"]
    assert comparison["resolved_identities_by_consumer_conversion"] == {"after": {"some": 1}}
    changes = comparison["changed_identities"]
    assert [(row["identity"][1], row["before"], row["after"]) for row in changes] == [
        ("A", "supplier_review", "resolved"),
        ("B", "resolved", "supplier_review"),
    ]
    after["priority_cohort"]["resolved_identities_by_consumer_conversion"] = {"some": 2}
    with pytest.raises(ValueError, match="resolved supplier count"):
        compare_coverage(before, after)
    after["priority_cohort"].pop("resolved_identities_by_consumer_conversion")
    after["priority_cohort"]["identities"][1]["identity"][1] = "C"
    with pytest.raises(ValueError, match="same priority supplier identities"):
        compare_coverage(before, after)


@pytest.mark.parametrize(
    "changes, error",
    [
        ({"scope": "selected"}, "full archive"),
        ({"archive_sha256": "another-release"}, "archive_sha256"),
        ({"dry_runs_requested": False}, "dry runs"),
        ({"datasets": {}}, "inventory IDs"),
        ({"coverage": {"verified_individually": 99}}, "inventory-level"),
    ],
)
def test_compare_coverage_rejects_noncomparable_or_inconsistent_reports(changes, error):
    report = coverage_report({1, 2}, {1})
    with pytest.raises(ValueError, match=error):
        compare_coverage(report, {**report, **changes})


def test_archive_migration_uses_published_code_only_when_the_snapshot_has_no_code():
    snapshot = {"name": "Published component", "exchanges": []}
    row = {"activity_code": "clic-published-component", "inventory_snapshot": snapshot}

    assert audit.migration_snapshot(row) == {**snapshot, "code": row["activity_code"]}
    assert "code" not in snapshot
    assert audit.migration_snapshot({"inventory_snapshot": snapshot}) is snapshot

    snapshot["code"] = "original-import-code"
    assert audit.migration_snapshot(row) is snapshot
    assert snapshot["code"] == "original-import-code"


def test_shandong_scrap_corrections_keep_purchase_sale_and_disposal_distinct():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    reviews = {
        link["exchange_index"]: (review, link)
        for review in proof["background_supplier_corrections"]
        for link in review["links"]
        if link["consumer_id"] == 4583 and link["exchange_index"] in {2, 33}
    }
    purchase, sale = (reviews[index][1] for index in (2, 33))
    owner = purchase["runtime_owner"]
    assert sale["runtime_owner"] == owner
    archived = dict(zip(audit.FIELDS, reviews[2][0]["archived_identity"], strict=True))
    purchase_amount = 0.06557377049180328
    sale_amount = -0.147540983606557
    base = {**archived, "type": "technosphere", "database": "ecoinvent-3.10-cutoff"}
    charge = {**base, "amount": purchase_amount, "comment": purchase["archived_comment"]}
    output = {**base, "amount": sale_amount, "comment": sale["archived_comment"]}
    disposal = {**base, "amount": -0.01627868852459016}
    different_purchase = {**charge, "comment": "Unreviewed use"}
    record = {
        **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
        "code": owner["code"],
        "exchanges": [charge, disposal, output, different_purchase],
    }
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    changes = prepare_clic_foregrounds([record], source)

    assert [change.path for change in changes] == ["datasets[0].exchanges[0]", "datasets[0].exchanges[2]"]
    assert [(edge["name"], edge["amount"]) for edge in record["exchanges"]] == [
        ("market for iron scrap, sorted, pressed", purchase_amount),
        ("market for scrap steel", disposal["amount"]),
        ("iron scrap, unsorted, Recycled Content cut-off", sale_amount),
        ("market for scrap steel", purchase_amount),
    ]
    assert record["exchanges"][1] == disposal and record["exchanges"][3] == different_purchase


def test_clic_exclusions_keep_source_and_endpoint_evidence_together():
    exclusions = audit.CLIC_24278693_REUSE_EXCLUSIONS
    assert ("bp-434f170fb4106a3a", 2041) not in exclusions
    assert "15.4% moisture" in exclusions[("bp-434f170fb4106a3a", 1407)]
    assert ("bp-48a25254b225ab37", 5017) not in exclusions
    assert ("bp-fb36b57c4751ac7d", 4242) not in exclusions
    assert all(("bp-18d0fd79bfe6791b", rid) not in exclusions for rid in (4283, 4301, 3648))
    gas = (
        ("bp-e5c0f91e3ad85dad", 4326),
        ("bp-d072bb271c449f54", 4335),
        ("bp-ffaef0670fe0ba5c", 4350),
    )
    (shared_reason,) = {exclusions[key] for key in gas}
    assert "cover delivery" in shared_reason and "gross or net unspecified" in shared_reason
    assert ("bp-7ef361e0dafa8736", 4781) not in exclusions
    assert ("bp-0cbbd373574b3465", 4781) not in exclusions
    assert ("bp-6d6bd5e2524913cf", 4951) not in exclusions
    recycling_rules = ("bp-a9d3eaa7a7b04898", "bp-c18af03acca016b9", "bp-8fa6bb43a07f3b4e")
    (recovery_reason,) = {exclusions[(key, 3970)] for key in recycling_rules}
    assert "11.EoL rows 22–27" in recovery_reason and "Recycling model" in recovery_reason
    assert "single scaling factor" in recovery_reason
    solvent = exclusions[("bp-2d9efe8f54fd84e5", 3928)]
    assert "0.084 kg dioxolane" in solvent and "0.167 kg" in solvent and "0.251 kg" in solvent
    assert "0.053 litres" in solvent and "grams rather than the kilograms" in solvent
    methyl_chloride = exclusions[("bp-a008009b852d2901", 3928)]
    assert "row 95 treats methyl chloride as a purchase" in methyl_chloride
    assert "same mass as a methyl chloride release to air" in methyl_chloride
    assert ("bp-b415c79ef3395000", 4983) not in exclusions
    assert ("bp-b415c79ef3395000", 1406) not in exclusions


def test_archive_audit_counts_the_two_clic_solvent_exchanges_separately(tmp_path, monkeypatch):
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers
    from brightpath.background.uvek_quality import recipe_alternative_for_owner

    rule_id = "bp-30a490e8e65d619a"
    resource = audit.load_uvek_technosphere_resource()
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    mapping = next(rule for rule in resource["replace"] if rule["id"] == rule_id)
    cases = {
        3927: ("df91137111495bdba9ca1632887f8e85", 68, True),
        3929: ("16e2247e39f454fdb00c0eef492b41d3", 127, True),
        3931: ("d1d79e65ebd45b219235bc5cf48d92cf", 177, False),
    }
    runtime_codes = {
        3927: "clic-cff3b216c8b64b899e503191b1a29f91",
        3929: "clic-a6fd16f5e1634f8aa6e82ec442f96193",
        3931: "clic-5a71645405444830bc78bd91cff91e0d",
    }
    records = {}
    for record_id, (code, workbook_row, labelled) in cases.items():
        (alternative,) = [
            a
            for a in decision["recipe_alternative"]
            if a["foregrounds"][0]["code"] == code
            and a["recipe_id"] == "clic-dimethyl-carbonate-oxidative-carbonylation"
        ]
        owner, runtime_owner = alternative["foregrounds"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        assert runtime_owner == {**owner, "code": runtime_codes[record_id]}
        dimethyl = {**mapping["source"], **alternative["exchange_match"], "type": "technosphere"}
        assert dimethyl["amount"] == 0.375
        assert dimethyl["comment"].startswith(f"Source 6.Electrolyte!A{workbook_row};")
        other_comment = dimethyl["comment"].replace(f"A{workbook_row};", f"A{workbook_row + 1};", 1)
        if labelled:
            other_comment = other_comment.replace(
                "Mapping disposition:", "Source comment: proxy for Ethyl methyl carbonate (EMC) Mapping disposition:", 1
            )
        runtime_dimethyl = {**dimethyl, "database": "ecoinvent-3.12-cutoff"}
        runtime_other = {**runtime_dimethyl, "comment": other_comment}
        runtime = {**identity, "code": runtime_owner["code"], "exchanges": [runtime_dimethyl, runtime_other]}
        assert not reviewed_clic_exchange_blockers([runtime], audit.UVEK_IMPORT_SOURCE)
        for exchange, recipe_id in (
            (runtime_dimethyl, "clic-dimethyl-carbonate-oxidative-carbonylation"),
            (runtime_other, "clic-huainan-battery-grade-ethyl-methyl-carbonate"),
        ):
            assert exchange["amount"] == 0.375
            match = recipe_alternative_for_owner(
                decision, runtime_owner, exchange=exchange, exchanges=runtime["exchanges"]
            )
            assert match["recipe_id"] == recipe_id
        source = tuple(audit._identity(runtime_dimethyl))
        candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
        assert audit.screen_uvek_supplier(
            resource, candidates, {rule_id: decision}, set(), foreground=runtime, exchange=runtime_dimethyl
        ) == ("keep", rule_id)
        assert audit.screen_uvek_supplier(
            resource, candidates, {rule_id: decision}, set(), foreground=runtime, exchange=runtime_other
        ) == ("keep", rule_id)
        records[record_id] = {
            "id": record_id,
            "dataset_id": record_id,
            "name": identity["name"],
            "status": "published",
            "semantic_version": "1.0.0",
            "background_family": "ecoinvent",
            "background_version": "3.12",
            "background_system_model": "cutoff",
            "biosphere_family": "ecoinvent",
            "biosphere_version": "3.10",
            "inventory_snapshot": {
                **identity,
                "code": code,
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    dimethyl,
                    {**dimethyl, "comment": other_comment},
                ],
            },
        }
    archive = ({rid: {"slug": f"electrolyte-{rid}"} for rid in records}, records, list(records.values()), set(), "test")
    monkeypatch.setattr(audit, "read_archive", lambda _: archive)
    output = tmp_path / "audit.json"
    priority_list = tmp_path / "suppliers.tsv"
    priority_list.write_text(
        "name\treference product\tlocation\tecoinvent version\n" + "\t".join((*source[:3], "3.12")) + "\n",
        encoding="utf-8",
    )

    audit.main(tmp_path, "all", True, output, priority_list=priority_list)

    result = json.loads(output.read_text())
    for record_id in records:
        record = result["datasets"][str(record_id)]
        assert record["direct_findings"] == {"keep": 2}
        assert record["dependency_coverage"]["passed"]
    assert result["priority_cohort"]["by_status"] == {"resolved": 1}
    assert result["priority_cohort"]["resolved_identities_by_consumer_conversion"] == {"all": 1}


@pytest.mark.parametrize(
    "rule_id, kind, amount",
    [
        ("bp-3696e77f293c5503", "native_alternative", 0.000906),
        ("bp-c4d523bcaba06d16", "recipe_alternative", 0.184375),
        ("bp-d7244bff43b030c4", "recipe_alternative", -0.00213894),
        ("bp-aa056a9baa1ba455", "native_alternative", -0.0013),
        ("bp-aa056a9baa1ba455", "native_alternative", -0.002879707345451516),
    ],
)
def test_runtime_foreground_alias_reuses_only_the_exact_approved_exchange(rule_id, kind, amount):
    from brightpath.background.uvek_quality import (
        _valid_native_alternative,
        _valid_recipe_alternative,
        native_alternative_for_owner,
        recipe_alternative_for_owner,
    )

    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    alternatives = decision[kind]
    (review,) = [
        item
        for item in ([alternatives] if isinstance(alternatives, dict) else alternatives)
        if item.get("exchange_match", {}).get("amount") == amount and item.get("runtime_foreground_codes")
    ]
    alias, source_code = next(iter(review["runtime_foreground_codes"].items()))
    (source,) = [item for item in review["foregrounds"] if item["code"] == source_code]
    owner = {**source, "code": alias}
    assert owner not in review["foregrounds"]
    exchange = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        **review["exchange_match"],
        "type": "technosphere",
    }
    native = kind == "native_alternative"
    matcher = native_alternative_for_owner if native else recipe_alternative_for_owner
    assert matcher(decision, owner, exchange=exchange, exchanges=[exchange]) == review
    assert matcher(decision, source, exchange=exchange, exchanges=[exchange]) == review
    assert matcher(decision, {**owner, "code": alias + "-unknown"}, exchange=exchange, exchanges=[exchange]) is None
    wrong_identity = {**owner, "identity": [*owner["identity"][:2], "GLO-other", owner["identity"][3]]}
    assert matcher(decision, wrong_identity, exchange=exchange, exchanges=[exchange]) is None
    changed = {**exchange, "amount": 2 * amount}
    assert matcher(decision, owner, exchange=changed, exchanges=[changed]) is None
    assert matcher(decision, owner, exchange=exchange, exchanges=[exchange, exchange]) is None
    bad = {**review, "runtime_foreground_codes": {alias: "different-source-code"}}
    validator = _valid_native_alternative if native else _valid_recipe_alternative
    assert not validator({**decision, kind: [bad]})


def test_casthouse_alloy_additives_use_liquid_metal_only_for_the_reviewed_purchases():
    from brightpath.background.uvek_quality import native_alternative_for_owner

    rule_id = "bp-1d21220403ae07ee"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    expected = {4332, 4338, 4343, 4348, 4353, 4357, 4361, 4366}
    reviews = {
        link["consumer_id"]: (review, link)
        for review in proof["reviewed_supplier_intent_notes"]
        for link in review["links"]
        if link["consumer_id"] in expected and link["exchange_index"] == 1
    }
    assert reviews.keys() == expected
    for record_id, (review, link) in reviews.items():
        assert (rule_id, record_id) not in audit.CLIC_24278693_REUSE_EXCLUSIONS
        assert review["archived_identity"] == decision["witnesses"]["source"]["identity"]
        owner = {key: link["runtime_owner"][key] for key in ("code", "identity")}
        purchase = {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "amount": review["archived_amount"],
            "comment": link["archived_comment"],
            "type": "technosphere",
        }
        for code in (owner["code"], *link["runtime_code_aliases"]):
            match = native_alternative_for_owner(
                decision, {**owner, "code": code}, exchange=purchase, exchanges=[purchase]
            )
            assert match["target_witness"]["identity"][0] == "Aluminium, primary, liquid, at plant"
            assert match["reason"] == review["basis"]
        other = {**purchase, "amount": purchase["amount"] * 2}
        assert native_alternative_for_owner(decision, owner, exchange=other, exchanges=[other]) is None
        assert native_alternative_for_owner(decision, owner, exchange=purchase, exchanges=[purchase, purchase]) is None


def test_chinese_copper_pac_uses_the_coagulant_only_for_the_reviewed_purchase():
    rule_id = "bp-1d21220403ae07ee"
    recipe_id = "clic-ronnskar-polyaluminium-chloride-solution"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    mapping = next(rule for rule in resource["replace"] if rule["id"] == rule_id)
    source = tuple(audit._identity(mapping["source"]))
    owner = {
        "name": "mining and concentration of copper concentrate, in china",
        "reference product": "copper concentrate",
        "location": "CN",
        "unit": "kilogram",
        "code": "rawclic-reviewed-0187",
    }
    purchase = {
        **mapping["source"],
        "type": "technosphere",
        "amount": 0.0001633843644058682,
        "comment": (
            "B06: source retains a generic chemical label; intended reagent/formulation/concentration is not certified. "
            "Published row candidate(s): Cu_LCIs_BW_Final_v2.xlsx / PR16_Cu_CN_Pyro / row 18."
        ),
    }
    owner["exchanges"] = [{**owner, "type": "production", "amount": 1}, purchase]
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    document = audit.document([owner], context)
    result = audit.execute_background_migration(document, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY)
    assert result.succeeded
    converted, *helpers = result.value.data
    (helper,) = [row for row in helpers if row["brightpath_conversion"]["recipe_id"] == recipe_id]
    assert converted["exchanges"][1]["input"][1] == helper["code"]
    assert converted["exchanges"][1]["amount"] == purchase["amount"]
    assert document.data == [owner]

    other = {**purchase, "amount": 2 * purchase["amount"]}
    changed = {**owner, "exchanges": [other]}
    assert audit.screen_uvek_supplier(resource, candidates, decisions, set(), foreground=changed, exchange=other) == (
        audit.OUTSIDE_FOREGROUND_SCOPE,
        rule_id,
    )


def test_shandong_coke_hard_coal_uses_only_the_scoped_coking_coal_helper():
    resource = audit.load_uvek_technosphere_resource()
    rule_id = "bp-0d8a6f1f99941aa5"
    recipe_id = "clic-shandong-road-coking-coal"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    (scope,) = [
        item
        for item in audit.reviewed_recipe_alternatives(decision)
        if item["foregrounds"][0]["code"] == "rawclic-reviewed-0260"
    ]
    mapping = next(row for row in resource["replace"] if row["id"] == rule_id)
    owner = {
        "name": "coke production, in shandong, china",
        "reference product": "coke, measured as mass",
        "location": "CN-SD",
        "unit": "kilogram",
        "code": "rawclic-reviewed-0260",
    }
    production = {**owner, "type": "production", "amount": 1}
    amount = 1.333333333333333
    exchange = {
        **mapping["source"],
        "type": "technosphere",
        "amount": amount,
        "comment": scope["exchange_match"]["comment"],
    }
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    document = audit.document([{**owner, "exchanges": [production, exchange]}], context)
    result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, [issue.code for issue in result.report.issues]
    converted, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == recipe_id
    assert audit.reviewed_helper_provenance(resource)[recipe_id] == "uvek_or_public"
    assert audit._identity(converted["exchanges"][1]) == audit._identity(helper)
    assert converted["exchanges"][1]["amount"] == amount
    inputs = {e["name"]: e["amount"] for e in helper["exchanges"] if e["type"] == "technosphere"}
    assert inputs == {
        "Hard coal, at mine": 1,
        "Transport, freight, lorry, diesel, 40t gross weight, fleet average, regional delivery": 0.1,
    }

    altered = {**exchange, "amount": 1}
    outside = audit.document([{**owner, "exchanges": [production, altered]}], context)
    blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is outside


@pytest.mark.parametrize("code", ["rawclic-reviewed-0276", "clic-b1659d70b05e44cc886015fcad8efbea"])
def test_taranto_anthracene_oil_only_replaces_the_reviewed_purchase(code):
    owner = {
        "name": "coke production",
        "reference product": "coke, measured as mass",
        "location": "IT",
        "unit": "kilogram",
        "code": code,
    }
    purchase = {
        "name": "market for light fuel oil",
        "reference product": "light fuel oil",
        "location": "Europe without Switzerland",
        "unit": "kilogram",
        "database": "ecoinvent-3.10-cutoff",
        "type": "technosphere",
        "amount": 0.0003821803845917608,
    }
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def migrate(dataset, exchange):
        production = {**dataset, "type": "production", "amount": 1}
        document = audit.document([{**dataset, "exchanges": [production, exchange]}], context)
        return audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)

    result = migrate(owner, purchase)
    assert result.succeeded
    converted, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-anthracene-oil-coal-tar-taranto"
    assert converted["exchanges"][1]["input"][1] == helper["code"]
    assert converted["exchanges"][1]["amount"] == purchase["amount"]

    assert not migrate(owner, {**purchase, "amount": 2 * purchase["amount"]}).succeeded
    assert not migrate({**owner, "code": "edited-code"}, purchase).succeeded
    other = migrate(independent_buyer(owner, "unrelated-fuel-oil-buyer"), purchase)
    assert other.succeeded
    (converted,) = other.value.data
    assert converted["exchanges"][1]["name"] == "Light fuel oil, at regional storage"


def test_araxa_niobium_wastewater_uses_the_reviewed_treatment_for_both_owners():
    rule_id = "bp-3c10f9aaee8ffe42"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    mapping = next(row for row in resource["replace"] if row["id"] == rule_id)
    source = tuple(audit._identity(mapping["source"]))
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    expected = [
        (
            "rawclic-reviewed-0418",
            "mining, concentration, production and refining of ferroniobium",
            "ferroniobium",
            -0.02,
        ),
        (
            "rawclic-reviewed-0422",
            "mining, concentration and production of niobium pentoxide",
            "niobium pentoxide",
            -0.03,
        ),
    ]

    for code, name, product, amount in expected:
        owner = {
            "code": code,
            "name": name,
            "reference product": product,
            "location": "BR",
            "unit": "kilogram",
        }
        exchange = {**mapping["source"], "type": "technosphere", "amount": amount}
        owner["exchanges"] = [exchange, {**owner, "type": "production", "amount": 1}]
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=exchange
        ) == ("keep", rule_id)
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground={**owner, "code": "unreviewed"}, exchange=exchange
        ) == (audit.OUTSIDE_FOREGROUND_SCOPE, rule_id)


@pytest.mark.parametrize("code", ("20b6d1693d53c96ec11c7637e8f95f0e", "clic-f0b381e9390c4a389e8f72411467cceb"))
def test_sofc_aircraft_slag_reuses_landfill_for_the_reconciled_amount(code):
    rule_id = "bp-70c0f1e1bcc8e6a1"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    mapping = next(row for row in resource["replace"] if row["id"] == rule_id)
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[
        tuple(audit._identity(mapping["source"]))
    ]
    owner = {
        "code": code,
        "name": "treatment of used aircraft, regional, solid oxide fuel cell and battery hybrid, 2050 technology",
        "reference product": "used aircraft, regional, solid oxide fuel cell and battery hybrid, 2050 technology",
        "location": "GLO",
        "unit": "unit",
    }
    exchange = {
        **mapping["source"],
        "type": "technosphere",
        "amount": -1518.053728857279,
        "comment": (
            "Waste treatment associated with fuselage steel treatment, fuselage aluminium treatment, "
            "fuselage titanium treatment and other components. Negative sign follows the waste supplier’s "
            "convention, without implying a recycling credit."
        ),
    }
    owner["exchanges"] = [exchange]
    assert audit.screen_uvek_supplier(resource, candidates, decisions, set(), foreground=owner, exchange=exchange) == (
        "keep",
        rule_id,
    )
    assert audit.screen_uvek_supplier(
        resource, candidates, decisions, set(), foreground=owner, exchange={**exchange, "amount": -1}
    ) == (audit.OUTSIDE_FOREGROUND_SCOPE, rule_id)


def test_bat4ever_organometallic_proxy_does_not_reuse_the_phenylamine_approval():
    rule_id = "bp-439a18b149445111"
    assert (rule_id, 3913) not in audit.CLIC_24278693_REUSE_EXCLUSIONS
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    assert decision["confidence"] == "medium"
    assert decision["family"] == "Jiangxi zinc phenylamine label correction"
    mapping = next(row for row in resource["replace"] if row["id"] == rule_id)
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[
        tuple(audit._identity(mapping["source"]))
    ]
    owner = {
        "code": "6dce8f9f884553e3a929e6df6d50ed17",
        "name": "3-aminophenylboronic acid production",
        "reference product": "3-aminophenylboronic acid",
        "location": "GLO",
        "unit": "kilogram",
    }
    exchange = {**mapping["source"], "type": "technosphere", "amount": 1}
    owner["exchanges"] = [exchange]

    assert audit.screen_uvek_supplier(resource, candidates, decisions, set(), foreground=owner, exchange=exchange) == (
        audit.OUTSIDE_FOREGROUND_SCOPE,
        rule_id,
    )

    (scope,) = audit.reviewed_recipe_alternatives(decision)
    assert scope["recipe_id"] == "clic-bat4ever-para-phenylenediamine"
    (note,) = [
        note
        for note in json.loads(audit.FOREGROUND_RENAMES.read_bytes())["reviewed_supplier_intent_notes"]
        if any(link["consumer_id"] == 3913 and link["exchange_index"] == 1 for link in note["links"])
    ]
    assert "urea" in note["basis"] and "organometallic" in note["basis"]
    (link,) = note["links"]
    assert scope["exchange_match"] == {"amount": note["archived_amount"], "comment": link["archived_comment"]}
    assert note["archived_amount"] == pytest.approx(108.14 * 7.3 / 1000 / 0.97)
    purchase = {**exchange, "database": link["archived_database"], **scope["exchange_match"]}
    product = {**{field: owner[field] for field in audit.FIELDS}, "type": "production", "amount": 1}
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    for code in [owner["code"], *link["runtime_code_aliases"]]:
        data = [{**owner, "code": code, "exchanges": [product, purchase]}]
        original = deepcopy(data)
        document = audit.document(data, source)
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded and data == original
        parent, *helpers = result.value.data
        (supply,) = [h for h in helpers if h["brightpath_conversion"]["recipe_id"] == scope["recipe_id"]]
        demand = parent["exchanges"][1]
        assert demand["input"][1] == supply["code"] and demand["amount"] == purchase["amount"]
        assert demand["reference product"] == "p-phenylene diamine"
        for change in ({"comment": "Another use"}, {"amount": 0.814}, {"amount": -purchase["amount"]}):
            different = {**data[0], "exchanges": [product, {**purchase, **change}]}
            other = audit.document([different], source)
            refused = audit.execute_background_migration(other, audit.TARGET, provider, audit.POLICY)
            assert not refused.succeeded and refused.value is other


def test_polymer_production_waste_does_not_reuse_the_airport_municipal_waste_helper():
    from collections import Counter

    rule_id = "bp-b5bf651194b1a5a3"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    assert decision["confidence"] == "medium"
    assert (
        decision["family"]
        == "non-hazardous mixed municipal waste treatment for the published GENESIS airport inventories"
    )
    airport_identities = Counter(tuple(owner["identity"]) for owner in decision["foregrounds"])
    assert len(airport_identities) == 5
    assert set(airport_identities.values()) == {2}

    mapping = next(row for row in resource["replace"] if row["id"] == rule_id)
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[
        tuple(audit._identity(mapping["source"]))
    ]
    owners = (
        (
            4125,
            "e2b59af309d55d91acaa1854ec54b3c9",
            "polycarbonate (pc) supply",
            "polycarbonate",
        ),
        (
            4126,
            "5bdd5ac7a35e540c8d7aae1d4e885fcb",
            "polymethyl methacrylate (pmma) supply",
            "polymethyl methacrylate",
        ),
    )
    for owner_id, code, name, product in owners:
        reason = audit.CLIC_24278693_REUSE_EXCLUSIONS[(rule_id, owner_id)]
        assert "upstream polymer production" in reason
        assert "wet-mass basis, composition or collection route" in reason
        owner = {
            "code": code,
            "name": name,
            "reference product": product,
            "location": "GLO",
            "unit": "kilogram",
        }
        # Synthetic sign marker only; this is not an archived source quantity.
        exchange = {**mapping["source"], "type": "technosphere", "amount": -1}
        owner["exchanges"] = [exchange]
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=exchange
        ) == (audit.OUTSIDE_FOREGROUND_SCOPE, rule_id)


@pytest.mark.parametrize(
    "owner_code, runtime_code, amounts",
    [
        (
            "e2b59af309d55d91acaa1854ec54b3c9",
            "clic-c1636c78eb184d64b640cf1554f15529",
            [0.0087472, 2.5939e-05, 2.848e-06, 2.1206e-05],
        ),
        (
            "5bdd5ac7a35e540c8d7aae1d4e885fcb",
            "clic-50de38ccd6df464c9a52756cbe5ab1ce",
            [0.052559, 2.9457e-05, 2.6228e-06, 1.7601e-05],
        ),
    ],
)
def test_shift_polymer_production_restores_the_native_waste_services_without_helpers(owner_code, runtime_code, amounts):
    decisions = audit.load_uvek_quality_review()["decisions"]
    names = (
        "Disposal, municipal solid waste, 22.9% water, to municipal incineration",
        "Disposal, plastics, mixture, 15.3% water, to municipal incineration",
        "Disposal, wood untreated, 20% water, to municipal incineration",
        "Disposal, facilities, chemical production",
    )
    exchanges = []
    for rid in ("bp-b5bf651194b1a5a3", "bp-0943610ce782d86b", "bp-390fc51873e2e091", "bp-6e8c46ce1d2d37a9"):
        decision = decisions[rid]
        assert decision["confidence"] == "medium"
        (scope,) = [
            alt
            for alt in audit.reviewed_native_alternatives(decision)
            if alt.get("runtime_foreground_codes") == {runtime_code: owner_code}
        ]
        (owner,) = scope["foregrounds"]
        exchanges.append(
            {
                **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
                **scope["exchange_match"],
                "type": "technosphere",
            }
        )
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    catalog = audit.PackageCatalogProvider()
    for code in (owner_code, runtime_code):
        data = {**identity, "code": code, "exchanges": [production, *exchanges]}
        original = audit.document([data], context)
        result = audit.execute_background_migration(original, audit.TARGET, catalog, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        assert original.data == [data]
        (converted,) = result.value.data
        assert [(e["name"], e["amount"]) for e in converted["exchanges"][1:]] == list(zip(names, amounts, strict=True))
    outsider = audit.document([{**data, "code": "unreviewed"}], context)
    blocked = audit.execute_background_migration(outsider, audit.TARGET, catalog, audit.POLICY)
    assert not blocked.succeeded and blocked.value is outsider


def test_gold_cip_carbon_uses_public_coconut_shell_helper_for_exact_purchase():
    rid, helper = "bp-dd3e07b2dd28af80", "clic-gold-cip-steam-activated-coconut-shell-carbon"
    resource = audit.load_uvek_technosphere_resource()
    review = audit.load_uvek_quality_review()["decisions"][rid]
    (scope,) = [s for s in audit.reviewed_recipe_alternatives(review) if s["recipe_id"] == helper]
    (entry,) = scope["foregrounds"]
    (alias,) = scope["runtime_foreground_codes"]
    fg = dict(zip(audit.FIELDS, entry["identity"], strict=True))
    supplier = dict(zip(audit.FIELDS, review["witnesses"]["source"]["identity"], strict=True))
    purchase = {**supplier, **scope["exchange_match"], "type": "technosphere"}
    assert review["confidence"] == "medium"
    assert purchase["amount"] == pytest.approx(138.1297021111501)
    assert audit.reviewed_helper_provenance(resource)[helper] == "uvek_or_public"

    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def run(code, demand):
        owner = {**fg, "code": code, "exchanges": [{**fg, "type": "production", "amount": 1}, demand]}
        doc = audit.document([owner], context)
        return audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)

    for code in (entry["code"], alias):
        converted = run(code, purchase)
        assert converted.succeeded, converted.report.to_json()
        foreground, generated = converted.value.data
        assert generated["brightpath_conversion"]["recipe_id"] == helper
        demand = foreground["exchanges"][1]
        assert (demand["name"], demand["amount"]) == (generated["name"], purchase["amount"])
        (nuts,) = [e for e in generated["exchanges"] if e["name"] == "Husked nuts harvesting, at farm"]
        assert nuts["amount"] == 6.7
    assert not run(entry["code"], {**purchase, "amount": 1}).succeeded
    assert not run("unreviewed", purchase).succeeded


def test_turkish_billet_restores_carbon_black_and_finished_electrode_for_exact_purchases():
    from brightpath.background.clic_preparation import reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_text())
    (review,) = [
        review
        for review in proof["background_supplier_corrections"]
        if any(link["consumer_id"] == 4610 and link["exchange_index"] == 6 for link in review["links"])
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    (alias,) = link["runtime_code_aliases"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    carbon = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": 0.0013,
        "database": link["archived_database"],
    }
    graphite = {
        "name": "market for graphite",
        "reference product": "graphite",
        "location": "GLO",
        "unit": "kilogram",
        "type": "technosphere",
        "amount": 0.000818,
        "database": link["archived_database"],
    }
    source = audit.BackgroundContext(
        audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff"), audit.OUTPUT_BIOSPHERE
    )
    provider = audit.PackageCatalogProvider()

    def run(code, carbon_input=carbon, graphite_input=graphite):
        data = {**identity, "code": code, "exchanges": [production, carbon_input, graphite_input]}
        return audit.execute_background_migration(audit.document([data], source), audit.TARGET, provider, audit.POLICY)

    for code in (owner["code"], alias):
        original = {**identity, "code": code, "exchanges": [production, carbon, graphite]}
        edits = reviewed_exchange_edits(original, source.technosphere)
        assert set(edits) == {1}
        assert edits[1][0]["name"] == "market for carbon black"
        assert edits[1][0]["amount"] == carbon["amount"]
        converted = run(code)
        assert converted.succeeded, converted.report.to_json()
        billet, *helpers = converted.value.data
        (electrode,) = [
            ds for ds in helpers if ds["brightpath_conversion"]["recipe_id"] == "clic-araxa-furnace-graphite-electrode"
        ]
        assert [(e["name"], e["amount"]) for e in billet["exchanges"][1:]] == [
            ("Carbon black, at plant", carbon["amount"]),
            (electrode["name"], graphite["amount"]),
        ]
    assert not run(alias, carbon_input={**carbon, "amount": 0.002}).succeeded
    assert not run(alias, graphite_input={**graphite, "amount": 0.002}).succeeded
    assert not run("unreviewed").succeeded


def test_titanium_sponge_crude_reuses_the_native_supply_for_exact_row_amounts():
    from math import fsum

    decision = audit.load_uvek_quality_review()["decisions"]["bp-8634ad4588d66882"]
    assert decision["confidence"] == "medium" and decision["alternatives_only"]
    code = "rawclic-reviewed-0650"
    scopes = [
        (scope, owner)
        for scope in audit.reviewed_native_alternatives(decision)
        for owner in scope["foregrounds"]
        if owner["code"] == code
    ]
    assert len(scopes) == 3
    original_supplier = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    rows = [{**original_supplier, **scope["exchange_match"], "type": "technosphere"} for scope, _ in scopes]
    assert fsum(row["amount"] for row in rows) == pytest.approx(0.8875209217387308)
    fg = dict(zip(audit.FIELDS, scopes[0][1]["identity"], strict=True))
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def migrate(owner, exchanges):
        record = {**fg, "code": owner, "exchanges": [{**fg, "type": "production", "amount": 1}, *exchanges]}
        return audit.execute_background_migration(
            audit.document([record], context), audit.TARGET, provider, audit.POLICY
        )

    result = migrate(code, rows)
    assert result.succeeded, result.report.to_json()
    converted = result.value.data[0]["exchanges"][1:]
    assert [row["amount"] for row in converted] == [row["amount"] for row in rows]
    assert {(row["name"], row["location"]) for row in converted} == {
        ("Crude oil, market mix, at long distance transport", "GLO")
    }
    assert not migrate("unreviewed", rows).succeeded
    assert not migrate(code, [{**rows[0], "amount": 1}]).succeeded


def test_solvent_dac_steam_preserves_the_published_scenario_only():
    rule_id = "bp-9f7197c47047750a"
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (note,) = [
        item
        for item in proof["reviewed_supplier_intent_notes"]
        if {link["consumer_id"] for link in item["links"]} == {1771, 1772}
    ]
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.9", "cutoff"), audit.OUTPUT_BIOSPHERE)
    for link in note["links"]:
        owner = link["runtime_owner"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        supply = dict(zip(audit.FIELDS, note["archived_identity"], strict=True))
        assert link["exchange_index"] == 9 and link["archived_amount"] == 9.18
        heat = {
            **supply,
            "type": "technosphere",
            "amount": 9.18,
            "comment": link["archived_comment"],
            "uncertainty type": 5,
            "loc": 9.18,
            "minimum": 9.18,
            "maximum": 12.18,
        }
        product = {**identity, "type": "production", "amount": 1}
        for code in [owner["code"], *link["runtime_code_aliases"]]:
            dataset = {**identity, "code": code, "exchanges": [product, heat]}
            original = audit.document([deepcopy(dataset)], source)
            result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
            assert result.succeeded and original.data == [dataset]
            (parent,) = result.value.data
            _, converted = parent["exchanges"]
            assert converted["name"] == "Heat, unspecific, in chemical plant"
            assert converted["location"] == "RER" and converted["unit"] == "megajoule"
            assert all(converted[key] == value for key, value in heat.items() if key not in audit.FIELDS)
            (issue,) = [i for i in result.report.issues if i.details.get("rule_id") == rule_id]
            assert issue.details["confidence"] == "medium" and note["basis"] in issue.message
            assert "calciner" in issue.message
            for change in ({"amount": 12.18}, {"comment": "Different use"}):
                other = audit.document([{**dataset, "exchanges": [product, {**heat, **change}]}], source)
                rejected = audit.execute_background_migration(other, audit.TARGET, provider, audit.POLICY)
                assert not rejected.succeeded and rejected.value is other and not rejected.report.changes


def test_shift_lcd_glass_nongas_heat_keeps_the_recorded_useful_energy():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-4458360e03e22566"]
    code, alias = "1e2bfd8ca8755fa8abdeb44100d2b3ad", "clic-a6287633982c47f1ae9caefc47486e83"
    (scope,) = [
        s
        for s in audit.reviewed_native_alternatives(decision)
        if s.get("runtime_foreground_codes", {}).get(alias) == code
    ]
    assert decision["confidence"] == "medium"
    (owner,) = scope["foregrounds"]
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    fg = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**fg, "type": "production", "amount": 1}
    heat = {**source, **scope["exchange_match"], "type": "technosphere"}
    assert heat["amount"] == 10.611
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (note,) = [
        n
        for n in proof["reviewed_supplier_intent_notes"]
        if any(link["consumer_id"] == 4101 and link["exchange_index"] == 33 for link in n["links"])
    ]
    assert note["archived_amount"] == heat["amount"]
    assert tuple(note["archived_identity"]) == tuple(decision["witnesses"]["source"]["identity"])
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def migrate(owner_code, exchange):
        original = audit.document([{**fg, "code": owner_code, "exchanges": [production, exchange]}], context)
        return audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)

    for owner_code in (code, alias):
        result = migrate(owner_code, heat)
        assert result.succeeded, result.report.to_json()
        actual = result.value.data[0]["exchanges"][1]
        assert (actual["name"], actual["location"], actual["amount"]) == (
            "Heat, light fuel oil, at industrial furnace 1MW",
            "RER",
            10.611,
        )
    assert not migrate(alias, {**heat, "amount": 8.223}).succeeded
    assert not migrate("unreviewed", heat).succeeded


@pytest.mark.parametrize("code", ["1e2bfd8ca8755fa8abdeb44100d2b3ad", "clic-a6287633982c47f1ae9caefc47486e83"])
def test_shift_lcd_glass_waste_uses_exact_native_services_without_approving_default_routes(code):
    from collections import Counter
    from math import fsum

    owner_code = "1e2bfd8ca8755fa8abdeb44100d2b3ad"
    groups = {
        "Disposal, glass, 0% water, to construction waste landfill": (
            0.0058551,
            "31ac9406c0c4a96b 783b6a217b6be465 83f75651eb0ac89d 0bc0bfd91c107b89 "
            "02e192048b8bcd1a 1472e083e5590d89 d10bb437e67418c5 2c2bc6ea684a72c4",
        ),
        "Disposal, lead in car shredder residue, 0% water, to municipal incineration": (
            0.00030324,
            "577423e05dadca80 27192b984c4bd447",
        ),
        "Disposal, municipal solid waste, 22.9% water, to sanitary landfill": (
            0.0061883,
            "b9716c15ed0c7163 5b15ccb16041770d 64d27d9b41870b7d b5bf651194b1a5a3 1608634c73b7a914",
        ),
    }
    decisions = audit.load_uvek_quality_review()["decisions"]
    no_default_sign = None
    rows = []
    expected = Counter()
    for target, (total, ids) in groups.items():
        amounts = []
        for rid in ids.split():
            decision = decisions[f"bp-{rid}"]
            assert decision["confidence"] == "medium"
            ((scope, owner),) = [
                (scope, owner)
                for scope in audit.reviewed_native_alternatives(decision)
                for owner in scope["foregrounds"]
                if owner["code"] == owner_code
            ]
            exchange = {
                **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
                **scope["exchange_match"],
                "type": "technosphere",
            }
            rows.append(exchange)
            amounts.append(-exchange["amount"])
            if rid == "02e192048b8bcd1a":
                no_default_sign = exchange
        assert fsum(amounts) == pytest.approx(total)
        expected.update((target, amount) for amount in amounts)

    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    catalog = audit.PackageCatalogProvider()

    def run(supplier_rows, owner_code=code):
        source = audit.document([{**identity, "code": owner_code, "exchanges": [production, *supplier_rows]}], context)
        return source, audit.execute_background_migration(source, audit.TARGET, catalog, audit.POLICY)

    original, result = run(rows)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    linked = converted["exchanges"][1:]
    assert Counter((e["name"], e["amount"]) for e in linked) == expected
    assert original.data[0]["exchanges"][1:] == rows
    for _, blocked in (
        run([no_default_sign], "unreviewed"),
        run([{**no_default_sign, "amount": -1}]),
        run([no_default_sign, dict(no_default_sign)]),
    ):
        assert not blocked.succeeded
        assert any(
            issue.details.get("disposition") == "unresolved" for issue in blocked.report.issues
        ), blocked.report.to_json()


@pytest.mark.parametrize(
    "owner_code, runtime_code",
    [
        ("a70f48272440597a977c37f1b09c385a", "clic-bf1a22a346004e1884bab6224349cbbd"),
        ("548cac93aa9c5290897361c346985898", "clic-88c0b1e56c2240aa9abd2b5bb84977ff"),
    ],
)
def test_shift_ribbon_cable_waste_uses_the_native_production_treatment(owner_code, runtime_code):
    from math import fsum

    ids = (
        "bp-0943610ce782d86b",
        "bp-ad5433894c7a9f02",
        "bp-bb6f22bc64a8e1af",
        "bp-2feecbe4a1443531",
        "bp-f9c8c1c657842514",
        "bp-a6490d59c28e716e",
        "bp-5dc3e18e04c98bd0",
        "bp-b7606642f4256898",
    )
    decisions = audit.load_uvek_quality_review()["decisions"]
    waste = []
    for rid in ids:
        decision = decisions[rid]
        assert decision["confidence"] == "medium"
        (scope,) = [
            alt
            for alt in audit.reviewed_native_alternatives(decision)
            if alt.get("runtime_foreground_codes", {}).get(runtime_code) == owner_code
        ]
        (owner,) = [entry for entry in scope["foregrounds"] if entry["code"] == owner_code]
        waste.append(
            {
                **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
                **scope["exchange_match"],
                "type": "technosphere",
            }
        )
    assert fsum(e["amount"] for e in waste) == pytest.approx(-0.025269)
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    catalog = audit.PackageCatalogProvider()
    for code in (owner_code, runtime_code):
        data = {**identity, "code": code, "exchanges": [production, *waste]}
        original = audit.document([data], context)
        result = audit.execute_background_migration(original, audit.TARGET, catalog, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        assert original.data == [data]
        (converted,) = result.value.data
        linked = converted["exchanges"][1:]
        assert {e["name"] for e in linked} == {"Disposal, plastics, mixture, 15.3% water, to municipal incineration"}
        assert [e["amount"] for e in linked] == [-e["amount"] for e in waste]
    outsider = audit.document([{**data, "code": "unreviewed"}], context)
    blocked = audit.execute_background_migration(outsider, audit.TARGET, catalog, audit.POLICY)
    assert not blocked.succeeded and blocked.value is outsider


def test_tributyl_phosphate_reuses_the_reviewed_pcl3_reagent_supply():
    rule_id = "bp-b1ea2caff41bb098"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    assert decision["confidence"] == "medium"
    assert decision["witnesses"]["source"]["identity"][2:] == ["RoW", "kilogram"]
    assert decision["witnesses"]["source"]["reference_outputs"] == [[1.0, True]]
    assert decision["witnesses"]["target"]["identity"] == [
        "Phosphorous chloride, at plant",
        "Phosphorous chloride, at plant",
        "RER",
        "kilogram",
    ]
    assert {
        "code": "19586f62bf0959f9b42a38fcaf295026",
        "identity": ["tributyl phosphate production", "tributyl phosphate", "GLO", "kilogram"],
    } in decision["foregrounds"]

    mapping = next(row for row in resource["replace"] if row["id"] == rule_id)
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[
        tuple(audit._identity(mapping["source"]))
    ]
    owner = {
        "code": "19586f62bf0959f9b42a38fcaf295026",
        "name": "tributyl phosphate production",
        "reference product": "tributyl phosphate",
        "location": "GLO",
        "unit": "kilogram",
    }
    # Synthetic positive marker only; the test does not embed the archived exchange amount.
    exchange = {**mapping["source"], "type": "technosphere", "amount": 1}
    owner["exchanges"] = [exchange]

    assert audit.screen_uvek_supplier(resource, candidates, decisions, set(), foreground=owner, exchange=exchange) == (
        "keep",
        rule_id,
    )


def test_genesis_powerplant_composite_does_not_reuse_pack_or_airframe_targets():
    rule_id = "bp-03942baa1554f280"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    assert decision["confidence"] == "medium"
    assert {scope["recipe_id"] for scope in audit.reviewed_recipe_alternatives(decision)} == {
        "clic-genesis-airframe-carbon-epoxy-prepreg",
        "clic-genesis-2050-powerplant-composite-material-supply",
        "clic-genesis-2050-pemfc-airframe-composite-and-mould",
        "clic-genesis-2050-sofc-airframe-composite-and-mould",
        "clic-genesis-electric-propeller-composite-material-supply",
    }

    mapping = next(row for row in resource["replace"] if row["id"] == rule_id)
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[
        tuple(audit._identity(mapping["source"]))
    ]
    owners = (
        (
            "050092cf6b7fec5e197342f0aba59e9a",
            "powerplant production, for regional aircraft, conventional turboprop, 2030 technology",
            "powerplant, for regional aircraft, conventional turboprop, 2030 technology",
            331.083,
        ),
        (
            "0e3443feef3b33c892828488ddfb566c",
            "powerplant production, for regional aircraft, conventional turboprop, 2040 technology",
            "powerplant, for regional aircraft, conventional turboprop, 2040 technology",
            324.83685,
        ),
    )
    for code, name, product, amount in owners:
        owner = {
            "code": code,
            "name": name,
            "reference product": product,
            "location": "RER",
            "unit": "unit",
        }
        exchange = {
            **mapping["source"],
            "type": "technosphere",
            "amount": amount,
            "comment": "Input to nacelle manufacture and propellers manufacture.",
        }
        owner["exchanges"] = [exchange]
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=exchange
        ) == ("keep", rule_id)
        scope = audit.recipe_alternative_for_owner(
            decision, audit._reviewed_owner(owner), exchange=exchange, exchanges=owner["exchanges"]
        )
        assert scope["recipe_id"] == "clic-genesis-2050-powerplant-composite-material-supply"
        unrelated_exchange = {**exchange, "amount": 1}
        owner["exchanges"] = [unrelated_exchange]
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=unrelated_exchange
        ) == (audit.OUTSIDE_FOREGROUND_SCOPE, rule_id)


def test_reviewed_foreground_sign_correction_checks_the_amount_and_preserves_signed_uncertainty():
    identity = ("Refining secondary metal", "metal, secondary", "RER", "kilogram")
    archived = {
        **dict(zip(audit.FIELDS, identity, strict=True)),
        "type": "technosphere",
        "amount": -0.5,
        "uncertainty type": 2,
        "negative": True,
        "loc": -0.693,
        "scale": 0.064,
    }
    primary = {**archived, "reference product": "metal, primary"}
    latest = {1: {"id": 20, "inventory_snapshot": {"exchanges": [archived, primary]}}}
    correction = {
        "archived_identity": list(identity),
        "archived_amount_sign": -1,
        "archived_amount": -0.5,
        "links": [{"consumer_id": 1, "consumer_publication": 20, "exchange_index": 0}],
        "basis": "The published study charges secondary refining.",
        "evidence": ["Study inventory"],
    }
    proof = {"foreground_sign_corrections": [correction]}
    revised = audit.apply_reviewed_foreground_amounts(latest, proof, kind="sign")
    assert revised[1]["inventory_snapshot"]["exchanges"] == [{**archived, "amount": 0.5, "negative": False}, primary]
    assert archived["amount"] == -0.5 and archived["negative"] is True
    assert revised[1]["reviewed_foreground_sign_corrections"][0]["corrected_amount"] == 0.5
    assert "corrected_amount" not in correction
    with pytest.raises(ValueError, match="disagrees with publication"):
        audit.apply_reviewed_foreground_amounts(revised, proof, kind="sign")
    proof["foreground_sign_corrections"].append(correction)
    with pytest.raises(ValueError, match="Invalid foreground sign correction"):
        audit.apply_reviewed_foreground_amounts(latest, proof, kind="sign")


@pytest.mark.parametrize("sign", [1, -1])
def test_reviewed_foreground_quantity_correction_scales_the_exchange_without_changing_the_input(sign):
    identity = ("Supply of process material", "process material", "RER", "kilogram")
    original_amount, corrected_amount = sign * 0.1, sign * 0.25
    archived = {**dict(zip(audit.FIELDS, identity, strict=True)), "type": "technosphere", "amount": original_amount}
    latest = {1: {"id": 20, "inventory_snapshot": {"exchanges": [archived]}}}
    correction = {
        "archived_identity": list(identity),
        "archived_amount_sign": sign,
        "archived_amount": original_amount,
        "corrected_amount": corrected_amount,
        "links": [{"consumer_id": 1, "consumer_publication": 20, "exchange_index": 0}],
        "basis": "The workbook uses this quantity per kilogram of output.",
        "evidence": ["Study inventory"],
    }
    proof = {"foreground_quantity_corrections": [correction]}
    revised = audit.apply_reviewed_foreground_amounts(latest, proof, kind="quantity")
    assert revised[1]["inventory_snapshot"]["exchanges"] == [{**archived, "amount": corrected_amount}]
    assert archived["amount"] == original_amount
    assert revised[1]["reviewed_foreground_quantity_corrections"][0]["corrected_amount"] == corrected_amount
    correction["corrected_amount"] = -corrected_amount
    with pytest.raises(ValueError, match="Invalid foreground quantity correction"):
        audit.apply_reviewed_foreground_amounts(latest, proof, kind="quantity")


@pytest.mark.parametrize(
    ("kind", "consumer", "position", "expected"),
    [
        ("sign", 391, 10, 0.0026766),
        ("sign", 392, 9, 0.053358),
        ("sign", 2736, 3, -1.85e-5),
        ("sign", 2821, 3, -1.85e-5),
        ("quantity", 3820, 6, 0.07498902471669491),
        ("quantity", 4521, 15, -26531.79190751445 * 0.98),
        ("quantity", 1454, 12, -0.599056043048991),
        ("quantity", 1534, 2, 0.033416059322956174),
    ],
)
def test_archived_amounts_agree_in_audit_and_migration(kind, consumer, position, expected):
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    key = f"foreground_{kind}_corrections"
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (review, link)
        for review in proof[key]
        for link in review["links"]
        if (link["consumer_id"], link["exchange_index"]) == (consumer, position)
    ]
    owner = link["runtime_owner"]
    snapshot = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    purchase = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": review["archived_amount"],
    }
    for field in ("comment", "database"):
        if link[f"archived_{field}"] is not None:
            purchase[field] = link[f"archived_{field}"]
    if consumer in (391, 392):
        purchase.update({"uncertainty type": 2, "negative": True, "loc": -4.5, "scale": 0.06})
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    before = deepcopy(purchase)
    corrected = {**purchase, "amount": expected}
    if "negative" in purchase:
        corrected["negative"] = False
    for code in (owner["code"], *link["runtime_code_aliases"]):
        ds = {**snapshot, "code": code, "exchanges": [purchase]}
        (change,) = prepare_clic_foregrounds([ds], source)
        assert change.details["corrected_amount"] == expected
        assert ds["exchanges"] == [corrected]
        assert not prepare_clic_foregrounds([ds], source)
        for other in (
            [purchase, purchase],
            [{**purchase, "amount": -purchase["amount"]}],
            [{**purchase, "comment": "other"}],
        ):
            assert not prepare_clic_foregrounds([{**ds, "exchanges": other}], source)
        assert not prepare_clic_foregrounds([{**ds, "code": "other", "exchanges": [purchase]}], source)

    record = {
        "id": link["consumer_publication"],
        "background_family": "ecoinvent",
        "background_version": source.version,
        "background_system_model": "cutoff",
        "biosphere_family": "ecoinvent",
        "biosphere_version": source.version,
        "inventory_snapshot": {**snapshot, "code": owner["code"], "exchanges": [{}] * position + [purchase]},
    }
    evidence = {key: [{**review, "links": [link]}]}
    revised = audit.apply_reviewed_foreground_amounts({consumer: record}, evidence, kind=kind)
    assert revised[consumer]["inventory_snapshot"]["exchanges"][position] == corrected
    assert purchase == before


def test_reviewed_biosphere_quantity_uses_the_exact_resource_exchange():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (correction,) = [
        review for review in proof["foreground_quantity_corrections"] if review["archived_identity"][0] == "Beryllium"
    ]
    (link,) = correction["links"]
    archived = link["archived_biosphere_exchange"]
    exchanges = [{}] * link["exchange_index"] + [archived.copy()]
    owner = link["runtime_owner"]
    snapshot = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    latest = {
        link["consumer_id"]: {
            "id": link["consumer_publication"],
            "background_family": "ecoinvent",
            "background_version": owner["source_version"],
            "background_system_model": "cutoff",
            "biosphere_family": "ecoinvent",
            "biosphere_version": owner["source_version"],
            "inventory_snapshot": {**snapshot, "code": owner["code"], "exchanges": exchanges},
        }
    }

    quantity_review = {"foreground_quantity_corrections": [correction]}
    revised = audit.apply_reviewed_foreground_amounts(latest, quantity_review, kind="quantity")
    result = revised[link["consumer_id"]]["inventory_snapshot"]["exchanges"][link["exchange_index"]]
    assert result == {**archived, "amount": pytest.approx(1 / 0.87 / 4.77)}
    assert exchanges[-1] == archived

    exchanges[-1] = {**archived, "categories": ["air"]}
    with pytest.raises(ValueError, match="disagrees with publication"):
        audit.apply_reviewed_foreground_amounts(latest, quantity_review, kind="quantity")


def test_quzhou_process_co2_scales_once_on_the_oxide_basis():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (review, link)
        for review in proof["foreground_quantity_corrections"]
        for link in review["links"]
        if link["consumer_id"] == 4455
    ]
    owner = link["runtime_owner"]
    archived = link["archived_biosphere_exchange"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    dataset = {**identity, "code": owner["code"], "exchanges": [archived.copy()]}
    alias = {**dataset, "code": link["runtime_code_aliases"][0], "exchanges": [archived.copy()]}
    other = {**dataset, "code": "other-cobalt-oxide", "exchanges": [archived.copy()]}
    duplicate = {**dataset, "exchanges": [archived.copy(), archived.copy()]}
    changes = prepare_clic_foregrounds([dataset, alias, other, duplicate], source)
    assert len(changes) == 2
    assert dataset["exchanges"] == alias["exchanges"] == [{**archived, "amount": 0.6804 * 0.7342}]
    assert other["exchanges"] == [archived]
    assert duplicate["exchanges"] == [archived, archived]
    assert archived["amount"] == review["archived_amount"]
    assert not prepare_clic_foregrounds([dataset, alias], source)

    production = {**identity, "type": "production", "amount": 1}
    raw = {
        "id": link["consumer_publication"],
        "activity_code": owner["code"],
        "background_version": "3.10",
        "background_family": "ecoinvent",
        "background_system_model": "cutoff",
        "biosphere_family": "ecoinvent",
        "biosphere_version": "3.10",
        "inventory_snapshot": {**identity, "exchanges": [production] * link["exchange_index"] + [archived.copy()]},
    }
    revised = audit.apply_reviewed_foreground_amounts(
        {4455: raw}, {"foreground_quantity_corrections": [review]}, kind="quantity"
    )
    assert revised[4455]["inventory_snapshot"]["exchanges"][-1] == dataset["exchanges"][0]


@pytest.mark.parametrize("consumer, cobalt", [(4456, 0.7342), (4457, 1.0)])
def test_quzhou_cobalt_supply_changes_all_upstream_stages_together(consumer, cobalt):
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    stages = {
        link["exchange_index"]: (review, link)
        for review in proof["foreground_quantity_corrections"]
        for link in review["links"]
        if link["consumer_id"] == consumer
    }
    assert set(stages) == {2, 3, 4}
    owner = stages[2][1]["runtime_owner"]
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")

    def demand(review, link):
        return {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": review["archived_amount"],
            "database": link["archived_database"],
            "input": review["archived_input"],
        }

    step = stages[2][1]["required_companion"]
    process = demand(step, step)
    upstream = [demand(*stages[i]) for i in (2, 3, 4)]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    dataset = {**identity, "code": owner["code"], "exchanges": [process, *upstream]}
    for code in (owner["code"], *stages[2][1]["runtime_code_aliases"]):
        working = {**dataset, "code": code, "exchanges": [*reversed(upstream), process]}
        assert len(prepare_clic_foregrounds([working], source)) == 3
        ore, hydroxide, sulfate, last = working["exchanges"]
        assert last == process
        assert last["amount"] * 0.7342 == pytest.approx(cobalt)
        assert sulfate["amount"] * 0.3802 == pytest.approx(cobalt)
        assert hydroxide["amount"] * 9000 / 25714 == pytest.approx(cobalt)
        assert ore["amount"] == pytest.approx(cobalt * 5110000 / 15000 * 0.27516674417825754)
        assert [e["input"] for e in (sulfate, hydroxide, ore)] == [e["input"] for e in upstream]
        assert not prepare_clic_foregrounds([working], source)

    for i in range(4):
        for edits in ({"amount": 0.01}, {"formula": "x"}, {"input": ("clic", "other")}, {"uncertainty type": 2}):
            changed = deepcopy(dataset)
            changed["exchanges"][i].update(edits)
            assert not prepare_clic_foregrounds([changed], source)
        duplicate = {**dataset, "exchanges": [*dataset["exchanges"], dataset["exchanges"][i]]}
        assert not prepare_clic_foregrounds([duplicate], source)


def test_quzhou_crude_hydroxide_and_refinery_use_the_declared_mass_basis():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    amounts = {
        (link["consumer_id"], link["exchange_index"]): review
        for review in proof["foreground_quantity_corrections"]
        for link in review["links"]
        if link["consumer_id"] in (4451, 4452)
    }
    for i in (1, 2, 3, 4, 5, 7, 8):
        row = amounts[4451, i]
        assert row["corrected_amount"] * 25714 / 9000 == pytest.approx(row["archived_amount"])
    assert amounts[4451, 6]["corrected_amount"] * 25714 / 9000 == pytest.approx(17618 / 15000)
    for i, active in ((4, 76927 * 0.32), (5, 23598 * 0.98), (6, 42284 * 0.30)):
        row = amounts[4452, i]
        assert row["corrected_amount"] / 0.3802 == pytest.approx(active / 9000)


def test_contained_cobalt_quantity_correction_preserves_the_foreground_supplier():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        item
        for item in proof["foreground_quantity_corrections"]
        if any(link["consumer_id"] == 4449 for link in item["links"])
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    archived = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": review["archived_amount"],
        "database": link["archived_database"],
        "input": review["archived_input"],
    }
    snapshot = {**dict(zip(audit.FIELDS, owner["identity"], strict=True)), "code": owner["code"]}
    snapshot["exchanges"] = [{**snapshot, "type": "production", "amount": 1}, archived]
    runtime = {**snapshot, "exchanges": list(snapshot["exchanges"])}
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    assert len(prepare_clic_foregrounds([runtime], source)) == 1
    assert prepare_clic_foregrounds([runtime], source) == ()
    corrected = runtime["exchanges"][1]
    assert corrected["amount"] == pytest.approx(1 / 0.205)
    assert corrected["input"] == archived["input"]
    assert snapshot["exchanges"][1]["amount"] == 2.630194634402946
    latest = {
        4449: {
            "id": link["consumer_publication"],
            "inventory_snapshot": snapshot,
            "background_family": "ecoinvent",
            "background_version": "3.10",
            "background_system_model": "cutoff",
            "biosphere_family": "ecoinvent",
            "biosphere_version": "3.10",
        }
    }
    evidence = {"foreground_quantity_corrections": [review]}
    audited = audit.apply_reviewed_foreground_amounts(latest, evidence, kind="quantity")
    assert audited[4449]["inventory_snapshot"] == runtime

    snapshot["exchanges"][1] = {**archived, "input": ["clic-28271e41d145", "another-cobalt-supplier"]}
    with pytest.raises(ValueError, match="Invalid foreground quantity correction"):
        audit.apply_reviewed_foreground_amounts(latest, evidence, kind="quantity")


def test_corn_ethanol_urea_correction_is_shared_with_runtime():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        review
        for review in proof["background_supplier_corrections"]
        if any(link["consumer_id"] == 1580 and link["exchange_index"] == 14 for link in review["links"])
    ]
    (link,) = review["links"]
    scope = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, scope["identity"], strict=True))
    urea = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "amount": 0.007565844,
        "type": "technosphere",
        "database": link["archived_database"],
        "comment": link["archived_comment"],
    }
    source = audit.TechnosphereProfile("ecoinvent", "3.8", "cutoff")
    for code in (scope["code"], *link["runtime_code_aliases"]):
        dataset = {**identity, "code": code, "exchanges": [urea]}
        (change,) = prepare_clic_foregrounds([dataset], source)
        (corrected,) = dataset["exchanges"]
        assert corrected["amount"] == change.details["corrected_amount"] == urea["amount"] / 10
        assert audit._identity(corrected) == audit._identity(urea)
        assert not prepare_clic_foregrounds([dataset], source)
    assert urea["amount"] == 0.007565844


def test_ronnskar_active_reagents_only_correct_the_reviewed_five_doses_per_inventory():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    expected = {
        0.50: "sodium hydroxide",
        0.99: "sodium hydroxide",
        0.25: "ammonia",
        0.65: "nitric acid",
        0.37: "hydrochloric acid",
    }
    scopes = {}
    for review in proof["background_supplier_corrections"]:
        if not review["basis"].startswith("The primary Rönnskär inventory specifies "):
            continue
        (link,) = review["links"]
        scope = link["runtime_owner"]
        identity = dict(zip(audit.FIELDS, scope["identity"], strict=True))
        row = scopes.setdefault(link["consumer_id"], ({**identity, "code": scope["code"], "exchanges": []}, []))
        assert link["supplier_identity"] == review["archived_identity"]
        amount = review["archived_amount"]
        demand = dict(zip(audit.FIELDS, review["archived_identity"], strict=True))
        row[0]["exchanges"].append(
            {**demand, "amount": amount, "loc": amount, "type": "technosphere", "database": link["archived_database"]}
        )
        row[1].append(review["corrected_amount"] / amount)
    assert set(scopes) == {4505, 4632, 4923, 4944, 4959, 5032}
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    for dataset, factors in scopes.values():
        assert {round(factor, 2) for factor in factors} == set(expected)
        before = deepcopy(dataset)
        assert len(prepare_clic_foregrounds([dataset], source)) == 5
        for old, new, factor in zip(before["exchanges"], dataset["exchanges"], factors, strict=True):
            assert expected[round(factor, 2)] in old["name"]
            assert audit._identity(old) == audit._identity(new)
            assert new["amount"] == pytest.approx(old["amount"] * factor)
            assert new["loc"] == pytest.approx(old["loc"] * factor)
        assert not prepare_clic_foregrounds([dataset], source)
        assert not prepare_clic_foregrounds([{**before, "code": "unreviewed-inventory"}], source)


def test_european_remelter_scrap_uses_native_recycling_handoff():
    rule_id = "bp-327d0c866d27be98"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    (scope,) = decision["native_alternative"]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    waste = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        **scope["exchange_match"],
        "type": "technosphere",
    }
    activity = {
        **identity,
        "code": next(iter(scope["runtime_foreground_codes"])),
        "exchanges": [{**identity, "type": "production", "amount": 1}, waste],
    }
    generic_purchase = independent_buyer(activity, "another-remelter")
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    original = audit.document([activity, generic_purchase], context)
    result = audit.execute_background_migration(original, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY)
    assert result.succeeded, result.report.to_json()
    assert [
        (dataset["exchanges"][1]["name"], dataset["exchanges"][1]["amount"]) for dataset in result.value.data
    ] == [("Recycling steel and iron", 0.0002), ("Iron scrap, at plant", 0.0002)]
    assert original.data[0]["exchanges"][1]["name"] == waste["name"]

    changed = {**activity, "exchanges": [activity["exchanges"][0], {**waste, "amount": 0.0003}]}
    changed_result = audit.execute_background_migration(
        audit.document([changed], context), audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
    )
    assert not changed_result.succeeded
    assert any(
        issue.code == "migration.uvek_supplier_quality_blocked"
        and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in changed_result.report.issues
    )


def test_other_aluminium_waste_handoff_requires_the_exact_exchange():
    recipe_id = "clic-primary-aluminium-other-recycling-handoff"
    decision = audit.load_uvek_quality_review()["decisions"]["bp-0930282b4ba7e381"]
    scope = next(item for item in decision["recipe_alternative"] if item["recipe_id"] == recipe_id)
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    waste = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        **scope["exchange_match"],
        "type": "technosphere",
    }
    production = {**identity, "type": "production", "amount": 1}
    activity = {
        **identity,
        "code": next(iter(scope["runtime_foreground_codes"])),
        "exchanges": [production, waste],
    }
    other_activity = independent_buyer(activity, "unreviewed-landfill")
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    result = audit.execute_background_migration(
        audit.document([activity, other_activity], source), audit.TARGET, provider, audit.POLICY
    )
    assert result.succeeded, result.report.to_json()
    recovered, disposed, *helpers = result.value.data
    recipe_ids = {helper["brightpath_conversion"]["recipe_id"]: helper for helper in helpers}
    handoff = recipe_ids[recipe_id]
    landfill = recipe_ids["clic-inert-mineral-waste-collection-and-landfill"]
    assert [(edge["type"], edge["amount"]) for edge in handoff["exchanges"]] == [("production", 1)]
    assert recovered["exchanges"][1]["name"] == handoff["name"]
    assert disposed["exchanges"][1]["name"] == landfill["name"]
    assert recovered["exchanges"][1]["amount"] == disposed["exchanges"][1]["amount"] == -waste["amount"]

    changed = {**activity, "exchanges": [production, {**waste, "amount": waste["amount"] * 2}]}
    result = audit.execute_background_migration(
        audit.document([changed], source), audit.TARGET, provider, audit.POLICY
    )
    assert not result.succeeded
    assert any(
        issue.code == "migration.uvek_supplier_quality_blocked"
        and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in result.report.issues
    )


def test_ronnskar_scrap_uses_native_handoff_only_for_reviewed_amounts():
    rule_id = "bp-d070e1c44bc20c4a"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["confidence"] == "medium" and decision["alternatives_only"]
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    activities = []
    amounts = []
    for scope in decision["native_alternative"]:
        (owner,) = scope["foregrounds"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        waste = {**source, **scope["exchange_match"], "type": "technosphere"}
        amounts.append(waste["amount"])
        activities.append(
            {
                **identity,
                "code": next(iter(scope.get("runtime_foreground_codes", {})), owner["code"]),
                "exchanges": [{**identity, "type": "production", "amount": 1}, waste],
            }
        )
    assert len(activities) == 6
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(
        audit.document(activities, context), audit.TARGET, provider, audit.POLICY
    )
    assert result.succeeded, result.report.to_json()
    assert [(d["exchanges"][1]["name"], d["exchanges"][1]["amount"]) for d in result.value.data] == [
        ("Recycling steel and iron", amount) for amount in amounts
    ]

    generic = {**activities[0], "code": "unreviewed-scrap-user"}
    blocked = audit.execute_background_migration(
        audit.document([generic], context), audit.TARGET, provider, audit.POLICY
    )
    assert not blocked.succeeded
    assert any(
        issue.code == "migration.uvek_supplier_quality_blocked"
        and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in blocked.report.issues
    )


def test_ronnskar_lamp_waste_shares_one_scoped_treatment():
    rule_id = "bp-73707a7263a8eea4"
    recipe_id = "clic-treated-fluorescent-lamps-with-underground-residue"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    source_identity = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source_identity])[
        source_identity
    ]
    scopes = audit.reviewed_recipe_alternatives(decision)
    assert decision["confidence"] == "medium" and len(scopes) == 6
    activities = []
    for scope in scopes:
        (owner,) = scope["foregrounds"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        waste = {
            **dict(zip(audit.FIELDS, source_identity, strict=True)),
            **scope["exchange_match"],
            "type": "technosphere",
        }
        activity = {
            **identity,
            "code": next(iter(scope.get("runtime_foreground_codes", {})), owner["code"]),
            "exchanges": [{**identity, "type": "production", "amount": 1}, waste],
        }
        wrong_amount = {**waste, "amount": waste["amount"] / 2}
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=activity, exchange=wrong_amount
        ) == ("outside_foreground_scope", rule_id)
        activities.append(activity)
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    original = audit.document(activities, context)
    result = audit.execute_background_migration(original, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY)
    assert result.succeeded, result.report.to_json()
    (helper,) = [activity for activity in result.value.data if activity.get("brightpath_conversion")]
    assert helper["brightpath_conversion"]["recipe_id"] == recipe_id
    disposals = {
        exchange["name"]: exchange["amount"]
        for exchange in helper["exchanges"]
        if exchange["type"] == "technosphere" and exchange["name"].startswith("Disposal")
    }
    assert disposals == {"Disposal, hazardous waste, 0% water, to underground deposit": 0.02}
    assert audit.generated_helper_provenance(result, audit.reviewed_helper_provenance(resource)) == {
        recipe_id: "uvek_or_public"
    }
    converted = {activity["code"]: activity for activity in result.value.data}
    for activity in activities:
        (waste,) = [exchange for exchange in converted[activity["code"]]["exchanges"] if exchange["type"] == "technosphere"]
        assert waste["amount"] == -activity["exchanges"][1]["amount"]
        assert waste["input"][1] == helper["code"]
    assert original.data == activities


def test_kaldo_slag_outputs_share_one_scoped_receiving_service():
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    rule_id = "bp-106b9cc9c9a18c7a"
    decision = decisions[rule_id]
    scopes = audit.reviewed_recipe_alternatives(decision)
    assert decision["confidence"] == "medium" and len(scopes) == 4
    source_identity = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source_identity])[
        source_identity
    ]
    activities = []
    for scope in scopes:
        (owner,) = scope["foregrounds"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        waste = {
            **dict(zip(audit.FIELDS, source_identity, strict=True)),
            **scope["exchange_match"],
            "type": "technosphere",
        }
        activity = {
            **identity,
            "code": next(iter(scope["runtime_foreground_codes"])),
            "exchanges": [{**identity, "type": "production", "amount": 1}, waste],
        }
        wrong_amount = {**waste, "amount": waste["amount"] / 2}
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=activity, exchange=wrong_amount
        ) == ("outside_foreground_scope", rule_id)
        activities.append(activity)

    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    original = audit.document(activities, context)
    result = audit.execute_background_migration(original, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY)
    assert result.succeeded, result.report.to_json()
    (helper,) = [activity for activity in result.value.data if activity.get("brightpath_conversion")]
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-kaldo-slag-recovery-receipt"
    (fuel,) = [exchange for exchange in helper["exchanges"] if exchange["type"] == "technosphere"]
    assert fuel["name"] == "Diesel, burned in building machine, with particle filter"
    assert fuel["amount"] == 35.8 / 16200
    converted = {activity["code"]: activity for activity in result.value.data}
    for activity in activities:
        waste = converted[activity["code"]]["exchanges"][1]
        assert waste["amount"] == -activity["exchanges"][1]["amount"]
        assert waste["input"][1] == helper["code"]
    assert original.data == activities


def test_ronnskar_waste_routes_restore_incineration_before_the_version_split():
    from brightpath.background.clic_preparation import reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    reviews = [
        review
        for review in proof["background_supplier_corrections"]
        if review.get("restore_treatment_route")
        and review["links"][0]["consumer_id"] in {4505, 4632, 4923, 4944, 4959, 5032}
    ]
    assert len(reviews) == 18
    decision = audit.load_uvek_quality_review()["decisions"]["bp-a620a2435d938894"]
    approvals = audit.reviewed_native_alternatives(decision)
    assert decision["confidence"] == "medium" and decision["alternatives_only"] and len(approvals) == 12
    for review in reviews:
        (link,) = review["links"]
        owner = link["runtime_owner"]
        demand = {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "database": link["archived_database"],
            "amount": review["archived_amount"],
        }
        dataset = {
            **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
            "code": owner["code"],
            "exchanges": [demand],
        }
        source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
        replacement, *_ = reviewed_exchange_edits(dataset, source)[0]
        assert replacement["amount"] == demand["amount"] < 0
        assert audit._identity(replacement) == tuple(link["supplier_identity"])
        if replacement["reference product"] == "municipal solid waste":
            assert replacement["location"] == "SE"
            assert any(
                owner["code"] in {scope["code"] for scope in approval["foregrounds"]}
                and approval["exchange_match"]["amount"] == demand["amount"]
                for approval in approvals
            )
        else:
            assert replacement["name"] == "treatment of waste emulsion paint, municipal incineration"


def test_reviewed_biosphere_name_preserves_unqualified_emission_and_requires_pinned_exchange():
    archive = {
        "name": "Copper",
        "categories": ["air"],
        "unit": "kilogram",
        "type": "biosphere",
        "amount": 0.25,
        "uncertainty type": 3,
        "loc": 0.25,
        "scale": 0.01,
    }
    publication = {
        "id": 20,
        "background_family": "ecoinvent",
        "background_version": "3.12",
        "background_system_model": "cutoff",
        "biosphere_family": "ecoinvent",
        "biosphere_version": "3.12",
        "inventory_snapshot": {"exchanges": [archive, {**archive, "amount": 1}]},
    }
    profile = audit.source_context(publication).biosphere
    catalog = BiosphereCatalog(
        profile, frozenset({("Copper", ("air",), "kilogram"), ("Copper ion", ("air",), "kilogram")})
    )
    provider = SimpleNamespace(load_biosphere=lambda requested: {profile: catalog}[requested])
    review = {
        "consumer_id": 1,
        "consumer_publication": 20,
        "exchange_index": 0,
        "archived_exchange": dict(archive),
        "corrected_name": "Copper ion",
    }
    proof = {"foreground_biosphere_name_corrections": [review]}
    revised = audit.apply_reviewed_foreground_biosphere_names({1: publication}, proof, provider)
    assert revised[1]["inventory_snapshot"]["exchanges"] == [
        {**archive, "name": "Copper ion"},
        {**archive, "amount": 1},
    ]
    assert publication["inventory_snapshot"]["exchanges"][0]["name"] == "Copper"
    assert revised[1]["reviewed_foreground_biosphere_name_corrections"] == [review]
    for changes in ({"consumer_publication": 21}, {"exchange_index": 1}, {"corrected_name": "Copper(II) oxide"}):
        with pytest.raises(ValueError, match="Invalid biosphere name correction"):
            audit.apply_reviewed_foreground_biosphere_names(
                {1: publication}, {"foreground_biosphere_name_corrections": [{**review, **changes}]}, provider
            )
    archive["input"] = ["biosphere", "explicit-metal-id"]
    review["archived_exchange"] = dict(archive)
    with pytest.raises(ValueError, match="Invalid biosphere name correction"):
        audit.apply_reviewed_foreground_biosphere_names({1: publication}, proof, provider)


def test_qinghai_metabisulfite_reuses_clic_supplier_at_measured_gold_yield():
    from brightpath.background.clic_preparation import reviewed_clic_market_links

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (link,) = [
        link
        for review in proof["foreground_supplier_corrections"]
        for link in review["links"]
        if link["consumer_id"] == 4521
    ]
    assert (link["consumer_publication"], link["exchange_index"], link["supplier_id"]) == (6722, 4, 1819)
    assert link["archived_identity"][1] == "sodium sulfite"
    assert link["supplier_identity"] == ["disodium disulphite", "disodium disulphite", "GLO", "kilogram"]
    kilograms_gold_per_tonne_ore = 1.73 / 1000
    assert link["archived_amount"] == pytest.approx(0.18 / kilograms_gold_per_tonne_ore)
    (runtime,) = [entry for entry in reviewed_clic_market_links() if entry["consumer_id"] == 4521]
    assert runtime == {**link, "use_published_producer": True}
    assert audit.matches_reviewed_clic_producer(tuple(link["archived_identity"]), tuple(link["supplier_identity"]))
    assert not any(entry["consumer_id"] in {3849, 3852} for entry in reviewed_clic_market_links())


def test_qinghai_gold_credits_only_the_active_acid_and_transports_the_full_solution():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (entry, link)
        for entry in proof["foreground_quantity_corrections"]
        for link in entry["links"]
        if (link["consumer_id"], link["exchange_index"]) == (4521, 15)
    ]
    rule_id = "bp-7532c17fac15ff33"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    source = tuple(review["archived_identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    owner = link["runtime_owner"]
    (approval,) = [
        entry
        for entry in audit.reviewed_recipe_alternatives(decisions[rule_id])
        if entry["foregrounds"][0]["code"] == owner["code"]
    ]
    assert approval["recipe_id"] == "clic-delivered-european-sulfuric-acid"
    amounts = {row["name"]: row["amount"] for row in resource["recipes"][approval["recipe_id"]]["inputs"]}
    acid_per_tonne = review["corrected_amount"] * 0.00173
    assert acid_per_tonne * amounts["Sulphuric acid, liquid, at plant"] == pytest.approx(-44.982)
    assert acid_per_tonne * amounts["Transport, freight, rail"] == pytest.approx(-45.9 * 600 / 1000)
    credit = {
        **dict(zip(audit.FIELDS, source, strict=True)),
        "type": "technosphere",
        "amount": review["corrected_amount"],
        "comment": link["archived_comment"],
    }
    for code in (owner["code"], *link["runtime_code_aliases"]):
        for change in ({}, {"amount": review["archived_amount"]}, {"amount": -credit["amount"]}, {"comment": ""}):
            exchange = {**credit, **change}
            dataset = {**dict(zip(audit.FIELDS, owner["identity"], strict=True)), "code": code, "exchanges": [exchange]}
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=dataset, exchange=exchange
            ) == (audit.OUTSIDE_FOREGROUND_SCOPE if change else "keep", rule_id)


def test_xinjiang_p204_reuses_only_the_exact_published_producer_link():
    from brightpath.background.clic_preparation import reviewed_clic_market_links

    (link,) = [entry for entry in reviewed_clic_market_links() if entry["consumer_id"] == 4447]
    assert (link["consumer_publication"], link["exchange_index"], link["supplier_publication"]) == (6648, 27, 7029)
    assert link["archived_amount"] == 0.6 / 1000
    assert link["supplier_identity"] == ["p204 extractant production", "extractant, P204", "CN", "kilogram"]
    assert link["use_published_producer"] is True
    assert audit.matches_reviewed_clic_producer(tuple(link["archived_identity"]), tuple(link["supplier_identity"]))


def test_tongxiang_keeps_published_producers_separate_from_the_uvek_p507_recipe():
    from brightpath.background.clic_preparation import reviewed_clic_market_links

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    links = {entry["exchange_index"]: entry for entry in reviewed_clic_market_links() if entry["consumer_id"] == 4452}
    assert {
        index: (entry["consumer_publication"], entry["supplier_id"], entry["archived_amount"])
        for index, entry in links.items()
    } == {10: (6653, 4828, 0.001563044444444445), 12: (6653, 1819, 0.030416)}
    for link in links.values():
        assert link["use_published_producer"] is True
        assert audit.matches_reviewed_clic_producer(tuple(link["archived_identity"]), tuple(link["supplier_identity"]))
    (extractant,) = [
        entry
        for review in proof["reviewed_supplier_intent_notes"]
        for entry in review["links"]
        if entry["consumer_id"] == 4452 and entry["exchange_index"] == 11
    ]
    assert extractant["consumer_publication"] == 6653
    assert extractant["archived_amount"] == 0.001732022222222222
    assert "row 53" in extractant["archived_comment"]
    assert all(
        entry["consumer_id"] != 4452 for review in proof["open_supplier_intent_reviews"] for entry in review["links"]
    )


@pytest.mark.parametrize(
    "rule_id, row, amount, target",
    [
        ("bp-12e7a5399b37ae6a", 128, -0.001578466395281216, "Secondary sulphur, at refinery"),
        ("bp-733eb97224a9112c", 129, -0.01168618980366093, "Benzene, at plant"),
    ],
)
def test_chinese_coke_credit_keeps_only_the_exact_avoided_product(rule_id, row, amount, target):
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    (entry,) = [a for a in decision["native_alternative"] if a["foregrounds"][0]["code"] == "rawclic-reviewed-0267"]
    assert entry["target_witness"]["identity"] == [target, target, "RER", "kilogram"]
    assert entry["exchange_match"]["amount"] == amount
    assert f"row {row}." in entry["exchange_match"]["comment"]
    demand = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", **entry["exchange_match"]}
    owner = dict(zip(audit.FIELDS, entry["foregrounds"][0]["identity"], strict=True))
    for code in ("rawclic-reviewed-0267", "clic-bd10a48da9344c8980f5d669b72b9411"):
        for edit in ({}, {"amount": -amount}, {"amount": amount / 2}, {"comment": "Different product grade"}):
            exchange = {**demand, **edit}
            activity = {**owner, "code": code, "exchanges": [exchange]}
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=activity, exchange=exchange
            ) == (audit.OUTSIDE_FOREGROUND_SCOPE if edit else "keep", rule_id)


@pytest.mark.parametrize(
    "rule_id, code, alias, amount",
    [
        ("bp-abc1d07ff55a5bbe", "b8df2b3900d96bee949de10df714ac35", "clic-f5402883d27546368e60e2f2693971df", -0.00082),
        ("bp-3c10f9aaee8ffe42", "rawclic-reviewed-0265", "clic-bc9c64023e5c40518c0c23fdc9dc55e2", -0.00112),
        (
            "bp-3c10f9aaee8ffe42",
            "rawclic-reviewed-0266",
            "clic-b584d970db4547f1b36f59a4c42eb85a",
            -5.258024919708765e-5,
        ),
        ("bp-3c10f9aaee8ffe42", "rawclic-reviewed-0197", "clic-68add5a4e72d499f94a86c1c2809416d", -16.70520231213873),
    ],
)
def test_only_the_reviewed_water_volume_uses_class_three_for_both_codes(rule_id, code, alias, amount):
    from brightpath.background.uvek_quality import native_alternative_factor

    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    (entry,) = [a for a in decision["native_alternative"] if a["foregrounds"][0]["code"] == code]
    assert entry["exchange_match"] == {"amount": amount, "comment": None}
    service = "Treatment, sewage, to wastewater treatment, class 3"
    assert entry["target_witness"]["identity"] == [service, service, "CH", "cubic meter"]
    assert native_alternative_factor(entry, candidates[0][1], -1) == -1
    demand = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", "amount": amount}
    owner = dict(zip(audit.FIELDS, entry["foregrounds"][0]["identity"], strict=True))
    for activity_code in (code, alias):
        for edit in ({}, {"amount": -amount}, {"amount": amount / 2}, {"comment": "Different stream"}):
            exchange = {**demand, **edit}
            activity = {**owner, "code": activity_code, "exchanges": [exchange]}
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=activity, exchange=exchange
            ) == (audit.OUTSIDE_FOREGROUND_SCOPE if edit else "keep", rule_id)


def test_clic_andrae_keeps_the_reviewed_purchases_and_only_the_exact_market_credits():
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    index = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)
    acid, cyanide = "bp-7532c17fac15ff33", "bp-ba1de44d9cf37e65"
    source = tuple(decisions[acid]["witnesses"]["source"]["identity"])
    cyanide_source = tuple(decisions[cyanide]["witnesses"]["source"]["identity"])
    dose_by_owner = {
        "rawclic-reviewed-0219": (-30.28878611283515, 0.6656876068754984, 18.97209679595171),
        "rawclic-reviewed-0221": (-377.2229772294493, 0.6656876068754984, 46.59813248128488),
        "rawclic-reviewed-0618": (-0.3930637102778176, 0.008638762863248748, 0.2462047416025893),
    }
    alternatives = audit.reviewed_recipe_alternatives(decisions[acid])
    notes = json.loads(audit.FOREGROUND_RENAMES.read_bytes())["reviewed_supplier_intent_notes"]
    assert decisions[acid]["confidence"] == decisions[cyanide]["confidence"] == "medium"
    for code, (credit_amount, acid_amount, cyanide_amount) in dose_by_owner.items():
        reviews = [item for item in alternatives if any(owner["code"] == code for owner in item["foregrounds"])]
        assert len(reviews) == 2
        assert {item["recipe_id"] for item in reviews} == {"clic-delivered-european-sulfuric-acid"}
        (scope,) = reviews[0]["foregrounds"]
        assert reviews[1]["foregrounds"] == [scope]
        base = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere"}
        credit, purchase = sorted(({**base, **item["exchange_match"]} for item in reviews), key=lambda e: e["amount"])
        assert (credit["amount"], purchase["amount"]) == (credit_amount, acid_amount)
        (note,) = [
            item
            for item in notes
            if tuple(item["archived_identity"]) == source and item.get("archived_amount") == credit_amount
        ]
        (link,) = note["links"]
        assert link["runtime_owner"]["code"] == code and link["exchange_index"] == 1
        assert link["archived_comment"] == credit["comment"]
        reagent = {
            **dict(zip(audit.FIELDS, cyanide_source, strict=True)),
            "type": "technosphere",
            "amount": cyanide_amount,
        }
        owner = {
            **dict(zip(audit.FIELDS, scope["identity"], strict=True)),
            "code": scope["code"],
            "exchanges": [purchase, credit, reagent],
        }
        for demand, candidates, expected in (
            (purchase, index[source], ("keep", acid)),
            (credit, index[source], ("keep", acid)),
            (reagent, index[cyanide_source], ("keep", cyanide)),
        ):
            result = audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=owner, exchange=demand
            )
            assert result == expected
        for other in (
            {**purchase, "amount": -acid_amount},
            {**credit, "amount": -credit_amount},
            {**credit, "amount": credit_amount * 1.000001},
            {**credit, "comment": purchase["comment"]},
        ):
            assert audit.screen_uvek_supplier(
                resource, index[source], decisions, set(), foreground={**owner, "exchanges": [other]}, exchange=other
            ) == ("outside_foreground_scope", acid)
        for changed in ({**owner, "code": "unreviewed"}, {**owner, "exchanges": [credit, credit, purchase]}):
            assert audit.screen_uvek_supplier(
                resource, index[source], decisions, set(), foreground=changed, exchange=credit
            ) == ("outside_foreground_scope", acid)
        assert audit.screen_uvek_supplier(
            resource,
            index[cyanide_source],
            decisions,
            set(),
            foreground={**owner, "code": "unreviewed"},
            exchange=reagent,
        ) == ("outside_foreground_scope", cyanide)


def test_clic_cyanide_approvals_only_cover_verified_purchases():
    rule_id = "bp-ba1de44d9cf37e65"
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    resource = audit.load_uvek_technosphere_resource()
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    assert decision["confidence"] == "medium"
    approvals = audit.reviewed_native_alternatives(decision)
    assert sorted(review["foregrounds"][0]["code"] for review in approvals) == [
        "b75c68f56d28513588b9a6ff88d2ae51",
        "rawclic-reviewed-0177",
        "rawclic-reviewed-0197",
        "rawclic-reviewed-0211",
        "rawclic-reviewed-0211",
        "rawclic-reviewed-0215",
        "rawclic-reviewed-0662",
    ]

    for review in approvals:
        assert review["target_witness"] == decision["witnesses"]["target"]
        (scope,) = review["foregrounds"]
        purchase = {**dict(zip(audit.FIELDS, source, strict=True)), **review["exchange_match"], "type": "technosphere"}
        assert purchase["amount"] > 0
        credit = {**purchase, "amount": -purchase["amount"]}
        different_purchase = {**purchase, "amount": 2 * purchase["amount"]}
        owner = {**dict(zip(audit.FIELDS, scope["identity"], strict=True)), "code": scope["code"]}
        for foreground, exchange, outcome in (
            ({**owner, "exchanges": [purchase, credit]}, purchase, "keep"),
            ({**owner, "exchanges": [purchase, credit]}, credit, "outside_foreground_scope"),
            ({**owner, "exchanges": [different_purchase]}, different_purchase, "outside_foreground_scope"),
            ({**owner, "exchanges": [purchase, purchase]}, purchase, "outside_foreground_scope"),
            ({**owner, "code": "unreviewed", "exchanges": [purchase]}, purchase, "outside_foreground_scope"),
        ):
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=foreground, exchange=exchange
            ) == (outcome, rule_id)


def test_clic_andrae_scopes_keep_mercury_quicklime_and_the_authored_iron_proxy():
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    index = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)
    mercury, iron, lime = "bp-d1a5414553397565", "bp-2f63c1e3aad0336e", "bp-aaad45c466e08242"
    amounts = {
        "rawclic-reviewed-0219": (1.298090833407222e-08, 86.5393888938148, 63.24032265317236),
        "rawclic-reviewed-0221": (1.065100171000798e-08, 215.2389928897444, 157.5460669605347),
        "rawclic-reviewed-0618": (1.684558758333506e-10, 1.123039172222337, 0.8206824720086312),
    }
    decision = decisions[mercury]
    scoped = {owner["code"]: owner for owner in decision["foregrounds"] if owner["code"] in amounts}
    assert scoped.keys() == amounts.keys() and decision["confidence"] == "medium"
    assert decision["witnesses"]["target"]["identity"][0] == "Mercury, liquid, at plant"
    lime_decision = decisions[lime]
    lime_reviews = {
        review["foregrounds"][0]["code"]: review
        for review in audit.reviewed_native_alternatives(lime_decision)
        if review["foregrounds"][0]["code"] in amounts
    }
    assert lime_reviews.keys() == amounts.keys() and lime_decision["confidence"] == "medium"
    for code, scope in scoped.items():
        owner = {**dict(zip(audit.FIELDS, scope["identity"], strict=True)), "code": code}
        for rule_id, amount in zip((mercury, iron, lime), amounts[code], strict=True):
            source = tuple(decisions[rule_id]["witnesses"]["source"]["identity"])
            demand = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", "amount": amount}
            result = audit.screen_uvek_supplier(
                resource, index[source], decisions, set(), foreground={**owner, "exchanges": [demand]}, exchange=demand
            )
            assert result == ("keep", rule_id)
            if rule_id == iron:
                for changed in (
                    {**demand, "amount": -amount},
                    {**demand, "amount": amount * 1.000001},
                    {**demand, "comment": "steel grinding media"},
                ):
                    assert audit.screen_uvek_supplier(
                        resource,
                        index[source],
                        decisions,
                        set(),
                        foreground={**owner, "exchanges": [changed]},
                        exchange=changed,
                    ) == ("outside_foreground_scope", iron)
        assert lime_reviews[code]["target_witness"]["identity"] == [
            "Quicklime, milled, loose, at plant",
            "Quicklime, milled, loose, at plant",
            "CH",
            "kilogram",
        ]
        for invalid in ({**demand, "amount": -amount}, {**demand, "amount": amount * 2}):
            assert audit.screen_uvek_supplier(
                resource, index[source], decisions, set(), foreground={**owner, "exchanges": [invalid]}, exchange=invalid
            ) == ("outside_foreground_scope", lime)


def test_cobalt_collectors_require_both_equal_purchases_and_exclude_freight():
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers, reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    paired = {
        link["exchange_index"]: (review, link)
        for review in proof["background_supplier_combinations"]
        for link in review["links"]
        if link["consumer_id"] == 4447 and link.get("correction_group") == [13, 14]
    }
    owner = paired[13][1]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    left, right = [
        {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": 0.00257,
            "database": "ecoinvent-3.10-cutoff",
            "comment": link["archived_comment"],
        }
        for review, link in (paired[13], paired[14])
    ]
    production = {**identity, "type": "production", "amount": 1}
    for code in (owner["code"], *paired[13][1]["runtime_code_aliases"]):
        # Row order cannot identify the reagent. The pair fixes both purchased masses.
        dataset = {**identity, "code": code, "exchanges": [production, right, left]}
        original = audit.document([dataset], context)
        result = audit.execute_background_migration(
            original, audit.TARGET, audit.PackageCatalogProvider(), audit.SCREEN
        )
        assert result.succeeded, result.report.to_json()
        assert dataset["exchanges"] == [production, right, left]
        assert left["amount"] == right["amount"] == 0.00257
        converted, *helpers = result.value.data
        (purchase,) = [e for e in converted["exchanges"] if e["type"] == "technosphere"]
        (basket,) = [h for h in helpers if h["code"] == purchase["input"][1]]
        assert purchase["amount"] == 0.00514
        assert basket["brightpath_conversion"]["recipe_id"] == "clic-cobalt-collector-pair"
        assert not any("Transport" in e["name"] for e in basket["exchanges"])
        assert {h["brightpath_conversion"]["recipe_id"] for h in helpers} == {
            "clic-cobalt-collector-pair",
            "clic-caustic-soda-96-percent-flakes",
        }
    for links in (
        [left],
        [right],
        [left, right, right.copy()],
        [left, {**right, "amount": -0.00257}],
        [left, {**right, "amount": 0.00101}],
        [{**left, "comment": "another purchase"}, right],
        [left, {**right, "formula": "x"}],
    ):
        altered = {**dataset, "exchanges": [production, *links]}
        assert not reviewed_exchange_edits(altered, source)
        assert reviewed_clic_exchange_blockers([altered], source)
    assert not reviewed_exchange_edits({**dataset, "code": "another-consumer"}, source)


def test_cobalt_wastewater_and_hydrosulfide_are_scoped_to_the_exact_purchases():
    resource = audit.load_uvek_technosphere_resource()
    reviews = audit.load_uvek_quality_review()["decisions"]
    (native,) = [
        a
        for a in reviews["bp-3c10f9aaee8ffe42"]["native_alternative"]
        if a.get("exchange_match", {}).get("amount") == -0.01494
    ]
    (owner,) = native["foregrounds"]
    assert owner["code"] == "rawclic-reviewed-0123"
    assert native["target_witness"]["identity"][0] == "Treatment, sewage, to wastewater treatment, class 2"
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    for rule_id, amount in (("bp-0855fe43ba88e1af", 0.00735), ("bp-3c10f9aaee8ffe42", -0.01494)):
        decision = reviews[rule_id]
        source = tuple(decision["witnesses"]["source"]["identity"])
        candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
        purchase = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", "amount": amount}
        for code in (owner["code"], *native["runtime_foreground_codes"]):
            for item, count, status in (
                (purchase, 1, "keep"),
                (purchase, 2, audit.OUTSIDE_FOREGROUND_SCOPE),
                ({**purchase, "amount": -amount}, 1, audit.OUTSIDE_FOREGROUND_SCOPE),
                ({**purchase, "amount": 2 * amount}, 1, audit.OUTSIDE_FOREGROUND_SCOPE),
                ({**purchase, "comment": "different process"}, 1, audit.OUTSIDE_FOREGROUND_SCOPE),
            ):
                foreground = {**identity, "code": code, "exchanges": [item] * count}
                assert audit.screen_uvek_supplier(
                    resource, candidates, {rule_id: decision}, set(), foreground=foreground, exchange=item
                ) == (status, rule_id)


def test_cobalt_n902_and_p507_require_distinct_reviewed_purchases():
    from brightpath.background.uvek_quality import recipe_alternative_for_owner

    resource = audit.load_uvek_technosphere_resource()
    rule_id = "bp-1d21220403ae07ee"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    assert decision["confidence"] == "medium"
    (n902,) = [a for a in audit.reviewed_recipe_alternatives(decision) if a["recipe_id"] == "clic-cobalt-n902"]
    (scope,) = n902["foregrounds"]
    assert scope["code"] == "rawclic-reviewed-0123"
    dose = {**dict(zip(audit.FIELDS, source, strict=True)), **n902["exchange_match"], "type": "technosphere"}
    assert dose["amount"] == 0.00101 and dose["comment"].endswith("PR1_CoSO4_CN_Xinjiang / row 35.")
    other = {**dose, "amount": 0.0012, "comment": dose["comment"].replace("row 35.", "row 37.")}

    for code in (scope["code"], *n902["runtime_foreground_codes"]):
        owner = {**scope, "code": code}
        for exchange, expected in ((dose, "clic-cobalt-n902"), (other, "clic-p507-commercial-cn")):
            match = recipe_alternative_for_owner(decision, owner, exchange=exchange, exchanges=[dose, other])
            assert match["recipe_id"] == expected
        for changed in (
            {**dose, "amount": other["amount"]},
            {**dose, "comment": other["comment"]},
            {**dose, "amount": -0.00101},
        ):
            assert recipe_alternative_for_owner(decision, owner, exchange=changed, exchanges=[changed]) is None
        assert recipe_alternative_for_owner(decision, owner, exchange=dose, exchanges=[dose, dose]) is None
    inputs = resource["recipes"]["clic-cobalt-n902"]["inputs"]
    amounts = {item["name"]: item["amount"] for item in inputs}
    assert amounts["Magnesium, at plant"] == pytest.approx(0.02987, abs=1e-5)
    assert amounts["Kerosene, at refinery"] == pytest.approx(0.1163, abs=1e-4)
    assert not any("Transport" in name for name in amounts)


def test_cobalt_aerofloat_only_replaces_the_exact_positive_collector_purchase():
    resource = audit.load_uvek_technosphere_resource()
    rule_id = "bp-336a5547b52f008b"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    (approval,) = [
        item for item in audit.reviewed_recipe_alternatives(decision) if item["recipe_id"] == "clic-cobalt-aerofloat"
    ]
    (scope,) = approval["foregrounds"]
    recipe = resource["recipes"][approval["recipe_id"]]
    assert recipe["reference product"] == "ammonium dibutyl dithiophosphate powder"
    amounts = {item["name"]: item["amount"] for item in recipe["inputs"]}
    assert amounts["1-butanol, propylene hydroformylation, at plant"] == 0.573
    assert amounts["Ammonia, liquid, at regional storehouse"] == pytest.approx(0.06492, abs=0.0001)
    assert amounts["Phosphorus, white, liquid, at plant"] == pytest.approx(0.12, abs=0.001)
    assert amounts["Secondary sulphur, at refinery"] == pytest.approx(0.31, abs=0.001)
    assert not any("Transport" in name for name in amounts)
    owner = dict(zip(audit.FIELDS, scope["identity"], strict=True))
    dose = {**dict(zip(audit.FIELDS, source, strict=True)), "amount": 0.00875, "type": "technosphere"}

    def check(code, exchange, count=1):
        foreground = {**owner, "code": code, "exchanges": [exchange] * count}
        return audit.screen_uvek_supplier(
            resource, candidates, {rule_id: decision}, set(), foreground=foreground, exchange=exchange
        )[0]

    for code in (scope["code"], *approval["runtime_foreground_codes"]):
        assert check(code, dose) == "keep"
        assert check(code, {**dose, "amount": -dose["amount"]}) == "outside_foreground_scope"
        assert check(code, {**dose, "amount": 0.15}) == "outside_foreground_scope"
        assert check(code, dose, 2) == "outside_foreground_scope"
    assert check("another-consumer", dose) == "outside_foreground_scope"


def test_napba_ferrous_chloride_uses_recovery_and_solution_freight_only_for_the_reviewed_dose():
    resource = audit.load_uvek_technosphere_resource()
    rule_id = "bp-251230091fa821f7"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    (approval,) = audit.reviewed_recipe_alternatives(decision)
    (scope,) = approval["foregrounds"]
    recipe = resource["recipes"][approval["recipe_id"]]
    assert recipe["reference product"] == "iron(II) chloride, active mass in 26.3% solution"
    plant, road, rail = recipe["inputs"]
    assert plant["name"] == "Iron sulphate, at plant" and plant["amount"] == 1
    assert "lorry" in road["name"] and "rail" in rail["name"]
    assert [road["amount"], rail["amount"]] == pytest.approx([0.1 / 0.263, 0.6 / 0.263])
    owner = dict(zip(audit.FIELDS, scope["identity"], strict=True))
    dose = {**dict(zip(audit.FIELDS, source, strict=True)), "amount": 0.46508, "type": "technosphere"}

    def check(code, exchange, count=1):
        foreground = {**owner, "code": code, "exchanges": [exchange] * count}
        return audit.screen_uvek_supplier(
            resource, candidates, {rule_id: decision}, set(), foreground=foreground, exchange=exchange
        )[0]

    for code in (scope["code"], *approval["runtime_foreground_codes"]):
        assert check(code, dose) == "keep"
        assert check(code, {**dose, "amount": dose["amount"] / 0.263}) == "outside_foreground_scope"
        assert check(code, dose, 2) == "outside_foreground_scope"
    assert check("another-consumer", dose) == "outside_foreground_scope"


def test_clic_south_china_lead_keeps_acid_purchase_and_market_credit_separate():
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    rule_id = "bp-7532c17fac15ff33"
    decision = decisions[rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    (alternative,) = (
        review
        for review in audit.reviewed_native_alternatives(decision)
        if review["foregrounds"][0]["code"] == "rawclic-reviewed-0297"
    )
    (scope,) = alternative["foregrounds"]
    demand = {**dict(zip(audit.FIELDS, source, strict=True)), **alternative["exchange_match"], "type": "technosphere"}
    (approval,) = [a for a in audit.reviewed_recipe_alternatives(decision) if a["foregrounds"] == [scope]]
    assert approval["recipe_id"] == "clic-delivered-european-sulfuric-acid"
    credit = {**demand, **approval["exchange_match"]}
    assert credit["amount"] * 0.29119 == pytest.approx(-0.7936)
    foreground = {
        **dict(zip(audit.FIELDS, scope["identity"], strict=True)),
        "code": scope["code"],
        "exchanges": [demand, credit],
    }
    assert demand["amount"] == 0.0001511040901129846
    for code in (scope["code"], "clic-9e72de2ad9594676acb841dd66eb279c"):
        for exchange in (demand, credit):
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground={**foreground, "code": code}, exchange=exchange
            ) == ("keep", rule_id)
    for owner, exchange in (
        (foreground, {**credit, "comment": demand["comment"]}),
        (foreground, {**credit, "amount": -credit["amount"]}),
        ({**foreground, "code": "unreviewed-consumer"}, credit),
        ({**foreground, "exchanges": [demand, credit, credit]}, credit),
        ({**foreground, "exchanges": [demand, demand, credit]}, demand),
        ({**foreground, "code": "unreviewed-consumer"}, demand),
    ):
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=exchange
        ) == ("outside_foreground_scope", rule_id)


@pytest.mark.parametrize("rule_id", ["bp-695d07a4eb154ba8", "bp-84737a1a1790ee76"])
def test_pv_secondary_refining_requires_the_reviewed_positive_exchange(rule_id):
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    alternatives = audit.reviewed_native_alternatives(decision)
    assert alternatives
    for review in alternatives:
        (scope,) = review["foregrounds"]
        demand = {**dict(zip(audit.FIELDS, source, strict=True)), **review["exchange_match"], "type": "technosphere"}
        owner = {
            **dict(zip(audit.FIELDS, scope["identity"], strict=True)),
            "code": scope["code"],
            "exchanges": [demand],
        }
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=demand
        ) == (
            "keep",
            rule_id,
        )
        archived = {**demand, "amount": -demand["amount"]}
        for foreground, exchange in (
            (None, None),
            ({**owner, "code": "unreviewed-consumer"}, demand),
            ({**owner, "exchanges": [archived]}, archived),
            ({**owner, "exchanges": [demand, demand]}, demand),
        ):
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=foreground, exchange=exchange
            ) == (audit.OUTSIDE_FOREGROUND_SCOPE, rule_id)


@pytest.mark.parametrize("rule_id", ["bp-8eb0006bae42b8e7", "bp-1104956dff1c701e"])
def test_genesis_fuel_heater_requires_the_corrected_metal_mass(rule_id):
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    assert decision["confidence"] == "medium"
    source = decision["witnesses"]["source"]["identity"]
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[tuple(source)]
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    reviews = audit.reviewed_native_alternatives(decision)
    assert len(reviews) == 3
    for review in reviews:
        (scope,) = review["foregrounds"]
        match = review["exchange_match"]
        archived_amounts = {
            item["archived_amount"]
            for item in proof["foreground_quantity_corrections"]
            if item["archived_identity"] == source
            and item["corrected_amount"] == pytest.approx(match["amount"], rel=1e-12, abs=0)
        }
        assert archived_amounts
        base = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", "comment": match["comment"]}
        owner = {**dict(zip(audit.FIELDS, scope["identity"], strict=True)), "code": scope["code"]}
        cases = [(amount, audit.OUTSIDE_FOREGROUND_SCOPE) for amount in sorted(archived_amounts)]
        cases.append((match["amount"], "keep"))
        for amount, expected in cases:
            demand = {**base, "amount": amount}
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground={**owner, "exchanges": [demand]}, exchange=demand
            ) == (expected, rule_id)


@pytest.mark.parametrize("consumer", [4268, 4275, 4291])
def test_genesis_fuel_heater_converts_both_metals_together_in_the_archived_inventory(consumer):
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    pair = [
        (review, link)
        for review in proof["foreground_quantity_corrections"]
        for link in review["links"]
        if link["consumer_id"] == consumer
    ]
    assert len(pair) == 2
    owner = pair[0][1]["runtime_owner"]
    (alias,) = pair[0][1]["runtime_code_aliases"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    copper, nickel = [
        {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": review["archived_amount"],
            "database": link["archived_database"],
            "comment": link["archived_comment"],
        }
        for review, link in pair
    ]
    source = audit.UVEK_IMPORT_SOURCE
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    supply = {**identity, "type": "production", "amount": 1}
    total = copper["amount"] + nickel["amount"]
    corrected = nickel["amount"] * 3 / 7
    raw = {**identity, "code": owner["code"], "exchanges": [supply, nickel, copper]}
    for missing in ([nickel], [copper], [nickel, nickel, copper], [nickel, {**copper, "amount": 1}]):
        assert not prepare_clic_foregrounds([{**raw, "exchanges": [supply, *missing]}], source)
    prepared = deepcopy(raw)
    assert len(prepare_clic_foregrounds([prepared], source)) == 2
    assert not prepare_clic_foregrounds([prepared], source)
    assert [e["amount"] for e in prepared["exchanges"][1:]] == pytest.approx([corrected, total - corrected])
    for code in (owner["code"], alias):
        result = audit.execute_background_migration(
            audit.document([{**raw, "code": code}], context), audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
        )
        assert result.succeeded, result.report.to_json()
        purchases = [e for e in result.value.data[0]["exchanges"] if e["type"] == "technosphere"]
        assert sorted(e["amount"] for e in purchases) == pytest.approx([corrected, total - corrected])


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


@pytest.mark.parametrize(
    "kind", ["market", "product_correction", "producer", "regional_producer", "exact_producer", "substitution"]
)
def test_reviewed_foreground_supplier_preserves_the_exchange_and_pins_both_publications(kind):
    source_identity = ("market for an oxide", "oxide", "GLO", "kilogram")
    target_identity = ("market for an oxide, 2023 supply mix", *source_identity[1:])
    corrects_product = kind == "product_correction"
    reviewed_producer = kind in {"producer", "regional_producer", "exact_producer", "substitution"}
    if corrects_product:
        target_identity = ("production of another oxide", "another oxide", "CN", "kilogram")
    if kind in {"producer", "regional_producer", "substitution"}:
        source_identity = ("market for an oxide", "oxide", "RoW", "kilogram")
        producer_region = "CN" if kind in {"regional_producer", "substitution"} else "GLO"
        target_identity = ("production of the oxide", "oxide", producer_region, "kilogram")
    if kind == "exact_producer":
        source_identity = target_identity = ("methanol production, coal gasification", "methanol", "RoW", "kilogram")
    source = dict(zip(audit.FIELDS, source_identity, strict=True))
    target = dict(zip(audit.FIELDS, target_identity, strict=True))
    key = ("clic-example", "market-code")
    demand = {**source, "amount": 2.5, "type": "technosphere", "formula": "5/2"}
    owner = {
        "id": 10,
        "dataset_id": 1,
        "background_family": "ecoinvent",
        "background_version": "3.9",
        "background_system_model": "cutoff",
        "biosphere_family": "ecoinvent",
        "biosphere_version": "3.9",
        "inventory_snapshot": {"location": "CN", "exchanges": [demand]},
    }
    supplier = {
        "id": 20,
        "dataset_id": 2,
        "inventory_snapshot": {
            **target,
            "database": key[0],
            "code": key[1],
            "exchanges": [{**target, "type": "production", "amount": 1}],
        },
    }
    latest = {1: owner, 2: supplier}
    link = {
        "consumer_id": 1,
        "consumer_publication": 10,
        "exchange_index": 0,
        "archived_identity": list(source_identity),
        "archived_amount": demand["amount"],
        "supplier_id": 2,
        "supplier_publication": 20,
        "supplier_key": list(key),
        "supplier_identity": list(target_identity),
    }
    section = "foreground_market_reviews"
    if corrects_product:
        section = "foreground_supplier_corrections"
        link["archived_database"] = demand["database"] = "ecoinvent-3.9-cutoff"
    if kind == "substitution":
        demand.update(amount=-2.5, database="ecoinvent-3.9-cutoff", comment="Recovered oxide credit")
        link.update(
            archived_amount=demand["amount"],
            archived_database=demand["database"],
            archived_comment=demand["comment"],
            substitution_credit=True,
        )
    review = {"basis": "Reviewed purchase", "evidence": ["Public inventory"], "links": [link]}
    if reviewed_producer:
        review["use_published_producer"] = True
    proof = {section: [review]}
    catalog = {source_identity}
    provider = SimpleNamespace(load_technosphere=lambda profile: SimpleNamespace(identities=catalog))
    result = audit.apply_reviewed_foreground_suppliers(latest, proof, provider)
    (exchange,) = result[1]["inventory_snapshot"]["exchanges"]
    assert exchange == {**demand, **target, "product": target_identity[1], "database": key[0], "input": list(key)}
    assert owner["inventory_snapshot"]["exchanges"] == [demand]
    assert result[2] is supplier
    assert audit.classify_exchange(result[1], 0, exchange, set(), {key: [supplier]}, {}, catalog, result) == (
        "foreground",
        2,
    )
    inaccurate = [("consumer_publication", 9), ("supplier_publication", 19), ("archived_amount", 3)]
    if corrects_product:
        inaccurate.append(("archived_database", "ecoinvent-3.10-cutoff"))
        wrong_region = {**owner, "inventory_snapshot": {**owner["inventory_snapshot"], "location": "DE"}}
        with pytest.raises(ValueError, match="Reviewed foreground binding disagrees"):
            audit.apply_reviewed_foreground_suppliers({1: wrong_region, 2: supplier}, proof, provider)
        with pytest.raises(ValueError, match="Reviewed foreground binding disagrees"):
            audit.apply_reviewed_foreground_suppliers(latest, {"foreground_market_reviews": [review]}, provider)
    if reviewed_producer:
        with pytest.raises(ValueError, match="Reviewed foreground binding disagrees"):
            audit.apply_reviewed_foreground_suppliers(
                latest, {section: [{**review, "use_published_producer": False}]}, provider
            )
        inaccurate.append(("supplier_identity", ["production of the oxide", "another oxide", "GLO", "kilogram"]))
    if kind == "substitution":
        inaccurate.extend(
            [("substitution_credit", False), ("archived_comment", "Different credit"), ("archived_amount", 2.5)]
        )
    for field, incorrect in inaccurate:
        changed = {section: [{**review, "links": [{**link, field: incorrect}]}]}
        with pytest.raises(ValueError, match="Reviewed foreground binding disagrees"):
            audit.apply_reviewed_foreground_suppliers(latest, changed, provider)


def test_reviewed_ferroniobium_producer_requires_the_exact_grade():
    from brightpath.background.clic_preparation import reviewed_clic_market_links

    links = [item for item in reviewed_clic_market_links() if item["supplier_id"] == 4742]
    assert {item["consumer_id"] for item in links} == {3644, 3646}
    for link in links:
        source = tuple(link["archived_identity"])
        target = tuple(link["supplier_identity"])
        assert audit.matches_reviewed_clic_producer(source, target)
        assert not audit.matches_reviewed_clic_producer(source, (target[0], "niobium pentoxide", *target[2:]))
        assert not audit.matches_reviewed_clic_producer((source[0], "ferroniobium, 60% Nb", *source[2:]), target)


def test_reviewed_coal_methanol_reuses_only_the_pinned_plant_gate_producer():
    from brightpath.background.clic_preparation import reviewed_clic_market_links

    (link,) = [entry for entry in reviewed_clic_market_links() if entry["consumer_id"] == 2155]
    assert (link["consumer_publication"], link["exchange_index"], link["supplier_publication"]) == (4912, 1, 2028)
    assert link["archived_amount"] == 0.05555555555555556
    assert link["use_published_producer"] is True
    identity = tuple(link["archived_identity"])
    assert audit.matches_reviewed_clic_producer(identity, tuple(link["supplier_identity"]))
    unrelated = ("methanol production, natural gas", *identity[1:])
    assert not audit.matches_reviewed_clic_producer(unrelated, unrelated)
    assert not audit.matches_reviewed_clic_producer(identity, ("methanol supply, produced with coal", *identity[1:]))


def test_reviewed_silane_uses_only_the_pinned_pure_silane_producer():
    from brightpath.background.clic_preparation import reviewed_clic_market_links

    links = [entry for entry in reviewed_clic_market_links() if entry["supplier_id"] == 3328]
    assert {(item["consumer_id"], item["consumer_publication"]) for item in links} == {(3916, 6117), (3917, 6118)}
    for link in links:
        assert (link["exchange_index"], link["supplier_publication"], link["archived_amount"]) == (
            1,
            3872,
            1.239681090080682,
        )
        source = tuple(link["archived_identity"])
        target = tuple(link["supplier_identity"])
        assert link["use_published_producer"] and audit.matches_reviewed_clic_producer(source, target)
        assert not audit.matches_reviewed_clic_producer(source, (target[0], "silicon tetrachloride", *target[2:]))


def test_strontium_carbonate_reuses_the_published_compound_mass_market_in_the_audit():
    from brightpath.background.clic_preparation import reviewed_clic_market_links

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        item
        for item in proof["foreground_market_reviews"]
        if any(link["supplier_id"] == 4948 for link in item["links"])
    ]
    assert [(link["consumer_id"], link["exchange_index"]) for link in review["links"]] == [(3652, 2), (4314, 18)]
    for link in review["links"]:
        assert link["supplier_publication"] == 7149
        assert (
            link["archived_identity"][1:] == link["supplier_identity"][1:] == ["strontium carbonate", "GLO", "kilogram"]
        )
        assert link["archived_amount"] > 0
    assert not any(link["supplier_id"] == 4948 for link in reviewed_clic_market_links())


def test_a100_quartz_reuses_the_metal_case_only_with_its_two_reflow_joints():
    rid = "bp-e04dd26659a50b64"
    key = "clic-a100-quartz-resonator"
    decision = audit.load_uvek_quality_review()["decisions"][rid]
    assert decision["confidence"] == "medium"
    (alternative,) = audit.reviewed_recipe_alternatives(decision)
    assert alternative["recipe_id"] == key
    (owner,) = alternative["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    purchase = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        **alternative["exchange_match"],
        "type": "technosphere",
    }
    assert purchase["amount"] == 0.00100000005 and "UPR row 596;" in purchase["comment"]
    required = alternative["required_inputs"]
    (joints,) = [row for row in required if "UPR row 597;" in row["comment"]]
    assert len(required) == 35 and joints["amount"] == pytest.approx(2 * 0.2853e-6)
    production = {**identity, "type": "production", "amount": 1}
    rows = [production, *reversed(required), purchase]
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    for code in (owner["code"], *alternative["runtime_foreground_codes"]):
        activity = {**identity, "code": code, "exchanges": deepcopy(rows)}
        doc = audit.document([activity], source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded and doc.data[0]["exchanges"] == rows
        parent, supply = result.value.data
        assert supply["brightpath_conversion"]["recipe_id"] == key
        assert parent["exchanges"][-1]["amount"] == purchase["amount"]
        assert parent["exchanges"][-1]["input"][1] == supply["code"]
        assert [x["amount"] for x in parent["exchanges"][1:-1]] == [x["amount"] for x in reversed(required)]
        amounts = {e["name"]: e["amount"] for e in supply["exchanges"]}
        assert amounts["Silica sand, at plant"] == pytest.approx(11 * 12.87 / 12.35 / 972.425)
        assert amounts["Silver, at regional storage"] == pytest.approx((0.6 * 12.87 + 6.3 * 12.70) / 12.35 / 972.425)
        assert amounts["Electricity, medium voltage, at grid"] == pytest.approx(17.998142)
        assert not any(name.startswith(("Wafer,", "Solder,", "Electronic component,")) for name in amounts)
    for invalid in (
        [e for e in rows if e != joints],
        [*rows, joints],
        [*rows, purchase],
        [*rows[:-1], {**purchase, "amount": 0.001}],
    ):
        doc = audit.document([{**activity, "exchanges": deepcopy(invalid)}], source)
        failed = audit.execute_background_migration(doc, audit.TARGET, provider, audit.SCREEN)
        assert not failed.succeeded and failed.value is doc and not failed.report.changes
        assert any(issue.details.get("rule_id") == rid for issue in failed.report.issues)


def test_a100_strontium_carbonate_preserves_the_measured_elemental_dose():
    rid = "bp-6f29558113ea1cf7"
    key = "clic-a100-strontium-carbonate"
    decision = audit.load_uvek_quality_review()["decisions"][rid]
    assert decision["confidence"] == "medium" and decision["alternatives_only"]
    (alternative,) = audit.reviewed_recipe_alternatives(decision)
    assert alternative["recipe_id"] == key
    (review,) = [
        r
        for r in json.loads(audit.FOREGROUND_RENAMES.read_bytes())["reviewed_supplier_intent_notes"]
        if r["links"][0]["consumer_id"] == 4242 and r["links"][0]["exchange_index"] == 209
    ]
    (link,) = review["links"]
    assert link["consumer_publication"] == 6443 and "UPR row 759" in link["archived_comment"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    purchase = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "comment": link["archived_comment"],
        "amount": review["archived_amount"],
    }
    assert purchase["amount"] == pytest.approx(5.39e-6 / 0.95)
    required = alternative["required_inputs"]
    assert [r["comment"].split(";")[0] for r in required] == [
        "Source UPR row 655",
        "Source UPR row 686",
        "Source UPR row 718",
        "Source UPR row 751",
    ]
    original = [production, *required, purchase]
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    for code in (owner["code"], *link["runtime_code_aliases"]):
        activity = {**identity, "code": code, "exchanges": deepcopy(original)}
        doc = audit.document([activity], source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded and doc.data[0]["exchanges"] == original
        parent, *helpers = result.value.data
        (supply,) = [h for h in helpers if h["brightpath_conversion"]["recipe_id"] == key]
        (dose,) = [e for e in parent["exchanges"] if e.get("input", [None, None])[1] == supply["code"]]
        assert dose["amount"] == purchase["amount"]
        amounts = {e["name"]: e["amount"] for e in supply["exchanges"]}
        product = 147.63 / (87.62 * 0.95)
        assert dose["amount"] * product == pytest.approx(10.062663e-6)
        assert amounts["Strontium"] == pytest.approx(product * 1.64 * 0.90 * 87.62 / 183.68)
        assert amounts["Hard coal coke, at plant"] == pytest.approx(product * 6.14)
        assert amounts["Sodium carbonate from ammonium chloride production, at plant"] == pytest.approx(product * 0.85)
        assert amounts["Carbon dioxide, fossil"] == pytest.approx(product * 0.71)
        assert "Lithium carbonate, at plant" not in amounts
        for rows in (original[:4] + [purchase], [*original, purchase], [*original[:-1], {**purchase, "amount": 1}]):
            doc = audit.document([{**activity, "exchanges": deepcopy(rows)}], source)
            failed = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
            assert not failed.succeeded and failed.value is doc and not failed.report.changes


def test_lcd_glass_uses_the_reviewed_carbonate_market_at_archived_mass():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (review, link)
        for review in proof["foreground_supplier_corrections"]
        for link in review["links"]
        if link["consumer_id"] == 4101
    ]
    assert (link["consumer_publication"], link["exchange_index"], link["archived_amount"]) == (6302, 47, 0.058753)
    assert link["archived_identity"][1] == "copper carbonate"
    assert link["supplier_identity"][1] == "strontium carbonate"
    assert (link["supplier_id"], link["supplier_publication"]) == (4948, 7149)
    source_identity = tuple(link["archived_identity"])
    demand = {
        **dict(zip(audit.FIELDS, source_identity, strict=True)),
        "type": "technosphere",
        "amount": link["archived_amount"],
        "database": link["archived_database"],
        "comment": link["archived_comment"],
    }
    target = dict(zip(audit.FIELDS, link["supplier_identity"], strict=True))
    database, code = link["supplier_key"]
    owner = {
        "id": 6302,
        "background_family": "ecoinvent",
        "background_version": "3.12",
        "background_system_model": "cutoff",
        "biosphere_family": "ecoinvent",
        "biosphere_version": "3.12",
        "activity_code": link["runtime_code_aliases"][0],
        "inventory_snapshot": {
            **dict(zip(audit.FIELDS, link["runtime_owner"]["identity"], strict=True)),
            "code": link["runtime_owner"]["code"],
            "exchanges": [demand] * 48,
        },
    }
    supplier = {
        "id": 7149,
        "inventory_snapshot": {
            **target,
            "database": database,
            "code": code,
            "exchanges": [{**target, "type": "production", "amount": 1}],
        },
    }
    provider = SimpleNamespace(load_technosphere=lambda profile: SimpleNamespace(identities={source_identity}))
    result = audit.apply_reviewed_foreground_suppliers(
        {4101: owner, 4948: supplier}, {"foreground_supplier_corrections": [review]}, provider
    )

    exchanges = result[4101]["inventory_snapshot"]["exchanges"]
    (correction,) = result[4101]["reviewed_foreground_supplier_corrections"]
    assert correction["confidence"] == "medium"
    assert "Brazilian reservoir evaporation" in correction["basis"]
    assert "25 kg" in correction["basis"]
    assert any("flury-2012-hydroelectric-power-generation" in url for url in correction["evidence"])
    assert exchanges[:47] == [demand] * 47
    assert exchanges[47] == {
        **demand,
        **target,
        "product": "strontium carbonate",
        "database": database,
        "input": [database, code],
    }
    assert owner["inventory_snapshot"]["exchanges"] == [demand] * 48


def test_a100_reuses_only_the_exact_european_antimony_oxide_market():
    from brightpath.background.clic_preparation import reviewed_clic_market_links

    links = [item for item in reviewed_clic_market_links() if item["supplier_id"] == 3686]
    assert [(item["consumer_id"], item["exchange_index"], item["archived_amount"]) for item in links] == [
        (4242, 149, 7.78e-7),
        (4242, 169, 9.5e-7),
        (4242, 188, 1.73e-5),
        (4242, 207, 6.6e-5),
    ]
    for link in links:
        source = tuple(link["archived_identity"])
        target = tuple(link["supplier_identity"])
        assert source == ("market for antimony", "antimony", "GLO", "kilogram")
        assert target == ("market for diantimony trioxide", "diantimony trioxide", "RER", "kilogram")
        assert link["use_published_producer"] and audit.matches_reviewed_clic_producer(source, target)
        assert not audit.matches_reviewed_clic_producer(source, (*target[:2], "GLO", target[3]))
        assert not audit.matches_reviewed_clic_producer(source, (target[0], "antimony", *target[2:]))


def test_a100_audit_follows_the_reviewed_market_without_an_archived_supplier_key():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [row for row in proof["foreground_market_reviews"] if row["links"][0]["supplier_id"] == 3686]
    market_link = review["links"][0]
    source = tuple(market_link["archived_identity"])
    target = dict(zip(audit.FIELDS, market_link["supplier_identity"], strict=True))
    demand = {
        **dict(zip(audit.FIELDS, source, strict=True)),
        "database": "ecoinvent-3.12-cutoff",
        "type": "technosphere",
        "amount": market_link["archived_amount"],
        "comment": market_link["archived_comment"],
    }
    market_link = {**market_link, "exchange_index": 0}
    owner = {
        "id": market_link["consumer_publication"],
        "background_family": "ecoinvent",
        "background_version": "3.12",
        "background_system_model": "cutoff",
        "biosphere_family": "ecoinvent",
        "biosphere_version": "3.12",
        "activity_code": market_link["runtime_code_aliases"][0],
        "inventory_snapshot": {
            **dict(zip(audit.FIELDS, market_link["runtime_owner"]["identity"], strict=True)),
            "code": market_link["runtime_owner"]["code"],
            "exchanges": [demand],
        },
    }
    supplier = {
        "id": market_link["supplier_publication"],
        "inventory_snapshot": {**target, "exchanges": [{**target, "amount": 1, "type": "production"}]},
    }
    latest = {4242: owner, 3686: supplier}
    provider = SimpleNamespace(load_technosphere=lambda _: SimpleNamespace(identities={source}))
    approval = {**review, "links": [market_link]}
    result = audit.apply_reviewed_foreground_suppliers(latest, {"foreground_market_reviews": [approval]}, provider)
    (exchange,) = result[4242]["inventory_snapshot"]["exchanges"]
    assert exchange == {**demand, **target, "product": "diantimony trioxide", "database": None}
    assert audit.classify_exchange(result[4242], 0, exchange, set(), {}, {}, {source}, result) == ("foreground", 3686)
    assert latest[4242]["inventory_snapshot"]["exchanges"] == [demand]
    with pytest.raises(ValueError, match="Reviewed foreground binding disagrees"):
        unapproved = {**approval, "verified_reference_grade": False}
        audit.apply_reviewed_foreground_suppliers(latest, {"foreground_market_reviews": [unapproved]}, provider)
    for edit in (
        {"runtime_code_aliases": []},
        {"runtime_owner": {**market_link["runtime_owner"], "code": "other"}},
        {"archived_database": "other"},
        {"archived_comment": "other"},
    ):
        changed = {**approval, "links": [{**market_link, **edit}]}
        with pytest.raises(ValueError, match="Reviewed foreground binding disagrees"):
            audit.apply_reviewed_foreground_suppliers(latest, {"foreground_market_reviews": [changed]}, provider)
    assert latest[4242]["inventory_snapshot"]["exchanges"] == [demand]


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
        ({"product": "Optional product", "loc": 0, "uncertainty type": 0}, True),
        ({"pedigree": "[1, 1, 2, 1, 1]"}, True),
        ({"pedigree": "[1, 1, 2, 1, 1]", "uncertainty type": 2}, False),
        ({"loc": -0.0, "uncertainty type": 1}, True),
        ({"loc": 2, "uncertainty type": 0}, False),
        ({"loc": False, "uncertainty type": 0}, False),
        ({"loc": 0, "scale": 0.5, "uncertainty type": 3}, False),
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


def test_runtime_clic_fixed_zeros_match_the_audit_on_exact_archived_rows():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    zeros = proof["fixed_zero_demand_review"]
    positions = set()
    for link in zeros["links"]:
        owner = link["runtime_owner"]
        source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
        sample = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        rows = []
        for index, key in link["fixed_zeros"].items():
            supplier = zeros["suppliers"][key]
            row = {
                **dict(zip(audit.FIELDS, supplier["archived_identity"], strict=True)),
                "type": "technosphere",
                "amount": 0.0,
                "database": supplier["archived_database"],
                "comment": supplier["archived_comment"],
            }
            if supplier.get("archived_input"):
                row["input"] = tuple(supplier["archived_input"])
            assert audit.inactive_zero_demand(row)
            rows.append(row)
            positions.add((link["consumer_id"], int(index)))

        demand = {**rows[0], "amount": 1}
        for code in (owner["code"], *link.get("runtime_code_aliases", ())):
            data = {**sample, "code": code, "exchanges": [demand, *reversed(rows)]}
            changes = prepare_clic_foregrounds([data], source)
            assert len(changes) == len(rows)
            assert all(change.after is None and change.details["amount"] == 0 for change in changes)
            assert data["exchanges"] == [demand]
            assert not prepare_clic_foregrounds([data], source)

        for change in ({"code": "other"}, {"location": "other"}):
            changed = {**data, **change, "exchanges": rows}
            assert not prepare_clic_foregrounds([changed], source)
        for change in ({"amount": 1e-30}, {"formula": "use"}, {"uncertainty type": 2}, {"input": ("new", "link")}):
            changed = {**data, "exchanges": [{**rows[0], **change}]}
            assert not prepare_clic_foregrounds([changed], source)
        assert not prepare_clic_foregrounds([{**data, "exchanges": [rows[0], rows[0].copy()]}], source)
    assert len(positions) == 651
    assert len({owner for owner, _ in positions}) == 177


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
        "loc": 0,
        "product": "Optional product",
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
    link["catalog_overlap"] = True
    names.update(audit.verified_foreground_references(latest, versions, codes, names, proof))
    assert audit.classify_exchange(consumer, 0, demand, set(), codes, names, {identity}, latest) == (
        "foreground_by_reviewed_reference",
        1,
    )
    assert audit.classify_exchange(consumer, 1, demand, set(), codes, names, {identity}, latest) == ("background", None)
    duplicate = {"reference_reviews": [{"links": [link, {**link, "catalog_overlap": False}]}]}
    with pytest.raises(ValueError, match="reference disagrees"):
        audit.verified_foreground_references(latest, versions, codes, names, duplicate)
    demand["database"] = link["archived_database"] = "ecoinvent 3.9 cutoff"
    with pytest.raises(ValueError, match="reference disagrees"):
        audit.verified_foreground_references(latest, versions, codes, names, proof)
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


def test_mapping_review_batches_track_where_an_existing_mapping_would_be_reused():
    scoped = audit.OUTSIDE_FOREGROUND_SCOPE
    records = {
        rid: {"background": "3.12", "declared_foreground_suppliers": dependencies, "direct_findings": findings}
        for rid, dependencies, findings in (
            (1, (), {scoped: 1}),
            (2, (), {scoped: 1}),
            (3, (1,), {}),
            (4, (1, 2), {}),
            (5, (1, 2), {"foreground_missing": 1}),
        )
    }
    for rid in (3, 4):
        records[rid]["dry_run"] = {"status": "migrated"}
    identity = ("Material", "Material", "RER", "kilogram")
    priorities = [{"identity": identity, "rule_id": "supplier", "outcome": scoped, "dataset_ids": [1, 2]}]

    coverage = dependency_coverage(records, priorities, "all")

    def task(owner_id):
        return {
            "owner_id": owner_id,
            "identity": identity,
            "rule_id": "supplier",
            "outcome": scoped,
            "existing_mapping_to_check": True,
        }

    assert coverage["mapping_review_batches"] == [
        {"reviews": [task(1)], "potentially_completed_inventory_ids": [1, 3]},
        {"reviews": [task(1), task(2)], "potentially_completed_inventory_ids": [1, 2, 3, 4]},
        {"reviews": [task(2)], "potentially_completed_inventory_ids": [2]},
    ]
    assert coverage["verified_with_dependencies"] == 0

    excluded = dependency_coverage(records, priorities, "all", review_exclusions={("supplier", 1): "Wrong grade"})
    first_review = excluded["mapping_review_batches"][0]["reviews"][0]
    assert first_review == {**task(1), "existing_mapping_to_check": False, "prior_reuse_exclusion": "Wrong grade"}

    lossy = [{**priorities[0], "outcome": audit.INFORMATION_LOSS}]
    for rid in (1, 2):
        records[rid]["direct_findings"] = {audit.INFORMATION_LOSS: 1}
    decisions = {"supplier": {"native_alternative": {"foregrounds": [{"code": "reviewed-use"}]}}}
    alternatives = dependency_coverage(records, lossy, "all", decisions=decisions)
    assert alternatives["mapping_review_batches"][0]["reviews"] == [{**task(1), "outcome": audit.INFORMATION_LOSS}]


def test_supplier_grouped_review_batches_include_all_uses_and_count_chains_once():
    scoped = audit.OUTSIDE_FOREGROUND_SCOPE
    titanium = ("market for titanium", "titanium", "GLO", "kilogram")
    sodium = ("sodium production", "sodium", "RER", "kilogram")
    records = {
        rid: {
            "background": "3.12",
            "declared_foreground_suppliers": dependencies,
            "direct_findings": findings,
        }
        for rid, dependencies, findings in (
            (1, (), {scoped: 1}),
            (2, (), {scoped: 1}),
            (3, (), {"reject": 1}),
            (4, (), {scoped: 1}),
            (5, (), {"reject": 1}),
            (6, (1, 2, 3, 4), {}),
            (7, (1, 2, 3, 4, 5), {}),
            (8, (1, 2, 3, 4, 5), {"foreground_missing": 1}),
        )
    }
    for rid in (6, 7):
        records[rid]["dry_run"] = {"status": "migrated"}
    priorities = [
        {"identity": titanium, "rule_id": "titanium", "outcome": scoped, "dataset_ids": [1, 2, 4]},
        {"identity": titanium, "rule_id": "titanium", "outcome": "reject", "dataset_ids": [3]},
        {"identity": sodium, "rule_id": "sodium", "outcome": "reject", "dataset_ids": [5]},
    ]

    coverage = dependency_coverage(records, priorities, "all", review_exclusions={("titanium", 4): "Wrong grade"})

    titanium_batch, joint_batch, sodium_batch = coverage["supplier_grouped_review_batches"]
    assert titanium_batch["supplier_count"] == 1
    assert titanium_batch["potentially_completed_inventory_ids"] == [1, 2, 3, 4, 6]
    assert joint_batch["supplier_count"] == 2
    assert joint_batch["potentially_completed_inventory_ids"] == [1, 2, 3, 4, 5, 6, 7]
    assert [task["owner_id"] for task in joint_batch["reviews"]] == [1, 2, 3, 4, 5]
    assert joint_batch["reviews"][3]["prior_reuse_exclusion"] == "Wrong grade"
    assert sodium_batch["potentially_completed_inventory_ids"] == [5]
    assert all(6 not in batch["potentially_completed_inventory_ids"] for batch in coverage["mapping_review_batches"])


def test_dependency_coverage_groups_shared_foreground_questions_once_per_published_inventory():
    wastewater = ("market for wastewater", "wastewater", "RoW", "cubic meter")

    def finding(owner, position, basis, evidence):
        return {
            "consumer_id": owner,
            "consumer_publication": owner + 10,
            "exchange_index": position,
            "basis": basis,
            "evidence": evidence,
            "archived_identity": wastewater,
            "archived_amount_sign": -1,
        }

    records = {
        rid: {
            "background": "3.12",
            "declared_foreground_suppliers": dependencies,
            "direct_findings": {audit.FOREGROUND_SUPPLIER_INTENT_REVIEW: len(findings)} if findings else {},
            "foreground_supplier_intent_findings": findings,
            "dry_run": {"status": "blocked" if findings else "migrated"},
        }
        for rid, dependencies, findings in (
            (1, (), [finding(1, 2, "Verify flotation water.", ["Table 5", "Workbook"])]),
            (2, (), [finding(2, 4, "Verify flotation water.", ["Workbook", "Table 5"])]),
            (3, (1, 2), []),
            (4, (), [finding(4, 5, "Verify neutralized water.", ["Table 7"])]),
            (5, (), []),
            (6, (1, 4), []),
            (7, (1, 8), []),
            (8, (), []),
            (9, (1, 10), []),
            (10, (), []),
            (11, (10,), []),
            (12, (10,), []),
            (13, (10,), []),
            (14, (10,), []),
        )
    }
    records[8]["dry_run"] = {"status": "blocked", "error_codes": ["migration.unlinked"]}
    records[10]["foreground_supplier_intent_findings"] = [finding(10, 3, "Verify other wastewater.", [])]
    records[10]["direct_findings"] = {audit.FOREGROUND_SUPPLIER_INTENT_REVIEW: 1, "reject": 1}
    records[10]["dry_run"] = {"status": "blocked"}
    crosswalk_gap = {"identity": ("other", "water", "RoW", "cubic meter"), "outcome": "reject", "rule_id": "gap"}
    coverage = dependency_coverage(
        records,
        [{**crosswalk_gap, "dataset_ids": [10]}],
        "all",
        published_ids={1, 3, 4, 5, 6, 7, 9, 10, 11, 12, 13, 14},
    )
    water, neutralized, other = coverage["foreground_supplier_intent_review_groups"]
    assert water["affected_published_inventories"] == [1, 3, 6, 7, 9]
    assert water["potentially_completed_inventory_ids"] == [1, 3]
    assert water["links"] == [
        {"consumer_id": 1, "consumer_publication": 11, "exchange_index": 2},
        {"consumer_id": 2, "consumer_publication": 12, "exchange_index": 4},
    ]
    assert neutralized["affected_published_inventories"] == [4, 6]
    assert neutralized["potentially_completed_inventory_ids"] == [4]
    assert other["affected_published_inventories"] == [9, 10, 11, 12, 13, 14]
    assert other["potentially_completed_inventory_ids"] == []
    (pair,) = coverage["paired_foreground_supplier_intent_reviews"]
    assert pair["potentially_completed_inventory_ids"] == [6]
    assert {tuple(map(tuple, review["links"])) for review in pair["reviews"]} == {((1, 2), (2, 4)), ((4, 5),)}
    assert coverage["paired_foreground_and_crosswalk_reviews"] == [
        {
            "foreground_review": {"archived_identity": wastewater, "links": [(10, 3)]},
            "crosswalk_review": {**crosswalk_gap, "dataset_ids": [10]},
            "potentially_completed_inventory_ids": [10, 11, 12, 13, 14],
        }
    ]
    assert coverage["verified_with_dependencies"] == 1


@pytest.mark.parametrize("sign", [-1, 1])
def test_foreground_supplier_intent_review_requires_the_archived_exchange_sign(sign):
    reviews = json.loads(audit.FOREGROUND_RENAMES.read_bytes())["open_supplier_intent_reviews"]
    review = next(review for review in reviews if review["archived_amount_sign"] == sign)
    link = review["links"][0]
    exchange = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": link.get("archived_amount", review.get("archived_amount", float(sign))),
    }
    if "archived_comment" in link:
        exchange["comment"] = link["archived_comment"]
    version = link["runtime_owner"]["source_version"]
    latest = {
        link["consumer_id"]: {
            "id": link["consumer_publication"],
            "background_family": "ecoinvent",
            "background_system_model": "cutoff",
            "background_version": version,
            "biosphere_family": "ecoinvent",
            "biosphere_version": version,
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


def test_audit_counts_held_exchange_only_as_foreground_review(monkeypatch, tmp_path):
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    # Replay the former hold against an isolated proof file. The packaged approval now requires its other rows.
    review, link = next(
        (review, link)
        for review in proof["reviewed_supplier_intent_notes"]
        for link in review["links"]
        if link["consumer_id"] == 4347 and link["exchange_index"] == 15
    )
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    exchange = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": link["archived_amount"],
        "database": link["archived_database"],
        "comment": link["archived_comment"],
    }
    rid = link["consumer_id"]
    row = {
        "id": link["consumer_publication"],
        "dataset_id": rid,
        "name": identity["name"],
        "status": "published",
        "semantic_version": "1.0.0",
        "background_family": "ecoinvent",
        "background_version": owner["source_version"],
        "background_system_model": "cutoff",
        "biosphere_family": "ecoinvent",
        "biosphere_version": "3.10",
        "inventory_snapshot": {
            **identity,
            "code": owner["code"],
            "exchanges": [production] * link["exchange_index"] + [exchange, {**exchange, "amount": -0.01}],
        },
    }
    proof_path = tmp_path / "foreground-reviews.json"
    proof_path.write_text(
        json.dumps(
            {"archive_sha256": "test", "renames": [], "open_supplier_intent_reviews": [{**review, "links": [link]}]}
        )
    )
    archive = ({rid: {"slug": "refining-of-liquid-aluminium-electrolytic-4"}}, {rid: row}, [row], set(), "test")
    monkeypatch.setattr(audit, "FOREGROUND_RENAMES", proof_path)
    monkeypatch.setattr(audit, "read_archive", lambda _: archive)
    output = tmp_path / "audit.json"

    audit.main(tmp_path, "all", True, output)
    record = json.loads(output.read_text())["datasets"][str(rid)]
    assert record["direct_findings"] == {
        audit.FOREGROUND_SUPPLIER_INTENT_REVIEW: 1,
        audit.OUTSIDE_FOREGROUND_SCOPE: 1,
    }
    assert record["dependency_coverage"]["crosswalk_blockers"] == 1
    assert not record["dependency_coverage"]["passed"]


def test_gansu_matte_wastewater_unit_error_is_scoped_to_two_exact_exchanges():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    reviews = [row for row in proof["background_supplier_corrections"] if "3.74 tonnes of wastewater" in row["basis"]]
    assert len(reviews) == 2
    for review, case in zip(reviews, [(4721, -0.008562770258243535), (4722, -0.006528249782962001)], strict=True):
        record_id, corrected_amount = case
        (link,) = review["links"]
        assert (link["consumer_id"], link["exchange_index"]) == (record_id, 35)
        owner = link["runtime_owner"]
        demand = {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "database": link["archived_database"],
            "comment": link["archived_comment"],
            "amount": review["archived_amount"],
        }
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        unrelated = {**demand, "amount": -0.25, "comment": "mine water"}
        other_context = {**demand, "comment": "unreviewed industrial use"}
        source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
        for code in [owner["code"], *link["runtime_code_aliases"]]:
            data = {**identity, "code": code, "exchanges": [unrelated, demand, other_context]}
            assert not reviewed_clic_exchange_blockers([data], source)
            production = {**identity, "amount": 1, "type": "production"}
            original = audit.document(
                [{**data, "exchanges": [production, demand]}], audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
            )
            result = audit.execute_background_migration(
                original, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
            )
            assert result.succeeded, result.report.to_json()
            converted = result.value.data[0]["exchanges"][1]
            assert converted["name"] == "Treatment, sewage, to wastewater treatment, class 3"
            assert converted["amount"] == -corrected_amount
            (change,) = prepare_clic_foregrounds([data], source)
            assert change.path == "datasets[0].exchanges[1]"
            assert change.details["consumer_publication"] == link["consumer_publication"]
            first, corrected, last = data["exchanges"]
            assert (first, last) == (unrelated, other_context)
            assert audit._identity(corrected) == audit._identity(demand)
            assert corrected["amount"] == corrected_amount
            assert corrected["comment"] == demand["comment"]
            assert demand["amount"] == review["archived_amount"]
            assert not prepare_clic_foregrounds([data], source)
        assert not prepare_clic_foregrounds([{**identity, "code": "unreviewed", "exchanges": [demand]}], source)


def test_cast_house_dross_recycling_uses_one_delivery_helper_for_eight_exact_exchanges():
    recipe_id = "clic-primary-cast-house-dross-delivery-for-recycling"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    expected = {
        "bp-bc96d772dac35486": {-0.0143665788722003, -0.007281396547648239},
        "bp-3bbb29d97d8417c4": {
            -0.01184025992363555,
            -0.006414855010885268,
            -0.01743677160084655,
            -0.0104047780511438,
            -0.007713467876633188,
            -0.004459372218926987,
        },
    }
    activities = []
    for rule_id, amounts in expected.items():
        decision = decisions[rule_id]
        identity = tuple(decision["witnesses"]["source"]["identity"])
        candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[identity])[identity]
        scopes = [scope for scope in audit.reviewed_recipe_alternatives(decision) if scope["recipe_id"] == recipe_id]
        assert {scope["exchange_match"]["amount"] for scope in scopes} == amounts
        for scope in scopes:
            (owner,) = scope["foregrounds"]
            (alias,) = scope["runtime_foreground_codes"]
            product = dict(zip(audit.FIELDS, owner["identity"], strict=True))
            demand = {**dict(zip(audit.FIELDS, identity, strict=True)), **scope["exchange_match"], "type": "technosphere"}
            activity = {
                **product,
                "code": alias,
                "exchanges": [{**product, "type": "production", "amount": 1}, demand],
            }
            activities.append(activity)
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=activity, exchange=demand
            ) == ("keep", rule_id)
            changed_demand = {**demand, "amount": -0.5}
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=activity, exchange=changed_demand
            ) == ("outside_foreground_scope", rule_id)
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    result = audit.execute_background_migration(
        audit.document(activities, context), audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
    )
    assert result.succeeded, result.report.to_json()
    assert audit.generated_helper_provenance(result, audit.reviewed_helper_provenance(resource)) == {
        recipe_id: "uvek_or_public"
    }
    (helper,) = [row for row in result.value.data if row.get("brightpath_conversion", {}).get("recipe_id") == recipe_id]
    converted = {row["code"]: row for row in result.value.data if row["code"] != helper["code"]}
    for activity in activities:
        demand = converted[activity["code"]]["exchanges"][1]
        assert demand["amount"] == abs(activity["exchanges"][1]["amount"])
        assert demand["input"][1] == helper["code"]


@pytest.mark.parametrize(
    ("rid", "landfill_amount"),
    [
        ("bp-3bbb29d97d8417c4", -0.00147619994717922),
        ("bp-bc96d772dac35486", -0.0001614680933126501),
    ],
)
def test_dross_landfill_helper_applies_to_the_actual_landfill_amount_only(rid, landfill_amount):
    recipe_id = "clic-cast-house-dross-collection-and-landfill"
    resource = audit.load_uvek_technosphere_resource()
    d = audit.load_uvek_quality_review()["decisions"][rid]
    (alternative,) = [item for item in d["recipe_alternative"] if item["recipe_id"] == recipe_id]
    (owner,) = alternative["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    exchange = {
        **dict(zip(audit.FIELDS, d["witnesses"]["source"]["identity"], strict=True)),
        "type": "technosphere",
        "amount": landfill_amount,
        "comment": alternative["exchange_match"]["comment"],
    }
    ds = {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, exchange]}
    original = audit.document([ds], audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE))
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    foreground = next(f for f in result.value.data if f["code"] == owner["code"])
    assert foreground["exchanges"][1]["amount"] == -exchange["amount"]
    assert original.data[0]["exchanges"][1] == exchange
    assert audit.generated_helper_provenance(result, audit.reviewed_helper_provenance(resource)) == {
        recipe_id: "uvek_or_public"
    }
    helper = next(f for f in result.value.data if f["code"] != owner["code"])
    assert [(e["unit"], e["amount"]) for e in helper["exchanges"] if e["type"] == "technosphere"] == [
        ("kilogram", 1),
        ("ton kilometer", 0.05),
    ]
    changed = {**ds, "exchanges": [ds["exchanges"][0], {**exchange, "amount": -0.5}]}
    changed_result = audit.execute_background_migration(
        audit.document([changed], original.context.background), audit.TARGET, provider, audit.POLICY
    )
    assert not changed_result.succeeded


def test_iai_casting_filter_dust_reviews_distinguish_recycling_from_landfill():
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers
    from brightpath.background.uvek_quality import recipe_alternative_for_owner

    expected_landfill = {(4343, 13), (4348, 14), (4366, 12)}
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    cases = {
        (link["consumer_id"], link["exchange_index"]): (review, link)
        for review in proof["reviewed_supplier_intent_notes"]
        for link in review["links"]
        if review["archived_identity"][0] == "market for filter dust from Al electrolysis"
        and review["archived_amount_sign"] == -1
    }
    assert cases.keys() == expected_landfill
    rule_id = "bp-cb7ad7a00d051142"
    resource = audit.load_uvek_technosphere_resource()
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    landfill = "collected-swiss-residual-landfill-3d722e5bec5aacaf"
    recycling = "clic-cast-house-filter-dust-recovery-handoff"
    assert decision["confidence"] == "medium" and decision["alternatives_only"]
    assert [(item["name"], item["amount"]) for item in resource["recipes"][landfill]["inputs"]] == [
        ("Disposal, filter dust Al electrolysis, 0% water, to residual material landfill", 1),
        ("Transport, freight, lorry, 16t-32t gross weight, fleet average", 0.05),
    ]
    for review, link in cases.values():
        assert "K95" in review["basis"] and "K82" in review["basis"]
        owner = link["runtime_owner"]
        source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
        exchange = {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": review["archived_amount"],
            "database": link["archived_database"],
        }
        if "archived_comment" in link:
            exchange["comment"] = link["archived_comment"]
        for code in (owner["code"], *link["runtime_code_aliases"]):
            dataset = {**dict(zip(audit.FIELDS, owner["identity"], strict=True)), "code": code}
            assert not reviewed_clic_exchange_blockers([{**dataset, "exchanges": [exchange]}], source)
            scope = {"code": code, "identity": owner["identity"]}
            match = recipe_alternative_for_owner(decision, scope, exchange=exchange, exchanges=[exchange])
            assert match["recipe_id"] == landfill
            assert recipe_alternative_for_owner(decision, scope, exchange=exchange, exchanges=[exchange] * 2) is None

    alternatives = decision["recipe_alternative"]
    assert len(alternatives) == 7
    assert {(a["foregrounds"][0]["code"], a["recipe_id"]): a["exchange_match"]["amount"] for a in alternatives} == {
        ("rawclic-reviewed-0024", recycling): -0.0002789354321095542,
        ("rawclic-reviewed-0033", recycling): -0.001014288756588817,
        ("rawclic-reviewed-0042", recycling): -0.000133537492374825,
        ("rawclic-reviewed-0019", landfill): -2.073316285714504e-05,
        ("rawclic-reviewed-0024", landfill): -1.686446843434542e-05,
        ("rawclic-reviewed-0042", landfill): -0.001380108764902579,
        ("rawclic-reviewed-0049", "clic-anode-recovered-carbon-at-green-mill"): 0.23,
    }
    identity = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities={identity})[identity]
    for alternative in alternatives:
        (scope,) = alternative["foregrounds"]
        owner = dict(zip(audit.FIELDS, scope["identity"], strict=True))
        exchange = {
            **dict(zip(audit.FIELDS, identity, strict=True)),
            **alternative["exchange_match"],
            "type": "technosphere",
        }
        for code in (scope["code"], *alternative["runtime_foreground_codes"]):
            companions = [
                *alternative.get("required_inputs", ()),
                {**owner, "type": "production", "amount": 1},
            ]
            foreground = {**owner, "code": code, "exchanges": [exchange, *companions]}
            outcome = audit.screen_uvek_supplier(
                resource, candidates, {rule_id: decision}, set(), foreground=foreground, exchange=exchange
            )
            assert outcome == ("keep", rule_id)
            changed = {**exchange, "amount": exchange["amount"] * 2}
            outcome = audit.screen_uvek_supplier(
                resource,
                candidates,
                {rule_id: decision},
                set(),
                foreground={**foreground, "exchanges": [changed, *companions]},
                exchange=changed,
            )
            assert outcome == ("outside_foreground_scope", rule_id)


def test_green_pressing_keeps_the_exact_recovered_carbon_input_without_disposal():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (review, link)
        for review in proof["reviewed_supplier_intent_notes"]
        for link in review["links"]
        if link["consumer_id"] == 4373 and link["exchange_index"] == 3
    ]
    assert link["consumer_publication"] == 6574 and link["archived_amount"] == 0.23
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    feed = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "amount": 0.23,
        "type": "technosphere",
    }
    production = {**identity, "type": "production", "amount": 1}
    provider = audit.PackageCatalogProvider()
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    decisions = audit.load_uvek_quality_review()["decisions"]
    (approval,) = [
        item
        for item in decisions["bp-cb7ad7a00d051142"]["recipe_alternative"]
        if item["recipe_id"] == "clic-anode-recovered-carbon-at-green-mill"
    ]
    companions = deepcopy(approval["required_inputs"])
    assert [(row["name"], row["amount"]) for row in companions] == [
        ("calcined coke production", 0.75),
        ("market for mastic asphalt", 0.15),
        ("market group for electricity, medium voltage", 0.0736),
        ("market for inert waste, for final disposal", -0.0167),
    ]
    targets = {tuple(companions[0][field] for field in audit.FIELDS)}
    for code in (owner["code"], *link["runtime_code_aliases"]):
        activity = {**identity, "code": code, "exchanges": [production, feed, *companions]}
        source = audit.document([activity], context)
        before = deepcopy(source.data)
        result = audit.execute_background_migration(source, audit.TARGET, provider, audit.POLICY, targets)
        assert result.succeeded and source.data == before
        parent, *helpers = result.value.data
        (helper,) = [row for row in helpers if row["code"] == parent["exchanges"][1]["input"][1]]
        assert helper["brightpath_conversion"]["recipe_id"] == "clic-anode-recovered-carbon-at-green-mill"
        assert [(e["type"], e["amount"]) for e in helper["exchanges"]] == [("production", 1)]
        assert any(i.code == "migration.zero_burden_supplier" for i in result.report.issues)
        demand = parent["exchanges"][1]
        assert demand["input"][1] == helper["code"] and demand["amount"] == feed["amount"]
        assert (
            audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY).value == result.value
        )

    resource = audit.load_uvek_technosphere_resource()
    supplier = tuple(review["archived_identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities={supplier})[supplier]
    for i in range(len(companions)):
        other = {**activity, "exchanges": [production, feed, *companions[:i], *companions[i + 1 :]]}
        assert audit.screen_uvek_supplier(resource, candidates, decisions, set(), foreground=other, exchange=feed) == (
            "outside_foreground_scope",
            "bp-cb7ad7a00d051142",
        )
    for changes in ({"amount": -0.23}, {"amount": 0.24}, {"comment": "another feed"}, {"formula": "x"}, {"loc": 0.23}):
        exchange = {**feed, **changes}
        foreground = {**activity, "exchanges": [production, exchange, *companions]}
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=foreground, exchange=exchange
        ) == ("outside_foreground_scope", "bp-cb7ad7a00d051142")
    for changed in (
        {**activity, "code": "unreviewed"},
        {**activity, "exchanges": [production, feed, feed, *companions]},
    ):
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=changed, exchange=feed
        ) == ("outside_foreground_scope", "bp-cb7ad7a00d051142")


def test_vanadium_dust_restores_only_the_two_signed_weber_providers():
    from brightpath.background.clic_preparation import reviewed_exchange_edits
    from brightpath.formats.ilcd_background import openlca_key

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    providers = {
        link["consumer_id"]: (review, link)
        for review in proof["background_supplier_corrections"]
        for link in review["links"]
        if link["consumer_id"] in {1407, 1417} and review["archived_identity"][1] == "electric arc furnace dust"
    }
    assert set(providers) == {1407, 1417}
    provider = openlca_key("4f09bec6-7631-48ca-b94c-89ad8b41bb1b", "3b1d249a-c924-4d6c-8e1f-647f562daa54")
    source = audit.TechnosphereProfile("ecoinvent", "3.9", "cutoff")
    for rid, (review, link) in providers.items():
        assert review["restore_treatment_route"] and provider in review["basis"]
        assert link["exchange_index"] == {1407: 27, 1417: 56}[rid]
        owner = link["runtime_owner"]
        dust = {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": link["archived_amount"],
            "comment": link["archived_comment"],
        }
        assert dust["amount"] == pytest.approx(-0.0096 / (1.32 if rid == 1407 else 0.1226))
        if rid == 1407:
            dust.update({"uncertainty type": 2, "scale": 0.25, "negative": True})
        for code in (owner["code"], *link["runtime_code_aliases"]):
            data = {**dict(zip(audit.FIELDS, owner["identity"], strict=True)), "code": code, "exchanges": [dust]}
            before = deepcopy(data)
            corrected, *_ = reviewed_exchange_edits(data, source)[0]
            assert corrected == {
                **dust,
                "name": "treatment of electric arc furnace dust, residual material landfill",
                "location": "RoW",
                "product": "electric arc furnace dust",
            }
            assert data == before
            for change in ({"amount": dust["amount"] * 2}, {"comment": None}, {"formula": "x"}, {"database": "other"}):
                assert not reviewed_exchange_edits({**data, "exchanges": [{**dust, **change}]}, source)
            assert not reviewed_exchange_edits({**data, "exchanges": [dust, dust]}, source)
            assert not reviewed_exchange_edits({**data, "code": "another"}, source)


def test_packaged_helpers_balance_transformed_land_area():
    for key, recipe in audit.load_uvek_technosphere_resource()["recipes"].items():
        areas = {"from": [], "to": []}
        for row in recipe["inputs"]:
            name = row.get("name", "")
            if not name.startswith("Transformation, "):
                continue
            assert row["type"] == "biosphere", key
            assert row["categories"] == ["natural resource", "land"], key
            assert row["unit"] == "square meter", key
            areas[name.split()[1]].append(row["amount"])
        assert bool(areas["from"]) == bool(areas["to"]), key
        assert sum(areas["to"]) == pytest.approx(sum(areas["from"]), rel=1e-12, abs=0), key


def test_pond_helpers_count_the_footprint_once_and_occupation_over_time():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    recipes = audit.load_uvek_technosphere_resource()["recipes"]
    generated = reviewed_landfill_recipes()
    years = {
        "clic-bigadic-colemanite-rejects": 20,
        "clic-kirka-tincal-pond": 20,
        "clic-kirka-borax-decahydrate-pond": 20,
        "clic-kirka-borax-pentahydrate-pond": 20,
        "clic-north-american-electrolysis-scrubber-sludge-pond": 30,
        "clic-roe-electrolysis-scrubber-sludge-pond": 30,
    }
    for key, duration in years.items():
        recipe = recipes[key]
        if key in generated:
            assert recipe == generated[key]
        land = [row for row in recipe["inputs"] if row.get("categories") == ["natural resource", "land"]]
        assert len(land) == 3, key
        flows = {row["name"]: row for row in land}
        area = flows["Transformation, to dump site"]["amount"]
        assert flows["Transformation, from unknown"]["amount"] == area > 0, key
        occupation = flows["Occupation, dump site"]
        assert occupation["unit"] == "square meter-year", key
        assert occupation["amount"] == pytest.approx(area * duration), key
        assert any("unknown prior land use" in note for note in recipe["evidence"]), key


def test_north_american_scrubber_pond_keeps_the_lined_pond_boundary():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    recipes = audit.load_uvek_technosphere_resource()["recipes"]
    key = "clic-north-american-electrolysis-scrubber-sludge-pond"
    assert recipes[key] == reviewed_landfill_recipes()[key]
    assert recipes[key]["inputs"] == [
        {**row, "location": "RNA"} if row["unit"] == "kilowatt hour" else row
        for row in recipes["clic-roe-electrolysis-scrubber-sludge-pond"]["inputs"]
    ]


def test_bell_bay_slag_stockpile_excludes_jigging_and_permanent_landfill():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-bell-bay-silicomanganese-slag-stockpiling"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    purchases = {e["name"]: e["amount"] for e in recipe["inputs"] if e["type"] == "technosphere"}
    water = "Tap water, water balance according to MoeK 2013, at user"
    diesel = "Diesel, burned in building machine, average"
    assert set(purchases) == {diesel, water}
    assert purchases[diesel] == pytest.approx(0.530016 * 35.7 / 1000)
    flows = {(e["name"], tuple(e["categories"])): e["amount"] for e in recipe["inputs"] if e["type"] == "biosphere"}
    area = 97_000 * 6 / 7 / 114_138_500
    assert flows["Occupation, industrial area", ("natural resource", "land")] == pytest.approx(area)
    assert flows["Water", ("air",)] * 1000 == pytest.approx(purchases[water])
    particles = sum(amount for (name, _), amount in flows.items() if name.startswith("Particulate Matter"))
    assert particles == pytest.approx((37e-6 + area * 3504 / 10_000) * 19 / 24)
    assert flows["Manganese II", ("water", "ground-")] == pytest.approx(697.5 * area * 0.37 * 1e-7)


@pytest.mark.parametrize(
    ("record", "index", "rid", "mass", "lining", "row"),
    [
        (4331, 14, "bp-cd0d149812e04170", 0.06762049999528617, 0.03520506834596027, 111),
        (4347, 15, "bp-67f8423a34757c5d", 0.03273165278489813, 0.01198556127475394, 98),
    ],
)
def test_mixed_smelter_carbon_preserves_separate_lining_and_requires_the_other_waste_rows(
    record, index, rid, mass, lining, row
):
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-collected-smelter-carbon-mixture"
    resource = audit.load_uvek_technosphere_resource()
    recipe = resource["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    assert audit.reviewed_helper_provenance(resource)[key] == "uvek_or_public"
    road, disposal = recipe["inputs"]
    assert (road["unit"], road["amount"]) == ("ton kilometer", 0.01)
    assert disposal["name"] == "Disposal, asphalt, 0.1% water, to sanitary landfill"
    assert (disposal["location"], disposal["unit"], disposal["amount"]) == ("CH", "kilogram", 1)
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rid]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    (scope,) = [item for item in audit.reviewed_recipe_alternatives(decision) if item["recipe_id"] == key]
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (link,) = [
        link
        for r in proof["reviewed_supplier_intent_notes"]
        for link in r["links"]
        if (link["consumer_id"], link["exchange_index"]) == (record, index)
    ]
    owner = link["runtime_owner"]
    assert link["archived_amount"] == pytest.approx(-mass)
    assert link["archived_comment"].endswith(f"row {row}.")
    assert scope["exchange_match"] == {"amount": link["archived_amount"], "comment": link["archived_comment"]}
    required = scope["required_inputs"]
    (separate,) = [q for q in required if q["amount"] == pytest.approx(-lining)]
    assert "pot liner" in separate["name"]
    identity = tuple(decision["witnesses"]["source"]["identity"])
    demand = {**dict(zip(audit.FIELDS, identity, strict=True)), **scope["exchange_match"], "type": "technosphere"}
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[identity])[identity]
    product = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**product, "type": "production", "amount": 1}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    for code in (owner["code"], *link["runtime_code_aliases"]):
        activity = {**product, "code": code, "exchanges": [production, demand, *required]}
        for change in [[], [demand, *required], [q for q in required if q is not separate]]:
            changed = {**activity, "exchanges": [production, demand, *change]}
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=changed, exchange=demand
            ) == ("outside_foreground_scope", rid)
        document = audit.document([activity], context)
        result = audit.execute_background_migration(
            document, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
        )
        assert result.succeeded, result.report.to_json()
        assert document.data == [activity]
        converted, *helpers = result.value.data
        for target, expected in ((key, mass), ("clic-mixed-spent-pot-lining-landfill", lining)):
            (helper,) = [h for h in helpers if h["brightpath_conversion"]["recipe_id"] == target]
            (receipt,) = [x for x in converted["exchanges"] if x.get("input", (None, None))[1] == helper["code"]]
            assert receipt["amount"] == pytest.approx(expected)


def test_iai_carbon_landfills_keep_anode_residue_and_bath_skimmings_separate():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [r for r in proof["reviewed_supplier_intent_notes"] if r["basis"].startswith("IAI row 91 ")]
    rule_id = "bp-67f8423a34757c5d"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    resource = audit.load_uvek_technosphere_resource()
    authored = reviewed_landfill_recipes()
    climates = {
        "moist": (0.302829325, {4336, 4337, 4341, 4342, 4346}),
        "wet": (0.452170180, {4330, 4364, 4365}),
        "dry": (0.113190829, {4359, 4360}),
        "hyperarid": (0.259575421, {4355, 4356}),
    }
    assert {link["consumer_id"] for link in review["links"]} == set().union(*(ids for _, ids in climates.values()))
    for link in review["links"]:
        rid = link["consumer_id"]
        (climate,) = [key for key, (_, ids) in climates.items() if rid in ids]
        stage = "anode" if rid in {4330, 4336, 4341, 4346, 4355, 4359, 4364} else "electrolysis"
        key = f"clic-{stage}-carbon-landfill-{climate}"
        owner = link["runtime_owner"]
        (alternative,) = [
            a
            for a in decision["recipe_alternative"]
            if a["exchange_match"] == {"amount": link["archived_amount"], "comment": link["archived_comment"]}
        ]
        assert alternative["recipe_id"] == key
        assert alternative["foregrounds"] == [{"code": owner["code"], "identity": owner["identity"]}]
        assert alternative["runtime_foreground_codes"] == {link["runtime_code_aliases"][0]: owner["code"]}
        recipe = resource["recipes"][key]
        assert recipe == authored[key]
        inputs = recipe["inputs"]
        road = [e["amount"] for e in inputs if e["name"].startswith("Transport, freight, lorry")]
        assert road == ([0.05, 0.12 * 0.04] if climate == "dry" else [0.05])
        assert sum(e["amount"] for e in inputs if e["name"].startswith("Process-specific burdens")) == 1
        assert sum(e["amount"] for e in inputs if e["name"].startswith("Disposal, cement")) == (
            0.3 if climate == "dry" else 0
        )
        releases = [e for e in inputs if e["type"] == "biosphere"]
        assert {e["categories"][0] for e in releases} == ({"soil", "air"} if climate == "hyperarid" else {"water"})
        fluoride = sum(e["amount"] for e in releases if e["name"] == "Fluoride")
        airborne = sum(e["amount"] * 18.998 / 20.006 for e in releases if e["name"] == "Hydrogen fluoride")
        assert fluoride + airborne == pytest.approx((0.04 if stage == "anode" else 0.349) * climates[climate][0])
        if climate == "hyperarid":
            assert airborne == pytest.approx(fluoride / 9)


def test_vanadium_dust_landfills_include_conditioning_and_distinguish_collection():
    from scripts.review_clic_landfill import IRON_DUST, LADLE_DUST, MAPOCHS_DUST, reviewed_landfill_recipes

    packaged = audit.load_uvek_technosphere_resource()["recipes"]
    authored = reviewed_landfill_recipes()
    decisions = audit.load_uvek_quality_review()["decisions"]
    gate = decisions["bp-74f6b87ceceb64ff"]
    market = decisions["bp-48a25254b225ab37"]
    assert all(d["alternatives_only"] and d["confidence"] == "medium" for d in (gate, market))
    assert {a["recipe_id"] for a in gate["recipe_alternative"]} == {IRON_DUST, LADLE_DUST}
    (collected,) = market["recipe_alternative"]
    assert collected["recipe_id"] == MAPOCHS_DUST
    assert collected["exchange_match"] == {"amount": -0.000231890089403742, "comment": None}
    assert packaged[MAPOCHS_DUST] == authored[MAPOCHS_DUST]
    haul, treatment = packaged[MAPOCHS_DUST]["inputs"]
    assert (haul["unit"], haul["amount"]) == ("ton kilometer", 0.05)
    assert treatment == {"recipe": LADLE_DUST, "amount": 1}
    chromium_fraction = 2 * 51.9961 / (2 * 51.9961 + 3 * 15.999)
    for key, oxide in ((IRON_DUST, 0.1 / 41), (LADLE_DUST, 0.0055)):
        assert packaged[key] == authored[key]
        inputs = packaged[key]["inputs"]
        tech = {e["name"]: e["amount"] for e in inputs if e["type"] == "technosphere"}
        assert tech["Cement, unspecified, at plant"] == 0.4
        assert tech["Tap water, water balance according to MoeK 2013, at user"] == 0.6
        assert tech["Disposal, cement, hydrated, 0% water, to residual material landfill"] == 1
        assert tech["Process-specific burdens, residual material landfill"] == 1
        assert tech["Residual material landfill facility"] * 480e6 == pytest.approx(1)
        assert sum(v for k, v in tech.items() if k.startswith("Transport,")) == pytest.approx(0.4 * (0.1 + 0.04))
        chromium = {e["categories"][1]: e["amount"] for e in inputs if e["name"] == "Chromium VI"}
        potential = oxide * chromium_fraction
        assert set(chromium) == {"surface water", "ground-, long-term"}
        assert chromium["surface water"] == pytest.approx(potential * 0.001641816252)
        assert sum(chromium.values()) == pytest.approx(potential * 0.6268964581)
        assert 0 < sum(chromium.values()) < potential


def test_secure_landfill_counts_binder_water_collection_and_leachate_once():
    from scripts.review_clic_landfill import MINERAL, SLUDGE, reviewed_landfill_recipes

    packaged = audit.load_uvek_technosphere_resource()["recipes"]
    authored = reviewed_landfill_recipes()
    for recipe_id, share in ((MINERAL, 48346.1 / (48346.1 + 22635.6)), (SLUDGE, 1)):
        recipe = packaged[recipe_id]
        assert recipe == authored[recipe_id]
        tech = {e["name"]: e["amount"] for e in recipe["inputs"] if e["type"] == "technosphere"}
        water = {(e["name"], tuple(e["categories"])): e["amount"] for e in recipe["inputs"] if e["type"] == "biosphere"}
        assert len(tech) + len(water) == len(recipe["inputs"])
        placed = 1 + share * (168647 + 270856) / 483461
        assert tech["Process-specific burdens, residual material landfill"] == pytest.approx(placed)
        assert tech["Residual material landfill facility"] * 480e6 == pytest.approx(placed)
        assert tech["Portland cement, strength class Z 42.5, at plant"] == pytest.approx(share * 80 / 526)
        assert tech["Tap water, water balance according to MoeK 2013, at user"] == pytest.approx(
            15000 / 918890 + share * (270856 - 196683) / 483461
        )
        assert tech["Transport, freight, lorry, 16t-32t gross weight, fleet average"] == pytest.approx(
            0.05 + 0.12 * share * 168647 / 483461
        )
        assert water["Chloride", ("water", "ground-")] * 1e6 == pytest.approx(27.65 * (1 - share) + 62.94 * share)
        chromium = sum(v for (name, _), v in water.items() if name.startswith("Chromium"))
        assert chromium * 1e6 == pytest.approx(0.0495 * (1 - share) + 0.00407 * share)


@pytest.mark.parametrize("hydrate, dry_kg", [("pentahydrate", 0.5625), ("decahydrate", 0.4156)])
def test_kirka_pond_keeps_the_two_solid_loads_separate(hydrate, dry_kg):
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = f"clic-kirka-borax-{hydrate}-pond"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    assert recipe["unit"] == "cubic meter"
    decision = audit.load_uvek_quality_review()["decisions"]["bp-44f5b32d2b6edbcb"]
    (scope,) = [row for row in audit.reviewed_recipe_alternatives(decision) if row["recipe_id"] == key]
    volume = -scope["exchange_match"]["amount"]
    inputs = {e["name"]: e["amount"] * volume for e in recipe["inputs"]}
    stored = dry_kg / 2500 + dry_kg * (1 - 0.60) / 0.60 / 1000
    assert inputs["Transformation, to dump site"] == pytest.approx(2_360_987 * stored / 20_000_000)
    returned = inputs["Electricity, low voltage, at grid"] * 3_600_000 * 0.65 / (9.81 * 30)
    assert returned + dry_kg / 0.60 == pytest.approx(dry_kg / 0.20)
    assert not any("sewage" in name.lower() or "water" in name.lower() for name in inputs)


def test_thiourea_counts_recovered_crystals_once_and_treats_the_two_stack_gases():
    from scripts.review_clic_supplier_endpoints import reviewed_copper_thiourea

    recipe = audit.load_uvek_technosphere_resource()["recipes"]["clic-copper-thiourea"]
    assert recipe == reviewed_copper_thiourea()
    assert recipe["location"] == "CN" and recipe["unit"] == "kilogram"
    amounts = {e["name"]: e["amount"] for e in recipe["inputs"]}
    output = 39_988.98 + 201.54 * 0.995
    powder = amounts["Calcium carbide, technical grade, at plant"] * output / 0.77
    assert powder == pytest.approx(84_193.34)
    assert amounts["Fluorspar, 97%, at plant"] * output == pytest.approx(0.02 * powder)
    assert amounts["Hydrogen sulphide, H2S, at plant"] * output == pytest.approx(18_345.60)
    assert amounts["Steam, for chemical processes, at plant"] * output == pytest.approx(3.3 * 7200)
    assert (amounts["Ammonia"] + amounts["Hydrogen sulfide"]) * output == pytest.approx(338.17 * 0.01)
    # Use the reported stack ratio. The rounded hourly rates differ from the annual total by 0.36%.
    assert amounts["Hydrogen sulfide"] / amounts["Ammonia"] == pytest.approx(0.206 / 0.028)
    scrubbed_sulfur = amounts["Hydrogen sulfide"] * 99 / 34.08
    assert amounts["Sulfate"] / 96.06 == pytest.approx(
        scrubbed_sulfur + amounts["Sulphuric acid, liquid, at plant"] / 98.08
    )
    assert amounts["Sodium I"] / 22.99 == pytest.approx(2 * scrubbed_sulfur)
    assert not any("thiocyanate" in name.lower() or "Nitrogen, liquid" in name for name in amounts)


def test_titanium_residues_keep_each_stage_and_only_the_recorded_waste_mass():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    decision = audit.load_uvek_quality_review()["decisions"]["bp-051e3bcf923531a1"]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    matches = {entry["exchange_match"]["amount"]: entry for entry in decision["recipe_alternative"]}
    assert set(matches) == {-0.000162, -0.0416, -0.093}
    recipes = reviewed_landfill_recipes()
    provider = audit.PackageCatalogProvider()
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    for code, reference, amounts, stages in (
        ("rawclic-reviewed-0649", 1.62, [0.000162], ["electrolysis-salt"]),
        ("rawclic-reviewed-0650", 1, [0.0416, 0.093], ["slag-furnace-dust", "reduction-salt"]),
    ):
        entry = matches[-amounts[0]]
        (alias,) = entry["runtime_foreground_codes"]
        assert entry["foregrounds"][0]["code"] == code
        owner = dict(zip(audit.FIELDS, entry["foregrounds"][0]["identity"], strict=True))
        waste = [{**source, "type": "technosphere", **matches[-mass]["exchange_match"]} for mass in amounts]
        production = {**owner, "type": "production", "amount": reference}
        activity = {**owner, "code": alias, "exchanges": [production, *waste]}
        result = audit.execute_background_migration(
            audit.document([activity], context), audit.TARGET, provider, audit.POLICY
        )
        assert result.succeeded, result.report.to_json()
        converted, *services = result.value.data
        assert [e["amount"] for e in converted["exchanges"]] == [reference, *amounts]
        by_code = {h["code"]: h["brightpath_conversion"]["recipe_id"] for h in services}
        assert [by_code[e["input"][1]] for e in converted["exchanges"][1:]] == [
            f"clic-titanium-{stage}-landfill" for stage in stages
        ]
        for key in by_code.values():
            inputs = recipes[key]["inputs"]
            assert [r["amount"] for r in inputs if r["type"] == "technosphere"] == [0.05, 1, 1 / 480_000_000]
            ions = {r["name"] for r in inputs if r["type"] == "biosphere"}
            if "furnace" in key:
                assert {"Titanium ion", "Iron ion"} <= ions and "Chloride" not in ions
            elif "reduction" in key:
                assert ions == {"Magnesium", "Chloride"}
                chloride = sum(r["amount"] for r in inputs if r["name"] == "Chloride")
                assert chloride == pytest.approx(70.9 / 95.205 * 0.999999998)
            else:
                assert ions == {"Magnesium", "Chloride", "Potassium I", "Sodium I"}

        # The otherwise identical waste rows in the sponge record must not be interchangeable.
        changed = deepcopy(activity)
        changed["exchanges"][1]["comment"] = matches[-0.093]["exchange_match"]["comment"]
        document = audit.document([changed], context)
        blocked = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert not blocked.succeeded and blocked.value is document and not blocked.report.changes
        assert any(i.code == "migration.uvek_supplier_quality_blocked" for i in blocked.report.issues)


@pytest.mark.parametrize(
    "code, sulfate, chloride, rutile, ilmenite, concentrate",
    [
        ("rawclic-reviewed-0654", 0.8265, 0.1235, 0.226873, 1.727385, 3.028263555634807),
        (
            "rawclic-reviewed-0655",
            1.379108960453863,
            0.2060737527114968,
            0.3201813405639913,
            2.882337727348574,
            4.962534005021432,
        ),
    ],
)
def test_titanium_processing_preserves_the_separate_minerals(code, sulfate, chloride, rutile, ilmenite, concentrate):
    decisions = audit.load_uvek_quality_review()["decisions"]
    rules = ("bp-8234ce1d9d219725", "bp-46b6ec54a7ac68a6", "bp-1eae1e68644da18f", "bp-32a521eeeab120ce")
    purchases = []
    minerals = {}
    for rule_id in rules:
        decision = decisions[rule_id]
        (entry,) = [alt for alt in decision["recipe_alternative"] if alt["foregrounds"][0]["code"] == code]
        source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
        purchases.append({**source, "type": "technosphere", **entry["exchange_match"]})
        minerals.update(
            {
                row["reference product"]: row
                for row in entry["required_inputs"]
                if row["name"].startswith(("concentration of", "mining and concentration of"))
            }
        )
    assert [row["amount"] for row in purchases] == [0.05, sulfate, chloride, 0.198]
    assert {k: v["amount"] for k, v in minerals.items()} == {
        "rutile": rutile,
        "ilmenite": ilmenite,
        "heavy mineral concentrate": concentrate,
    }
    assert rutile == pytest.approx(1.13 * chloride + 0.441 * 0.198)
    assert ilmenite == pytest.approx(2.09 * sulfate)
    identity = dict(zip(audit.FIELDS, entry["foregrounds"][0]["identity"], strict=True))
    (alias,) = entry["runtime_foreground_codes"]
    activity = {
        **identity,
        "code": alias,
        "exchanges": [{**identity, "type": "production", "amount": 1}, *purchases, *minerals.values()],
    }
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    targets = {audit._identity(row) for row in minerals.values()}
    provider = audit.PackageCatalogProvider()
    before = deepcopy(activity)
    result = audit.execute_background_migration(
        audit.document([activity], context), audit.TARGET, provider, audit.POLICY, targets
    )
    assert result.succeeded, result.report.to_json()
    assert activity == before
    owner, *helpers = result.value.data
    assert [e["amount"] for e in owner["exchanges"]] == [e["amount"] for e in before["exchanges"]]
    assert {audit._identity(e) for e in owner["exchanges"][5:]} == targets
    outputs = {h["code"]: h["brightpath_conversion"]["recipe_id"] for h in helpers}
    assert [outputs[e["input"][1]] for e in owner["exchanges"][1:5]] == [
        "clic-kroll-sponge-processing",
        "clic-ilmenite-sulfate-pigment-processing",
        "clic-rutile-chloride-pigment-processing",
        "clic-rutile-tetrachloride-processing",
    ]
    assert len(outputs) == 6

    # The ordinary chloride pigment approval must not take over if a reviewed
    # foreground no longer buys the expected concentrate.
    missing = {**activity, "exchanges": [e for e in activity["exchanges"] if e is not minerals["rutile"]]}
    doc = audit.document([missing], context)
    stopped = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY, targets)
    assert not stopped.succeeded and stopped.value is doc and not stopped.report.changes
    assert any(i.code == "migration.uvek_supplier_quality_blocked" for i in stopped.report.issues)


def test_titanium_required_inputs_are_unique_fixed_and_bound_to_the_approval():
    from brightpath.background.uvek_quality import _valid_recipe_alternative

    resource = audit.load_uvek_technosphere_resource()
    rule_id = "bp-1eae1e68644da18f"
    decision = deepcopy(audit.load_uvek_quality_review()["decisions"][rule_id])
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    entry = decision["recipe_alternative"][0]
    owner = entry["foregrounds"][0]
    purchase = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", **entry["exchange_match"]}
    first, *others = entry["required_inputs"]

    def outcome(inputs, code=owner["code"], *, unrelated=False):
        foreground = dict(zip(audit.FIELDS, owner["identity"], strict=True), code=code, exchanges=[purchase, *inputs])
        if unrelated:
            foreground = independent_buyer(foreground, "another-titanium-user")
        return audit.screen_uvek_supplier(
            resource, candidates, {rule_id: decision}, set(), foreground=foreground, exchange=purchase
        )[0]

    assert outcome(entry["required_inputs"]) == outcome([], unrelated=True) == "keep"
    assert outcome([], "other-owner") == "outside_foreground_scope"
    assert outcome(others) == "outside_foreground_scope"
    assert outcome([first, first, *others]) == "outside_foreground_scope"
    for change in ({"amount": 2}, {"formula": "x"}, {"minimum": 0}, {"comment": "another use"}, {"location": "UN"}):
        assert outcome([{**first, **change}, *others]) == "outside_foreground_scope"
    first["amount"] *= 2
    assert outcome(entry["required_inputs"]) == "stale"
    entry["required_inputs"].append(first)
    assert not _valid_recipe_alternative(decision)


def test_titanium_processing_uses_the_joint_kroll_power_and_active_reagent_masses_once():
    from scripts.review_clic_supplier_endpoints import (
        reviewed_chloride_pigment_processing,
        reviewed_kroll_processing,
        reviewed_sulfate_pigment_processing,
    )

    recipes = audit.load_uvek_technosphere_resource()["recipes"]
    steps = {
        **reviewed_kroll_processing(),
        "clic-ilmenite-sulfate-pigment-processing": reviewed_sulfate_pigment_processing(),
        "clic-rutile-chloride-pigment-processing": reviewed_chloride_pigment_processing(),
    }
    for key, recipe in steps.items():
        assert recipe == recipes[key]
        assert all(row["amount"] > 0 for row in recipe["inputs"])
        assert not any(
            row.get("name", "").startswith(("Rutile,", "Ilmenite,", "Titanium dioxide", "Titanium tetrachloride"))
            for row in recipe["inputs"]
        )

    def inputs(key):
        return {e.get("name", e.get("recipe")): e["amount"] for e in recipes[key]["inputs"]}

    reduction = inputs("clic-kroll-sponge-processing")
    precursor = inputs("clic-rutile-tetrachloride-processing")
    grid = "Electricity, medium voltage, at grid"
    assert reduction[grid] + 3.96 * precursor[grid] == pytest.approx(20)
    assert "Chlorine, gaseous, membrane cell, at plant" not in reduction
    assert "Magnesium, at plant" not in precursor
    salt = "clic-kroll-scrubber-liquor-salt-recovery"
    recovery = inputs(salt)
    assert recovery["Hydrogen peroxide, 50% in H2O, at plant"] == pytest.approx(
        (96.5 / 74.44 - 4 / 126.04) * 34.0147, abs=0.0005
    )
    assert recovery["Hydrochloric acid, 30% in H2O, at plant"] == pytest.approx(
        (2 * 19.7 / 105.99 + 13.3 / 40) * 36.46, abs=0.0005
    )
    carbon = "Carbon dioxide, fossil"
    assert 3.96 * (precursor[carbon] + precursor[salt] * recovery[carbon]) == pytest.approx(0.75)
    sulfate = inputs("clic-ilmenite-sulfate-pigment-processing")
    chloride = inputs("clic-rutile-chloride-pigment-processing")
    assert sulfate["Sulfate"] / sulfate["Sulphuric acid, liquid, at plant"] == pytest.approx(0.591 / (4 * 0.94))
    assert chloride[carbon] == pytest.approx(0.923 + 5.7 * 0.056)


def test_recovered_chlorine_splits_only_the_joint_cell_inputs():
    from scripts.review_clic_supplier_endpoints import reviewed_recovered_chlorine

    recipe = audit.load_uvek_technosphere_resource()["recipes"]["clic-chinese-recovered-chlorine"]
    assert recipe == reviewed_recovered_chlorine()

    def amount(prefix):
        return sum(e["amount"] for e in recipe["inputs"] if e.get("name", "").startswith(prefix))

    assert amount("Electricity") == pytest.approx(0.15097643)
    assert amount("Calcium chloride") == pytest.approx(220 * 0.94 * 0.03546349 / 56_000)
    assert amount("Sulphuric acid") == pytest.approx(680 * 0.98 / 56_000)
    assert amount("Chlorine") == pytest.approx(0.47 / 56_000)
    assert amount("Hydrochloric acid") == pytest.approx(0.75 / 56_000)
    assert amount("Disposal, salt") + amount("Process-specific burdens") == pytest.approx(3100 * 0.03546349 / 56_000)
    assert not amount("Titanium dioxide") and not amount("Magnesium") and not amount("Chlorine, liquid")
    assert all(e["amount"] > 0 for e in recipe["inputs"])


def test_kirka_casting_flux_balances_ore_residues_water_and_delivery():
    from scripts.review_clic_supplier_endpoints import reviewed_kirka_borax

    key = "clic-kirka-borax-colombia"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_kirka_borax()
    assert recipe["location"] == "CO" and recipe["unit"] == "kilogram"
    inputs = {e.get("name") or e["recipe"]: e["amount"] for e in recipe["inputs"]}
    coarse = inputs["clic-kirka-screened-clay-dump"]
    fines = inputs["clic-kirka-borax-pentahydrate-pond"] * 721 * 0.40
    feed = 527_500 / (200_082 - 739)
    oxide = feed * 0.95 * 0.2536
    assert inputs["Borax"] * 139.24 / 381.37 == pytest.approx(oxide)
    assert 0.484 + coarse * 0.0678 + fines * 0.1915 == pytest.approx(oxide)
    incoming = feed + inputs["Soda, powder, at plant"] + inputs["clic-tailings-polyacrylamide-powder"]
    assert incoming + 1000 * inputs["Water, well, in ground"] == pytest.approx(
        1 + coarse / 0.8 + fines / 0.6 + 1000 * inputs["Water"]
    )
    assert inputs["Natural gas, high pressure, at consumer"] == pytest.approx(5.378, abs=0.001)
    assert inputs["Electricity, medium voltage, at grid"] == pytest.approx(0.00842, abs=0.00001)
    freight = sum(e["amount"] for e in recipe["inputs"] if e.get("unit") == "ton kilometer")
    assert freight == pytest.approx((336 + (1 + 1.572 / 1200) * (10_990 + 426)) / 1000)


def test_aitik_lime_sludge_only_adds_the_solids_share_of_pond_land():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-aitik-lime-sludge"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    assert recipe["unit"] == "cubic meter" and recipe["location"] == "SE"
    sludge = 6.329856966756014e-05
    solids = sludge * 1000 * 0.034
    assert sludge * 306_642_000 == pytest.approx(19_410)
    assert all(e["type"] == "biosphere" and e["categories"] == ["natural resource", "land"] for e in recipe["inputs"])
    inputs = {e["name"]: e["amount"] * sludge for e in recipe["inputs"]}
    area = solids * 14_000_000 / 750_000_000_000
    assert inputs == pytest.approx(
        {
            "Occupation, dump site": solids * 13_000_000 / ((36_360_915 - 306_642) * 1000),
            "Transformation, from unknown": area,
            "Transformation, to dump site": area,
        }
    )


def test_bandirma_borogypsum_respects_the_boron_sulfur_and_arsenic_balances():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-bandirma-borogypsum"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    assert recipe["unit"] == "cubic meter"
    volume = 0.9171 / 721
    inputs = {}
    for exchange in recipe["inputs"]:
        name = exchange["name"]
        inputs[name] = inputs.get(name, 0) + exchange["amount"] * volume
    wet = inputs["Process-specific burdens, residual material landfill"]
    dry = wet * 0.60
    assert dry * 0.0652 + 69.62 / (2 * 61.83) == pytest.approx(1.5 * 0.43)
    assert inputs["Boron"] == pytest.approx(dry * 0.0652 * 2 * 10.81 / 69.62)
    assert inputs["Sulfate"] == pytest.approx(dry * 0.4161)
    assert 96.06 / (3 * 61.83) < inputs["Sulfate"] < 0.9 * 0.96 * 96.06 / 98.08
    assert 0 < inputs["Arsenic ion"] <= 1.5 * 6e-6 * 149.84 / 197.84
    assert inputs["Residual material landfill facility"] == pytest.approx(wet / 1750 / 300_000)
    (haul,) = [v for k, v in inputs.items() if k.startswith("Transport, ")]
    assert haul == pytest.approx(wet * 4 / 1000)
    assert not any("sewage" in name.lower() or "gypsum" in name.lower() for name in inputs)


def test_bigadic_rejects_separate_coarse_rock_from_pond_fines_and_count_water_once():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-bigadic-colemanite-rejects"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    inputs = {e["name"]: e["amount"] * 0.349 for e in recipe["inputs"]}
    coarse = inputs["Disposal, non-sulfidic tailings, off-site"]
    fines = 0.349 - coarse
    assert fines / (3.1012 + fines) == pytest.approx(0.08)
    assert 0.05 < coarse * 536_700 / (330 * 24 * 30) < 0.35
    volume = fines / 2420 + fines * 0.40 / 0.60 / 1000
    assert inputs["Excavation, hydraulic digger, average"] == pytest.approx(volume * 1.23 / 9.4)
    assert inputs["Occupation, dump site"] == pytest.approx(volume * 20 / 9.4)
    assert not any("water" in name.lower() or "overburden" in name.lower() for name in inputs)
    discharge = 3.1012 - fines * 0.40 / 0.60
    assert inputs["Strontium II"] == pytest.approx(discharge * 14e-6)
    assert inputs["Boron"] == pytest.approx(discharge * 545e-6)
    assert inputs["Boron"] < fines * 0.108 * 2 * 10.81 / 69.62
    assert inputs["Arsenic ion"] == pytest.approx(discharge * 0.5e-6)
    assert inputs["Arsenic ion"] < fines * 0.000193 * 2 * 74.92 / 197.84


def test_kirka_screen_rejects_keep_the_dry_mass_and_bound_the_dissolved_salt():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-kirka-screened-clay-dump"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    inputs = {e["name"]: e["amount"] for e in recipe["inputs"]}
    assert inputs["Disposal, non-sulfidic tailings, off-site"] == 1
    assert inputs["Diesel, burned in building machine, with particle filter"] == pytest.approx(0.009125, rel=1e-4)
    assert not any("pond" in name.lower() or "sewage" in name.lower() for name in inputs)
    assert sum(v for k, v in inputs.items() if k.startswith("Particulate Matter")) == pytest.approx(4.0787e-5, rel=1e-4)
    boron = inputs["Boron"]
    assert 0 < boron < 0.0399 * 2 * 10.81 / 69.62
    assert inputs["Sodium I"] / 22.99 == pytest.approx(boron / (2 * 10.81))


def test_kirka_tincal_pond_charges_the_whole_slurry_only_once():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (item, link)
        for item in proof["inactive_background_supplier_reviews"]
        for link in item["links"]
        if link["consumer_id"] == 4405
    ]
    owner = link["runtime_owner"]
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    sludge, solids = [
        {
            **dict(zip(audit.FIELDS, row["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": row["archived_amount"],
            "database": link["archived_database"],
        }
        for row in (review, link["remove_spurious_purchase_when_present"])
    ]
    water = {"name": "Water", "type": "biosphere", "categories": ("water",), "unit": "cubic meter", "amount": 0.003375}
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    for code in (owner["code"], *link["runtime_code_aliases"]):
        dataset = {**identity, "code": code, "exchanges": [solids, sludge, water]}
        assert not reviewed_clic_exchange_blockers([dataset], source)
        assert prepare_clic_foregrounds([dataset], source)
        assert dataset["exchanges"] == [solids, water]
        assert not prepare_clic_foregrounds([dataset], source)
        for other in ([], [solids, solids.copy()], [{**solids, "amount": -0.7375}], [{**solids, "comment": "new"}]):
            changed = {**dataset, "exchanges": [sludge, *other, water]}
            assert reviewed_clic_exchange_blockers([changed], source)
            assert not prepare_clic_foregrounds([changed], source)

    key = "clic-kirka-tincal-pond"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    assert recipe["unit"] == "kilogram"
    dry = -solids["amount"]
    assert dry == (1_150_000 - 800_000) / 800_000 == 0.4375
    assert -sludge["amount"] * 721 == pytest.approx(125_000 / 800_000)
    inputs = {e["name"]: e["amount"] * dry for e in recipe["inputs"]}
    stored = dry / 2500 + dry * (1 / 0.60 - 1) / 1000
    assert inputs["Transformation, to dump site"] == pytest.approx(2_360_987 * stored / 20_000_000)
    returned = inputs["Electricity, low voltage, at grid"] * 3_600_000 * 0.65 / (9.81 * 30)
    assert returned + dry * (1 / 0.60 - 1) == pytest.approx(water["amount"] * 1000)
    assert not any("sewage" in name.lower() or "water" in name.lower() for name in inputs)


def test_ferronickel_landfill_keeps_sludge_mass_and_each_captured_metal_once():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-ferronickel-sludge-landfill"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    assert recipe["unit"] == "cubic meter"
    decision = audit.load_uvek_quality_review()["decisions"]["bp-44f5b32d2b6edbcb"]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    (scope,) = [row for row in audit.reviewed_recipe_alternatives(decision) if row["recipe_id"] == key]
    assert scope["runtime_foreground_codes"] == {"clic-88811782889b4ee7b70c570ec45b6d8f": "rawclic-reviewed-0399"}
    volume = -scope["exchange_match"]["amount"]
    inputs = recipe["inputs"]
    placed = sum(e["amount"] for e in inputs if e["name"] == "Process-specific burdens, sanitary landfill")
    assert volume * placed == pytest.approx(0.01)
    assert not any("digestion" in e["name"] or "cement" in e["name"] for e in inputs)
    loads = {
        "Arsenic ion": 1.01,
        "Cadmium II": 0.82,
        "Cobalt II": 0.33,
        "Lead II": 1.59,
        "Mercury II": 0.03591,
        "Nickel II": 0.32,
    }
    for metal, grams_per_tonne in loads.items():
        releases = [e for e in inputs if e["name"] == metal]
        assert len({tuple(e["categories"]) for e in releases}) == 4
        assert sum(e["amount"] for e in releases) * volume == pytest.approx(grams_per_tonne * 0.88e-6, abs=1e-16)


def test_magnesium_fluoride_balances_the_saleable_batch_and_prevents_double_counting():
    from scripts.review_clic_supplier_endpoints import reviewed_magnesium_fluoride

    recipe = reviewed_magnesium_fluoride()
    assert audit.load_uvek_technosphere_resource()["recipes"]["clic-chinese-magnesium-fluoride"] == recipe
    batch = 832.13
    inputs = {e["name"]: e["amount"] * batch for e in recipe["inputs"] if e.get("type") == "technosphere"}
    emissions = {
        (e["name"], e["categories"][0]): e["amount"] * batch for e in recipe["inputs"] if e.get("type") == "biosphere"
    }
    assert all(e["amount"] > 0 for e in recipe["inputs"])
    # The shared HF tank and workshop releases are outside the reaction balance.
    stack = next(e for e in recipe["inputs"] if e.get("name") == "Hydrogen fluoride" and len(e["categories"]) == 2)
    assert stack["amount"] * batch == pytest.approx(0.27 * 0.05)
    fluorine = 1197.99 * 35e-6
    assert emissions["Fluoride", "water"] == pytest.approx(fluorine * 0.1 * 0.55)
    salt = 830.27 + 0.02 + fluorine * 62.302 / (2 * 18.9985)
    acid = inputs["Hydrogen fluoride, at plant"] - 1340 * (0.018 + 0.012) / 1516.64
    assert (acid - 0.27) / (2 * 20.006) == pytest.approx(salt / 62.302)
    hydroxide = inputs["Magnesium sulphate, at plant"] * 58.319 / 120.366
    assert hydroxide - 0.31 == pytest.approx(salt * 58.319 / 62.302)
    assert hydroxide / 781 == pytest.approx(0.995, abs=0.001)
    assert acid / 1340 == pytest.approx(0.40, abs=0.003)
    assert inputs["Sodium hydroxide, 50% in H2O, production mix, at plant"] == pytest.approx(
        hydroxide * 2 * 39.997 / 58.319
    )
    assert inputs["Process-specific burdens, residual material landfill"] == pytest.approx(5 * 1197.99 / 1655.61)


def test_chinese_carbide_slag_counts_only_recovery_per_dry_kilogram():
    from scripts.review_clic_supplier_endpoints import reviewed_carbide_slag

    recipe = reviewed_carbide_slag()
    assert audit.load_uvek_technosphere_resource()["recipes"]["clic-chinese-recovered-carbide-slag"] == recipe
    assert recipe["unit"] == "kilogram" and "dry mass" in recipe["reference product"]
    inputs = {row["name"]: row["amount"] for row in recipe["inputs"] if row["type"] == "technosphere"}
    assert inputs == pytest.approx(
        {
            "Electricity, medium voltage, at grid": 0.0027,
            "Tap water, water balance according to MoeK 2013, at user": 0.35,
            "Facilities, chemical production": 46_994 / 1.2e9,
            "Disposal, facilities, chemical production": 46_994 / 1.2e9,
        }
    )
    annual = {row["name"]: row["amount"] * 2_344_000 for row in recipe["inputs"] if row["type"] == "biosphere"}
    assert annual == pytest.approx({"Acetylene": 72, "Hydrogen sulfide": 0.06, "Phosphine": 0.04})


def test_cantung_quebracho_keeps_the_powder_dose_and_counts_the_wood_once():
    from scripts.review_clic_supplier_endpoints import reviewed_cantung_quebracho

    resource = audit.load_uvek_technosphere_resource()
    ((key, recipe),) = reviewed_cantung_quebracho()
    assert resource["recipes"][key] == recipe
    assert audit.reviewed_helper_provenance(resource)[key] == "uvek_or_public"
    inputs = {e.get("name", e.get("recipe")): e["amount"] for e in recipe["inputs"]}
    active = inputs["clic-sodium-bisulfite-solution-delivered"]
    assert (0.92 - active) * 0.06 * 0.95 == pytest.approx(active)
    heat = inputs["xxx Wood chips, burned in cogen 6400kWth, emission control"]
    # The negative entries remove the generator's bundled fuel and transport only.
    assert {name: -value / heat for name, value in inputs.items() if value < 0} == pytest.approx(
        {
            "Wood chips, hardwood, wet, measured as dry mass, at sawmill": 0.01927,
            "Wood chips, softwood, wet, measured as dry mass, at sawmill": 0.03504,
            "Transport, freight, lorry, 16t-32t gross weight, fleet average": 0.00479,
        }
    )
    stored = inputs["Carbon dioxide, in air"] - inputs["Carbon dioxide, non-fossil"] - heat * 0.0984
    assert stored == pytest.approx((0.92 - active) * 0.5 * 44 / 12)
    assert inputs["Occupation, forest, extensive"] == pytest.approx(inputs["Wood, hard, standing"] * 800000 / 60)

    rule_id = "bp-cc620f28c2eab956"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities={source})[source]
    (scope,) = [alt for alt in audit.reviewed_recipe_alternatives(decision) if alt["recipe_id"] == key]
    assert scope["runtime_foreground_codes"] == {"clic-e911af6b6a0b4ac893178848a969ba6d": "rawclic-reviewed-0662"}
    (owner,) = scope["foregrounds"]
    demand = {**dict(zip(audit.FIELDS, source, strict=True)), **scope["exchange_match"], "type": "technosphere"}
    assert demand["amount"] == 0.01673563218390803
    assert "row 20" in demand["comment"]
    for code in (owner["code"], *scope["runtime_foreground_codes"]):
        for purchase, status in (
            (demand, "keep"),
            ({**demand, "amount": 0.002445977011494251}, "outside_foreground_scope"),
            ({**demand, "comment": demand["comment"].replace("row 20", "row 13")}, "outside_foreground_scope"),
        ):
            activity = dict(zip(audit.FIELDS, owner["identity"], strict=True), code=code, exchanges=[purchase])
            assert audit.screen_uvek_supplier(
                resource, candidates, {rule_id: decision}, set(), foreground=activity, exchange=purchase
            ) == (status, rule_id)


def test_flotation_pine_oil_keeps_the_reviewed_doses_and_does_not_cover_tannin():
    from scripts.clic_chemical_utilities import plant_units
    from scripts.review_clic_supplier_endpoints import reviewed_flotation_pine_oils

    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    provenance = audit.reviewed_helper_provenance(resource)
    recipes = dict(reviewed_flotation_pine_oils())
    assert len(recipes) == 2
    for key, recipe in recipes.items():
        assert recipe == resource["recipes"][key]
        assert provenance[key] == "uvek_or_public"
        inputs = {e["name"]: e["amount"] for e in recipe["inputs"] if e["type"] == "technosphere"}
        distance = {"CA": 2840, "CN": 450}[recipe["location"]]
        (road,) = [amount for name, amount in inputs.items() if name.startswith("Transport, freight")]
        assert road == pytest.approx(distance * (1 + 18.1 / 180) / 1000)
        assert inputs["Chemical plant, organics"] == plant_units(1000)
        pulp = inputs["Sulphate pulp, unbleached, at plant"]
        assert pulp * 1.0102 * 0.87 == pytest.approx(320 / 225)
        assert not any("soybean" in name.lower() for name in inputs)

    expected = {
        ("CN", 0.001163),
        ("CN", 0.0001805500634510418),
        ("CA", 0.002445977011494251),
        ("CA", 0.0004570114942528732),
    }
    for rule_id in ("bp-eac7046535697511", "bp-cc620f28c2eab956"):
        decision = decisions[rule_id]
        assert decision["confidence"] == "medium"
        source = tuple(decision["witnesses"]["source"]["identity"])
        candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities={source})[source]
        for scope in audit.reviewed_recipe_alternatives(decision):
            if scope["recipe_id"] not in recipes:
                continue
            (owner,) = scope["foregrounds"]
            demand = {**dict(zip(audit.FIELDS, source, strict=True)), **scope["exchange_match"], "type": "technosphere"}
            region = recipes[scope["recipe_id"]]["location"]
            assert owner["identity"][2] == region
            if demand["amount"] == 0.0001805500634510418:
                assert "PR16_Cu_CN_Pyro / row 13" in demand["comment"]
                assert scope["runtime_foreground_codes"] == {
                    "clic-911e59d47fcc41b6b760acbbc62350d8": "rawclic-reviewed-0187"
                }
            expected.remove((region, demand["amount"]))
            for code in (owner["code"], *scope["runtime_foreground_codes"]):
                activity = dict(zip(audit.FIELDS, owner["identity"], strict=True), code=code, exchanges=[demand])
                for purchase, status in (
                    (demand, "keep"),
                    ({**demand, "amount": 0.01673563218390803}, "outside_foreground_scope"),
                    ({**demand, "comment": "different formulation"}, "outside_foreground_scope"),
                ):
                    assert audit.screen_uvek_supplier(
                        resource, candidates, decisions, set(), foreground=activity, exchange=purchase
                    ) == (status, rule_id)
    assert not expected


def test_tungsten_ammonium_sulfide_is_delivered_solution_with_a_closed_material_balance():
    from scripts.review_clic_supplier_endpoints import reviewed_ammonium_sulfide

    key = "clic-tungsten-ammonium-sulfide-solution"
    resource = audit.load_uvek_technosphere_resource()
    recipe = resource["recipes"][key]
    assert recipe == reviewed_ammonium_sulfide()
    assert audit.reviewed_helper_provenance(resource)[key] == "uvek_or_public"
    inputs = {e["name"]: e["amount"] for e in recipe["inputs"] if e["type"] == "technosphere"}
    release = sum(e["amount"] for e in recipe["inputs"] if e["name"] == "Hydrogen sulfide")
    retained = inputs["Hydrogen sulphide, H2S, at plant"] - release
    assert retained * 68.141 / 34.081 == pytest.approx(0.17)
    assert release / retained == pytest.approx(0.4 / 31.6)
    ammonia = inputs["Ammonia, liquid, at regional storehouse"]
    assert ammonia / retained == pytest.approx(32.2 / 31.6)
    water = inputs["Tap water, water balance according to MoeK 2013, at user"]
    cooling = sum(e["amount"] * 1000 for e in recipe["inputs"] if e["name"] == "Water")
    assert retained + ammonia + water - cooling == pytest.approx(1)
    assert inputs["Transport, freight, lorry, 16t-32t gross weight, fleet average"] == pytest.approx(3200.1 / 14800)


def test_tungsten_hazardous_waste_keeps_collection_and_dry_disposal_separate_from_surface_landfill():
    from scripts.review_clic_landfill import SHANDONG, UNDERGROUND, reviewed_landfill_recipes

    recipes = audit.load_uvek_technosphere_resource()["recipes"]
    assert recipes[UNDERGROUND] == reviewed_landfill_recipes()[UNDERGROUND]
    haul, disposal = recipes[UNDERGROUND]["inputs"]
    assert haul == recipes[SHANDONG]["inputs"][0]
    assert (haul["amount"], haul["unit"]) == (0.05, "ton kilometer")
    assert disposal["name"] == "Disposal, hazardous waste, 0% water, to underground deposit"
    assert (disposal["location"], disposal["amount"], disposal["unit"]) == ("DE", 1, "kilogram")


def test_shandong_landfill_counts_water_recovery_and_cell_construction_once():
    from scripts.review_clic_landfill import SHANDONG, reviewed_landfill_recipes

    recipe = audit.load_uvek_technosphere_resource()["recipes"][SHANDONG]
    assert recipe == reviewed_landfill_recipes()[SHANDONG]
    inputs = {e.get("name", e.get("recipe")): e["amount"] for e in recipe["inputs"]}
    assert len(inputs) == len(recipe["inputs"])
    assert inputs["Transport, freight, lorry, 16t-32t gross weight, fleet average"] == 0.05
    assert inputs["Portland cement, strength class Z 42.5, at plant"] == pytest.approx(397.39 / 1000)
    assert inputs["clic-sodium-sulfide-primary-production"] == pytest.approx(150.91 / 1e6)
    assert inputs["clic-genesis-dry-sodium-thiosulfate"] == pytest.approx(52.47 / 1e6)
    assert inputs["Electricity, medium voltage, at grid"] * 1000 == pytest.approx(3.43 + 0.7828 * 35.3)
    assert inputs["Extrusion, plastic film"] * 0.976 == pytest.approx(0.02 * 0.94)
    assert inputs["Occupation, dump site"] == 0.00116
    assert not any("landfill" in name.lower() or "disposal" in name.lower() for name in inputs)
    assert not any(e.get("categories", [None])[0] == "water" for e in recipe["inputs"])


def test_iai_cathode_mass_energy_and_process_carbon_balance():
    from scripts.review_clic_cathode import BLOCK, IMPREGNATED

    recipes = audit.load_uvek_technosphere_resource()["recipes"]

    def inputs(recipe):
        rows = recipes[recipe]["inputs"]
        amounts = {row.get("recipe") or row["name"]: row["amount"] for row in rows}
        assert len(amounts) == len(rows)
        return amounts

    block, second = inputs(BLOCK), inputs(IMPREGNATED)
    binder = block["clic-coal-tar-pitch-aluminium-anode-binder"]
    assert block["clic-anode-grade-calcined-petroleum-coke"] + binder * 0.55 == pytest.approx(1)
    assert block["Electricity, medium voltage, at grid"] == pytest.approx(4.2384)
    stock, pitch = second[BLOCK], second["clic-medium-temperature-coal-tar-pitch"]
    assert pitch == pytest.approx(0.19 * stock)
    assert stock + pitch * 0.5 == pytest.approx(1)
    assert "Electricity, medium voltage, at grid" not in second
    for rows, scale, volatiles in ((block, 1, binder * 0.45), (second, stock, pitch * 0.5)):
        assert rows["Natural gas, burned in industrial furnace 1MW"] == pytest.approx(7.1136 * scale)
        tar = rows["Disposal, used mineral oil, 10% water, to hazardous waste incineration"] * 0.90
        assert tar == pytest.approx(0.01 * scale)
        packing = rows["Hard coal coke, at plant"] / 28.6
        assert rows["Carbon dioxide, fossil"] * 12 / 44 == pytest.approx((volatiles - tar) * 35 / 45 + packing * 0.85)


def test_iai_cathode_helpers_keep_only_the_reviewed_fresh_carbon_purchases():
    from scripts.review_clic_cathode import BLOCK, IMPREGNATED, reviewed_cathode_recipes

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    supplier = "market for cathode, for aluminium electrolysis"
    (review,) = [r for r in proof["reviewed_supplier_intent_notes"] if r["archived_identity"][0] == supplier]
    assert all(r["archived_identity"][0] != supplier for r in proof["open_supplier_intent_reviews"])
    assert [link["consumer_id"] for link in review["links"]] == [4331, 4337, 4342, 4347, 4356, 4360, 4365]
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    rule_id = "bp-ac872f2cef174e08"
    assert decisions[rule_id]["alternatives_only"] and decisions[rule_id]["confidence"] == "medium"
    key = tuple(review["archived_identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[key])[key]
    unreviewed = audit.unreviewed_recipe_roots(resource, audit.reviewed_helper_provenance(resource))
    for recipe_id, recipe in reviewed_cathode_recipes().items():
        assert resource["recipes"][recipe_id] == recipe and recipe_id not in unreviewed
    purchases = []
    for link in review["links"]:
        owner = link["runtime_owner"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        exchange = {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "database": link["archived_database"],
            "amount": link["archived_amount"],
        }
        production = {**identity, "type": "production", "amount": 1}
        ds = {**identity, "code": owner["code"], "exchanges": [production, exchange]}
        for foreground, demand, expected in (
            (ds, exchange, "keep"),
            ({**ds, "code": "other-smelter"}, exchange, "outside_foreground_scope"),
            ({**ds, "exchanges": [production, exchange, exchange]}, exchange, "outside_foreground_scope"),
            (ds, {**exchange, "amount": -exchange["amount"]}, "outside_foreground_scope"),
            (ds, {**exchange, "amount": 2 * exchange["amount"]}, "outside_foreground_scope"),
            (ds, {**exchange, "comment": "other purchase"}, "outside_foreground_scope"),
        ):
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, unreviewed, foreground=foreground, exchange=demand
            ) == (expected, rule_id)
        (alias,) = link["runtime_code_aliases"]
        purchases.append({**ds, "code": alias})

    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    document = audit.document(deepcopy(purchases), context)
    result = audit.execute_background_migration(document, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY)
    assert result.succeeded, result.report.to_json()
    assert document.data == purchases
    converted = {ds["code"]: ds for ds in result.value.data}
    for original, link in zip(purchases, review["links"], strict=True):
        _, demand = converted[original["code"]]["exchanges"]
        assert demand["amount"] == link["archived_amount"]
        expected = IMPREGNATED if link["consumer_id"] == 4356 else BLOCK
        assert converted[demand["input"][1]]["brightpath_conversion"]["recipe_id"] == expected


@pytest.mark.parametrize(
    "location, workbook_row, landfill_amount, other_amount",
    [
        ("RoW", "PR1_Al_SAM / row 109", -0.03520506834596027, -0.01355013921764877),
        ("RoW", "PR2_Al_OCA / row 109", -0.09296148135214113, -0.007478439928593084),
        ("RoW", "PR3_Al_NAM / row 89", -0.01034867708595653, -0.0001947715725216876),
        ("RER", "PR4_Al_EUR / row 96", -0.01198556127475394, -0.001041537496009271),
        ("RER", "PR5_Al_ROE / row 69", -0.01192046125188538, -0.0002484014743001706),
        ("RoW", "PR6_Al_GCC / row 48", -0.006652447456435539, -0.005263591356755629),
        ("RoW", "PR7_Al_AFR / row 47", -0.00798269271304231, -0.00002945543350445037),
        ("RoW", "PR8_Al_OAS / row 79", -0.0950749211180346, -0.0053726866771696),
    ],
)
def test_mixed_pot_lining_landfill_preserves_the_whole_waste_mass(
    location, workbook_row, landfill_amount, other_amount
):
    rid = {"RoW": "bp-cd0d149812e04170", "RER": "bp-6a25c2f421b746dc"}[location]
    recipe_id = "clic-mixed-spent-pot-lining-landfill"
    resource = audit.load_uvek_technosphere_resource()
    d = audit.load_uvek_quality_review()["decisions"][rid]
    landfill_reviews = [x for x in d["recipe_alternative"] if x["recipe_id"] == recipe_id]
    assert d["alternatives_only"] and len(landfill_reviews) == (6 if location == "RoW" else 2)
    (alternative,) = [x for x in landfill_reviews if workbook_row in x["exchange_match"]["comment"]]
    (owner,) = alternative["foregrounds"]
    assert alternative["recipe_id"] == recipe_id
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    waste = {
        **dict(zip(audit.FIELDS, d["witnesses"]["source"]["identity"], strict=True)),
        "type": "technosphere",
        "amount": landfill_amount,
        "comment": alternative["exchange_match"]["comment"],
    }
    ds = {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, waste]}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    original = audit.document([ds], context)
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    foreground = next(f for f in result.value.data if f["code"] == owner["code"])
    assert foreground["exchanges"][1]["amount"] == -waste["amount"]
    assert original.data[0]["exchanges"][1] == waste
    assert audit.generated_helper_provenance(result, audit.reviewed_helper_provenance(resource)) == {
        recipe_id: "uvek_or_public"
    }
    helper = next(f for f in result.value.data if f["code"] != owner["code"])
    assert {(e["name"], e["unit"], e["amount"]) for e in helper["exchanges"] if e["type"] == "technosphere"} == {
        ("xx Disposal, carbon SPL, Al elec.lysis, 0% water, to residual material landfill", "kilogram", 0.55),
        ("Disposal, refractory SPL, Al elec.lysis, 0% water, to residual material landfill", "kilogram", 0.45),
        ("Transport, freight, lorry, fleet average", "ton kilometer", 0.05),
    }
    other_waste = {**waste, "amount": other_amount}
    changed = {**ds, "exchanges": [ds["exchanges"][0], other_waste]}
    assert not audit.execute_background_migration(
        audit.document([changed], context), audit.TARGET, provider, audit.POLICY
    ).succeeded


def test_graphite_calcium_sludge_keeps_lime_freight_and_water_treatment_separate():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-graphite-calcium-sludge"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    operations, capacity, *leachate = recipe["inputs"]
    assert (operations["name"], operations["amount"]) == ("Process-specific burdens, residual material landfill", 1)
    assert capacity["name"] == "Residual material landfill facility"
    assert capacity["amount"] * 480_000_000 == pytest.approx(1)
    assert all(e["type"] == "biosphere" and e["categories"][0] == "water" and e["amount"] > 0 for e in leachate)
    fluorine = 0.18 * 18.998 / 20.006 * 717.243 / 718.96
    fluoride = {e["categories"][1]: 0.917 * e["amount"] for e in leachate if e["name"] == "Fluoride"}
    assert fluoride["surface water"] == pytest.approx(fluorine * 0.00100248149)
    assert sum(fluoride.values()) == pytest.approx(fluorine * 0.45217018)
    assert {"Manganese II", "Chromium III"} <= {e["name"] for e in leachate}

    decision = audit.load_uvek_quality_review()["decisions"]["bp-e30eaeb1a5c34f57"]
    assert decision["preserve_base_for_other_foregrounds"]
    (scope,) = decision["recipe_alternative"]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    hf, hcl, nitric, lime, haul, water = scope["required_inputs"]
    # Use the archived 3.10 labels. The correction must precede the normal release migrations.
    lime = {
        **lime,
        "name": "lime production, milled, packed",
        "reference product": "lime, packed",
        "database": "ecoinvent-3.10-cutoff",
    }
    freight = "transport, freight, lorry >32 metric ton, EURO5"
    haul = {**haul, "name": f"market for {freight}", "reference product": freight}
    sludge = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        "type": "technosphere",
        "amount": -0.917,
    }
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def convert(code, rows, buyer=identity):
        data = [{**buyer, "code": code, "exchanges": [{**buyer, "type": "production", "amount": 1}, *rows]}]
        doc = audit.document(deepcopy(data), source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert doc.data == data
        if not result.succeeded:
            assert result.value is doc and not result.report.changes
        return result

    rows = [hf, hcl, nitric, lime, haul, water, sludge]
    for code in (owner["code"], *scope["runtime_foreground_codes"]):
        result = convert(code, rows)
        assert result.succeeded, result.report.to_json()
        converted, *helpers = result.value.data
        codes = {h["brightpath_conversion"]["recipe_id"]: h["code"] for h in helpers}
        quicklime, delivery, liquid, solid = converted["exchanges"][-4:]
        assert (quicklime["name"], quicklime["amount"]) == ("Quicklime, milled, packed, at plant", 0.4)
        assert delivery["amount"] == 0.002751
        assert (liquid["input"][1], liquid["amount"]) == (codes["clic-graphite-purification-effluent-finish"], 0.024773)
        assert (solid["input"][1], solid["amount"]) == (codes[key], 0.917)
    assert not convert(owner["code"], [*rows[:-1], {**sludge, "amount": -1}]).succeeded
    assert not convert(owner["code"], [hf, hcl, nitric, lime, water, sludge]).succeeded
    assert not convert(owner["code"], [hf, hcl, nitric, {**lime, "amount": 0.41}, haul, water, sludge]).succeeded
    assert not convert("edited-code", [sludge]).succeeded
    ordinary = convert("other-refinery", [sludge], {**identity, "name": "independent oil refinery"})
    assert ordinary.succeeded
    assert ordinary.value.data[0]["exchanges"][1]["name"].startswith("Disposal, refinery sludge,")


def test_xichang_water_reuse_keeps_tailings_separate_and_accounts_for_treatment_cake():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-xichang-water"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    wet = 35_205_900 / (58 * 8_280)
    dry = wet * 0.60
    lime, power, _, _, transport, placed, capacity, *releases = recipe["inputs"]
    assert lime["amount"] == pytest.approx(dry * 0.2648)
    assert power["location"] == "CN" and power["amount"] > 0
    assert transport["amount"] == pytest.approx(wet * 50 / 1_000)
    assert placed["amount"] == pytest.approx(wet)
    assert capacity["amount"] * 300_000 * 1_750 == pytest.approx(wet)
    assert len(releases) == 22
    assert sum(e["amount"] for e in releases if e["name"] == "Sulfate") == pytest.approx(dry * 0.1566 * 96.06 / 32.06)
    assert all(e["type"] == "biosphere" and e["amount"] > 0 and e["name"] != "Water" for e in releases)

    decision = audit.load_uvek_quality_review()["decisions"]["bp-3c10f9aaee8ffe42"]
    (scope,) = [s for s in decision["recipe_alternative"] if s["recipe_id"] == key]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    water = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        "type": "technosphere",
        **scope["exchange_match"],
    }
    intake, tailings, salt, steam = scope["required_inputs"]
    assert [item["amount"] for item in (intake, tailings, salt, steam)] == [15.49, -7.6, 0.62, 2.7]
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def convert(rows):
        production = {**identity, "type": "production", "amount": 1}
        data = [{**identity, "code": owner["code"], "exchanges": [production, *rows]}]
        original = audit.document(deepcopy(data), source)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert original.data == data
        if not result.succeeded:
            assert result.value is original and not result.report.changes
        return result

    result = convert([water, intake, tailings, salt, steam])
    assert result.succeeded, result.report.to_json()
    converted, *helpers = result.value.data
    (helper,) = [d for d in helpers if d["brightpath_conversion"]["recipe_id"] == key]
    assert converted["exchanges"][1]["input"][1] == helper["code"]
    assert converted["exchanges"][1]["amount"] == 0.018
    assert converted["exchanges"][3]["amount"] == 7.6
    assert not convert([water, intake, salt, steam]).succeeded
    assert not convert([water, intake, tailings, salt, steam, water]).succeeded
    assert not convert([{**water, "amount": 0.018}, intake, tailings, salt, steam]).succeeded


def test_calcium_roasting_exhaust_has_one_reviewed_mass_service_and_no_remaining_flare_hold():
    from scripts.review_clic_pangang import EXHAUST

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    assert not any(
        link["consumer_id"] == 5003
        for review in proof["open_supplier_intent_reviews"]
        for link in review["links"]
    )
    ((review, link),) = [
        (review, link)
        for review in proof["reviewed_supplier_intent_notes"]
        for link in review["links"]
        if link["consumer_id"] == 5003 and review["archived_identity"][0] == "market for waste refinery gas"
    ]
    assert (link["consumer_publication"], link["exchange_index"]) == (7204, 14)
    assert review.get("archived_amount", link.get("archived_amount")) == -1019.3145
    assert review["archived_identity"][3] == "megajoule"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][EXHAUST]
    assert review["basis"] == recipe["rationale"]
    assert set(recipe["evidence"]) <= set(review["evidence"])
    assert "20.53 kg" in review["basis"] and "Xichang" in review["basis"]


def test_european_carbon_lining_uses_the_scoped_energy_recovery_helper():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    assert not any(
        "fraction of spent pot lining for external recycling" in row["basis"]
        for row in proof["open_supplier_intent_reviews"]
    )
    resource = audit.load_uvek_technosphere_resource()
    decision = audit.load_uvek_quality_review()["decisions"]["bp-67f8423a34757c5d"]
    recipe_id = "clic-europe-carbon-pot-lining-energy-recovery"
    (alternative,) = [row for row in decision["recipe_alternative"] if row["recipe_id"] == recipe_id]
    (owner,) = alternative["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    supplier = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    exchange = {**supplier, **alternative["exchange_match"], "type": "technosphere"}
    assert decision["confidence"] == "medium"
    assert exchange["amount"] == -0.002596381998207859
    assert resource["recipes"][recipe_id]["location"] == "NL"
    assert audit.reviewed_helper_provenance(resource)[recipe_id] == "uvek_or_public"


def test_tomago_recycling_keeps_the_two_waste_masses_separate_from_landfill():
    from scripts.review_clic_supplier_endpoints import reviewed_tomago_lining_recycling

    resource = audit.load_uvek_technosphere_resource()
    reviewed = audit.load_uvek_quality_review()["decisions"]
    definitions = reviewed_tomago_lining_recycling()
    recipe_id = "clic-au-spent-pot-lining-recycling-pretreatment"
    purchases = []
    for rid, amount in (("bp-67f8423a34757c5d", -0.001810717108540672), ("bp-cd0d149812e04170", -0.007478439928593084)):
        (alternative,) = [r for r in reviewed[rid]["recipe_alternative"] if r["recipe_id"] == recipe_id]
        (owner,) = alternative["foregrounds"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        assert reviewed[rid]["alternatives_only"] and owner["code"] == "rawclic-reviewed-0013"
        assert resource["recipes"][recipe_id] == definitions[rid, 4337]["recipe"]
        purchases.append(
            {
                **dict(zip(audit.FIELDS, reviewed[rid]["witnesses"]["source"]["identity"], strict=True)),
                "type": "technosphere",
                "amount": amount,
                "comment": alternative["exchange_match"]["comment"],
            }
        )
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    foreground = {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}]}
    provider = audit.PackageCatalogProvider()
    original = audit.document([{**foreground, "exchanges": foreground["exchanges"] + purchases}], context)
    migrated = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert migrated.succeeded, migrated.report.to_json()
    converted, helper = migrated.value.data
    assert [x["amount"] for x in converted["exchanges"][1:]] == [-x["amount"] for x in purchases]
    assert {x["input"][1] for x in converted["exchanges"][1:]} == {helper["code"]}
    assert audit.generated_helper_provenance(migrated, audit.reviewed_helper_provenance(resource)) == {
        recipe_id: "uvek_or_public"
    }
    assert not any("landfill" in x["name"].lower() for x in helper["exchanges"])
    assert [x["amount"] for x in helper["exchanges"] if x["name"] == "Carbon dioxide, fossil"] == [0.08]
    assert original.data[0]["exchanges"][1:] == purchases
    unreviewed = original.replace(data=[{**original.data[0], "code": "other-smelter"}])
    assert not audit.execute_background_migration(unreviewed, audit.TARGET, provider, audit.POLICY).succeeded


def test_canadian_matte_hydrogen_sulfide_reuses_production_and_adds_delivery():
    from scripts.review_clic_supplier_endpoints import reviewed_canadian_matte_hydrogen_sulfide

    rid = "bp-42413d0c0ab90f1f"
    decision = audit.load_uvek_quality_review()["decisions"][rid]
    definition = reviewed_canadian_matte_hydrogen_sulfide()[rid, 3881]
    (scope,) = [row for row in decision["recipe_alternative"] if row["recipe_id"] == definition["recipe_id"]]
    (owner,) = scope["foregrounds"]
    assert owner["code"] == "d53c17875f585cbbaf007a2f2557775c"
    assert audit.load_uvek_technosphere_resource()["recipes"][scope["recipe_id"]] == definition["recipe"]
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    exchange = {**source, "type": "technosphere", **scope["exchange_match"]}
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    foreground = {**identity, "code": owner["code"], "exchanges": [production, exchange]}
    original = audit.document([foreground], audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE))
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    converted, *helpers = result.value.data
    _, purchase = converted["exchanges"]
    assert purchase["amount"] == 0.00165625
    (delivered,) = [row for row in helpers if row["name"] == purchase["name"]]
    assert delivered["name"].startswith(definition["recipe"]["name"] + " [")
    road, plant = sorted((e for e in delivered["exchanges"] if e["type"] == "technosphere"), key=lambda e: e["amount"])
    assert (road["amount"], road["unit"]) == (0.427, "ton kilometer")
    assert (plant["amount"], plant["unit"]) == (1, "kilogram")
    assert any(row["name"] == plant["name"] for row in helpers)
    assert original.data == [foreground]
    altered = original.replace(data=[{**foreground, "exchanges": [production, {**exchange, "amount": 0.002}]}])
    assert not audit.execute_background_migration(altered, audit.TARGET, provider, audit.POLICY).succeeded


def test_shift_foam_precursors_preserve_both_purchases_with_delivery():
    from scripts.review_clic_supplier_endpoints import reviewed_shift_foam_precursors

    decisions = audit.load_uvek_quality_review()["decisions"]
    resource = audit.load_uvek_technosphere_resource()
    definitions = reviewed_shift_foam_precursors()
    purchases = []
    for rid, amount in (("bp-cc4fa621316f7390", 0.616), ("bp-903a26e68845f1ff", 0.386)):
        decision = decisions[rid]
        (scope,) = decision["recipe_alternative"]
        (owner,) = scope["foregrounds"]
        assert owner["code"] == "6f7e0d2f2700552590b875fc2e2d2cc7"
        assert decision["alternatives_only"]
        assert scope["exchange_match"]["amount"] == amount
        assert resource["recipes"][scope["recipe_id"]] == definitions[rid, 4127]["recipe"]
        source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
        purchases.append({**source, "type": "technosphere", **scope["exchange_match"]})
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    foreground = {**identity, "code": owner["code"], "exchanges": [production, *purchases]}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    original = audit.document([foreground], context)
    catalog = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(original, audit.TARGET, catalog, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    converted, *helpers = result.value.data
    assert [e["amount"] for e in converted["exchanges"][1:]] == [0.616, 0.386]
    assert [e["reference product"] for e in converted["exchanges"][1:]] == [
        "Methylene diphenyl diisocyanate",
        "Polyether polyol, chain length unspecified",
    ]
    assert len(helpers) == 2
    for helper in helpers:
        assert sorted(e["amount"] for e in helper["exchanges"] if e["type"] == "technosphere") == [0.13, 0.24, 0.27, 1]
    assert original.data == [foreground]
    altered = original.replace(data=[{**foreground, "exchanges": [production, {**purchases[0], "amount": 1}]}])
    assert not audit.execute_background_migration(altered, audit.TARGET, catalog, audit.POLICY).succeeded


def test_shift_pentane_adds_delivery_to_the_exact_foam_purchase():
    from scripts.review_clic_supplier_endpoints import reviewed_shift_pentane

    rid, cid = "bp-da9c91253514c468", 4127
    decision = audit.load_uvek_quality_review()["decisions"][rid]
    (scope,) = decision["recipe_alternative"]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    src = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    purchase = {**src, "type": "technosphere", **scope["exchange_match"]}
    production = {**identity, "type": "production", "amount": 1}
    emission = {
        "name": "Pentane",
        "unit": "kilogram",
        "categories": ("air", "urban air close to ground"),
        "type": "biosphere",
        "amount": 0.003,
    }
    fg = {**identity, "code": owner["code"], "exchanges": [production, purchase, emission]}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    doc = audit.document([fg], context)
    catalog = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(doc, audit.TARGET, catalog, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    assert converted["exchanges"][1]["amount"] == 0.054
    assert converted["exchanges"][1]["input"][1] == helper["code"]
    assert converted["exchanges"][2]["amount"] == 0.003
    assert converted["exchanges"][2]["type"] == "biosphere"
    resource = audit.load_uvek_technosphere_resource()
    definition = reviewed_shift_pentane()[rid, cid]
    assert resource["recipes"][scope["recipe_id"]] == definition["recipe"]
    assert sorted(e["amount"] for e in helper["exchanges"] if e["type"] == "technosphere") == [0.13, 0.24, 0.27, 1]
    changed = doc.replace(data=[{**fg, "exchanges": [production, {**purchase, "amount": 0.055}, emission]}])
    assert not audit.execute_background_migration(changed, audit.TARGET, catalog, audit.POLICY).succeeded


def test_shift_foam_scrap_uses_the_documented_native_incinerator_without_a_helper():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-c9db7ad304450865"]
    assert decision["confidence"] == "medium" and decision["alternatives_only"]
    alternative = decision["native_alternative"]
    (owner,) = alternative["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    waste = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        **alternative["exchange_match"],
        "type": "technosphere",
    }
    ctx = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    for code in [owner["code"], *alternative["runtime_foreground_codes"]]:
        data = {**identity, "code": code, "exchanges": [production, waste]}
        doc = audit.document([data], ctx)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        assert doc.data == [data]
        (converted,) = result.value.data
        linked = converted["exchanges"][1]
        assert linked["name"] == "Disposal, polyurethane, 0.2% water, to municipal incineration"
        assert linked["amount"] == -waste["amount"] == 0.02
    for changed in (
        {**data, "code": "unreviewed"},
        {**data, "exchanges": [production, {**waste, "amount": -0.03}]},
        {**data, "exchanges": [production, {**waste, "comment": "building demolition"}]},
    ):
        doc = audit.document([changed], ctx)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert not result.succeeded and result.value is doc


@pytest.mark.parametrize(
    "code",
    ("3c15bd6d1d9955ffab04c149ea47a46b", "clic-7cb100c714ec419392048adcd2c0edfa", "unreviewed"),
)
def test_ultrapure_water_preserves_the_quinoline_dose_independently_of_buyer_code(code):
    owner = {
        "name": "8-hydroxyquinoline production",
        "reference product": "8-hydroxyquinoline",
        "location": "GLO",
        "unit": "kilogram",
    }
    water = {
        "name": "market for water, ultrapure",
        "reference product": "water, ultrapure",
        "location": "RoW",
        "unit": "kilogram",
        "amount": 1.035,
        "type": "technosphere",
    }
    data = [{**owner, "code": code, "exchanges": [{**owner, "type": "production", "amount": 0.8}, water]}]
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    doc = audit.document(data, context)
    result = audit.execute_background_migration(doc, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY)

    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert converted["exchanges"][1]["name"] == "Water, ultrapure, at plant"
    assert converted["exchanges"][1]["amount"] == 1.035
    (approval,) = [issue for issue in result.report.issues if issue.code == "migration.uvek_supplier_quality_approved"]
    assert approval.details["approval_scope"] == "supplier"
    assert approval.details["confidence"] == "medium"
    assert doc.data == data


def test_oled_aluminium_sulfate_preserves_the_active_salt_mass():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-309772879dd39d26"]
    (scope,) = decision["native_alternative"]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    supplier = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    dose = {**supplier, **scope["exchange_match"], "type": "technosphere", "database": "ecoinvent-3.12-cutoff"}
    water = {
        "name": "market for water, ultrapure",
        "reference product": "water, ultrapure",
        "location": "RoW",
        "unit": "kilogram",
        "amount": 3.69,
        "type": "technosphere",
    }
    production = {**identity, "type": "production", "amount": 0.7}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    catalog = audit.PackageCatalogProvider()
    before = {**identity, "code": owner["code"], "exchanges": [production, dose, water]}
    doc = audit.document([before], context)
    result = audit.execute_background_migration(doc, audit.TARGET, catalog, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    (dataset,) = result.value.data
    product, powder, converted_water = dataset["exchanges"]
    assert powder["name"] == "Aluminium sulphate, powder, at plant"
    assert dose["amount"] == 0.9921
    assert powder["amount"] == pytest.approx(0.9921 * 342.15 / 630.40)
    assert (product["amount"], converted_water["amount"]) == (0.7, 3.69)
    assert doc.data == [before]
    changed = doc.replace(data=[{**before, "exchanges": [production, {**dose, "amount": 1.0}, water]}])
    assert not audit.execute_background_migration(changed, audit.TARGET, catalog, audit.POLICY).succeeded


def test_shandong_coking_corrects_the_two_utilities_together_only_with_the_recorded_charges():
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    rows = {
        link["exchange_index"]: {**review, **link}
        for review in proof["background_supplier_combinations"]
        for link in review["links"]
        if link["consumer_id"] == 4584
    }
    rows[1], rows[4] = rows[2]["required_companions"]
    owner = rows[2]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    catalog = audit.PackageCatalogProvider()
    charges = [
        {
            **dict(zip(audit.FIELDS, row["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": row["archived_amount"],
            "database": row["archived_database"],
        }
        for _, row in sorted(rows.items())
    ]
    assert [e["amount"] for e in charges] == pytest.approx([480 / 360, 115340 / 9.5 / 360, 7720 / 360, 1.25 / 360])
    for code in (owner["code"], *rows[2]["runtime_code_aliases"]):
        record = {
            **identity,
            "code": code,
            "exchanges": [{**identity, "type": "production", "amount": 1}, *charges],
        }
        before = deepcopy(record)
        result = audit.execute_background_migration(
            audit.document([record], context), audit.TARGET, catalog, audit.POLICY
        )
        assert result.succeeded and record == before
        air, steam = result.value.data[0]["exchanges"][2:4]
        assert "8 bar gauge, at supply network" in air["name"]
        assert air["amount"] == pytest.approx(115.34 / 360)
        assert steam["name"] == "Heat, unspecific, in chemical plant"
        assert steam["amount"] == pytest.approx(7.72 * 3.1687 / 360 * 2.75)
        for index in range(1, 5):
            altered = deepcopy(record)
            altered["exchanges"][index]["amount"] *= 2
            assert reviewed_clic_exchange_blockers([altered], source)


def test_shandong_oxygen_and_furnace_blast_are_distinct_from_network_air():
    resource = audit.load_uvek_technosphere_resource()
    decision = audit.load_uvek_quality_review()["decisions"]["bp-0e0e697c8c606fbf"]
    identity = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    catalog = audit.PackageCatalogProvider()
    oxygen = "clic-cn-vanadium-oxidation-gaseous-oxygen"
    for code, mass, air, volume in (
        ("rawclic-reviewed-0258", 760, 67.03, 34.34),
        ("rawclic-reviewed-0259", 610, 31.84, 32.97),
    ):
        approvals = [
            item
            for item in (*decision["native_alternative"], *decision["recipe_alternative"])
            if item["foregrounds"][0]["code"] == code
        ]
        (owner,) = approvals[0]["foregrounds"]
        product = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        demand = {**identity, "type": "technosphere", "database": "ecoinvent-3.10-cutoff"}
        purchases = [{**demand, **item["exchange_match"]} for item in approvals]
        if code == "rawclic-reviewed-0258":
            purchases[0]["amount"] = 9.28393351800554
        for activity_code in (code, *approvals[0]["runtime_foreground_codes"]):
            record = {
                **product,
                "code": activity_code,
                "exchanges": [{**product, "type": "production", "amount": 1}, *purchases],
            }
            before = deepcopy(record)
            doc = audit.document([record], context)
            migrated = audit.execute_background_migration(doc, audit.TARGET, catalog, audit.POLICY)
            assert migrated.succeeded and record == before
            converted, *helpers = migrated.value.data
            outputs = {h["brightpath_conversion"]["recipe_id"]: h["code"] for h in helpers}
            network, *process_gases = converted["exchanges"][1:]
            assert network["amount"] == pytest.approx(air / mass) and "at supply network" in network["name"]
            assert process_gases[-1]["input"][1] == outputs[oxygen]
            assert process_gases[-1]["amount"] == pytest.approx(volume / mass)
            if code == "rawclic-reviewed-0258":
                assert process_gases[0]["input"][1] == outputs["clic-shandong-furnace-blast"]
                assert process_gases[0]["amount"] == pytest.approx(890.93 / mass)
            modified = deepcopy(record)
            modified["exchanges"][-1]["comment"] = "different use"
            assert not audit.execute_background_migration(
                audit.document([modified], context), audit.TARGET, catalog, audit.POLICY
            ).succeeded
    (power,) = resource["recipes"]["clic-shandong-furnace-blast"]["inputs"]
    assert power["location"] == "CN" and power["unit"] == "kilowatt hour" and power["amount"] == 0.08


def test_sub_molten_vanadium_desalting_keeps_only_the_corrected_generic_purchase():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (review, link)
        for review in proof["reviewed_supplier_intent_notes"]
        for link in review["links"]
        if (link["consumer_id"], link["consumer_publication"], link["exchange_index"]) == (5006, 7207, 11)
    ]
    decision = audit.load_uvek_quality_review()["decisions"]["bp-1d21220403ae07ee"]
    (approval,) = [
        item for item in decision["native_alternative"] if item["foregrounds"][0]["code"] == "rawclic-reviewed-0682"
    ]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    assert approval["target_witness"] == decision["witnesses"]["target"]
    assert approval["exchange_match"] == {"amount": 0.03, "comment": link["archived_comment"]}
    assert approval["reason"] == review["basis"]
    assert decision["confidence"] == "medium" and link["archived_amount"] == 20.53
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    purchase = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "database": link["archived_database"],
        "amount": link["archived_amount"],
        "comment": link["archived_comment"],
    }
    production = {**identity, "type": "production", "amount": 1}
    catalog = audit.PackageCatalogProvider()
    for code in (owner["code"], *link["runtime_code_aliases"]):
        rows = [production, purchase]
        doc = audit.document([{**identity, "code": code, "exchanges": deepcopy(rows)}], source)
        result = audit.execute_background_migration(doc, audit.TARGET, catalog, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        (converted,) = result.value.data
        _, reagent = converted["exchanges"]
        assert audit._identity(reagent) == ("Chemicals inorganic, at plant",) * 2 + ("GLO", "kilogram")
        assert reagent["amount"] == 0.03 and reagent["comment"] == link["archived_comment"]
        assert doc.data[0]["exchanges"] == rows
        for altered in ([{**purchase, "amount": 0.031}], [{**purchase, "comment": None}], [purchase, purchase]):
            changed = doc.replace(data=[{**doc.data[0], "exchanges": [production, *altered]}])
            failed = audit.execute_background_migration(changed, audit.TARGET, catalog, audit.POLICY)
            assert not failed.succeeded and failed.value is changed and not failed.report.changes


def test_vanadium_oxygen_does_not_replace_the_separate_compressed_air_purchase():
    from scripts.review_clic_supplier_endpoints import reviewed_vanadium_oxygen

    rid, cid = "bp-0e0e697c8c606fbf", 5006
    decision = audit.load_uvek_quality_review()["decisions"][rid]
    resource = audit.load_uvek_technosphere_resource()
    definition = reviewed_vanadium_oxygen()[rid, cid]

    def vanadium(entries):
        (selected,) = [item for item in entries if item["foregrounds"][0]["code"] == "rawclic-reviewed-0682"]
        return selected

    oxygen = vanadium(decision["recipe_alternative"])
    air = vanadium(decision["native_alternative"])
    (owner,) = oxygen["foregrounds"]
    assert air["foregrounds"] == [owner] and owner["code"] == "rawclic-reviewed-0682"
    assert resource["recipes"][definition["recipe_id"]] == definition["recipe"]

    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    catalog = audit.PackageCatalogProvider()
    archived_supplier = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    purchases = [
        {
            **archived_supplier,
            **review["exchange_match"],
            "type": "technosphere",
            "database": "ecoinvent-3.10-cutoff",
        }
        for review in (air, oxygen)
    ]
    production = {**identity, "type": "production", "amount": 1}
    original = audit.document([{**identity, "code": owner["code"], "exchanges": [production, *purchases]}], context)
    migrated = audit.execute_background_migration(original, audit.TARGET, catalog, audit.POLICY)
    assert migrated.succeeded, migrated.report.to_json()
    converted, helper = migrated.value.data
    actual_air, actual_oxygen = converted["exchanges"][1:]
    assert [actual_air[key] for key in audit.FIELDS] == air["target_witness"]["identity"]
    assert (actual_air["amount"], actual_oxygen["amount"]) == (3.2, 0.29111)
    assert actual_oxygen["reference product"] == "Oxygen, gaseous"
    assert actual_oxygen["input"][1] == helper["code"]
    assert audit.generated_helper_provenance(migrated, audit.reviewed_helper_provenance(resource)) == {
        definition["recipe_id"]: "uvek_or_public"
    }
    assert next(x["amount"] for x in helper["exchanges"] if x["unit"] == "kilowatt hour") == 0.531 * 1.184
    assert original.data[0]["exchanges"][1:] == purchases
    for changed in ({**purchases[1], "amount": 0.3}, {**purchases[1], "comment": "Unreviewed input"}):
        altered = original.replace(data=[{**original.data[0], "exchanges": [production, purchases[0], changed]}])
        assert not audit.execute_background_migration(altered, audit.TARGET, catalog, audit.POLICY).succeeded


@pytest.mark.parametrize(
    "consumer_id,publication,position,purchase,emitted",
    [
        (4283, 6484, 9, 3.611689870013166, 0.18437577015978812),
        (4301, 6502, 9, 1.5048707791721523, 0.07682323756657837),
        (4283, 6484, 49, 2.4309048569023526, 0.013967861375741526),
        (4301, 6502, 49, 0.6538974415860337, 0.005819942239892302),
    ],
)
def test_genesis_fluorochemical_purchases_are_separate_from_air_releases(
    consumer_id, publication, position, purchase, emitted
):
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        row
        for row in proof["background_supplier_corrections"]
        if any(link["consumer_id"] == consumer_id and link["exchange_index"] == position for link in row["links"])
    ]
    (link,) = review["links"]
    assert link["consumer_publication"] == publication
    owner = link["runtime_owner"]
    old_exchange = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": review["archived_amount"],
        "comment": link["archived_comment"],
        "database": link["archived_database"],
    }
    exchanges = [{}] * position + [old_exchange]
    snapshot = {
        **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
        "code": owner["code"],
        "exchanges": exchanges,
    }
    archive = {
        consumer_id: {
            "id": publication,
            "background_family": "ecoinvent",
            "background_version": "3.12",
            "background_system_model": "cutoff",
            "biosphere_family": "ecoinvent",
            "biosphere_version": "3.12",
            "inventory_snapshot": snapshot,
        }
    }
    scope = {"background_supplier_corrections": [review]}
    provider = audit.PackageCatalogProvider()
    revised = audit.apply_reviewed_background_suppliers(archive, scope, provider)[consumer_id]["inventory_snapshot"]
    linked, *releases = revised["exchanges"][position:]
    assert linked["type"] == "technosphere" and linked["amount"] == purchase
    assert releases[0]["amount"] == emitted
    if position == 9:
        assert linked["name"] == "market for chlorodifluoromethane"
        expected_releases = ("Chlorodifluoromethane", "Trichlorofluoromethane", "Dichlorodifluoromethane")
    else:
        assert linked["name"] == "market for tetrafluoroethylene"
        expected_releases = ("1,1,1,2-Tetrafluoroethane",)
    assert [(item["name"], item["type"], tuple(item["categories"])) for item in releases] == [
        (name, "biosphere", ("air",)) for name in expected_releases
    ]
    assert exchanges[position]["amount"] == review["archived_amount"]
    exchanges[position] = {**old_exchange, "amount": old_exchange["amount"] / 2}
    with pytest.raises(ValueError, match=f"publication {publication}, exchange {position}"):
        audit.apply_reviewed_background_suppliers(archive, scope, provider)


def test_bat4ever_nanowires_keep_the_reported_hydrogen_fluoride_purchase():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-0bbfeb07da304c0c"]
    assert decision["confidence"] == "medium"
    (scope,) = [item for item in decision["native_alternative"] if item["exchange_match"]["amount"] == 142]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    assert identity["name"] == "silicon nanowire production"
    production = {**identity, "type": "production", "amount": 1}
    purchase = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        **scope["exchange_match"],
        "type": "technosphere",
    }
    ctx = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    for code in [owner["code"], *scope["runtime_foreground_codes"]]:
        data = {**identity, "code": code, "exchanges": [production, purchase]}
        doc = audit.document([data], ctx)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        (foreground,) = result.value.data
        linked = foreground["exchanges"][1]
        assert audit._identity(linked) == (
            "Hydrogen fluoride, at plant",
            "Hydrogen fluoride, at plant",
            "GLO",
            "kilogram",
        )
        assert linked["amount"] == 142
        assert doc.data == [data]

    for changed in (
        {**data, "code": "unreviewed"},
        {**data, "exchanges": [production, {**purchase, "amount": 141}]},
        {**data, "exchanges": [production, {**purchase, "comment": "unreviewed solution"}]},
    ):
        doc = audit.document([changed], ctx)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert not result.succeeded and result.value is doc


def test_genesis_2050_pfsa_reagents_correct_only_the_membrane_share():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    reviews = [
        (review, link)
        for review in proof["background_supplier_corrections"]
        for link in review["links"]
        if link["consumer_id"] == 4301 and "corrected_amount" in review and review["archived_amount"] > 0
    ]
    assert {link["exchange_index"] for _, link in reviews} == {19, 43, 45, 47}
    by_name = {review["archived_identity"][0]: review for review, _ in reviews}
    for name, corrected in (
        ("market for hexafluoroethane", 1.6095937023656215),
        ("market for soda ash, dense", 0.05532978351881823),
        ("market for sodium hypochlorite, without water, in 15% solution state", 1.5089940959677701),
        ("market for sulfur trioxide", 0.2514990159946283),
    ):
        assert by_name[name]["corrected_amount"] == pytest.approx(corrected)

    owner = reviews[0][1]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    purchases = [
        {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": review["archived_amount"],
            "database": link["archived_database"],
            "comment": link["archived_comment"],
        }
        for review, link in reviews
    ]
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    for code in (owner["code"], reviews[0][1]["runtime_code_aliases"][0]):
        original = audit.document([{**identity, "code": code, "exchanges": [production, *purchases]}], context)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        (converted,) = result.value.data
        targets = {e["name"]: e["amount"] for e in converted["exchanges"][1:]}
        assert targets == pytest.approx(
            {
                "Hexafluorethane, at plant": 1.6095937023656215,
                "Sodium carbonate from ammonium chloride production, at plant": 0.05532978351881823,
                "Sodium hypochlorite, 15% in H2O, at plant": 1.5089940959677701 / 0.15,
                "Sulphur trioxide, at plant": 0.2514990159946283,
            }
        )
        assert original.data[0]["exchanges"][1:] == purchases


def test_reviewed_foreground_supplier_notes_require_the_archived_amount():
    identity = ("market group for electricity, medium voltage", "electricity, medium voltage", "CN", "kilowatt hour")
    exchange = {**dict(zip(audit.FIELDS, identity, strict=True)), "type": "technosphere", "amount": 0.9}
    records = {4828: {"id": 7029, "inventory_snapshot": {"exchanges": [exchange]}}}
    proof = {
        "reviewed_supplier_intent_notes": [
            {
                "archived_identity": identity,
                "archived_amount_sign": 1,
                "archived_amount": 0.9,
                "basis": "Preserve the published kilowatt-hours.",
                "links": [{"consumer_id": 4828, "consumer_publication": 7029, "exchange_index": 0}],
                "evidence": ["Published foreground workbook"],
            }
        ]
    }
    assert audit.verified_foreground_supplier_intent_findings(records, proof) == {}
    key = "reviewed_supplier_intent_notes"
    (note,) = audit.verified_foreground_supplier_intent_findings(records, proof, key=key)[4828]
    assert note["archived_amount"] == 0.9

    exchange["amount"] = 0.25
    with pytest.raises(ValueError, match="supplier intent disagrees"):
        audit.verified_foreground_supplier_intent_findings(records, proof, key=key)


@pytest.mark.parametrize(
    "consumer_id, version, corrected, supplier",
    [
        (4065, "3.12", False, None),
        (74, "3.6", False, None),
        (69, "3.6", False, None),
        (70, "3.6", False, None),
        (71, "3.6", False, None),
        (72, "3.6", False, None),
        (1316, "3.9", False, None),
        (1316, "3.9", True, None),
        (1396, "3.9", True, None),
        (1412, "3.9", False, None),
        (1318, "3.9", True, None),
        (4382, "3.10", True, None),
        (4392, "3.10", True, None),
        (4392, "3.10", False, None),
        (4401, "3.10", False, None),
        (4405, "3.10", False, None),
        (4447, "3.10", False, None),
        (4447, "3.10", True, "market for transport, pipeline, long distance, natural gas"),
        (4970, "3.10", True, None),
        (3825, "3.12", False, None),
        (4231, "3.12", True, None),
    ],
    ids=[
        "shift-battery",
        "carma-aluminium",
        "carma-syngas-zinc-oxide",
        "carma-syngas-zinc-oxide-200km",
        "carma-syngas-zinc-oxide-400km",
        "carma-wood-to-gas-zinc-oxide",
        "pvdf-acetic-acid",
        "pvdf-waste-treatment",
        "vrfb-copper-treatment",
        "sinter-coke-oven-gas",
        "hard-carbon-wastewater",
        "aluminium-remelting-electricity",
        "beryllium-ore-haul",
        "beryllium-mineral-residue",
        "colemanite-mining-diesel",
        "tincal-petrol",
        "xinjiang-cmc",
        "xinjiang-gas-supply",
        "titania-sulfuric-acid-solution",
        "sodium-acetate-carbonate",
        "shift-microphone-haul",
    ],
)
def test_background_supplier_correction_preserves_the_archive_and_requires_the_exact_catalog(
    consumer_id, version, corrected, supplier
):
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        item
        for item in proof["background_supplier_corrections"]
        if ("corrected_amount" in item) == corrected
        and (supplier is None or item["archived_identity"][0] == supplier)
        and any(link["consumer_id"] == consumer_id for link in item["links"])
    ]
    proof = {"background_supplier_corrections": [review]}
    link = review["links"][0]
    archived, target = tuple(review["archived_identity"]), tuple(link["supplier_identity"])
    demand = {
        **dict(zip(audit.FIELDS, archived, strict=True)),
        "type": "technosphere",
        "amount": link.get("archived_amount", review.get("archived_amount")),
        "comment": link.get("archived_comment", "Archived provider note."),
    }
    if link["archived_database"] is not None:
        demand["database"] = link["archived_database"]
    position = link["exchange_index"]
    owner = link.get("runtime_owner", {})
    row = {
        "id": link["consumer_publication"],
        "background_family": "ecoinvent",
        "background_version": version,
        "background_system_model": "cutoff",
        "biosphere_family": "ecoinvent",
        "biosphere_version": version,
        "inventory_snapshot": {
            **dict(zip(audit.FIELDS, owner.get("identity", ()), strict=False)),
            "code": owner.get("code"),
            "exchanges": [{}] * position + [demand],
        },
    }
    rid = link["consumer_id"]
    catalog = {archived, target}
    provider = SimpleNamespace(load_technosphere=lambda profile: SimpleNamespace(identities=catalog))
    revised = audit.apply_reviewed_background_suppliers({rid: row}, proof, provider)
    correction = revised[rid]["inventory_snapshot"]["exchanges"][position]
    if archived == target:
        # A quantity correction preserves the original fields, including an absent product alias.
        assert correction == {**demand, "amount": review["corrected_amount"]}
    else:
        assert correction == {
            **demand,
            **dict(zip(audit.FIELDS, target, strict=True)),
            "product": target[1],
            "amount": review.get("corrected_amount", demand["amount"]),
        }
    assert row["inventory_snapshot"]["exchanges"][position] == demand
    catalog.remove(target)
    with pytest.raises(ValueError, match="Invalid background supplier correction"):
        audit.apply_reviewed_background_suppliers({rid: row}, proof, provider)


def test_eucalyptus_enzyme_dose_correction_requires_the_exact_archived_exchange():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        item for item in proof["background_supplier_corrections"]
        if {link["consumer_id"] for link in item["links"]} == {1568, 1569}
        and item["archived_identity"][0] == "market for enzymes"
    ]
    assert review["corrected_amount"] == 0.3741
    identity = tuple(review["archived_identity"])
    profile = audit.TechnosphereProfile("ecoinvent", "3.8", "cutoff")
    for link in review["links"]:
        assert tuple(link["supplier_identity"]) == identity
        demand = {
            **dict(zip(audit.FIELDS, identity, strict=True)),
            "type": "technosphere",
            "amount": 0.00037410000000000004,
        }
        assert link["archived_amount"] == demand["amount"]
        (runtime_code,) = link["runtime_code_aliases"]
        dataset = {
            **dict(zip(audit.FIELDS, link["runtime_owner"]["identity"], strict=True)),
            "code": runtime_code,
            "exchanges": [{"unrelated": True}] * 6 + [demand],
        }
        changes = prepare_clic_foregrounds([dataset], profile)
        (change,) = changes
        assert change.details["corrected_amount"] == 0.3741
        assert dataset["exchanges"][:6] == [{"unrelated": True}] * 6
        corrected = dataset["exchanges"][6]
        assert audit._identity(corrected) == identity
        assert corrected["amount"] == 0.3741 and demand["amount"] == 0.00037410000000000004
        assert not reviewed_exchange_edits(dataset, profile)
        assert not reviewed_exchange_edits(
            {**dataset, "exchanges": [demand], "code": "different-clic-record"}, profile
        )


def test_eucalyptus_cellulase_uses_only_upstream_materials_for_the_corrected_wet_doses():
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    rule_id = "bp-f6d6c184410ec22b"
    decision = decisions[rule_id]
    source = ("market for enzymes", "enzymes", "GLO", "kilogram")
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    recipe_id = "clic-eucalyptus-integrated-cellulase-materials"
    recipe = resource["recipes"][recipe_id]
    assert audit.reviewed_helper_provenance(resource)[recipe_id] == "uvek_or_public"
    assert decision["confidence"] == "medium"
    assert recipe["unit"] == "kilogram"
    assert {(row["name"], row["type"]) for row in recipe["inputs"]} == {
        ("Maize starch, at plant", "technosphere"),
        ("Ammonia, liquid, at regional storehouse", "technosphere"),
        ("Sulphur dioxide, liquid, at plant", "technosphere"),
    }
    scopes = [row for row in audit.reviewed_recipe_alternatives(decision) if row["recipe_id"] == recipe_id]
    assert len(scopes) == 2
    for entry in scopes:
        assert entry["recipe_id"] == recipe_id
        (approved,) = entry["foregrounds"]
        (runtime_code,) = entry["runtime_foreground_codes"]
        demand = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", **entry["exchange_match"]}
        assert demand["amount"] == 0.3741
        owner = {
            **dict(zip(audit.FIELDS, approved["identity"], strict=True)),
            "code": runtime_code,
            "exchanges": [demand],
        }
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=demand
        ) == ("keep", rule_id)
        for foreground, exchange in (
            (owner, {**demand, "amount": 0.00037410000000000004}),
            ({**owner, "code": "other"}, demand),
        ):
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=foreground, exchange=exchange
            ) == ("outside_foreground_scope", rule_id)


def test_forest_ethanol_cellulase_retains_its_protein_dose_and_excludes_shared_plant_utilities():
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    rule_id = "bp-f6d6c184410ec22b"
    decision = decisions[rule_id]
    source = ("market for enzymes", "enzymes", "GLO", "kilogram")
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    recipe_id = "clic-forest-ethanol-cellulase-protein"
    recipe = resource["recipes"][recipe_id]
    assert audit.reviewed_helper_provenance(resource)[recipe_id] == "uvek_or_public"
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    assert recipe["reference product"] == "cellulase protein in broth"
    inputs = {row["name"]: row["amount"] for row in recipe["inputs"] if row.get("type") == "technosphere"}
    assert inputs["Grain maize IP, at farm"] == pytest.approx(2418 / 490 / 0.47)
    assert inputs["Tap water, at user"] == pytest.approx(2418 / 490 * 0.3 * 3.785411784)
    assert inputs["Electricity, low voltage, production ENTSO-E, at grid"] == pytest.approx(2418 / 490 * 0.3 / 3.6)
    (liquor,) = [row for row in recipe["inputs"] if "recipe" in row]
    assert liquor == {"recipe": "clic-fermentation-corn-steep-liquor-50pc", "amount": pytest.approx(164 / 490)}
    (vent,) = [row for row in recipe["inputs"] if row.get("type") == "biosphere"]
    assert vent["name"] == "Carbon dioxide, non-fossil" and vent["categories"] == ["air"]
    assert vent["amount"] == pytest.approx(2287 / 490)
    scopes = [row for row in audit.reviewed_recipe_alternatives(decision) if row["recipe_id"] == recipe_id]
    assert len(scopes) == 2
    for entry in scopes:
        (approved,) = entry["foregrounds"]
        (runtime_code,) = entry["runtime_foreground_codes"]
        demand = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", **entry["exchange_match"]}
        assert demand["amount"] == 0.02691842900302115
        owner = {
            **dict(zip(audit.FIELDS, approved["identity"], strict=True)),
            "code": runtime_code,
            "exchanges": [demand],
        }
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=demand
        ) == ("keep", rule_id)
        for changed_owner, exchange in (
            ({**owner, "code": "other"}, demand),
            (owner, {**demand, "amount": 0.3741}),
        ):
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=changed_owner, exchange=exchange
            ) == ("outside_foreground_scope", rule_id)


def test_forest_ethanol_nutrients_replace_only_the_two_archived_mixed_glucose_demands():
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    rule_id = "bp-fd7eb386de127da0"
    decision = decisions[rule_id]
    source = ("market for glucose", "glucose", "GLO", "kilogram")
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    recipe_id = "clic-forest-ethanol-a300-sorbitol-steep-liquor"
    liquor_id = "clic-fermentation-corn-steep-liquor-50pc"
    recipes = resource["recipes"]
    provenance = audit.reviewed_helper_provenance(resource)
    assert provenance[recipe_id] == provenance[liquor_id] == "uvek_or_public"
    assert decision["confidence"] == "medium" and decision["alternatives_only"]
    assert decision["witnesses"]["target"]["identity"][0] == "Anode"
    (liquor,) = [row for row in recipes[recipe_id]["inputs"] if "recipe" in row]
    assert liquor == {"recipe": liquor_id, "amount": pytest.approx(13.9 / 14.4)}
    quantities = {row["name"]: row["amount"] for row in recipes[recipe_id]["inputs"] if "name" in row}
    assert quantities["Hydrogen, cracking, APME, at plant"] == pytest.approx(0.0106324161 * 0.5 / 14.4)
    assert quantities["Tap water, at user"] < 0.4  # Net make-up and process water, not gross circulation.
    assert 0 < quantities["Treatment, sewage, to wastewater treatment, class 2"] < 0.001
    assert all(row.get("type") == "technosphere" for row in recipes[liquor_id]["inputs"])
    scopes = audit.reviewed_recipe_alternatives(decision)
    assert len(scopes) == 2
    for entry in scopes:
        assert entry["recipe_id"] == recipe_id
        (approved,) = entry["foregrounds"]
        (runtime_code,) = entry["runtime_foreground_codes"]
        demand = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", **entry["exchange_match"]}
        assert demand["amount"] == 0.05617759096282674
        owner = {
            **dict(zip(audit.FIELDS, approved["identity"], strict=True)),
            "code": runtime_code,
            "exchanges": [demand],
        }
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=demand
        ) == ("keep", rule_id)
        for changed_owner, exchange in (
            ({**owner, "code": "other"}, demand),
            (owner, {**demand, "comment": "different use"}),
            (owner, {**demand, "amount": 0.06}),
        ):
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=changed_owner, exchange=exchange
            ) == ("outside_foreground_scope", rule_id)


def test_genesis_chlorine_split_uses_the_same_plant_gate_suppliers_in_audit_and_runtime():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        r
        for r in proof["background_supplier_corrections"]
        if r["archived_identity"][0] == "market for chlorine, liquid" and r["links"][0].get("supplier_split")
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    demand = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "amount": 1869.303677005729,
        "type": "technosphere",
        "database": link["archived_database"],
        "comment": link["archived_comment"],
    }
    exchanges = [production] + [{}] * 5 + [demand, {}]
    snapshot = {**identity, "code": owner["code"], "exchanges": exchanges}
    row = {
        "id": link["consumer_publication"],
        "background_family": "ecoinvent",
        "background_version": "3.12",
        "background_system_model": "cutoff",
        "biosphere_family": "ecoinvent",
        "biosphere_version": "3.12",
        "inventory_snapshot": snapshot,
    }
    provider = audit.PackageCatalogProvider()
    revised = audit.apply_reviewed_background_suppliers(
        {4276: row}, {"background_supplier_corrections": [review]}, provider
    )[4276]["inventory_snapshot"]
    source = audit.source_context(row)
    runtime = {**deepcopy(snapshot), "code": link["runtime_code_aliases"][0]}
    (change,) = prepare_clic_foregrounds([runtime], source.technosphere)
    assert runtime["exchanges"] == revised["exchanges"]
    assert exchanges[6] == demand and len(exchanges) == 8
    assert revised["exchanges"][7] == exchanges[7]
    assert list(change.details["split_amounts"]) == [87.84303200572909, 1781.460645]
    assert not prepare_clic_foregrounds([runtime], source.technosphere)
    for bad in ({"formula": "mass"}, {"uncertainty type": 2}, {"comment": "Another purchase"}):
        changed = {**snapshot, "exchanges": [{**demand, **bad}]}
        assert not reviewed_exchange_edits(changed, source.technosphere)
    for data in (snapshot, {**snapshot, "code": runtime["code"]}):
        values = [{**data, "exchanges": [production, demand]}]
        result = audit.execute_background_migration(
            audit.document(values, source), audit.TARGET, provider, audit.POLICY
        )
        assert result.succeeded, [issue.code for issue in result.report.issues]
        assert [(e["name"], e["amount"]) for e in result.value.data[0]["exchanges"] if e["type"] == "technosphere"] == [
            ("Chlorine, liquid, production mix, at plant", 87.84303200572909),
            ("Hydrochloric acid, 30% in H2O, at plant", 1781.460645),
        ]
        changed = {
            **data,
            "exchanges": [production, {**demand, "amount": 1781.5}],
        }
        outside = audit.document([changed], source)
        blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
        assert not blocked.succeeded and blocked.value is outside


@pytest.mark.parametrize(
    "suffix",
    ["", ", post, pipeline 200km, storage 1000m"],
)
def test_genesis_acid_exception_keeps_the_original_delivered_supply_for_gas_power(suffix):
    decision = audit.load_uvek_quality_review()["decisions"]["bp-91b9cff76b3562bb"]
    identity = {
        "name": f"electricity production, at natural gas-fired combined cycle power plant{suffix}",
        "reference product": "electricity, high voltage",
        "location": "RER",
        "unit": "kilowatt hour",
    }
    demand = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        "amount": 1.4525e-5,
        "type": "technosphere",
    }
    foreground = {
        **identity,
        "code": "gas-power",
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    result = audit.execute_background_migration(
        audit.document([foreground], source), audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
    )
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    assert converted["exchanges"][1]["name"] == helper["name"]
    assert converted["exchanges"][1]["amount"] == demand["amount"]
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-delivered-european-hydrochloric-acid"


def test_magnetite_runtime_restores_gas_and_slag_stock_without_touching_coke_or_heat():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    slag, gas = sorted(
        (r for r in proof["background_supplier_corrections"] if r["links"][0]["consumer_id"] == 1414),
        key=lambda r: r["links"][0]["exchange_index"],
    )
    owner = gas["links"][0]["runtime_owner"]
    assert slag["links"][0]["runtime_owner"] == owner
    exchanges = [
        {**dict(zip(audit.FIELDS, review["archived_identity"], strict=True)), "type": "technosphere", "amount": amount}
        for review, amount in ((slag, -0.65), (gas, 0.08738))
    ]
    coke = {"name": "market for petroleum coke", "amount": 0.45185}
    heat = {"name": "heat production, at coal coke industrial furnace 1-10MW", "amount": -4.6225}
    dataset = {
        **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
        "code": owner["code"],
        "exchanges": [*exchanges, coke, heat],
    }
    source = audit.TechnosphereProfile("ecoinvent", "3.9", "cutoff")
    other = {**dataset, "code": "unreviewed"}
    assert not prepare_clic_foregrounds([other], source)
    assert len(prepare_clic_foregrounds([dataset], source)) == 2
    assert dataset["exchanges"][0]["name"] == "blast furnace slag, Recycled Content cut-off"
    assert dataset["exchanges"][0]["amount"] == -0.65
    assert dataset["exchanges"][1]["reference product"] == "coal gas"
    assert dataset["exchanges"][1]["amount"] == 0.08738
    assert dataset["exchanges"][2:] == [coke, heat]
    assert not prepare_clic_foregrounds([dataset], source)

    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    ore = {
        "name": "market for iron ore, crude ore, 46% Fe",
        "reference product": "iron ore, crude ore, 46% Fe",
        "location": "GLO",
        "unit": "kilogram",
        "type": "technosphere",
        "amount": 0.1055556,
    }
    petroleum_coke = {**ore, **coke, "reference product": "petroleum coke"}
    runtime_data = {
        **dataset,
        "exchanges": [{**identity, "type": "production", "amount": 1}, *exchanges, ore, petroleum_coke],
    }
    fmt = audit.FormatProfile("brightway_excel")
    biosphere = audit.BiosphereProfile("ecoinvent", "3.9")
    context = audit.InventoryContext(fmt, audit.BackgroundContext(source, biosphere))
    document = audit.InventoryDocument(data=[runtime_data], context=context)
    target = audit.BackgroundContext(audit.UVEK_IMPORT_TARGET, biosphere)
    converted = audit.execute_background_migration(
        document, target, audit.PackageCatalogProvider(), audit.MigrationPolicy.permissive()
    )
    assert converted.succeeded, converted.report.to_json()
    foreground, stock = converted.value.data
    assert stock["brightpath_conversion"]["recipe_id"] == "cutoff-stock-23009c697573b89d369f"
    assert len(stock["exchanges"]) == 1
    gas_amount = sum(e["amount"] for e in foreground["exchanges"] if e["name"] == "Coke oven gas, at plant")
    assert gas_amount == pytest.approx(0.08738)
    expected = {stock["name"]: -0.65, "Iron ore, 46% Fe, at mine": 0.1055556, "Petroleum coke, at refinery": 0.45185}
    assert {e["name"]: e["amount"] for e in foreground["exchanges"] if e["name"] in expected} == expected


@pytest.mark.parametrize(
    ("consumer_id", "original_hub", "corrected_hub"),
    [
        (
            1412,
            {("coke production", "coke", loc, "megajoule") for loc in ("RoW", "US")},
            {("coke production", "coal gas", loc, "megajoule") for loc in ("RoW", "US")},
        ),
        (
            1414,
            {("coke production", "coke", loc, "megajoule") for loc in ("RoW", "US")},
            {("coke production", "coal gas", loc, "megajoule") for loc in ("RoW", "US")},
        ),
        (
            1414,
            {("market for blast furnace slag", "blast furnace slag", loc, "kilogram") for loc in ("RoW", "US")},
            {("blast furnace slag, Recycled Content cut-off", "blast furnace slag", "GLO", "kilogram")},
        ),
    ],
)
def test_reviewed_coke_and_slag_exchanges_bypass_the_old_hub_suppliers(consumer_id, original_hub, corrected_hub):
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    archived_product = next(iter(original_hub))[1]
    (review,) = [
        entry
        for entry in proof["background_supplier_corrections"]
        if entry["links"][0]["consumer_id"] == consumer_id and entry["archived_identity"][1] == archived_product
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    amount = review["archived_amount"]
    exchange = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": amount,
    }
    dataset = {
        **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
        "code": owner["code"],
        "exchanges": [exchange],
    }
    source = audit.TechnosphereProfile("ecoinvent", "3.9", "cutoff")
    profile = audit.BackgroundContext(source, audit.BiosphereProfile("ecoinvent", "3.9"))
    provider = audit.PackageCatalogProvider()

    def check_hub(expected):
        _, lifted = audit.lift_scoped_exchanges(profile, dataset, provider)
        assert {identity for _, identity in lifted} == expected
        assert sum(ex["amount"] for exchanges in lifted.values() for ex in exchanges) == pytest.approx(amount)

    check_hub(original_hub)
    assert len(prepare_clic_foregrounds([dataset], source)) == 1
    check_hub(corrected_hub)


def test_francini_lab_coat_separates_cotton_dyeing_finishing_and_burial():
    decisions = audit.load_uvek_quality_review()["decisions"]
    dyeing = decisions["bp-fc75eba888c9bf32"]
    (approval,) = audit.reviewed_recipe_alternatives(dyeing)
    (scope,) = approval["foregrounds"]
    identity = dict(zip(audit.FIELDS, scope["identity"], strict=True))
    dye = {
        **dict(zip(audit.FIELDS, dyeing["witnesses"]["source"]["identity"], strict=True)),
        **approval["exchange_match"],
        "type": "technosphere",
    }
    cotton, finish, discard = approval["required_inputs"]
    assert [e["amount"] for e in (cotton, dye, finish, discard)] == [0.585, 0.585, 0.532, -0.52674]
    original = [{**identity, "type": "production", "amount": 1}, cotton, dye, finish, discard]
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    for code in (scope["code"], "clic-8fdc77c71f8440999e12a398b8b9b536"):
        data = [{**identity, "code": code, "exchanges": deepcopy(original)}]
        doc = audit.document(data, source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded and data[0]["exchanges"] == original
        owner, *helpers = result.value.data
        generated = {ds["brightpath_conversion"]["recipe_id"]: ds for ds in helpers}
        assert len(generated) == len(helpers) == 3
        burial = generated["clic-francini-cotton-burial"]
        assert [e["amount"] for e in owner["exchanges"][1:]] == [0.585, 0.585, 0.532, 0.52674]
        assert owner["exchanges"][-1]["input"][1] == burial["code"]
        for index, key, scraps in [
            (2, "clic-francini-cotton-dyeing", 0.009),
            (3, "clic-francini-knit-finishing", 0.004),
        ]:
            service = generated[key]
            assert owner["exchanges"][index]["input"][1] == service["code"]
            inputs = {e["name"]: e["amount"] for e in service["exchanges"] if e["type"] == "technosphere"}
            assert inputs[burial["name"]] == scraps
            assert ("Textile refinement, cotton" in inputs) == (index == 2)
            assert "Cotton fibres, ginned, at farm" not in inputs
        assert any(e["name"] == "Methane, non-fossil" and 0.11 < e["amount"] < 0.12 for e in burial["exchanges"])
        assert not any("incineration" in e["name"] or "Transport" in e["name"] for e in burial["exchanges"])

    for rows in (original[:-1], [*original, dye], [*original[:-1], {**discard, "amount": 0.52674}]):
        doc = audit.document([{**identity, "code": scope["code"], "exchanges": deepcopy(rows)}], source)
        failed = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert not failed.succeeded and failed.value is doc and not failed.report.changes


def test_wickerts_first_filter_cake_preserves_the_published_mixed_waste_proxy():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-wickerts-residual-waste"
    (review,) = [
        row
        for row in json.loads(audit.FOREGROUND_RENAMES.read_bytes())["reviewed_supplier_intent_notes"]
        if row["links"][0]["consumer_id"] == 1203
    ]
    (link,) = review["links"]
    assert (link["consumer_publication"], link["exchange_index"], link["archived_amount"]) == (4347, 10, -0.4)
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    waste = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": -0.4,
    }
    original = [{**identity, "type": "production", "amount": -1}, waste]
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.9", "cutoff"), audit.OUTPUT_BIOSPHERE)
    resource = audit.load_uvek_technosphere_resource()
    assert resource["recipes"][key] == reviewed_landfill_recipes()[key]
    assert audit.reviewed_helper_provenance(resource)[key] == "uvek_or_public"
    approvals = [
        (d, alt)
        for d in audit.load_uvek_quality_review()["decisions"].values()
        for alt in audit.reviewed_recipe_alternatives(d)
        if alt["recipe_id"] == key and alt["foregrounds"][0]["code"] == owner["code"]
    ]
    assert len(approvals) == 7 and all(d["confidence"] == "medium" for d, alt in approvals)
    assert sum(alt["exchange_match"]["amount"] for d, alt in approvals) == pytest.approx(-0.4)
    for code in (owner["code"], *link["runtime_code_aliases"]):
        data = [{**identity, "code": code, "exchanges": deepcopy(original)}]
        doc = audit.document(data, source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded and data[0]["exchanges"] == original
        parent, helper = result.value.data
        assert helper["brightpath_conversion"]["recipe_id"] == key
        assert parent["exchanges"][0]["amount"] == -1
        demands = [e for e in parent["exchanges"] if e["type"] == "technosphere"]
        assert all(e["input"][1] == helper["code"] and e["amount"] > 0 for e in demands)
        assert sum(e["amount"] for e in demands) == pytest.approx(0.4)
        service = {e["name"]: e["amount"] for e in helper["exchanges"] if e["type"] == "technosphere"}
        assert service["Disposal, municipal solid waste, 22.9% water, to municipal incineration"] == pytest.approx(
            7 / 50
        )
        assert service["Transport, municipal waste collection, lorry 21t"] == 0.03
        assert not any("sanitary landfill" in name for name in service)
        for change in ({"amount": -0.3}, {"amount": 0.4}, {"comment": "other residue"}):
            changed = deepcopy(data)
            changed[0]["exchanges"][-1].update(change)
            other = audit.document(changed, source)
            refused = audit.execute_background_migration(other, audit.TARGET, provider, audit.POLICY)
            assert not refused.succeeded and refused.value is other and not refused.report.changes


def test_aluminium_residual_market_requires_the_published_recycling_process():
    key = "clic-wickerts-residual-waste"
    rid = "bp-64d27d9b41870b7d"
    decision = audit.load_uvek_quality_review()["decisions"][rid]
    assert decision["confidence"] == "medium" and (rid, 4377) not in audit.CLIC_24278693_REUSE_EXCLUSIONS
    (review,) = [
        r
        for r in json.loads(audit.FOREGROUND_RENAMES.read_bytes())["reviewed_supplier_intent_notes"]
        if r["links"][0]["consumer_id"] == 4377 and r["links"][0]["exchange_index"] == 5
    ]
    (link,) = review["links"]
    assert (link["consumer_publication"], link["archived_amount"]) == (6578, -0.21)
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    waste = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": -0.21,
    }
    (alt,) = [
        a
        for a in audit.reviewed_recipe_alternatives(decision)
        if a["recipe_id"] == key and a["foregrounds"][0]["code"] == owner["code"]
    ]
    assert "published proxy only" in alt["reason"] and "row 24" in alt["reason"]
    required = alt["required_inputs"]
    assert {r["name"]: r["amount"] for r in required} == {
        "market group for electricity, medium voltage": 0.319,
        "market for natural gas, high pressure": 0.1,
        "Chlorine": 0.00019,
        "Hydrogen fluoride": 0.0000425,
    }
    original = [production, *required, waste]
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    for code in (owner["code"], *link["runtime_code_aliases"]):
        activity = {**identity, "code": code, "exchanges": deepcopy(original)}
        doc = audit.document([activity], source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded and doc.data[0]["exchanges"] == original
        parent, *helpers = result.value.data
        (service,) = [h for h in helpers if h["brightpath_conversion"]["recipe_id"] == key]
        (receipt,) = [e for e in parent["exchanges"] if e.get("input", [None, None])[1] == service["code"]]
        assert receipt["amount"] == 0.21
        for rows in (original[0:2] + original[3:], [*original, waste], [*original[:-1], {**waste, "amount": -0.2}]):
            doc = audit.document([{**activity, "exchanges": deepcopy(rows)}], source)
            failed = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
            assert not failed.succeeded and failed.value is doc and not failed.report.changes


def test_carma_oil_generation_preserves_the_single_plant_gate_purchase():
    from scripts.review_clic_supplier_endpoints import reviewed_carma_oil_power

    key = "clic-carma-european-oil-power"
    notes = [
        row
        for row in json.loads(audit.FOREGROUND_RENAMES.read_bytes())["reviewed_supplier_intent_notes"]
        if row["links"][0]["consumer_id"] == 57
    ]
    links = [note["links"][0] for note in notes]
    assert [link["exchange_index"] for link in links] == [2, 3, 4]
    assert all(link["consumer_publication"] == 4206 for link in links)
    assert all("leakage" in note["basis"] for note in notes)
    owner = links[0]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    purchases = [
        {
            **dict(zip(audit.FIELDS, row["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": row["archived_amount"],
        }
        for row in notes
    ]
    assert [e["location"] for e in purchases] == ["AR", "CO", "RoW"]
    assert sum(e["amount"] for e in purchases) == pytest.approx(1.1)
    original = [{**identity, "type": "production", "amount": 1}, *purchases]
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.6", "cutoff"), audit.OUTPUT_BIOSPHERE)
    resource = audit.load_uvek_technosphere_resource()
    assert resource["recipes"][key] == reviewed_carma_oil_power()
    (fuel,) = resource["recipes"][key]["inputs"]
    assert (fuel["name"], fuel["location"], fuel["unit"]) == (
        "Heavy fuel oil, burned in power plant",
        "RER",
        "megajoule",
    )
    assert fuel["amount"] == pytest.approx(10.3242862)
    approvals = [
        (d, alt)
        for d in audit.load_uvek_quality_review()["decisions"].values()
        for alt in audit.reviewed_recipe_alternatives(d)
        if alt["recipe_id"] == key
    ]
    assert len(approvals) == 28
    assert all(d["alternatives_only"] and d["confidence"] == "medium" for d, alt in approvals)
    assert sum(alt["exchange_match"]["amount"] for d, alt in approvals) == pytest.approx(1.1)
    for code in (owner["code"], *links[0]["runtime_code_aliases"]):
        data = [{**identity, "code": code, "exchanges": deepcopy(original)}]
        doc = audit.document(data, source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded and data[0]["exchanges"] == original
        parent, plant = result.value.data
        assert plant["brightpath_conversion"]["recipe_id"] == key
        demands = [e for e in parent["exchanges"] if e["type"] == "technosphere"]
        assert all(e["input"][1] == plant["code"] for e in demands)
        assert sum(e["amount"] for e in demands) == pytest.approx(1.1)
        for change in ({"amount": 0.2}, {"comment": "another plant"}):
            changed = deepcopy(data)
            changed[0]["exchanges"][-1].update(change)
            other = audit.document(changed, source)
            refused = audit.execute_background_migration(other, audit.TARGET, provider, audit.POLICY)
            assert not refused.succeeded and refused.value is other and not refused.report.changes


def test_carma_zinc_concentrate_is_corrected_only_for_reviewed_gas_cleaning():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    source = audit.TechnosphereProfile("ecoinvent", "3.6", "cutoff")
    archived = ("zinc mine operation", "zinc concentrate", "GLO", "kilogram")
    expected = {69: 6.716e-6, 70: 6.716e-6, 71: 6.716e-6, 72: 6.28e-6}
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    reviewed = {}
    for review in proof["background_supplier_corrections"]:
        if tuple(review["archived_identity"]) != archived:
            continue
        (link,) = review["links"]
        owner = link["runtime_owner"]
        reviewed[link["consumer_id"]] = {
            **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
            "code": owner["code"],
            "exchanges": [
                {
                    **dict(zip(audit.FIELDS, archived, strict=True)),
                    "type": "technosphere",
                    "amount": review["archived_amount"],
                }
            ],
        }
    assert reviewed.keys() == expected.keys()
    unrelated = {**reviewed[69], "code": "other", "exchanges": [dict(reviewed[69]["exchanges"][0])]}
    changes = prepare_clic_foregrounds([*reviewed.values(), unrelated], source)
    assert {change.details["consumer_id"]: change.details["amount"] for change in changes} == expected
    for consumer_id, dataset in reviewed.items():
        (exchange,) = dataset["exchanges"]
        assert tuple(exchange[field] for field in audit.FIELDS) == ("market for zinc oxide", "zinc oxide", "GLO", "kilogram")
        assert exchange["amount"] == expected[consumer_id]
    assert tuple(unrelated["exchanges"][0][field] for field in audit.FIELDS) == archived


def test_beryllium_ore_haul_counts_the_full_payload_in_runtime():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        r
        for r in proof["background_supplier_corrections"]
        if r["links"][0]["consumer_id"] == 4392 and r["links"][0]["exchange_index"] == 6
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    archived = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "database": link["archived_database"],
        "amount": 0.01677148846960168,
    }
    dataset = {
        **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
        "code": owner["code"],
        "exchanges": [archived],
    }
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    other = {**dataset, "code": "other"}
    changed_amount = {**dataset, "exchanges": [{**archived, "amount": archived["amount"] * 2}]}
    assert not prepare_clic_foregrounds([other, changed_amount], source)
    (change,) = prepare_clic_foregrounds([dataset], source)
    expected = 0.435 * 80 / 4.77
    assert change.details["corrected_amount"] == pytest.approx(expected)
    assert dataset["exchanges"][0]["amount"] == pytest.approx(expected)
    assert archived["amount"] == 0.01677148846960168
    assert not reviewed_clic_exchange_blockers([dataset], source)
    assert not prepare_clic_foregrounds([dataset], source)


def test_beryllium_mill_tailings_keep_the_reported_mass_separate_from_overburden():
    from brightpath.background.clic_preparation import reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        r
        for r in proof["background_supplier_corrections"]
        if r["links"][0]["consumer_id"] == 4392 and r["links"][0]["exchange_index"] == 9
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    tailings = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "database": link["archived_database"],
        "type": "technosphere",
        "amount": review["archived_amount"],
    }
    assert tailings["amount"] == pytest.approx(-228 / 4.77)
    overburden = {
        **tailings,
        "name": "market for non-sulfidic overburden, off-site",
        "reference product": "non-sulfidic overburden, off-site",
        "amount": -206 / 4.77,
    }
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    for code in (owner["code"], *link["runtime_code_aliases"]):
        dataset = {
            **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
            "code": code,
            "exchanges": [tailings, overburden],
        }
        edits = reviewed_exchange_edits(dataset, source)
        assert set(edits) == {0}
        treatment = edits[0][0]
        assert treatment["name"] == "treatment of non-sulfidic tailing, off-site"
        assert treatment["amount"] == tailings["amount"]
        for changed in ([tailings, dict(tailings)], [{**tailings, "comment": "sulfide ore"}]):
            assert not reviewed_exchange_edits({**dataset, "exchanges": changed}, source)


def test_shift_flash_lens_retains_only_the_recorded_pmma_feedstock_proxy():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-aa27b1bff5ad6733"]
    assert decision["confidence"] == "medium"
    assert decision["alternatives_only"] is True
    (review,) = audit.reviewed_native_alternatives(decision)
    (owner,) = review["foregrounds"]
    assert owner["code"] == "52a24d7bff44529885997561e9cedc5f"
    match = review["exchange_match"]
    assert match["amount"] == 4e-05
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    purchase = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        **match,
        "type": "technosphere",
    }
    foreground = {**identity, "code": owner["code"], "exchanges": [production, purchase]}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def convert(dataset):
        return audit.execute_background_migration(
            audit.document([dataset], context), audit.TARGET, provider, audit.POLICY
        )

    result = convert(foreground)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert converted["exchanges"][1]["name"] == "Polymethyl methacrylate, beads, at plant"
    assert converted["exchanges"][1]["amount"] == 4e-05
    assert not convert({**foreground, "code": "other-owner"}).succeeded
    assert not convert(
        {**foreground, "exchanges": [production, {**purchase, "comment": "Different PMMA purchase"}]}
    ).succeeded


def test_route_a_market_credits_are_never_approved_as_standalone_substitutions():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    notes = {
        link["exchange_index"]: (review, link)
        for review in proof["reviewed_supplier_intent_notes"]
        for link in review["links"]
        if link["consumer_id"] == 3828
    }
    assert notes.keys() == {3, 4}
    owner = notes[3][1]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    credits = []
    for column in (3, 4):
        review, link = notes[column]
        assert link["consumer_publication"] == 6029 and link["runtime_owner"] == owner
        assert link["archived_amount"] < 0 and "unbalanced substitution scenario" in review["basis"]
        credits.append(
            {
                **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
                "type": "technosphere",
                "database": link["archived_database"],
                "amount": link["archived_amount"],
                "comment": link["archived_comment"],
            }
        )
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    for code in (owner["code"], *notes[3][1]["runtime_code_aliases"]):
        foreground = {
            **identity,
            "code": code,
            "exchanges": [{**identity, "type": "production", "amount": 1}, *credits],
        }
        original = audit.document([foreground], context)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert not result.succeeded and result.value is original and not result.report.changes
        assert {e.details.get("rule_id") for e in result.report.issues if e.details.get("rule_id")} == {
            "bp-46185417341f0cf5",
            "bp-6f58476b963abe8c",
        }


def test_route_b_corrects_the_pentachloride_purchase_without_implying_a_new_waste_quantity():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (purchase,) = [
        review for review in proof["background_supplier_corrections"] if review["links"][0]["consumer_id"] == 3829
    ]
    (waste,) = [
        review for review in proof["reviewed_supplier_intent_notes"] if review["links"][0]["consumer_id"] == 3829
    ]
    link = purchase["links"][0]
    assert (link["consumer_publication"], link["exchange_index"]) == (6030, 2)
    assert waste["links"][0]["exchange_index"] == 4
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    reference = {**identity, "type": "production", "amount": 1}
    demands = []
    for review in (purchase, waste):
        record = review["links"][0]
        demands.append(
            {
                **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
                "type": "technosphere",
                "database": record["archived_database"],
                "amount": record["archived_amount"],
                "comment": record["archived_comment"],
            }
        )
    reagent, disposal = demands
    foreground = {**identity, "code": owner["code"], "exchanges": [reference, reagent]}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    original = audit.document([foreground], context)
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    resolved = converted["exchanges"][1]
    assert resolved["name"] == "Phosphorous pentachloride, at plant"
    assert resolved["location"] == "CN"
    assert resolved["amount"] == pytest.approx(4.674 * 208.22 / 1000 / 0.97)
    assert original.data[0]["exchanges"][1] == reagent
    assert reagent["amount"] == pytest.approx(4.674 * 116.52 / 1000 / 0.97)
    wrong_owner = {**foreground, "code": "other-owner"}
    assert not audit.execute_background_migration(
        audit.document([wrong_owner], context), audit.TARGET, provider, audit.POLICY
    ).succeeded
    with_waste = {**foreground, "exchanges": [reference, reagent, disposal]}
    incomplete = audit.document([with_waste], context)
    failed = audit.execute_background_migration(incomplete, audit.TARGET, provider, audit.POLICY)
    assert not failed.succeeded and failed.value is incomplete and not failed.report.changes
    assert any(issue.details.get("rule_id") == "bp-e0c46eb6a6d0891b" for issue in failed.report.issues)
    assert disposal["amount"] == -1.121


def test_titania_sulfuric_acid_correction_preserves_the_two_water_purchases():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        item
        for item in proof["background_supplier_corrections"]
        if item["archived_identity"][0] == "market for sulfuric acid" and item["links"][0]["consumer_id"] == 4970
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    acid = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "database": link["archived_database"],
        "amount": 0.30,
        "comment": link["archived_comment"],
    }
    other_acid = {**acid, "amount": 0.000133, "comment": "Separate archived acid purchase"}
    water = [{"name": "market for tap water", "amount": 17.5}, {"name": "market for water, deionised", "amount": 16.9}]
    dataset = {
        **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
        "code": owner["code"],
        "exchanges": [acid, other_acid, *water],
    }
    profile = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    (change,) = prepare_clic_foregrounds([dataset], profile)
    assert change.details["corrected_amount"] == pytest.approx(0.30 * 0.10)
    assert dataset["exchanges"][1:] == [other_acid, *water]
    assert acid["amount"] == 0.30
    assert not reviewed_clic_exchange_blockers([dataset], profile)
    assert not prepare_clic_foregrounds([dataset], profile)


@pytest.mark.parametrize(
    "consumer_id, products",
    [
        (1204, {"copper scrap, sorted, pressed"}),
        (1205, {"copper scrap, sorted, pressed", "iron scrap, unsorted"}),
        (1206, {"iron scrap, unsorted", "electronics scrap"}),
    ],
)
def test_lis_sorting_passes_outgoing_metals_to_existing_cutoff_stock(consumer_id, products):
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    reviewed = [
        (review, link)
        for review in proof["background_supplier_corrections"]
        for link in review["links"]
        if link["consumer_id"] == consumer_id
    ]
    assert {link["supplier_identity"][1] for _, link in reviewed} == products
    _, first = reviewed[0]
    for code in [first["runtime_owner"]["code"], *first["runtime_code_aliases"]]:
        identity = dict(zip(audit.FIELDS, first["runtime_owner"]["identity"], strict=True))
        exchanges = [
            {
                **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
                "type": "technosphere",
                "amount": link["archived_amount"],
                "comment": link["archived_comment"],
            }
            for review, link in reviewed
        ]
        document = audit.document(
            [
                {
                    **identity,
                    "code": code,
                    "exchanges": [{**identity, "type": "production", "amount": -1}, *exchanges],
                }
            ],
            audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.9", "cutoff"), audit.OUTPUT_BIOSPHERE),
        )
        result = audit.execute_background_migration(
            document, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
        )
        assert result.succeeded, result.report.to_json()
        foreground, *stocks = result.value.data
        assert foreground["exchanges"][0]["amount"] == -1
        assert {stock["reference product"] for stock in stocks} == products
        assert all([(ex["type"], ex["amount"]) for ex in stock["exchanges"]] == [("production", 1)] for stock in stocks)
        for applied, original, (_, link) in zip(foreground["exchanges"][1:], exchanges, reviewed, strict=True):
            assert applied["amount"] == original["amount"] < 0
            assert applied["reference product"] == link["supplier_identity"][1]
        assert document.data[0]["exchanges"][1:] == exchanges


def test_lis_module_plastic_delivers_only_the_reviewed_waste_to_incineration():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-bf98a46d0c5003d1"]
    resource = audit.load_uvek_technosphere_resource()
    (scope,) = audit.reviewed_recipe_alternatives(decision)
    (owner,) = scope["foregrounds"]
    recipe = resource["recipes"][scope["recipe_id"]]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    assert audit.reviewed_helper_provenance(resource)[scope["recipe_id"]] == "uvek_or_public"
    assert [(e["name"], e["location"], e["unit"], e["amount"]) for e in recipe["inputs"]] == [
        ("Disposal, plastic, consumer electronics, 15.3% water, to municipal incineration", "CH", "kilogram", 1),
        ("Transport, freight, lorry, 16t-32t gross weight, fleet average", "RER", "ton kilometer", 0.05),
    ]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": -1}
    waste = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        "type": "technosphere",
        "database": "ecoinvent-3.9-cutoff",
        "amount": -0.4641056306738866,
    }
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.9", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    for code in [owner["code"], *scope["runtime_foreground_codes"]]:
        foreground = {**identity, "code": code, "exchanges": [production, waste]}
        original = audit.document([foreground], context)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        assert original.data == [foreground]
        converted, helper = result.value.data
        assert converted["exchanges"][0]["amount"] == -1
        linked = converted["exchanges"][1]
        assert linked["name"] == helper["name"]
        assert linked["amount"] == -waste["amount"]
        assert [(e["type"], e["amount"]) for e in helper["exchanges"]] == [
            ("production", 1),
            ("technosphere", 1),
            ("technosphere", 0.05),
        ]
    for changed in (
        {**foreground, "code": "different-owner"},
        {**foreground, "exchanges": [production, {**waste, "amount": -0.5}]},
        {**foreground, "exchanges": [production, {**waste, "comment": "different plastic stream"}]},
    ):
        outside = audit.document([changed], context)
        blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
        assert not blocked.succeeded and blocked.value is outside


def test_tungsten_extractant_is_fresh_mixed_amine_only_for_the_original_purchase():
    rule_id = "bp-cc620f28c2eab956"
    key = "clic-tungsten-extraction-amine"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["confidence"] == "medium"
    (scope,) = [entry for entry in audit.reviewed_recipe_alternatives(decision) if entry["recipe_id"] == key]
    assert scope["exchange_match"]["comment"].endswith("PR2_WC_US / row 38.")
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    demand = {
        "name": "market for chemical, organic",
        "reference product": "chemical, organic",
        "location": "GLO",
        "unit": "kilogram",
        "type": "technosphere",
        "database": "ecoinvent-3.10-cutoff",
        **scope["exchange_match"],
    }
    assert demand["amount"] * 1.183 == pytest.approx(0.12)
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def migrate(code, inputs):
        activity = {**identity, "code": code, "exchanges": [{**identity, "amount": 1, "type": "production"}, *inputs]}
        return audit.execute_background_migration(
            audit.document([activity], context), audit.TARGET, provider, audit.POLICY
        )

    for code in (owner["code"], *scope["runtime_foreground_codes"]):
        result = migrate(code, [demand])
        assert result.succeeded, result.report.to_json()
        activity, *helpers = result.value.data
        (supply,) = [h for h in helpers if h["brightpath_conversion"]["recipe_id"] == key]
        (link,) = [e for e in activity["exchanges"] if e["type"] == "technosphere"]
        assert link["input"][1] == supply["code"] and link["amount"] == demand["amount"]
        flows = {e["name"]: e["amount"] for e in supply["exchanges"] if e["type"] != "production"}
        alcohol = flows["Fatty alcohol, from palm kernel oil, at plant"]
        ammonia = flows["Ammonia, partial oxidation, liquid, at plant"]
        assert flows["Hydrogen, liquid, at plant"] == flows["Hydrogen"] == 0.025
        # Reaction inputs balance active amine and three waters, after removing the
        # unreacted alcohol in the product, heavy ends, wash liquor and off-gas.
        converted_alcohol = alcohol - (0.01498 * 2 + 0.00015 + 0.00002)
        converted_ammonia = ammonia - (0.00027 + 0.00003)
        reaction_water = converted_ammonia / 17.031 * 3 * 18.015
        assert converted_alcohol + converted_ammonia == pytest.approx(0.98502 + reaction_water)
        assert not any("kerosene" in name.lower() or "decanol" in name.lower() for name in flows)
    for code, exchanges in (
        ("unreviewed-amine-owner", [demand]),
        (owner["code"], [demand, demand]),
        (owner["code"], [{**demand, "comment": None}]),
        (owner["code"], [{**demand, "amount": -demand["amount"]}]),
        (owner["code"], [{**demand, "amount": 0.1}]),
    ):
        result = migrate(code, exchanges)
        assert not result.succeeded and not result.report.changes


def test_tungsten_wash_water_corrects_both_masses_once_and_keeps_them_separate():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    rows = {
        link["exchange_index"]: (review, link)
        for review in proof["background_supplier_corrections"]
        for link in review["links"]
        if link["consumer_id"] == 4987 and link["exchange_index"] in (16, 21)
    }
    owner = rows[16][1]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    demands = []
    for index, mass, row in ((16, 7.3, 53), (21, 0.21, 58)):
        review, link = rows[index]
        assert link["archived_comment"].endswith(f"row {row}.")
        assert review["archived_amount"] * 1.183 == pytest.approx(-mass)
        assert review["corrected_amount"] == review["archived_amount"] / 1000
        demands.append(
            {
                **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
                "database": link["archived_database"],
                "type": "technosphere",
                "amount": review["archived_amount"],
                "comment": link["archived_comment"],
            }
        )

    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    for code in (owner["code"], *rows[21][1]["runtime_code_aliases"]):
        dataset = {**identity, "code": code, "exchanges": [{**identity, "type": "production", "amount": 1}, *demands]}
        original = audit.document([dataset], context)
        result = audit.execute_background_migration(
            original, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
        )
        assert result.succeeded, result.report.to_json()
        treated = [e for e in result.value.data[0]["exchanges"] if e["type"] == "technosphere"]
        assert [e["amount"] for e in treated] == [-e["amount"] / 1000 for e in demands]
        assert {e["name"] for e in treated} == {"Treatment, sewage, to wastewater treatment, class 4"}
        assert original.data[0]["exchanges"][1:] == demands
        assert len(prepare_clic_foregrounds([dataset], source)) == 2
        assert not prepare_clic_foregrounds([dataset], source)
    for changed in (
        {**demands[1], "amount": demands[0]["amount"]},
        {**demands[1], "comment": demands[0]["comment"]},
    ):
        assert not prepare_clic_foregrounds([{**identity, "code": owner["code"], "exchanges": [changed]}], source)


def test_tungsten_apt_preserves_the_solvent_solid_and_dissolved_waste_masses():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    corrections = [
        (entry, link)
        for entry in proof["background_supplier_corrections"]
        for link in entry["links"]
        if link["consumer_id"] == 4987 and entry.get("restore_treatment_route")
    ]
    assert [link["exchange_index"] for _, link in corrections] == [14, 15, 18]
    owner = corrections[0][1]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    rows = []
    for entry, link in corrections:
        rows.append(
            {
                **dict(zip(audit.FIELDS, entry["archived_identity"], strict=True)),
                "database": link["archived_database"],
                "type": "technosphere",
                "amount": link["archived_amount"],
                "comment": link["archived_comment"],
            }
        )
    decisions = audit.load_uvek_quality_review()["decisions"]
    for rule_id, kind in (
        ("bp-c5c3c53c581fc440", "native_alternative"),
        ("bp-0930282b4ba7e381", "native_alternative"),
        ("bp-0930282b4ba7e381", "recipe_alternative"),
    ):
        decision = decisions[rule_id]
        assert decision["confidence"] == "medium" and decision["preserve_base_for_other_foregrounds"]
        (scope,) = [item for item in decision[kind] if owner["code"] in item.get("runtime_foreground_codes", {})]
        rows.append(
            {
                **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
                **scope["exchange_match"],
                "type": "technosphere",
                "database": "ecoinvent-3.10-cutoff",
            }
        )
    assert [-row["amount"] * 1.183 for row in rows] == pytest.approx([0.12, 0.13, 1.4, 1.1, 0.022, 0.97])
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def migrate(code, exchanges, buyer=identity):
        dataset = {
            **buyer,
            "code": code,
            "exchanges": [{**buyer, "type": "production", "amount": 1}, *exchanges],
        }
        return audit.execute_background_migration(
            audit.document([dataset], context), audit.TARGET, provider, audit.POLICY
        )

    for code in (owner["code"], *corrections[0][1]["runtime_code_aliases"]):
        result = migrate(code, rows)
        assert result.succeeded, result.report.to_json()
        activity, helper = result.value.data
        assert helper["brightpath_conversion"]["recipe_id"] == "clic-tungsten-sulfate-effluent"
        outputs = [e for e in activity["exchanges"] if e["type"] == "technosphere"]
        assert [e["amount"] for e in outputs] == [-row["amount"] for row in rows]
        assert {e["name"] for e in outputs[:3]} == {
            "Disposal, solvents mixture, 16.5% water, to hazardous waste incineration"
        }
        assert {e["name"] for e in outputs[3:5]} == {"Process-specific burdens, inert material landfill"}
        assert outputs[5]["input"][1] == helper["code"]
        streams = {e["name"]: e["amount"] for e in helper["exchanges"] if e["type"] != "production"}
        volume = streams["Treatment, sewage, to wastewater treatment, class 4"]
        assert volume == pytest.approx(1 / 184)
        assert streams["Sodium I"] == pytest.approx(2 * 22.99 / 142.04)
        assert streams["Sodium I"] + streams["Sulfate"] + volume * 0.14465 == pytest.approx(1)
    for changed in ({**rows[-1], "comment": None}, {**rows[0], "amount": -0.1}, {**rows[-3], "amount": -1}):
        blocked = migrate(owner["code"], [changed])
        assert not blocked.succeeded and not blocked.report.changes
    assert not migrate("edited-code", rows).succeeded
    unrelated = migrate("other-owner", rows, {**identity, "name": "independent tungsten producer"})
    assert unrelated.succeeded
    assert all(
        item.get("brightpath_conversion", {}).get("recipe_id") != "clic-tungsten-sulfate-effluent"
        for item in unrelated.value.data
    )


def test_shift_display_drops_the_two_unit_entries_only_with_both_component_supplies():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    pair = {
        link["exchange_index"]: (review, link)
        for review in proof["inactive_background_supplier_reviews"]
        for link in review["links"]
        if link["consumer_id"] == 4051 and link.get("correction_group")
    }
    assert set(pair) == {5, 6}
    owner = pair[5][1]["runtime_owner"]
    source = audit.TechnosphereProfile("ecoinvent", "3.12", "cutoff")

    def purchase(review, link):
        return {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": link["archived_amount"],
            "database": link["archived_database"],
            "comment": link["archived_comment"],
        }

    silicon, extra_chip = (purchase(*pair[i]) for i in (5, 6))
    glass, controller = (
        purchase(required, required)
        for required in (pair[i][1]["remove_spurious_purchase_when_present"] for i in (5, 6))
    )
    assert [row["amount"] for row in (silicon, extra_chip, glass, controller)] == [1, 1, 0.743, 0.000261]
    assert silicon["name"] == "market for silicon, electronics grade"
    assert extra_chip["name"] == controller["name"] == "market for integrated circuit, logic type"
    assert glass["name"] == "market for glass, for liquid crystal display"
    rows = [controller, silicon, glass, extra_chip]
    for code in (owner["code"], *pair[5][1]["runtime_code_aliases"]):
        display = {**dict(zip(audit.FIELDS, owner["identity"], strict=True)), "code": code, "exchanges": rows}
        assert not reviewed_clic_exchange_blockers([display], source)
        prepared = deepcopy(display)
        assert len(prepare_clic_foregrounds([prepared], source)) == 2
        assert prepared["exchanges"] == [controller, glass]
        assert not prepare_clic_foregrounds([prepared], source)
        for index, row in enumerate(rows):
            for altered in ([], [row, row], [{**row, "amount": -row["amount"]}], [{**row, "formula": "x"}]):
                changed = {**display, "exchanges": [*rows[:index], *altered, *rows[index + 1 :]]}
                assert reviewed_clic_exchange_blockers([changed], source)
                assert not prepare_clic_foregrounds([changed], source)
        assert not prepare_clic_foregrounds([{**display, "code": "other-display"}], source)


def test_runtime_clic_exchange_reviews_require_exact_owner_and_fixed_demand():
    from brightpath.background.clic_preparation import (
        prepare_clic_foregrounds,
        reviewed_clic_exchange_blockers,
        reviewed_exchange_edits,
    )

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    # The Mapochs and display removals have dedicated tests for their interdependent exchanges.
    reviews = [
        (review, link)
        for key in ("background_supplier_corrections", "inactive_background_supplier_reviews")
        for review in proof[key]
        for link in review["links"]
        if "runtime_owner" in link
        and "elementary_flow" not in link
        and not (link["consumer_id"] == 5016 and link.get("remove_spurious_purchase_when_present"))
        and not (link["consumer_id"] == 4051 and link.get("correction_group"))
    ]
    owner_ids = {
        40,
        42,
        45,
        69,
        70,
        71,
        72,
        74,
        338,
        339,
        342,
        1136,
        1139,
        1204,
        1205,
        1206,
        1316,
        1318,
        1370,
        1396,
        1399,
        1407,
        1411,
        1412,
        1414,
        1417,
        1530,
        1549,
        1568,
        1569,
        1580,
        1695,
        2060,
        3822,
        3825,
        3829,
        3861,
        3878,
        3881,
        3884,
        3971,
        3972,
        3973,
        4051,
        4052,
        4063,
        4064,
        4065,
        4084,
        4131,
        4142,
        4193,
        4196,
        4231,
        4242,
        4263,
        4268,
        4271,
        4275,
        4276,
        4277,
        4278,
        4279,
        4281,
        4282,
        4283,
        4284,
        4285,
        4286,
        4291,
        4294,
        4299,
        4301,
        4303,
        4304,
        4306,
        4307,
        4312,
        4313,
        4316,
        4317,
        4321,
        4323,
        4382,
        4392,
        4401,
        4402,
        4405,
        4406,
        4409,
        4430,
        4434,
        4447,
        4455,
        4496,
        4501,
        4505,
        4539,
        4556,
        4579,
        4581,
        4583,
        4584,
        4588,
        4598,
        4610,
        4627,
        4632,
        4678,
        4682,
        4684,
        4687,
        4721,
        4722,
        4923,
        4944,
        4951,
        4959,
        4970,
        4982,
        4987,
        5006,
        5016,
        5018,
        5032,
    }
    assert {link["consumer_id"] for _, link in reviews} == owner_ids
    assert len(reviews) == 303
    for review, link in reviews:
        owner = link["runtime_owner"]
        source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
        exchange = {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": link.get("archived_amount", review.get("archived_amount")),
            "comment": link.get("archived_comment", "Supplier note"),
        }
        if link["archived_database"] is not None:
            exchange["database"] = link["archived_database"]
        dataset = {
            **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
            "code": owner["code"],
            "exchanges": [exchange],
        }
        if link.get("correction_group"):
            # A single A18 exchange cannot trigger the paired supplier correction.
            assert link["consumer_id"] == 342
            assert not prepare_clic_foregrounds([dataset], source)
            assert reviewed_clic_exchange_blockers([dataset], source)
            continue
        required_exchanges = []
        if required := link.get("remove_spurious_purchase_when_present"):
            assert not prepare_clic_foregrounds([dataset], source)
            storage = {
                **dict(zip(audit.FIELDS, required["archived_identity"], strict=True)),
                "type": "technosphere",
                "amount": required["archived_amount"],
                "comment": required["archived_comment"],
                "database": required["archived_database"],
                **({"input": tuple(required["archived_input"])} if required.get("archived_input") else {}),
            }
            for changed_purchase in (
                {**exchange, "amount": -exchange["amount"]},
                {**exchange, "formula": "mass"},
                {**exchange, "uncertainty type": 2},
            ):
                changed = {**dataset, "exchanges": [changed_purchase, storage]}
                assert not prepare_clic_foregrounds([changed], source)
            changed = {**dataset, "exchanges": [exchange, {**storage, "amount": storage["amount"] / 2}]}
            assert not prepare_clic_foregrounds([changed], source)
            changed = {**dataset, "exchanges": [exchange, {**storage, "input": ("__clic__", "wrong-owner")}]}
            assert not prepare_clic_foregrounds([changed], source)
            for alias in required.get("archived_input_aliases", ()):
                linked_storage = {**storage, "input": tuple(alias)}
                linked = {**dataset, "exchanges": [exchange, linked_storage]}
                assert prepare_clic_foregrounds([linked], source)
                assert linked["exchanges"] == [linked_storage]
            required_exchanges = [storage]
            dataset["exchanges"] = [exchange, *required_exchanges]
            if link["consumer_id"] in (1530, 4455):
                assert not reviewed_clic_exchange_blockers([dataset], source)
                assert reviewed_clic_exchange_blockers([{**dataset, "exchanges": [exchange]}], source)
            if link["consumer_id"] == 4678:
                for code in (owner["code"], *link["runtime_code_aliases"]):
                    bolzano = {**dataset, "code": code}
                    (residue,) = reviewed_clic_exchange_blockers([bolzano], source)
                    assert residue.path == "datasets[0].exchanges[1]"
                    (scrap,) = reviewed_clic_exchange_blockers([{**bolzano, "exchanges": [exchange]}], source)
                    assert scrap.path == "datasets[0].exchanges[0]"
                    corrected = deepcopy(bolzano)
                    assert prepare_clic_foregrounds([corrected], source)
                    assert corrected["exchanges"] == [storage]
        other = {**dataset, "code": "another-dataset"}
        changed = {**dataset, "exchanges": [{**exchange, "amount": exchange["amount"] + 1}, *required_exchanges]}
        ambiguous = {**dataset, "exchanges": [exchange, exchange.copy(), *required_exchanges]}
        assert not prepare_clic_foregrounds([other, changed, ambiguous], source)
        if review.get("restore_recovery_handoff"):
            formula = {**dataset, "exchanges": [{**exchange, "formula": "mass"}]}
            assert not prepare_clic_foregrounds([formula], source)
            unsuitable = [*link["supplier_identity"]]
            unsuitable[0] = "market for iron scrap, unsorted"
            invalid = {**review, "links": [{**link, "supplier_identity": unsuitable}]}
            assert not reviewed_exchange_edits(dataset, source, proof={"background_supplier_corrections": [invalid]})
        if review.get("restore_treatment_route"):
            wrong_sign = {**dataset, "exchanges": [{**exchange, "amount": -exchange["amount"]}]}
            formula = {**dataset, "exchanges": [{**exchange, "formula": "mass"}]}
            assert not prepare_clic_foregrounds([wrong_sign, formula], source)
            target = [*link["supplier_identity"]]
            target[0] = "market for waste paperboard"
            invalid = {**review, "links": [{**link, "supplier_identity": target}]}
            assert not reviewed_exchange_edits(dataset, source, proof={"background_supplier_corrections": [invalid]})
        if review.get("restore_treatment_demand") and exchange["amount"] > 0:
            target = [*link["supplier_identity"]]
            target[2] = "CH"
            invalid = {**review, "links": [{**link, "supplier_identity": target}]}
            assert not reviewed_exchange_edits(dataset, source, proof={"background_supplier_corrections": [invalid]})
            if exchange["name"].startswith("treatment of "):
                formula = {**dataset, "exchanges": [{**exchange, "formula": "mass"}]}
                assert not prepare_clic_foregrounds([formula], source)
        if not exchange["amount"]:
            formula_exchange = {**dataset, "exchanges": [{**exchange, "formula": "mass"}]}
            assert not prepare_clic_foregrounds([formula_exchange], source)
        (change,) = prepare_clic_foregrounds([dataset], source)
        assert change.details["consumer_publication"] == link["consumer_publication"]
        if "supplier_identity" in link:
            (replacement,) = dataset["exchanges"]
            assert [replacement[field] for field in audit.FIELDS] == link["supplier_identity"]
            expected_amount = review.get("corrected_amount", exchange["amount"])
            assert replacement["amount"] == expected_amount
            if "corrected_amount" in review:
                assert change.details["corrected_amount"] == expected_amount
            assert replacement["comment"] == exchange["comment"]
        elif split := link.get("supplier_split"):
            if "archived_split_amounts" in link:
                changed_link = {**link, "archived_split_amounts": [1] * len(split)}
                invalid = {**review, "links": [changed_link]}
                original = {**dataset, "exchanges": [exchange]}
                assert not reviewed_exchange_edits(
                    original, source, proof={"background_supplier_corrections": [invalid]}
                )
            assert len(dataset["exchanges"]) == len(split)
            for exchange, (target, amount) in zip(dataset["exchanges"], split, strict=True):
                assert exchange["amount"] == amount
                if len(target) == 3:
                    assert exchange["type"] == "biosphere" and exchange["database"] == "biosphere"
                    assert [exchange["name"], list(exchange["categories"]), exchange["unit"]] == target
                    assert "reference product" not in exchange and "location" not in exchange
                else:
                    assert exchange["type"] == "technosphere" and list(audit._identity(exchange)) == target
        else:
            assert dataset["exchanges"] == required_exchanges
        assert not prepare_clic_foregrounds([dataset], source)


@pytest.mark.parametrize(
    "removed_supplier",
    ["market for titania slag, 85% titanium dioxide", "market for hard coal ash"],
)
def test_mapochs_supplier_removal_preserves_separate_kiln_treatment(removed_supplier):
    from brightpath.background.clic_preparation import (
        prepare_clic_foregrounds,
        reviewed_clic_exchange_blockers,
    )

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        item
        for item in proof["inactive_background_supplier_reviews"]
        if item["archived_identity"][0] == removed_supplier
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    kiln = link["remove_spurious_purchase_when_present"]
    removed, treatment = [
        {
            **dict(zip(audit.FIELDS, item["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": item["archived_amount"],
            "database": link["archived_database"],
            "comment": None,
        }
        for item in (review, kiln)
    ]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    for code in (owner["code"], *link["runtime_code_aliases"]):
        dataset = {**identity, "code": code, "exchanges": [removed, treatment]}
        assert not reviewed_clic_exchange_blockers([dataset], source)
        assert len(prepare_clic_foregrounds([dataset], source)) == 2
        (remaining,) = dataset["exchanges"]
        assert remaining["amount"] == treatment["amount"]
        assert remaining["name"] == (
            "treatment of slag from metallurgical grade silicon production, inert material landfill"
        )
    for exchanges in (
        [removed],
        [removed, {**treatment, "amount": treatment["amount"] / 2}],
        [removed, treatment, treatment.copy()],
        [{**removed, "formula": "waste_mass"}, treatment],
        [{**removed, "amount": -removed["amount"]}, treatment],
    ):
        variant = {**identity, "code": owner["code"], "exchanges": exchanges}
        assert reviewed_clic_exchange_blockers([variant], source)
        prepare_clic_foregrounds([variant], source)
        assert variant["exchanges"][0] == exchanges[0]


def test_silver_nitrate_combines_both_exact_proxy_purchases():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        r for r in proof["background_supplier_combinations"] if r["archived_identity"][0] == "market for silver"
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    silver, acid = [
        {
            **dict(zip(audit.FIELDS, item["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": item["archived_amount"],
            "comment": item["archived_comment"],
            "database": item["archived_database"],
        }
        for item in (link, link["companion"])
    ]
    production = {**identity, "type": "production", "amount": 1}
    separate_acid = {
        **acid,
        "amount": 3.7,
        "comment": (
            "Source 3.Anode materials!A221; published amount 3.7 kilogram. "
            "Mapping disposition: exact. Exact ecoinvent 3.12 metadata match."
        ),
    }
    dataset = {**identity, "code": owner["code"], "exchanges": [production, separate_acid, silver, acid]}
    original = audit.document([dataset], context)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.SCREEN)
    assert result.succeeded, result.report.to_json()
    assert dataset["exchanges"] == [production, separate_acid, silver, acid]
    converted = next(item for item in result.value.data if item["code"] == owner["code"])
    helper = next(item for item in result.value.data if item["code"] != owner["code"])
    assert [(ex["name"], ex["amount"]) for ex in converted["exchanges"][1:]] == [
        ("Nitric acid, 50% in H2O, at plant", 3.7),
        (helper["name"], 1.2275),
    ]
    assert helper["reference product"] == "silver nitrate, analytical grade"

    for links in ([silver], [acid], [silver, {**acid, "amount": 0.5}], [silver, acid, acid.copy()]):
        altered = {**dataset, "exchanges": [production, separate_acid, *links]}
        assert not prepare_clic_foregrounds([altered], source)
        assert altered["exchanges"] == [production, separate_acid, *links]


def test_nanowire_powder_keeps_only_the_separate_synthesis_electricity():
    from brightpath.background.clic_preparation import reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        r for r in proof["background_supplier_combinations"] if r["archived_identity"][0] == "market for silica sand"
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    silica, electricity = [
        {
            **dict(zip(audit.FIELDS, item["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": item["archived_amount"],
            "comment": item["archived_comment"],
            "database": item["archived_database"],
        }
        for item in (link, link["companion"])
    ]
    production = {**identity, "type": "production", "amount": 1}
    dataset = {**identity, "code": link["runtime_code_aliases"][0], "exchanges": [production, electricity, silica]}
    original = audit.document([dataset], context)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.SCREEN)
    assert result.succeeded, result.report.to_json()
    (converted,) = [item for item in result.value.data if item["code"] == dataset["code"]]
    (helper,) = [item for item in result.value.data if item["reference product"] == "silicon powder, 99.99%, 325 mesh"]
    retained_power, powder = converted["exchanges"][1:]
    assert retained_power["amount"] == 75 / 3.6
    assert retained_power["unit"] == "kilowatt hour"
    assert powder["name"] == helper["name"]
    assert powder["amount"] == 5
    assert dataset["exchanges"] == [production, electricity, silica]

    unmatched_pairs = (
        [silica],
        [electricity],
        [{**electricity, "amount": 372}, silica],
        [electricity, electricity, silica],
    )
    for supplied in unmatched_pairs:
        altered = {**dataset, "exchanges": [production, *supplied]}
        assert not reviewed_exchange_edits(altered, source)
        if silica in supplied:
            blocked = audit.execute_background_migration(
                audit.document([altered], context), audit.TARGET, provider, audit.SCREEN
            )
            assert not blocked.succeeded


def test_speaker_elemental_gadolinium_is_not_linked_to_the_foreground_oxide_market():
    from brightpath.background.clic_preparation import reviewed_clic_market_links

    assert {
        (link["consumer_id"], link["exchange_index"])
        for link in reviewed_clic_market_links()
        if link["supplier_id"] == 4760
    } == {(4063, 27), (4064, 34)}


def test_rare_earth_oxide_runtime_uses_the_reviewed_compound_mass_markets():
    from brightpath.background.clic_preparation import reviewed_clic_market_links

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    supplier_ids = {4752, 4754, 4758, 4760, 4762, 4766, 4770, 4772, 4776, 4778}
    reviewed = [
        link
        for review in proof["foreground_market_reviews"]
        for link in review["links"]
        if link["supplier_id"] in supplier_ids
    ]
    runtime = [link for link in reviewed_clic_market_links() if link["supplier_id"] in supplier_ids]
    assert len(reviewed) == 25 and runtime == reviewed
    assert {link["supplier_id"] for link in runtime} == supplier_ids
    for link in runtime:
        source, target = link["archived_identity"], link["supplier_identity"]
        assert source[1:] == target[1:] == [source[1], "GLO", "kilogram"]
        assert source[1].endswith(" oxide")
        assert target[0] == f"market for {source[1]}, 2023 supply mix"
        assert link["archived_amount"] > 0


def test_xinjiang_land_transformation_replaces_building_without_changing_occupation():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    archived = {
        "name": "market for building, multi-storey",
        "reference product": "building, multi-storey",
        "location": "GLO",
        "unit": "cubic meter",
        "amount": 0.00132,
        "database": "ecoinvent-3.10-cutoff",
        "type": "technosphere",
    }
    occupation = {
        "name": "Occupation, mineral extraction site",
        "categories": ("natural resource", "land"),
        "unit": "square meter-year",
        "amount": 0.02223,
        "database": "biosphere",
        "type": "biosphere",
    }
    owner = {
        "name": "mining, concentration and production of cobalt sulfate",
        "reference product": "cobalt sulfate",
        "location": "CN",
        "unit": "kilogram",
        "code": "clic-a54b3e2fcfbb4046bf631ddf5361648d",
        "exchanges": [archived, occupation],
    }
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    for changed in (
        {**owner, "code": "another-owner"},
        {**owner, "exchanges": [{**archived, "amount": -archived["amount"]}, occupation]},
        {**owner, "exchanges": [{**archived, "formula": "volume"}, occupation]},
    ):
        assert not prepare_clic_foregrounds([changed], source)
    (change,) = prepare_clic_foregrounds([owner], source)
    assert change.details["consumer_publication"] == 6648
    transformed, retained = owner["exchanges"]
    assert retained == occupation
    assert transformed == {
        **occupation,
        "name": "Transformation, to urban, discontinuously built",
        "amount": archived["amount"],
        "unit": "square meter",
    }
    assert not prepare_clic_foregrounds([owner], source)


@pytest.mark.parametrize(
    "record_id", (4326, 4329, 4330, 4332, 4335, 4340, 4341, 4343, 4346, 4348, 4350, 4359, 4361, 4364, 4366)
)
def test_aluminium_landfill_subtracts_only_the_exact_hazardous_subtotal(record_id):
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (r, ln) for r in proof["background_supplier_combinations"] for ln in r["links"] if ln["consumer_id"] == record_id
    ]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    total, hazardous = [
        {
            **dict(zip(audit.FIELDS, item["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": item["archived_amount"],
            "comment": item["archived_comment"],
            "database": item["archived_database"],
        }
        for item in ({**review, **link}, link["companion"])
    ]
    # Check the published values independently for the pairs estimated from different reporting samples.
    original_amounts = {
        4326: (-0.02529190301784459, -0.00785233783649008),
        4329: (-0.02700142021583073, -0.0085895894945164),
        4341: (-0.0006121259782708594, -0.0001223299978579495),
        4348: (-9.356297580202388e-05, -7.15319022439431e-05),
    }
    if record_id in original_amounts:
        assert (total["amount"], hazardous["amount"]) == original_amounts[record_id]
        assert "estimated regional landfill split" in link["corrected_comment"]
        other = {**identity, "code": "other-refinery", "exchanges": [total, hazardous]}
        assert not reviewed_clic_exchange_blockers([other], source)
        assert not prepare_clic_foregrounds([other], source)
    separate = []
    if record_id == 4335:
        separate.append(
            {
                **total,
                "amount": -0.0004124659513078536,
                "comment": total["comment"].replace("row 51.", "row 49."),
            }
        )
    production = {**identity, "type": "production", "amount": 1}
    for code in (owner["code"], *link["runtime_code_aliases"]):
        dataset = {**identity, "code": code, "exchanges": [production, *separate, total, hazardous]}
        issues = reviewed_clic_exchange_blockers([dataset], source)
        assert not issues
        result = audit.execute_background_migration(
            audit.document([dataset], context), audit.TARGET, audit.PackageCatalogProvider(), audit.SCREEN
        )
        assert result.succeeded, result.report.to_json()
        converted, *helpers = result.value.data
        _, *ordinary, special = converted["exchanges"]
        if separate:
            handoff = ordinary.pop(0)
            assert handoff["amount"] == -separate[0]["amount"]
            recycling = next(h for h in helpers if h["code"] == handoff["input"][1])
            assert recycling["brightpath_conversion"]["recipe_id"] == "clic-primary-aluminium-other-recycling-handoff"
            helpers.remove(recycling)
        assert len(ordinary) == int(review["corrected_amount"] != 0)
        if ordinary:
            assert ordinary[0]["name"] == "Disposal, inert material, 0% water, to sanitary landfill"
        assert special["amount"] == -hazardous["amount"]
        assert sum(e["amount"] for e in ordinary) == -total["amount"] - special["amount"]
        if record_id == 4359:
            assert special["name"] == "Disposal, hazardous waste, 0% water, to underground deposit"
            assert special["location"] == "DE" and not helpers
        else:
            (helper,) = helpers
            expected = (
                "clic-hazardous-mineral-landfill"
                if record_id == 4350
                else "clic-encapsulated-industrial-sludge-landfill"
            )
            assert helper["brightpath_conversion"]["recipe_id"] == expected
            assert special["input"][1] == helper["code"]
        (change,) = prepare_clic_foregrounds([dataset], source)
        if review["corrected_amount"] == 0:
            assert dataset["exchanges"] == [production, hazardous]
            assert change.after is None and change.details["corrected_amount"] == 0
        else:
            _, *retained_separate, corrected, retained = dataset["exchanges"]
            assert retained_separate == separate
            assert retained == hazardous
            assert corrected["amount"] == total["amount"] - retained["amount"]

            # Check the non-hazardous remainder independently of the hazardous supplier.
            dataset["exchanges"] = [production, corrected]
            result = audit.execute_background_migration(
                audit.document([dataset], context), audit.TARGET, audit.PackageCatalogProvider(), audit.SCREEN
            )
            assert result.succeeded, result.report.to_json()
            _, disposal = result.value.data[0]["exchanges"]
            assert disposal["name"] == "Disposal, inert material, 0% water, to sanitary landfill"
            assert disposal["amount"] == -corrected["amount"]
        assert not prepare_clic_foregrounds([dataset], source)

        for other in ([], [{**hazardous, "amount": 2 * hazardous["amount"]}], [hazardous, hazardous.copy()]):
            dataset["exchanges"] = [production, total, *other]
            assert not prepare_clic_foregrounds([dataset], source)
            assert reviewed_clic_exchange_blockers([dataset], source)[0].path == "datasets[0].exchanges[1]"


def test_europe_alumina_waste_uses_distinct_recycling_and_landfill_routes():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (r, ln) for r in proof["background_supplier_combinations"] for ln in r["links"] if ln["consumer_id"] == 4345
    ]
    decisions = audit.load_uvek_quality_review()["decisions"]
    (recycling_scope,) = [
        scope
        for scope in decisions["bp-0930282b4ba7e381"]["recipe_alternative"]
        if scope["recipe_id"] == "clic-european-alumina-bauxite-residue-recycling-freight"
    ]
    (hazard_scope,) = [
        scope
        for scope in decisions["bp-e0c46eb6a6d0891b"]["recipe_alternative"]
        if scope["recipe_id"] == "clic-european-alumina-salt-cake-lined-disposal"
    ]
    owner = link["runtime_owner"]
    coords = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    total, hazard = [
        {
            **dict(zip(audit.FIELDS, item["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": item["archived_amount"],
            "comment": item["archived_comment"],
            "database": item["archived_database"],
        }
        for item in ({**review, **link}, link["companion"])
    ]
    recycling = {**total, **recycling_scope["exchange_match"]}
    plant = {**coords, "type": "production", "amount": 1}
    provider = audit.PackageCatalogProvider()
    for code in (owner["code"], *link["runtime_code_aliases"]):
        dataset = {**coords, "code": code, "exchanges": [plant, total, hazard, recycling]}
        document = audit.document([dataset], context)
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.SCREEN)
        assert document.data == [dataset]
        assert result.succeeded, result.report.to_json()
        (foreground,) = [row for row in result.value.data if row["code"] == code]
        amounts = {e["reference product"]: e["amount"] for e in foreground["exchanges"] if e["type"] == "technosphere"}
        assert amounts == {
            "Disposal, inert material, 0% water, to sanitary landfill": -review["corrected_amount"],
            "lined surface disposal of hazardous alumina refinery salt cake": -hazard["amount"],
            "road delivery of bauxite residue for external recycling": -recycling["amount"],
        }
    resource = audit.load_uvek_technosphere_resource()
    key = hazard_scope["recipe_id"]
    recipe = resource["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    inputs = {e["name"]: e["amount"] for e in recipe["inputs"]}
    # One wet kg goes in. Only net growth uses up the cell and its final cover.
    annual = 16_224_000
    cell = 4_500 * 6_000 / 22_500 / annual
    cover = 10_000 * 6_000 / 72_760 / annual
    assert inputs["Occupation, dump site"] == pytest.approx(12_000 / annual)
    assert inputs["Gravel, crushed, at mine"] == pytest.approx(28_000 * 22_000 / 9.81 * 6_000 / 22_500 / annual)
    assert inputs["Bentonite, at processing"] == pytest.approx((cell + cover) * 4.6)
    assert inputs["Extrusion, plastic film"] == pytest.approx((cell + 2 * cover) * 0.002 * 940 / 0.976)
    source_identity = audit._identity(hazard)
    index = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source_identity])
    changed = {**hazard, "amount": hazard["amount"] / 2}
    for buyer, status in (
        ({**coords, "code": owner["code"]}, "outside_foreground_scope"),
        ({**coords, "code": "edited-code"}, "outside_foreground_scope"),
        (independent_buyer(coords, "another-owner"), "keep"),
    ):
        assessment = audit.screen_uvek_supplier(
            resource,
            index[source_identity],
            decisions,
            set(),
            foreground={**buyer, "exchanges": [changed]},
            exchange=changed,
        )
        assert assessment == (status, "bp-e0c46eb6a6d0891b")
    assert hazard_scope["exchange_match"]["amount"] == hazard["amount"]


def test_qaps_alkaline_bath_keeps_volume_and_links_salt_treatment():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-14c85826881a6371"]
    recipe_id = "clic-qaps-alkaline-bath-neutralization-and-salt-disposal"
    (scope,) = [item for item in decision["recipe_alternative"] if item["recipe_id"] == recipe_id]
    (owner,) = scope["foregrounds"]
    (alias,) = scope["runtime_foreground_codes"]
    coords = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    wastewater = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        **scope["exchange_match"],
        "type": "technosphere",
        "database": "cutoff39",
    }
    provider = audit.PackageCatalogProvider()
    source = audit.TechnosphereProfile("ecoinvent", "3.9", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    production = {**coords, "amount": 1, "type": "production"}
    for code in (owner["code"], alias):
        dataset = {**coords, "code": code, "exchanges": [production, wastewater]}
        result = audit.execute_background_migration(
            audit.document([dataset], context), audit.TARGET, provider, audit.SCREEN
        )
        assert result.succeeded, result.report.to_json()
        (foreground,) = [d for d in result.value.data if d["code"] == code]
        (helper,) = [d for d in result.value.data if d.get("brightpath_conversion", {}).get("recipe_id") == recipe_id]
        _, treatment = foreground["exchanges"]
        assert (treatment["amount"], treatment["unit"]) == (0.0201, "cubic meter")
        amounts = {
            e["name"]: e["amount"] * treatment["amount"] for e in helper["exchanges"] if e["type"] == "technosphere"
        }
        assert amounts == pytest.approx(
            {
                "Hydrochloric acid, 30% in H2O, at plant": 0.57684749,
                "Electricity, low voltage, at grid": 1.30632130,
                "Disposal, hazardous waste, 0% water, to underground deposit": 1.41513743,
            }
        )
    altered = {**dataset, "exchanges": [production, {**wastewater, "amount": -0.03}]}
    blocked = audit.execute_background_migration(
        audit.document([altered], context), audit.TARGET, provider, audit.SCREEN
    )
    assert not blocked.succeeded


def test_diethyl_ether_production_uses_the_scoped_ethanol_route():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-3c1a9bab43f5c2bf"]
    (scope,) = decision["recipe_alternative"]
    (owner,) = scope["foregrounds"]
    (alias,) = scope["runtime_foreground_codes"]
    coords = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**coords, "type": "production", "amount": 1}
    demand = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        **scope["exchange_match"],
        "type": "technosphere",
    }
    dataset = {**coords, "code": alias, "exchanges": [production, demand]}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(audit.document([dataset], context), audit.TARGET, provider, audit.POLICY)

    assert result.succeeded, result.report.to_json()
    (converted,) = [row for row in result.value.data if row["code"] == alias]
    (helper,) = [
        row for row in result.value.data if row.get("brightpath_conversion", {}).get("recipe_id") == scope["recipe_id"]
    ]
    assert converted["exchanges"][1]["name"] == helper["name"]
    assert converted["exchanges"][1]["amount"] == 4.599874968672506e-05
    (ethanol,) = [row for row in helper["exchanges"] if row["name"].startswith("Ethanol,")]
    assert ethanol["amount"] == 1.243

    changed = {**dataset, "exchanges": [production, {**demand, "amount": 0.001}]}
    result = audit.execute_background_migration(audit.document([changed], context), audit.TARGET, provider, audit.POLICY)
    assert not result.succeeded


def test_perovskite_spiro_a18_preserves_both_amine_purchases_and_ammonia_credits():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers
    from scripts.review_clic_supplier_endpoints import reviewed_clic_helper_recipes

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    corrections = {
        link["exchange_index"]: (review, link)
        for review in proof["background_supplier_corrections"]
        for link in review["links"]
        if link["consumer_id"] == 342
    }
    assert set(corrections) == {48, 50, 61, 63}
    first = corrections[48][1]
    owner = first["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    rows = {
        i: {**dict(zip(audit.FIELDS, review["archived_identity"], strict=True)), "amount": link["archived_amount"]}
        for i, (review, link) in corrections.items()
    }
    for i, row in zip((45, 49, 59, 62), first["required_companions"], strict=True):
        rows[i] = {**dict(zip(audit.FIELDS, row["archived_identity"], strict=True)), "amount": row["archived_amount"]}
    for row in rows.values():
        row["type"] = "technosphere"
    # Table S3, A18. The two reactions use 5.22 and 5.25 times 10^-8 kg of phosphine per square centimetre.
    area = rows[45]["amount"] / 2.09e-6
    assert area == pytest.approx(rows[59]["amount"] / 2.10e-6)
    for i, amount, comment in ((48, 1.3437836987133152e-7, "emission to air"), (61, 1.351506593533506e-7, None)):
        rows[i + 3] = {
            "name": "Hydrogen",
            "unit": "kilogram",
            "type": "biosphere",
            "categories": ["air"],
            "amount": amount,
            "comment": comment,
        }
        ratio = 1 if i == 48 else 5.25 / 5.22
        for offset, per_cm2 in enumerate((-1.4e-8, 2.12e-8, 4.55e-8, 5.2e-10)):
            assert rows[i + offset]["amount"] == pytest.approx(per_cm2 * area * ratio, abs=1e-18)
    exchanges = [{**identity, "type": "production", "amount": 1}, *rows.values()]
    recipe = "clic-spiro-tert-butylamine"
    resource = audit.load_uvek_technosphere_resource()
    helper = resource["recipes"][recipe]
    assert helper == dict(reviewed_clic_helper_recipes())[recipe]
    assert audit.reviewed_helper_provenance(resource)[recipe] == "uvek_or_public"
    amounts = {item["name"]: item["amount"] for item in helper["inputs"] if "name" in item}
    assert amounts["Ammonia, liquid, at regional storehouse"] == 0.25
    assert amounts["Butene, mixed, at plant"] * 88 / 56 == pytest.approx(0.81 * 9915.8919 / 6250)
    assert amounts["Methanol, at plant"] == pytest.approx(0.01046, abs=1e-6)
    assert amounts["Steam, for chemical processes, at plant"] == pytest.approx(9.847865)
    provider = audit.PackageCatalogProvider()
    for code in (owner["code"], *first["runtime_code_aliases"]):
        original = {**identity, "code": code, "exchanges": exchanges}
        prepared = deepcopy(original)
        assert not reviewed_clic_exchange_blockers([original], source)
        assert len(prepare_clic_foregrounds([prepared], source)) == 4
        assert not prepare_clic_foregrounds([prepared], source)
        for i, revised in zip(rows, prepared["exchanges"][1:], strict=True):
            assert revised["amount"] == rows[i]["amount"]
            if i in corrections:
                assert revised["name"] == rows[i + 2 if i in (48, 61) else i - 2]["name"]
            else:
                assert revised == rows[i]
        result = audit.execute_background_migration(
            audit.document([original], context), audit.TARGET, provider, audit.POLICY
        )
        assert result.succeeded, result.report.to_json()
        (converted,) = [row for row in result.value.data if row["code"] == code]
        (plant,) = [x for x in result.value.data if x.get("brightpath_conversion", {}).get("recipe_id") == recipe]
        for i in corrections:
            (entry,) = [x for x in converted["exchanges"] if x["amount"] == rows[i]["amount"]]
            if i in (48, 61):
                assert entry["name"] == "Ammonia, liquid, at regional storehouse"
                assert entry["location"] == "RER"
            else:
                assert entry["input"][1] == plant["code"]
        for i in (48, 49, 50, 59, 61, 62, 63):
            changed = deepcopy(original)
            changed["exchanges"][1 + list(rows).index(i)]["amount"] *= 2
            assert not prepare_clic_foregrounds([changed], source)
            assert reviewed_clic_exchange_blockers([changed], source)


def test_perovskite_precursor_wastewater_corrects_three_units_and_keeps_all_nine_streams():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    corrections = {
        link["exchange_index"]: (review, link)
        for review in proof["foreground_quantity_corrections"]
        for link in review["links"]
        if link["consumer_id"] == 343
    }
    assert set(corrections) == {4, 13, 25}
    first = corrections[4][1]
    owner = first["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    previous = ("spiro-OMeTAD deposition of perovskite cell", "spiro-OMeTAD deposited perovskite cell", "DE", "unit")
    exchanges = [
        {**identity, "type": "production", "amount": 1},
        {**dict(zip(audit.FIELDS, previous, strict=True)), "type": "technosphere", "amount": 1},
    ]
    companions = iter(first["required_companions"])
    for position in range(2, 26):
        row = corrections[position][0] if position in corrections else next(companions)
        exchanges.append(
            {
                **dict(zip(audit.FIELDS, row["archived_identity"], strict=True)),
                "amount": row["archived_amount"],
                "type": "technosphere",
                "comment": row.get("archived_comment"),
            }
        )
    cooling = (4, 13, 14, 19)
    direct = (9, 12, 18, 23)
    expected = {i: -exchanges[i]["amount"] / (1000 if i in corrections else 1) for i in (*cooling, *direct, 25)}
    # The four chemical syntheses share a cooling allowance of 400 kg per 4.45 kg of steam.
    for i, steam in zip(cooling, (7, 24, 17, 22), strict=True):
        assert expected[i] == pytest.approx(exchanges[steam]["amount"] / 4.45 * 0.4, abs=1e-16)
    residue = (exchanges[17]["amount"] + exchanges[22]["amount"] - exchanges[24]["amount"]) / 4.45
    assert expected[25] == pytest.approx(residue / 1000, abs=1e-18)
    provider = audit.PackageCatalogProvider()
    for code in (owner["code"], *first["runtime_code_aliases"]):
        original = {**identity, "code": code, "exchanges": exchanges}
        prepared = deepcopy(original)
        assert not reviewed_clic_exchange_blockers([original], source)
        assert len(prepare_clic_foregrounds([prepared], source)) == 3
        assert not prepare_clic_foregrounds([prepared], source)
        assert [i for i, row in enumerate(prepared["exchanges"]) if row != exchanges[i]] == [4, 13, 25]
        result = audit.execute_background_migration(
            audit.document([original], context), audit.TARGET, provider, audit.POLICY, {previous}
        )
        assert result.succeeded, result.report.to_json()
        (converted,) = [row for row in result.value.data if row["code"] == code]
        recipe = "clic-municipal-wastewater-treatment-class-4-plant-gate"
        (plant,) = [row for row in result.value.data if row.get("brightpath_conversion", {}).get("recipe_id") == recipe]
        water = [row for row in converted["exchanges"] if row["unit"] == "cubic meter"]
        assert len(water) == 9
        for position, amount in expected.items():
            (stream,) = [row for row in water if row["amount"] == amount]
            if position in direct:
                assert stream["input"][1] == plant["code"]
            elif position in cooling:
                assert stream["name"] == "Treatment, sewage, unpolluted, to wastewater treatment, class 3"
            else:
                assert stream["name"] == "Treatment, sewage, to wastewater treatment, class 3"
        for index in (4, 17, 25):
            changed = deepcopy(original)
            changed["exchanges"][index]["amount"] *= 2
            assert not prepare_clic_foregrounds([changed], source)
            assert reviewed_clic_exchange_blockers([changed], source)


def test_perovskite_bromine_keeps_three_purchases_and_one_delivery_helper():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-0fa3691e610e96c8"]
    first = decision["recipe_alternative"][0]
    (owner,) = first["foregrounds"]
    (alias,) = first["runtime_foreground_codes"]
    coords = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    supplier = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    amounts = [5.788606702149671e-07, 6.796444476184652e-06, 0.0003902141125109803]
    purchases = [{**supplier, "type": "technosphere", "amount": amount} for amount in amounts]
    exchanges = [{**coords, "type": "production", "amount": 1}, *purchases]
    dataset = {**coords, "code": alias, "exchanges": exchanges}
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(audit.document([dataset], context), audit.TARGET, provider, audit.POLICY)

    assert result.succeeded, result.report.to_json()
    (converted,) = [row for row in result.value.data if row["code"] == alias]
    (helper,) = [
        row for row in result.value.data if row.get("brightpath_conversion", {}).get("recipe_id") == first["recipe_id"]
    ]
    assert [(purchase["name"], purchase["amount"]) for purchase in converted["exchanges"][1:]] == [
        (helper["name"], amount) for amount in amounts
    ]
    assert {row["name"]: row["amount"] for row in helper["exchanges"] if row["type"] == "technosphere"} == pytest.approx(
        {
            "Bromine, at plant": 1,
            "Transport, freight, lorry, 16t-32t gross weight, fleet average": 0.09012235,
            "Transport, freight, rail": 0.02519751,
        }
    )

    unrelated = {**dataset, "code": "unreviewed"}
    result = audit.execute_background_migration(audit.document([unrelated], context), audit.TARGET, provider, audit.POLICY)
    assert not result.succeeded


def test_sodium_acetate_replaces_the_false_credit_with_its_process_release():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        row
        for row in proof["background_supplier_corrections"]
        if row["links"][0]["consumer_id"] == 3825 and "supplier_identity" in row["links"][0]
    ]
    (release,) = [
        row
        for row in proof["background_supplier_corrections"]
        if row["links"][0]["consumer_id"] == 3825 and "elementary_flow" in row["links"][0]
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    reagent = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "database": link["archived_database"],
        "amount": review["archived_amount"],
        "comment": "Published carbonate mass.",
    }
    production = {**identity, "type": "production", "amount": 1}
    data = [{**identity, "code": owner["code"], "exchanges": [production, reagent]}]
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    target = audit.BackgroundContext(audit.UVEK_IMPORT_TARGET, audit.OUTPUT_BIOSPHERE)
    context = audit.InventoryContext(audit.FormatProfile("brightway_excel"), source)
    doc = audit.InventoryDocument(data=data, context=context)
    provider = audit.PackageCatalogProvider()
    policy = audit.MigrationPolicy.permissive()
    converted = audit.execute_background_migration(doc, target, provider, policy)
    assert converted.succeeded, converted.report.to_json()
    replacement = converted.value.data[0]["exchanges"][1]
    assert (replacement["name"], replacement["amount"], replacement["comment"]) == (
        "Soda, powder, at plant",
        reagent["amount"],
        reagent["comment"],
    )
    assert doc.data == data

    credit = {
        "name": "market for formic acid",
        "reference product": "formic acid",
        "location": "RER",
        "unit": "kilogram",
        "type": "technosphere",
        "database": link["archived_database"],
        "amount": release["archived_amount"],
    }
    with_credit = doc.replace(data=[{**data[0], "exchanges": [production, reagent, credit]}])
    result = audit.execute_background_migration(with_credit, target, provider, policy)
    assert result.succeeded, result.report.to_json()
    _, carbonate, co2 = result.value.data[0]["exchanges"]
    assert carbonate["name"] == "Soda, powder, at plant"
    assert (co2["type"], co2["name"], tuple(co2["categories"]), co2["unit"]) == (
        "biosphere",
        "Carbon dioxide, fossil",
        ("air",),
        "kilogram",
    )
    assert co2["amount"] == pytest.approx(reagent["amount"] * 44.0095 / 105.99)
    assert with_credit.data[0]["exchanges"][1:] == [reagent, credit]

    for exchanges in ([production, {**reagent, "amount": 2}, credit], [production, reagent, credit, co2]):
        changed = doc.replace(data=[{**data[0], "exchanges": exchanges}])
        blocked = audit.execute_background_migration(changed, target, provider, policy)
        assert not blocked.succeeded and blocked.value is changed
        assert blocked.value.data[0]["exchanges"] == exchanges
        assert any(
            issue.code == "migration.uvek_supplier_quality_blocked"
            and issue.details["rule_id"] == "bp-965b022fca65c63a"
            for issue in blocked.report.issues
        )


@pytest.mark.parametrize("consumer", (3827, 3842, 3844))
def test_cobalt_acetate_release_checks_the_original_carbonate_demand(consumer):
    from brightpath.background.clic_preparation import reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [row for row in proof["background_supplier_corrections"] if row["links"][0]["consumer_id"] == consumer]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    required = review["required_reagent"]
    reagent = {
        **dict(zip(audit.FIELDS, required["archived_identity"], strict=True)),
        "database": required.get("archived_database", link["archived_database"]),
        "amount": required["archived_amount"],
        "type": "technosphere",
    }
    if "archived_input" in required:
        reagent["input"] = list(required["archived_input"])
    credit = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "database": link["archived_database"],
        "amount": review["archived_amount"],
        "type": "technosphere",
    }
    dataset = {
        **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
        "code": owner["code"],
        "exchanges": [reagent, credit],
    }
    source = audit.UVEK_IMPORT_SOURCE
    edits = reviewed_exchange_edits(dataset, source)
    assert set(edits) == {1}
    co2 = edits[1][0]
    assert co2["type"] == "biosphere"
    assert co2["amount"] == pytest.approx(reagent["amount"] * 44.0095 / 118.942)
    assert dataset["exchanges"] == [reagent, credit]

    changed = {**reagent, "input": ["different database", "different supplier"]}
    assert not reviewed_exchange_edits({**dataset, "exchanges": [changed, credit]}, source)


def test_tungsten_scrap_reuses_the_disposal_service_only_for_the_recorded_waste():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (note,) = [
        item
        for item in proof["reviewed_supplier_intent_notes"]
        if any(link["consumer_id"] == 4982 and link["exchange_index"] == 18 for link in item["links"])
    ]
    assert "62 times" in note["basis"]
    (link,) = note["links"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    output = {**identity, "type": "production", "amount": 1}
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    waste = {
        **dict(zip(audit.FIELDS, note["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": note["archived_amount"],
        "database": link["archived_database"],
    }
    assert waste["name"] == "market for scrap steel" and waste["amount"] == pytest.approx(-64.04 / 1.88)
    decision = audit.load_uvek_quality_review()["decisions"]["bp-18181f17b4327024"]
    (entry,) = [a for a in decision["recipe_alternative"] if a["foregrounds"][0]["code"] == owner["code"]]
    steel, other = entry["required_inputs"]
    assert steel["name"] == other["name"] == "market for steel, low-alloyed"
    assert (steel["amount"], other["amount"]) == pytest.approx((0.68 / 1.88, 0.20 / 1.88))

    def convert(code, *materials):
        ds = {**identity, "code": code, "exchanges": [output, *materials]}
        document = audit.document([ds], source)
        return audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)

    for code in (owner["code"], *link["runtime_code_aliases"]):
        result = convert(code, steel, other, waste)
        assert result.succeeded, result.report.to_json()
        parent, *helpers = result.value.data
        (disposal,) = [
            h for h in helpers if h["brightpath_conversion"]["recipe_id"] == "clic-guangdong-scrap-steel-inert-landfill"
        ]
        (demand,) = [e for e in parent["exchanges"] if e.get("input", (None, None))[1] == disposal["code"]]
        assert demand["amount"] == -waste["amount"]
        assert [e["amount"] for e in parent["exchanges"][1:3]] == [steel["amount"], other["amount"]]
        for inputs in (
            (steel, waste),
            (steel, other, {**waste, "amount": -waste["amount"]}),
            (steel, other, waste, waste),
        ):
            failed = convert(code, *inputs)
            assert not failed.succeeded and not failed.report.changes
    assert not convert("another", steel, other, waste).succeeded


def test_tungsten_wood_and_sewage_sludge_require_separate_reviewed_waste_services():
    from brightpath.background.uvek_quality import _valid_recipe_alternative

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    decisions = audit.load_uvek_quality_review()["decisions"]
    wood = decisions["bp-5c29c14c8825b76f"]
    sludge = decisions["bp-ca8f02834fe6f67e"]
    assert wood["confidence"] == sludge["confidence"] == "medium"
    assert wood["alternatives_only"] and sludge["alternatives_only"]
    (scope,) = wood["recipe_alternative"]
    (prior,) = wood["native_alternative"]
    assert _valid_recipe_alternative(wood)
    assert not _valid_recipe_alternative({**wood, "alternatives_only": False})
    shared = {**prior, "foregrounds": [*prior["foregrounds"], *scope["foregrounds"]]}
    assert not _valid_recipe_alternative({**wood, "native_alternative": [shared]})

    notes = {
        link["exchange_index"]: (item, link)
        for item in proof["reviewed_supplier_intent_notes"]
        for link in item["links"]
        if link["consumer_id"] == 4982
    }
    assert "26 tonnes" in notes[17][0]["basis"] and "230 g" in notes[15][0]["basis"]
    (river,) = [
        item
        for item in proof["background_supplier_corrections"]
        if any(link["consumer_id"] == 4982 and link["exchange_index"] == 4 for link in item["links"])
    ]
    (link,) = river["links"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    output = {**identity, "type": "production", "amount": 1}

    def archived(item, row):
        return {
            **dict(zip(audit.FIELDS, item["archived_identity"], strict=True)),
            "amount": row["archived_amount"],
            "type": "technosphere",
            "database": link["archived_database"],
        }

    (board,) = scope["required_inputs"]
    discharge = archived(river, link)
    companion = river["required_companion"]
    sewage = archived(companion, companion)
    wet, discarded = (archived(*notes[i]) for i in (15, 17))
    assert (wet["amount"], discarded["amount"]) == pytest.approx((-88.21 / 1.88, -46.2 / 1.88))
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    for code in (owner["code"], *link["runtime_code_aliases"]):

        def convert(*rows):
            dataset = {**identity, "code": code, "exchanges": [output, *rows]}
            original = deepcopy(dataset)
            document = audit.document([dataset], source)
            result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
            assert document.data == [original]
            return result

        result = convert(board, discharge, wet, discarded, sewage)
        assert result.succeeded, result.report.to_json()
        parent, *helpers = result.value.data
        by_id = {h["brightpath_conversion"]["recipe_id"]: h for h in helpers}
        for key, waste in (("clic-tungsten-collected-wood", discarded), ("clic-tungsten-sewage-sludge", wet)):
            (demand,) = [e for e in parent["exchanges"] if e.get("input", (None, None))[1] == by_id[key]["code"]]
            assert demand["amount"] == -waste["amount"]
        (treatment,) = [
            e for e in parent["exchanges"] if e["name"] == "Treatment, sewage, to wastewater treatment, class 2"
        ]
        assert treatment["amount"] == -sewage["amount"] / 1000
        for rows in [
            (board, discarded, discarded),
            (discarded,),
            (wet,),
            (board, {**discarded, "amount": -1}),
            (discharge, sewage, {**wet, "amount": 1}),
        ]:
            rejected = convert(*rows)
            assert not rejected.succeeded and not rejected.report.changes

    wood_inputs = {e["name"]: e["amount"] for e in by_id["clic-tungsten-collected-wood"]["exchanges"]}
    assert wood_inputs["Transport, municipal waste collection, lorry 21t"] == 0.03
    assert wood_inputs["Disposal, wood untreated, 20% water, to municipal incineration"] == 0.14
    assert 0.013 < wood_inputs["Methane, non-fossil"] < 0.016
    flows = by_id["clic-tungsten-sewage-sludge"]["exchanges"]
    amounts = {e["name"]: e["amount"] for e in flows}
    assert amounts["Process-specific burdens, sanitary landfill"] == 1
    assert amounts["Methane, non-fossil"] == pytest.approx(14.87 * 0.25 / 200)
    assert sum(e["amount"] for e in flows if e["name"] == "Zinc II") == pytest.approx(0.25 * 1058e-6)
    assert not any(e["name"].startswith("Transport, municipal waste") for e in flows)


def test_tungsten_river_release_preserves_the_separate_treatment_load():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        item
        for item in proof["background_supplier_corrections"]
        if any(link["consumer_id"] == 4982 and link["exchange_index"] == 4 for link in item["links"])
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.BackgroundContext(
        audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff"), audit.OUTPUT_BIOSPHERE
    )
    provider = audit.PackageCatalogProvider()
    discharge, treatment = (
        {
            **dict(zip(audit.FIELDS, identity, strict=True)),
            "type": "technosphere",
            "database": link["archived_database"],
            "amount": amount,
        }
        for identity, amount in (
            (review["archived_identity"], link["archived_amount"]),
            (review["required_companion"]["archived_identity"], review["required_companion"]["archived_amount"]),
        )
    )
    production = {**identity, "type": "production", "amount": 1}
    for code in (owner["code"], *link["runtime_code_aliases"]):
        dataset = {**identity, "code": code, "exchanges": [production, discharge, treatment]}
        document = audit.document([dataset], source)
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        _, water, sewage = result.value.data[0]["exchanges"]
        assert (water["type"], water["name"], tuple(water["categories"]), water["unit"]) == (
            "biosphere",
            "Water",
            ("water", "surface water"),
            "cubic meter",
        )
        assert water["amount"] == -discharge["amount"]
        assert sewage["name"] == "Treatment, sewage, to wastewater treatment, class 2"
        assert sewage["amount"] == -treatment["amount"] / 1000
        assert document.data[0]["exchanges"] == [production, discharge, treatment]

        for exchanges in ([production, discharge], [production, discharge, treatment, water]):
            changed = document.replace(data=[{**dataset, "exchanges": exchanges}])
            blocked = audit.execute_background_migration(changed, audit.TARGET, provider, audit.POLICY)
            assert not blocked.succeeded and blocked.value is changed
            assert any(issue.code == "migration.clic_supplier_intent_unresolved" for issue in blocked.report.issues)


def test_carma_syngas_landfill_preserves_waste_mass_without_combining_ash():
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.6", "cutoff"), audit.OUTPUT_BIOSPHERE)
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    owners = {
        link["consumer_id"]: link["runtime_owner"]
        for item in proof["background_supplier_corrections"]
        for link in item["links"]
        if link["consumer_id"] in (69, 70, 71)
    }
    assert set(owners) == {69, 70, 71}
    waste = [
        {
            "name": name,
            "reference product": product,
            "location": "CH",
            "unit": "kilogram",
            "type": "technosphere",
            "amount": amount,
        }
        for name, product, amount in (
            ("treatment of inert waste, inert material landfill", "inert waste, for final disposal", -0.000708),
            ("treatment of wood ash mixture, pure, landfarming", "wood ash mixture, pure", -0.000332),
        )
    ]
    for owner in owners.values():
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        raw = [
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "amount": 1, "type": "production"}, *deepcopy(waste)],
            }
        ]
        result = audit.execute_background_migration(audit.document(raw, source), audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        inert, ash = [e for e in result.value.data[0]["exchanges"] if e["type"] == "technosphere"]
        assert inert["name"] == "Disposal, inert waste, 5% water, to construction waste landfill"
        assert inert["amount"] == -waste[0]["amount"]
        assert "ash" in ash["name"].lower() and ash["amount"] == -waste[1]["amount"]
        assert raw[0]["exchanges"][1:] == waste


@pytest.mark.parametrize(
    ("code", "amount"), [("rawclic-reviewed-0258", -0.14 / 760), ("rawclic-reviewed-0259", -0.12 / 610)]
)
def test_shandong_domestic_waste_keeps_its_mass_at_sanitary_landfill(code, amount):
    decision = audit.load_uvek_quality_review()["decisions"]["bp-64d27d9b41870b7d"]
    (match,) = [r for r in decision["native_alternative"] if r["foregrounds"][0]["code"] == code]
    owner = match["foregrounds"][0]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    waste = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        "type": "technosphere",
        "amount": match["exchange_match"]["amount"],
    }
    assert waste["amount"] == pytest.approx(amount)
    raw = [{**identity, "code": code, "exchanges": [{**identity, "amount": 1, "type": "production"}, waste]}]
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    result = audit.execute_background_migration(
        audit.document(raw, source), audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
    )
    assert result.succeeded, result.report.to_json()
    (converted,) = [e for e in result.value.data[0]["exchanges"] if e["type"] == "technosphere"]
    assert tuple(converted[field] for field in audit.FIELDS) == tuple(match["target_witness"]["identity"])
    assert converted["amount"] == -waste["amount"]


def test_nickel_scrap_anode_keeps_lime_and_waste_treatments_separate():
    decisions = audit.load_uvek_quality_review()["decisions"]
    expected = {}
    exchanges = []
    for key, product, unit, amount in (
        ("bp-aaad45c466e08242", "lime, packed", "kilogram", 0.05533),
        ("bp-64d27d9b41870b7d", "municipal solid waste", "kilogram", -0.01627),
        ("bp-3c10f9aaee8ffe42", "wastewater, average", "cubic meter", -0.00053),
    ):
        (match,) = [
            r for r in decisions[key]["native_alternative"] if r["foregrounds"][0]["code"] == "rawclic-reviewed-0407"
        ]
        owner = match["foregrounds"][0]
        assert match["exchange_match"]["amount"] == amount
        source_identity = (f"market for {product}", product, "RoW", unit)
        exchanges.append(
            {**dict(zip(audit.FIELDS, source_identity, strict=True)), "type": "technosphere", "amount": amount}
        )
        expected[tuple(match["target_witness"]["identity"])] = abs(amount)
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    raw = [
        {**identity, "code": owner["code"], "exchanges": [{**identity, "amount": 1, "type": "production"}, *exchanges]}
    ]
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    result = audit.execute_background_migration(
        audit.document(raw, source), audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
    )
    assert result.succeeded, result.report.to_json()
    assert {
        tuple(e[field] for field in audit.FIELDS): e["amount"]
        for e in result.value.data[0]["exchanges"]
        if e["type"] == "technosphere"
    } == expected


def test_incomplete_remelter_cannot_fall_back_to_dross_landfill():
    from brightpath.core.policies import MigrationPolicy

    reviews = json.loads(audit.FOREGROUND_RENAMES.read_bytes())["reviewed_supplier_intent_notes"]
    review = next(
        row
        for row in reviews
        if any(link["consumer_id"] == 4382 and link["exchange_index"] == 11 for link in row["links"])
    )
    (link,) = review["links"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    exchange = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": review["archived_amount"],
        "database": link["archived_database"],
    }
    data = [
        {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, exchange]}
    ]
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    profile = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    document = audit.document(data, profile)
    result = audit.execute_background_migration(
        document, audit.TARGET, audit.PackageCatalogProvider(), MigrationPolicy.permissive()
    )
    assert not result.succeeded and result.value is document and not result.report.changes
    assert any(
        i.code == "migration.uvek_supplier_quality_blocked"
        and i.details.get("disposition") == "outside_foreground_scope"
        for i in result.report.issues
    )
    assert document.data == data


def test_remelting_dross_recycling_requires_the_reviewed_melt_and_balances_internal_returns():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-european-remelting-dross-recycling"
    resource = audit.load_uvek_technosphere_resource()
    recipe = resource["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    assert audit.reviewed_helper_provenance(resource)[key] == "uvek_or_public"
    assert all(item["amount"] > 0 for item in recipe["inputs"])
    amounts = {item.get("name", item.get("recipe")): item["amount"] for item in recipe["inputs"]}
    assert len(amounts) == len(recipe["inputs"])
    slag = amounts["Sulphuric acid, liquid, at plant"] / 0.0256
    metal = amounts["Quicklime, milled, loose, at plant"] / 0.00557
    granules = slag * 0.06 * 0.75 / 0.8
    salt = (
        amounts["Sodium chloride, powder, at plant"]
        + amounts["Potassium chloride, as K2O, at regional storehouse"] / 0.6
    )
    charge = 0.44 + 0.8 * granules
    assert salt + 0.1 * granules * (1 - 609 / 625) == pytest.approx(0.27 * slag * (1 - 609 / 625))
    assert 0.44 == pytest.approx(metal + 0.035 * charge + 0.25 * 0.06 * slag)
    assert slag + metal == pytest.approx(1 + 0.9 * granules + 0.27 * slag + 0.035 * charge * 48 / 53.963)
    assert 0.905 < metal / 0.44 < 0.95
    assert amounts["Transport, freight, lorry, diesel, 40t gross weight, fleet average, long haul"] == pytest.approx(
        0.15 * (1 + metal)
    )
    energy = (
        amounts["Natural gas, burned in industrial furnace 1MW"]
        + 3.6 * amounts["clic-european-medium-voltage-electricity"]
    )
    assert energy == pytest.approx(2.25 * metal + 3.6 * (0.3756 + 0.0947) * slag)

    rid = "bp-bc96d772dac35486"
    decision = audit.load_uvek_quality_review()["decisions"][rid]
    (scope,) = [a for a in audit.reviewed_recipe_alternatives(decision) if a["recipe_id"] == key]
    (owner,) = scope["foregrounds"]
    assert owner["code"] == "rawclic-reviewed-0058"
    required = scope["required_inputs"]
    assert [row["amount"] for row in required] == [0.15, 0.0215, 0.0019, 0.0008, 0.0003]
    identity = tuple(decision["witnesses"]["source"]["identity"])
    demand = {**dict(zip(audit.FIELDS, identity, strict=True)), "type": "technosphere", "amount": -0.051}
    product = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**product, "type": "production", "amount": 1}
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[identity])[identity]
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    for code in (owner["code"], *scope["runtime_foreground_codes"]):
        activity = {**product, "code": code, "exchanges": [production, demand, *required]}
        for rows in [required[:-1], [*required, required[1]], [{**required[0], "amount": 0.04166667}, *required[1:]]]:
            changed = {**activity, "exchanges": [production, demand, *rows]}
            assert audit.screen_uvek_supplier(
                resource, candidates, {rid: decision}, set(), foreground=changed, exchange=demand
            ) == ("outside_foreground_scope", rid)
        document = audit.document([activity], context)
        result = audit.execute_background_migration(
            document, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
        )
        assert result.succeeded, result.report.to_json()
        generated = audit.generated_helper_provenance(result, audit.reviewed_helper_provenance(resource))
        assert key in generated and not any("landfill" in name for name in generated)
        assert document.data == [activity]
        (helper,) = [d for d in result.value.data if d.get("brightpath_conversion", {}).get("recipe_id") == key]
        (link,) = [x for x in result.value.data[0]["exchanges"] if x.get("input", (None, None))[1] == helper["code"]]
        assert link["amount"] == 0.051


@pytest.mark.parametrize(
    "consumer_id, publication, exchange_indices, reasons",
    [
        (4051, 6252, [5, 6], ["one kilogram of electronic-grade silicon", "one kilogram of logic chips"]),
        (4052, 6253, [9], ["have only a production exchange"]),
        (
            4058,
            6259,
            [2, 10, 14],
            ["two separate one-kilogram purchases of film capacitors"] * 2 + ["1.21 g of tin in solder"],
        ),
        (
            4194,
            6395,
            [7, 9, 10],
            ["complete reviewed set for one microphone"] * 3,
        ),
        (1328, 1328, [14], ["includes its subtotal twice"]),
        (3854, 6055, [9], ["saline mother liquor"]),
        (3857, 6058, [9], ["saline mother liquor"]),
        (
            4277,
            6478,
            [93, 99],
            ["aggregate takes absolute values", "already includes municipal slag"],
        ),
        (
            4306,
            6507,
            [93, 99],
            ["aggregate takes absolute values", "already includes municipal slag"],
        ),
        (4539, 6740, [14, 18], ["annual share by 50 again", "0.8 square metres per system"]),
        (3862, 6063, [9], ["sulfuric acid gas from drying and roasting"]),
        (3863, 6064, [13], ["sulfur dioxide gas from smelting and conversion"]),
        (4554, 6755, [9], ["requires the unchanged solid-tailings exchange"]),
        (4584, 6785, [2, 3], ["0.3204 cubic metres per kilogram", "liquid water density"]),
        (4675, 6876, [1, 2, 3, 4, 9, 10, 11, 12, 14, 15, 16, 17], ["mutually exclusive"] * 12),
        (
            4982,
            7183,
            [4],
            [
                "reported direct discharge",
            ],
        ),
        (4402, 6603, [7], ["boric acid mineral difference"]),
        (4405, 6606, [14], ["mineral concentrator sludge"]),
        (4496, 6697, [9], ["inert-landfill leachate"]),
        (4430, 6631, [5], ["returns to the volatilization kiln"]),
    ],
)
def test_supplier_intent_blocks_only_exact_reviewed_foregrounds(consumer_id, publication, exchange_indices, reasons):
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers
    from brightpath.core.policies import MigrationPolicy

    reviews = json.loads(audit.FOREGROUND_RENAMES.read_bytes())["open_supplier_intent_reviews"]
    # The dedicated landfill test exercises holds that depend on a companion exchange.
    rows = sorted(
        (
            (link["exchange_index"], review, link)
            for review in reviews
            for link in review["links"]
            if link["consumer_id"] == consumer_id
            and "runtime_owner" in link
            and not link.get("allow_reviewed_subtotal_correction")
        ),
        key=lambda item: item[0],
    )
    assert [index for index, _, _ in rows] == exchange_indices
    owner = rows[0][2]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    exchanges = [
        {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": link.get("archived_amount", review.get("archived_amount")),
            "database": link["archived_database"],
            **({"comment": link["archived_comment"]} if "archived_comment" in link else {}),
        }
        for _, review, link in rows
    ]
    data = [
        {
            **identity,
            "code": owner["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, *exchanges],
        }
    ]
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    document = audit.document(data, audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE))
    result = audit.execute_background_migration(
        document, audit.TARGET, audit.PackageCatalogProvider(), MigrationPolicy.permissive()
    )
    assert not result.succeeded and result.value is document and not result.report.changes
    assert document.data == data
    expected = {i: reason for i, reason in enumerate(reasons, 1) if reason is not None}
    assert [issue.code for issue in result.report.issues] == ["migration.clic_supplier_intent_unresolved"] * len(expected)
    assert [issue.details["consumer_publication"] for issue in result.report.issues] == [publication] * len(expected)
    by_path = {issue.path: issue.message for issue in result.report.issues}
    assert len(by_path) == len(expected)
    assert all(reason in by_path[f"datasets[0].exchanges[{i}]"] for i, reason in expected.items())
    assert not reviewed_clic_exchange_blockers([{**data[0], "code": "different-owner"}], source)
    published_codes = {
        57: "clic-76edcb2e11304935901320b8e59dff8a",
        4052: "clic-235b58f273814b70a1a55aa3d7f780fa",
        4058: "clic-1b570f25042446a0b4ed513bd374ebee",
        4194: "clic-ed024c84532c4378aafa2c69a2f21f98",
        4430: "clic-8fb3660d7503427394b3b9a63a29ab2e",
        4496: "clic-dbb8355ad64f46c0bf3de65d56a37068",
        4554: "clic-f74cb09be8374823beca05ca19bf7616",
        4982: "clic-484dd0215b47427b8fc03cd8fbdb9b28",
    }
    if consumer_id in published_codes:
        alias = published_codes[consumer_id]
        runtime = {**data[0], "code": alias}
        alias_exchanges = [
            (exchange, link)
            for exchange, (_, _, link) in zip(exchanges, rows, strict=True)
            if alias in link.get("runtime_code_aliases", ())
        ]
        assert len(alias_exchanges) == len(rows)
        assert len(reviewed_clic_exchange_blockers([runtime], source)) == len(alias_exchanges)
        for exchange, link in alias_exchanges:
            changed_amount = {**exchange, "amount": exchange["amount"] / 2}
            assert not reviewed_clic_exchange_blockers([{**runtime, "exchanges": [changed_amount]}], source)
            if "archived_comment" in link:
                changed_comment = {**exchange, "comment": "Revised basis"}
                assert not reviewed_clic_exchange_blockers([{**runtime, "exchanges": [changed_comment]}], source)


def test_shift_microphone_keeps_one_magnet_and_supplies_only_the_audio_balance():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers
    from scripts.review_clic_supplier_endpoints import _shift_audio_balance

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (purchase,) = (
        {**review, **link}
        for review in proof["background_supplier_combinations"]
        for link in review["links"]
        if link["consumer_id"] == 4052
    )
    owner = purchase["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    rows = [*purchase["remaining_inputs"], purchase]
    inputs = [
        {
            **dict(zip(audit.FIELDS, row["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": row["archived_amount"],
            "comment": row["archived_comment"],
            "database": row["archived_database"],
            **({"input": row["archived_input"]} if "archived_input" in row else {}),
        }
        for row in rows
    ]
    assert len(inputs) == 10 and inputs[-1]["amount"] == 1
    assert [row["amount"] for row in inputs if "input" in row] == [1] * 4
    targets = {audit._identity(row) for row in inputs if "input" in row}
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    decision = audit.load_uvek_quality_review()["decisions"]["bp-22e60b8e0c869956"]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    (entry,) = decision["recipe_alternative"]
    assert entry["recipe_id"] == "clic-shift-audio-balance"
    assert audit.load_uvek_technosphere_resource()["recipes"][entry["recipe_id"]] == _shift_audio_balance()["recipe"]
    for code in (owner["code"], *purchase["runtime_code_aliases"]):
        raw = {**identity, "code": code, "exchanges": [production, *inputs]}
        prepared = deepcopy(raw)
        assert not reviewed_clic_exchange_blockers([raw], source.technosphere)
        assert len(prepare_clic_foregrounds([prepared], source.technosphere)) == 2
        assert not prepare_clic_foregrounds([prepared], source.technosphere)
        assert prepared["exchanges"][-1]["amount"] == 0.00178
        result = audit.execute_background_migration(
            audit.document([raw], source), audit.TARGET, provider, audit.POLICY, targets
        )
        assert result.succeeded, result.report.to_json()
        parent, helper = result.value.data
        assert helper["brightpath_conversion"]["recipe_id"] == entry["recipe_id"]
        parent_mass = {row["name"]: row["amount"] for row in parent["exchanges"]}
        assert parent_mass[helper["name"]] == 0.00178
        assert parent_mass["Copper product manufacturing, average metal working"] == 27.93e-6
        assert parent_mass["Neodymium oxide, at plant"] == 50e-6
        assert parent_mass["xx Praseodymium oxide, at plant"] == 10e-6
        delivered = {
            row["name"]: row["amount"] * parent_mass[helper["name"]]
            for row in helper["exchanges"]
            if row["type"] == "technosphere"
        }
        assert "xx Praseodymium oxide, at plant" not in delivered
        assert delivered["Neodymium oxide, at plant"] == pytest.approx(4.9164e-6)
        assert delivered.pop("Production efforts, inductors") == pytest.approx(856.1641e-6)
        assert delivered.pop("Transport, freight, lorry, 3.5t gross weight, fleet average") == pytest.approx(
            0.00184 * 40 / 1000
        )
        assert sum(delivered.values()) + 60e-6 == pytest.approx(0.00184)
        for i, row in enumerate(inputs):
            altered = {**row, "input": ("other", "other")} if "input" in row else {**row, "amount": -row["amount"]}
            for revision in ([altered], [row, row]):
                wrong = {**raw, "exchanges": [production, *inputs[:i], *revision, *inputs[i + 1 :]]}
                assert reviewed_clic_exchange_blockers([wrong], source.technosphere)
        # The scoped recipe also checks the separate doses after preparation.
        for change in (
            {"code": "another"},
            {"exchanges": [x for x in prepared["exchanges"] if x.get("amount") != 50e-6]},
        ):
            doc = audit.document([{**prepared, **change}], source)
            result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY, targets)
            assert not result.succeeded and result.value is doc and not result.report.changes


def test_shift_microphone_scales_the_audio_proxy_together_and_keeps_liquid_co2_separate():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    rows = {
        link["exchange_index"]: {**review, **link}
        for review in proof["background_supplier_combinations"]
        for link in review["links"]
        if link["consumer_id"] == 4194
    }
    assert set(rows) == set(range(1, 12)) - {6}
    owner = rows[1]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.12", "cutoff")
    (rows[6],) = rows[1]["remaining_inputs"]
    inputs = [
        {
            **dict(zip(audit.FIELDS, rows[j]["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": rows[j]["archived_amount"],
            "comment": rows[j]["archived_comment"],
            "database": rows[j]["archived_database"],
        }
        for j in range(1, 12)
    ]
    production = {**identity, "type": "production", "amount": 1}
    mass = 0.0051 * 0.002475  # Microphone allowance per square metre times mainboard area per phone.
    for code in (owner["code"], *rows[1]["runtime_code_aliases"]):
        raw = {**identity, "code": code, "exchanges": [production, *inputs]}
        assert not reviewed_clic_exchange_blockers([raw], source)
        revised = deepcopy(raw)
        assert len(prepare_clic_foregrounds([revised], source)) == 10
        output, *purchases = revised["exchanges"]
        assert output == production and purchases[5] == inputs[5] and purchases[5]["amount"] == 0.0063
        for j, (before, after) in enumerate(zip(inputs, purchases, strict=True), 1):
            if j != 6:
                assert after["amount"] == pytest.approx(before["amount"] * mass, rel=1e-12, abs=0)
        assert purchases[6]["reference product"] == "samarium-europium-gadolinium oxide"
        assert purchases[8]["reference product"] == "chromium"
        assert purchases[9]["reference product"] == "cobalt"
        assert not prepare_clic_foregrounds([revised], source)
        reversed_rows = {**raw, "exchanges": list(reversed(raw["exchanges"]))}
        assert len(prepare_clic_foregrounds([reversed_rows], source)) == 10
        assert reversed_rows["exchanges"] == list(reversed(revised["exchanges"]))
        for pos in range(len(raw["exchanges"])):
            changed = deepcopy(raw)
            changed["exchanges"][pos]["amount"] *= 2
            assert not prepare_clic_foregrounds([changed], source)
            assert reviewed_clic_exchange_blockers([changed], source)
        for extras in (inputs[:-1], [*inputs, inputs[5]], [*inputs, {**inputs[0], "amount": 0.01}]):
            changed = {**raw, "exchanges": [production, *extras]}
            assert not prepare_clic_foregrounds([changed], source)
            assert reviewed_clic_exchange_blockers([changed], source)


def test_gansu_refining_water_requires_reported_releases_and_distinct_upstream_treatments():
    from scripts.review_clic_supplier_endpoints import reviewed_gansu_refining_water

    key = "clic-gansu-refining-wastewater"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_gansu_refining_water()
    service, *offsets = recipe["inputs"]
    assert service["name"] == "Treatment, sewage, to wastewater treatment, class 3"
    assert service["amount"] == 1 and service["unit"] == "cubic meter"
    assert all(e["categories"] == ["water", "surface water"] and e["amount"] < 0 for e in offsets)
    amounts = {e["name"]: e["amount"] for e in offsets}
    assert len(amounts) == len(offsets) == 14 and "Sulfate" not in amounts
    assert amounts["COD, Chemical Oxygen Demand"] == -0.030152
    assert amounts["Ammonium"] == -0.011027

    decision = audit.load_uvek_quality_review()["decisions"]["bp-3c10f9aaee8ffe42"]
    scopes = [s for s in decision["recipe_alternative"] if s["recipe_id"] == key]
    assert len(scopes) == 2
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.12", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    for scope in scopes:
        (owner,) = scope["foregrounds"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        production = {**identity, "amount": 1, "type": "production"}
        water = {
            **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
            "type": "technosphere",
            **scope["exchange_match"],
        }
        *reported, mine, matte = scope["required_inputs"]
        assert len(reported) == 12 and all(row["categories"] == ["water"] for row in reported)
        assert audit._identity(mine) == audit._identity(matte) == audit._identity(water)
        rows = [production, mine, matte, water, *reported]

        def convert(exchanges):
            data = [{**identity, "code": owner["code"], "exchanges": exchanges}]
            original = audit.document(deepcopy(data), source)
            result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
            assert original.data == data
            if not result.succeeded:
                assert result.value is original and not result.report.changes
            return result

        result = convert(rows)
        assert result.succeeded, result.report.to_json()
        converted, helper = result.value.data
        assert helper["brightpath_conversion"]["recipe_id"] == key
        _, first, second, last, *kept = converted["exchanges"]
        assert first["name"] == second["name"] == service["name"]
        assert (first["amount"], second["amount"]) == (-mine["amount"], -matte["amount"])
        assert last["amount"] == -water["amount"] and last["input"][1] == helper["code"]
        assert [(e["name"], e["amount"]) for e in kept] == [(e["name"], e["amount"]) for e in reported]
        assert not convert(rows[:-1]).succeeded
        assert not convert([*rows, reported[0]]).succeeded
        assert not convert([production, matte, water, *reported]).succeeded
        assert not convert([*rows[:-1], {**rows[-1], "amount": 2 * rows[-1]["amount"]}]).succeeded


def test_jiangxi_zinc_returns_process_water_and_keeps_domestic_sewage_separate():
    from scripts.review_clic_supplier_endpoints import reviewed_jiangxi_zinc_water

    key = "clic-jiangxi-zinc-water-return"
    resource = audit.load_uvek_technosphere_resource()
    recipe = resource["recipes"][key]
    assert recipe == reviewed_jiangxi_zinc_water()
    assert recipe["unit"] == "cubic meter"
    power, station, pipe, disposal = recipe["inputs"]
    assert pipe["amount"] == disposal["amount"] > 0
    returned = 24.78 + 0.65
    assert station["amount"] * 24.78 == pytest.approx(returned / (134.82 * 24 * 200 * 15))
    assert power["amount"] * 24.78 * 3_600 * 0.77 * 0.956 == pytest.approx(returned * 9.81 * 143)

    decision = audit.load_uvek_quality_review()["decisions"]["bp-3c10f9aaee8ffe42"]
    (scope,) = [s for s in decision["recipe_alternative"] if s["recipe_id"] == key]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    electricity, sewage, solids, intake = scope["required_inputs"]
    water = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        "type": "technosphere",
        **scope["exchange_match"],
    }
    assert audit._identity(water) == audit._identity(sewage)
    assert water["amount"] * 1410 == pytest.approx(-24.78)
    assert sewage["amount"] * 1410 == pytest.approx(-0.65)
    assert intake["amount"] * 1410 == pytest.approx(1.09)
    assert solids["amount"] * 1410 == pytest.approx(-2480)
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def convert(rows, code=owner["code"]):
        production = {**identity, "type": "production", "amount": 1}
        data = [{**identity, "code": code, "exchanges": [production, *rows]}]
        original = audit.document(deepcopy(data), source)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert original.data == data
        if not result.succeeded:
            assert result.value is original and not result.report.changes
        return result

    companions = [electricity, sewage, solids, intake]
    for code in [owner["code"], *scope["runtime_foreground_codes"]]:
        result = convert([water, *companions], code)
        assert result.succeeded, result.report.to_json()
        converted, *helpers = result.value.data
        (helper,) = [d for d in helpers if d["brightpath_conversion"]["recipe_id"] == key]
        assert converted["exchanges"][1]["input"][1] == helper["code"]
        assert converted["exchanges"][1]["amount"] == -water["amount"]
        assert converted["exchanges"][3]["name"] == "Treatment, sewage, to wastewater treatment, class 3"
        assert converted["exchanges"][3]["amount"] == -sewage["amount"]
        assert converted["exchanges"][5]["amount"] == intake["amount"]

    assert not convert([water, *companions], "another-mine").succeeded
    assert not convert([water, sewage, *companions]).succeeded
    assert not convert([{**water, "comment": sewage["comment"]}, *companions]).succeeded
    for missing in companions:
        assert not convert([water, *(item for item in companions if item is not missing)]).succeeded


def test_packaged_open_supplier_reviews_have_exact_runtime_bindings():
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    for review in proof["open_supplier_intent_reviews"]:
        for link in review["links"]:
            owner = link["runtime_owner"]
            profile = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
            amount = link.get("archived_amount", review.get("archived_amount"))
            exchange = {
                **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
                "type": "technosphere",
                "amount": float(format(amount, ".16g")),
                "database": review.get("archived_database", link["archived_database"]),
                **({"input": review["archived_input"]} if review.get("archived_input") else {}),
                **({"comment": link["archived_comment"]} if "archived_comment" in link else {}),
            }
            for code in (owner["code"], *link.get("runtime_code_aliases", ())):
                dataset = {**dict(zip(audit.FIELDS, owner["identity"], strict=True)), "code": code}
                findings = reviewed_clic_exchange_blockers([{**dataset, "exchanges": [exchange]}], profile)
                assert (
                    sum(
                        i.details["consumer_publication"] == link["consumer_publication"]
                        and i.message == review["basis"]
                        for i in findings
                    )
                    == 1
                )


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
    priorities = [
        {
            "identity": ("Material", "Material", "RER", "kilogram"),
            "rule_id": "supplier",
            "outcome": "reject",
            "dataset_ids": [-1],
        }
    ]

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


def test_zambian_grid_counts_evaporation_separately_from_returned_turbine_water():
    recipe = audit.load_uvek_technosphere_resource()["recipes"]["clic-zambia-medium-voltage-electricity-2022"]
    water = {
        tuple(exchange["categories"]): exchange["amount"]
        for exchange in recipe["inputs"]
        if exchange["type"] == "biosphere" and exchange["unit"] == "cubic meter"
    }
    assert water[("water",)] == pytest.approx(water[("natural resource", "in water")])
    assert water[("air",)] == pytest.approx(0.331, abs=0.001)


def test_reviewed_helpers_match_exact_uvek_inputs():
    resource = audit.load_uvek_technosphere_resource()
    reviewed = audit.reviewed_helper_provenance(resource)
    provider = audit.PackageCatalogProvider()
    target_catalog = provider.load_technosphere(audit.UVEK_IMPORT_TARGET).identities
    biosphere_catalog = provider.load_biosphere(audit.TARGET.biosphere).identities

    for recipe_id in (
        "clic-spanish-dry-cooled-20mw-solar-tower",
        "clic-shift-asian-liquid-epoxy",
        "clic-dimethylamine-public-methylamines",
        "clic-anhydrous-trisodium-phosphate",
        "clic-ae21-palm-alcohol-public-design",
        "clic-barium-oxide-dry-fluidized-bed",
        "clic-western-us-medium-voltage-electricity",
        "clic-zambia-medium-voltage-electricity-2022",
        "clic-capacitor-barium-carbonate",
        "clic-battery-vinylene-carbonate",
        "clic-nmc-precursor-manganese-sulfate",
        "clic-nmc111-manganese-sulfate",
        "clic-rare-earth-oxalic-acid",
        "clic-rare-earth-dried-sludge",
        "clic-calcined-diatomite-filter-aid",
        "clic-aluminium-investment-casting-cz",
        "clic-methanesulfonic-acid-direct-sulfonation",
        "clic-electric-scooter-dismantling-facility",
        "clic-vinylidene-fluoride-monomer",
        "clic-polyvinylidene-fluoride-binder",
        "clic-steel-dry-intermodal-container-40ft",
        "clic-stationary-lead-acid-battery",
        "clic-backfill-polyester-fibre",
        "clic-tailings-polyacrylamide-powder",
        "clic-virgin-granular-hard-coal-activated-carbon",
        "clic-brazilian-cellulase-formulated-product",
        "clic-us-cellulase-protein-at-hydrolysis",
        "clic-maize-dextrose-dry-basis",
        "clic-katanga-hydro-at-medium-voltage",
        "clic-siasteragi-oxide-ore-storage",
        "clic-siasteragi-settled-process-solids",
        "clic-siasteragi-lined-heap-capacity",
        "clic-bayan-obo-extraction-powder",
        "clic-aircraft-furnishing-flame-retardant-foam",
        "clic-charging-cable-tpu",
        "clic-airframe-polyurethane-board",
        "clic-sofc-glycine",
        "clic-sofc-microporous-insulation",
        "clic-araxa-furnace-graphite-electrode",
        "clic-delivered-nca-hydroxide-precursor",
        "clic-delivered-nmc532-static-capacity-pack",
        "clic-delivered-nmc811-static-capacity-pack",
        "clic-nmc532-cell-at-chinese-factory",
        "clic-nmc811-cell-at-chinese-factory",
    ):
        assert reviewed[recipe_id] == "uvek_or_public"
        recipe = resource["recipes"][recipe_id]
        assert not recipe.get("source_input_omissions")
        for exchange in recipe["inputs"]:
            if "recipe" in exchange:
                assert reviewed[exchange["recipe"]] == "uvek_or_public"
            elif exchange["type"] == "technosphere":
                identity = tuple(exchange[key] for key in ("name", "reference product", "location", "unit"))
                assert identity in target_catalog
            elif exchange["type"] == "biosphere":
                identity = (exchange["name"], tuple(exchange["categories"]), exchange["unit"])
                assert identity in biosphere_catalog


@pytest.mark.parametrize(
    "rule_id,recipe_id,purchase,product,workbook_row",
    [
        (
            "bp-621a533c033f39eb",
            "clic-delivered-basalt-for-brazilian-steel",
            "steel production and refining, in brazil",
            "basalt",
            "PR1_CrudeSteel_BR row 62",
        ),
        (
            "bp-ae5ff850e0925fa1",
            "clic-delivered-clay-for-brazilian-steel",
            "steel production and refining, in brazil",
            "clay",
            "PR1_CrudeSteel_BR row 54",
        ),
        (
            "bp-b87dca4f2925cb4b",
            "clic-delivered-european-polycarboxylates-40",
            "spiro-OMeTAD deposition of perovskite cell",
            "polycarboxylates",
            "PV-perovskite row 257",
        ),
    ],
)
def test_delivered_material_review_matches_the_workbook_purchase(rule_id, recipe_id, purchase, product, workbook_row):
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    (scope,) = audit.reviewed_recipe_alternatives(decision)
    (owner,) = scope["foregrounds"]
    assert owner["identity"][0] == purchase
    assert scope["recipe_id"] == recipe_id
    assert scope["exchange_match"]["amount"] > 0
    assert product in scope["reason"].casefold()
    assert any(workbook_row in note for note in scope["evidence"])
    assert all("elemental sodium" not in note.casefold() for note in [scope["reason"], *scope["evidence"]])


@pytest.mark.parametrize(
    "recipe_id",
    [
        "clic-capacitor-barium-carbonate",
        "clic-aircraft-permanent-magnet-recovery-to-sintered-alloy",
        "clic-delivered-european-polycarboxylates-40",
        "clic-chilean-mined-sodium-nitrate",
        "clic-spanish-dry-cooled-20mw-solar-tower",
        "clic-genesis-triple-melt-titanium-stock",
        "clic-temco-ferromanganese-slag-stock-handoff",
        "clic-shandong-road-coking-coal",
        "clic-shandong-furnace-blast",
        "clic-shandong-secondary-ferrous-feed",
        "clic-shandong-pressed-dust-pellets",
        "clic-shandong-silicomanganese",
        "clic-samarco-antiscalant",
        "clic-samarco-flotation-meals",
        "clic-collected-dry-chemical-residue",
        "clic-sib-phosphate-residue",
        "clic-sib-fluorophosphate-residue",
        "clic-yanacocha-acid-water-equipment",
        "clic-yanacocha-conventional-water-plant",
        "clic-yanacocha-reverse-osmosis-equipment",
        "clic-south-china-silver-flotation-residue",
        "clic-russian-steel-slag-to-recovery",
        "clic-taranto-sinter-flux",
        "clic-taranto-recovered-iron-fines",
        "clic-taranto-converter-flux",
        "clic-taranto-converter-slag-recovery",
        "steel-312-recovery-handoff-6357875a5812fc1b",
        "clic-ronnskar-water-atomised-copper-powder",
        "clic-iai-africa-aluminium-medium-voltage",
        "clic-iai-gcc-aluminium-medium-voltage",
    ],
)
def test_packaged_helper_provenance_rejects_changed_inputs(recipe_id):
    resource = audit.load_uvek_technosphere_resource()
    original = resource["recipes"][recipe_id]
    assert audit.reviewed_helper_provenance({"recipes": {recipe_id: original}})[recipe_id] == "uvek_or_public"
    first, *remaining = original["inputs"]
    altered = {**original, "inputs": [{**first, "amount": first["amount"] * 2}, *remaining]}
    assert recipe_id not in audit.reviewed_helper_provenance({"recipes": {recipe_id: altered}})


def test_insulation_provenance_requires_the_reviewed_resin_child():
    root = "clic-delivered-perimeter-eps-water-air-units"
    board = "uvek-eps-foam-water-air-units"
    resin = "uvek-eps-resin-water-air-units"
    packaged = audit.load_uvek_technosphere_resource()["recipes"]
    recipes = {key: packaged[key] for key in (root, board, resin)}
    resource = {"recipes": recipes}
    assert not audit.unreviewed_recipe_roots(resource, audit.reviewed_helper_provenance(resource))
    recipes[resin] = {**recipes[resin], "rationale": "Unreviewed resin change"}
    assert set(audit.unreviewed_recipe_roots(resource, audit.reviewed_helper_provenance(resource))) == {
        root,
        board,
        resin,
    }


def test_container_helper_counts_steel_separately_from_metalworking():
    resource = audit.load_uvek_technosphere_resource()
    recipe = resource["recipes"]["clic-steel-dry-intermodal-container-40ft"]
    quantities = {exchange["name"]: exchange["amount"] for exchange in recipe["inputs"]}
    assert quantities["Steel, low-alloyed, at plant"] == 2899 + 178
    assert quantities["Chromium steel 18/8, at plant"] == 15
    assert quantities["Steel product manufacturing, average metal working"] == 2899 + 178
    assert quantities["Chromium steel product manufacturing, average metal working"] == 15


def test_copper_generic_organic_inputs_reuse_the_scoped_direct_uvek_mapping():
    resource = audit.load_uvek_technosphere_resource()
    rule_id = "bp-cc620f28c2eab956"
    mapping = next(rule for rule in resource["replace"] if rule["id"] == rule_id)
    purchases = audit.load_uvek_quality_review()["decisions"][rule_id]["reviewed_purchases"]
    owners = (
        (
            "rawclic-reviewed-0148",
            "mining, concentration, production and refining of copper cathode, heap leaching, hydrometallurgical",
            "copper, cathode",
            "ZM",
            0.0018,
        ),
        (
            "rawclic-reviewed-0176",
            "copper production, hydrometallurgical, in chile",
            "copper, cathode",
            "CL",
            0.0026,
        ),
    )
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)

    for code, name, product, location, amount in owners:
        owner = {
            "code": code,
            "name": name,
            "reference product": product,
            "location": location,
            "unit": "kilogram",
            "exchanges": [],
        }
        (line,) = next(group["exchanges"] for group in purchases if code in group["codes"])
        source_flow = {**mapping["source"], "type": "technosphere", "amount": amount, "comment": line["comment"]}
        document = audit.InventoryDocument(
            data=[
                {
                    **owner,
                    "exchanges": [
                        {**owner, "type": "production", "amount": 1},
                        source_flow,
                    ],
                }
            ],
            context=audit.InventoryContext(audit.FormatProfile("brightway_excel"), source),
        )
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.SCREEN)

        assert result.succeeded, result.report.to_json()
        migrated = result.value.data[0]
        output = next(exchange for exchange in migrated["exchanges"] if exchange["type"] == "technosphere")
        assert tuple(output[key] for key in ("name", "reference product", "location", "unit")) == tuple(
            mapping["target"][key] for key in ("name", "reference product", "location", "unit")
        )
        assert output["amount"] == amount
        assert "brightpath_conversion" not in migrated

        edited = deepcopy(document.data)
        edited[0]["exchanges"][1]["amount"] = 2
        changed = document.replace(data=edited)
        blocked = audit.execute_background_migration(changed, audit.TARGET, provider, audit.SCREEN)
        assert not blocked.succeeded and blocked.value is changed
        assert any(
            issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
            for issue in blocked.report.issues
        )


def test_charging_cable_jacket_balances_polymer_and_flame_retardant():
    from scripts.review_clic_supplier_endpoints import reviewed_charging_cable_tpu

    recipe = audit.load_uvek_technosphere_resource()["recipes"]["clic-charging-cable-tpu"]
    assert recipe == reviewed_charging_cable_tpu()
    inputs = {item.get("name", item.get("recipe")): item["amount"] for item in recipe["inputs"]}
    polyol = inputs["Acetic anhydride, at plant"] / 0.063
    # Tunhe reports 0.70 kg of active acid for one tonne of polyether diol.
    assert inputs["Acetic acid, 98% in H2O, at plant"] == pytest.approx(polyol * 0.70 / 1000)
    mdi = inputs["Methylene diphenyl diisocyanate, at plant"]
    extender = inputs["Butane-1,4-diol, at plant"] - 1.265 * polyol
    assert mdi / 250.25 == pytest.approx(polyol / 1800 + extender / 90.12)
    assert (polyol + mdi + extender) * 0.995 == pytest.approx(0.85)
    assert inputs["Hard coal, burned in power plant"] == pytest.approx(polyol * 21.02 * 37_021.04 / 45_772.46)
    assert inputs["Disposal, solvents mixture, 16.5% water, to hazardous waste incineration"] == pytest.approx(
        polyol * (0.10151 + 0.0123 + 0.01091)
    )
    phosphate = inputs["clic-dazhou-reagent-diammonium-hydrogen-phosphate"]
    pentoxide = inputs["Phosphorus, white, liquid, at plant"] / 0.464
    ammonia = inputs["Ammonia, liquid, at regional storehouse"] - inputs["Ammonia"]
    lost = sum(value for name, value in inputs.items() if name.startswith("Particulate Matter"))
    lost -= pentoxide * (0.169 + 0.396) / 4000
    assert phosphate / 132.06 == pytest.approx(pentoxide / 141.94)
    assert ammonia / 17.03 == pytest.approx(pentoxide / 141.94)
    assert (phosphate + pentoxide + ammonia - lost) * 0.995 == pytest.approx(0.15)
    assert not any("foam" in name.lower() or "polyethylene" in name.lower() for name in inputs)


def test_airframe_board_closes_the_cast_stock_and_filler_balances_before_master_machining():
    from scripts.review_clic_supplier_endpoints import reviewed_airframe_polyurethane_board

    recipe = audit.load_uvek_technosphere_resource()["recipes"]["clic-airframe-polyurethane-board"]
    assert recipe == reviewed_airframe_polyurethane_board()

    def amount(name):
        return sum(row["amount"] for row in recipe["inputs"] if row["name"] == name)

    glass = amount("Silica sand, at plant") * 6000 / 3566
    oil = amount("Carbon dioxide, in air") * 933.45 / (57 * 44)
    assert oil == pytest.approx(amount("Zeolite, powder, at plant"))
    resin = amount("Methylene diphenyl diisocyanate, at plant") + amount("Polyols, at plant")
    stock = 751 * 501 * 76 / (750 * 500 * 75)
    assert resin + glass + 2 * oil == pytest.approx(stock)
    assert glass == pytest.approx(stock * 27.5 / 176)
    assert amount("Transport, transoceanic container ship") == pytest.approx(18 * (glass + oil))
    assert amount("Water") == pytest.approx(
        amount("Water, well, in ground") + amount("Tap water, water balance according to MoeK 2013, at user") / 1000
    )


def test_sofc_insulation_keeps_fibre_and_acid_allocation_separate_from_ordinary_glass_wool():
    from scripts.review_clic_supplier_endpoints import reviewed_sofc_insulation

    decision = audit.load_uvek_quality_review()["decisions"]["bp-948e02ed859796d6"]
    assert decision["preserve_base_for_other_foregrounds"]
    recipe = audit.load_uvek_technosphere_resource()["recipes"]["clic-sofc-microporous-insulation"]
    assert recipe == reviewed_sofc_insulation()

    def amount(prefix):
        return sum(e["amount"] for e in recipe["inputs"] if e["name"].startswith(prefix))

    solids = 1 + amount("Particulate Matter")
    assert amount("Titanium dioxide") == pytest.approx(0.32 * solids)
    assert amount("Aluminium oxide") == amount("Silica sand") == pytest.approx(0.025 * solids)
    silica = 0.63 * solids
    german = silica / 2 * 30 / (30 + 2.399)
    chinese = silica / 2 * 6000 / 6450
    assert amount("Silicon tetrachloride") == pytest.approx(2.79 * german + 3 * chinese)
    assert amount("Sodium hydroxide") == pytest.approx(0.24 * german + 0.12 * chinese)
    assert amount("Hydrogen production") == pytest.approx(1.5 * 0.08988 * chinese)
    assert amount("Methanol") == pytest.approx(0.066 * 5.3 * german)
    assert amount("Heat, hard coal") == pytest.approx(2 * 2.08572 * chinese)
    assert all(e["amount"] > 0 for e in recipe["inputs"])
    assert not amount("Glass wool") and not amount("Steel")

    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    identity = {"name": "building", "reference product": "house", "location": "CH", "unit": "unit"}
    production = {**identity, "type": "production", "amount": 1}
    exchange = {**source, "type": "technosphere", **decision["recipe_alternative"][0]["exchange_match"]}
    owner = {**identity, "code": "unrelated", "exchanges": [production, exchange]}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    result = audit.execute_background_migration(
        audit.document([owner], context), audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
    )
    assert result.succeeded, result.report.to_json()
    (unchanged,) = result.value.data
    assert unchanged["exchanges"][1]["name"] == "Glass wool mat, at plant"
    assert unchanged["exchanges"][1]["amount"] == exchange["amount"]


def test_sofc_glycine_reuses_solvent_and_scales_both_plants_from_tonnes_to_kg():
    from scripts.review_clic_supplier_endpoints import reviewed_sofc_glycine

    recipe = audit.load_uvek_technosphere_resource()["recipes"]["clic-sofc-glycine"]
    assert recipe == reviewed_sofc_glycine()

    def amount(prefix):
        return sum(e["amount"] for e in recipe["inputs"] if e.get("name", "").startswith(prefix))

    fraction = 342_000_000 / (342_000_000 + 22_193_600 + 4_718_140)
    hexamine = fraction * 4788 * 0.99 / 30_000
    # The site reports the purchased solution at a minimum 99% assay.
    assert amount("Acetic acid, 98% in H2O") == pytest.approx(fraction * 33_821 * 0.99 / 30_000)
    assert amount("Electricity, medium") == pytest.approx(fraction * 24_022_900 / 30_000_000)
    assert amount("Electricity, low") == pytest.approx(hexamine * 1_200_000 / 19_900_000)
    assert amount("Methanol, at plant") == pytest.approx(fraction * 632 * 0.915 / 30_000)
    assert amount("Formaldehyde, production") == pytest.approx(hexamine * 25_590.49 / 19_900)
    assert amount("Particulate Matter") == pytest.approx(fraction * 3.319 / 30_000 + hexamine * 0.105 / 19_900)
    assert amount("Transport, transoceanic") == pytest.approx(9 * (1 + 0.066 / 25))
    assert not amount("xx Chloroacetic acid")


@pytest.mark.parametrize(
    "rule_id,recipe_id,amount,comment,years,additional,count",
    [
        (
            "bp-948e02ed859796d6",
            "clic-sofc-microporous-insulation",
            33.648,
            "Input to insulated pressure vessel manufacture.",
            {"2050 technology"},
            set(),
            1,
        ),
        (
            "bp-b591786013e0d043",
            "clic-sofc-glycine",
            10.9002726,
            "Input to lanthanum strontium manganite manufacture.",
            {"2050 technology"},
            {"clic-powdered-activated-lignite-for-waste-flue-gas"},
            1,
        ),
        (
            "bp-e6ada59b622034d7",
            "clic-charging-cable-tpu",
            130.0053872,
            "Input to charging cable manufacture.",
            {"2040 technology", "2050 technology"},
            {"clic-dazhou-reagent-diammonium-hydrogen-phosphate"},
            2,
        ),
        (
            "bp-e6ada59b622034d7",
            "clic-airframe-polyurethane-board",
            35748.5618,
            "Input to biofibre composite manufacture.",
            {"2050 technology"},
            set(),
            2,
        ),
    ],
)
def test_genesis_helpers_are_confined_to_the_reviewed_purchases(
    rule_id, recipe_id, amount, comment, years, additional, count
):
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    (scope,) = [s for s in audit.reviewed_recipe_alternatives(decision) if s["recipe_id"] == recipe_id]
    assert decision["confidence"] == "medium"
    assert scope["exchange_match"] == {"amount": amount, "comment": comment}
    assert {entry["identity"][0][-15:] for entry in scope["foregrounds"]} == years
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    purchase = {**source, "type": "technosphere", **scope["exchange_match"]}
    owners = []
    for owner in scope["foregrounds"]:
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        production = {**identity, "type": "production", "amount": 1}
        owners.append({**identity, "code": owner["code"], "exchanges": [production, purchase]})
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    doc = audit.document(owners, context)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    assert len(owners) == count
    helpers = result.value.data[count:]
    by_id = {ds["brightpath_conversion"]["recipe_id"]: ds for ds in helpers}
    assert set(by_id) == {recipe_id, *additional}
    assert len(helpers) == len(by_id)
    for consumer in result.value.data[:count]:
        assert consumer["exchanges"][1]["input"][1] == by_id[recipe_id]["code"]
        assert consumer["exchanges"][1]["amount"] == amount
    assert doc.data == owners
    for changed in ({"amount": 1}, {"comment": "other part"}):
        wrong = {**owners[0], "exchanges": [owners[0]["exchanges"][0], {**purchase, **changed}]}
        bad = audit.document([wrong], context)
        blocked = audit.execute_background_migration(bad, audit.TARGET, provider, audit.POLICY)
        assert not blocked.succeeded and blocked.value is bad and not blocked.report.changes


@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_chinese_copper_refining_separates_gelatin_from_thiourea(version):
    from scripts.review_clic_supplier_endpoints import reviewed_copper_gelatin

    organic = "bp-cc620f28c2eab956"
    decisions = audit.load_uvek_quality_review()["decisions"]
    recipe = audit.load_uvek_technosphere_resource()["recipes"]["clic-copper-gelatin"]
    assert recipe == reviewed_copper_gelatin()
    amounts = {item.get("name", item.get("recipe")): item["amount"] for item in recipe["inputs"]}
    assert amounts["clic-tailings-polyacrylamide-powder"] == 0.002
    assert amounts["Heat, hard coal, at cogen, allocation exergy"] == pytest.approx(38.2 * 330 / 2000 * 2.70889)
    assert amounts["Treatment, sewage, unpolluted, to wastewater treatment, class 3"] == pytest.approx(
        192.06 * 330 / 2e6
    )

    def purchase(rule_id, recipe_id, code, amount):
        decision = decisions[rule_id]
        (scope,) = [
            s
            for s in audit.reviewed_recipe_alternatives(decision)
            if s["recipe_id"] == recipe_id and s["foregrounds"][0]["code"] == code
        ]
        (owner,) = scope["foregrounds"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        supplier = decision["witnesses"]["source"]["identity"]
        if version == "3.10" and rule_id == organic:
            supplier = ("market for chemical, organic", "chemical, organic", "GLO", "kilogram")
        assert scope["exchange_match"]["amount"] == amount
        return identity, {
            **dict(zip(audit.FIELDS, supplier, strict=True)),
            "type": "technosphere",
            **scope["exchange_match"],
        }

    owners = []
    for code, gelatin, thiourea, rule_id in (
        ("rawclic-reviewed-0153", 4.5e-05, 0.000075, "bp-42956ad6e6ba88f9"),
        ("rawclic-reviewed-0188", 4.646360351058338e-05, 7.743933918430562e-05, organic),
    ):
        identity, protein = purchase(organic, "clic-copper-gelatin", code, gelatin)
        same, crystals = purchase(rule_id, "clic-copper-thiourea", code, thiourea)
        assert identity == same
        production = {**identity, "type": "production", "amount": 1}
        owners.append({**identity, "code": code, "exchanges": [production, protein, crystals]})
    assert "row 56." in owners[1]["exchanges"][1]["comment"]
    assert "row 57." in owners[1]["exchanges"][2]["comment"]

    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", version, "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    before = deepcopy(owners)
    result = audit.execute_background_migration(audit.document(owners, source), audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and owners == before
    first, second, *helpers = result.value.data
    codes = {s["brightpath_conversion"]["recipe_id"]: s["code"] for s in helpers}
    assert len(codes) == len(helpers) == 3
    for converted, original in zip((first, second), owners, strict=True):
        for index, recipe_id in enumerate(("clic-copper-gelatin", "clic-copper-thiourea"), start=1):
            row = converted["exchanges"][index]
            assert row["input"][1] == codes[recipe_id]
            assert row["amount"] == original["exchanges"][index]["amount"]
        production, protein, crystals = original["exchanges"]
        for bad in (
            [{**protein, "comment": None}],
            [{**crystals, "amount": protein["amount"]}],
            [{**protein, "amount": crystals["amount"]}],
            [protein, protein],
        ):
            doc = audit.document([{**original, "exchanges": [production, *bad]}], source)
            blocked = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
            assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes


@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_copper_refining_named_reagents_cannot_use_the_generic_organic_approval(version):
    rule_id = "bp-cc620f28c2eab956"
    old_identity = ("market for chemical, organic", "chemical, organic", "GLO", "kilogram")
    resource = audit.load_uvek_technosphere_resource()
    active = next(rule for rule in resource["replace"] if rule["id"] == rule_id)["source"]
    reagent = dict(zip(audit.FIELDS, old_identity, strict=True)) if version == "3.10" else active
    owner = {
        "name": "copper cathode production and refining, pyrometallurgical",
        "reference product": "copper, cathode",
        "location": "CN",
        "unit": "kilogram",
        "code": "rawclic-reviewed-0188",
    }
    purchases = [{**reagent, "type": "technosphere", "amount": amount} for amount in (0.1, 0.2)]
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", version, "cutoff"), audit.OUTPUT_BIOSPHERE)
    dataset = {**owner, "exchanges": [{**owner, "type": "production", "amount": 1}, *purchases]}
    document = audit.InventoryDocument(
        data=[dataset], context=audit.InventoryContext(audit.FormatProfile("brightway_excel"), source)
    )
    result = audit.execute_background_migration(
        document, audit.TARGET, audit.PackageCatalogProvider(), audit.MigrationPolicy.permissive()
    )
    assert not result.succeeded and result.value is document
    assert document.data[0]["exchanges"][1:] == purchases
    assert any(
        issue.details.get("rule_id") == rule_id and issue.details.get("disposition") == "outside_foreground_scope"
        for issue in result.report.issues
    ), result.report.to_json()


@pytest.mark.parametrize(
    "rule_id,codes",
    [
        (
            "bp-3643250abdbf0263",
            [
                "b9dc77641f6a5a019e10c8ed8b62ba48",
                "c332128214695f06b7a5cf7c72c1d7fe",
                "fe462120fda259d9b7474357690cb9b9",
                "rawclic-reviewed-0411",
            ],
        ),
        ("bp-b735e6a7fd3c5bb9", ["0a3c3472a30bea10f3a4f697d16f0e3e", "rawclic-reviewed-0215", "rawclic-reviewed-0215"]),
        (
            "bp-90d9ae3ee389f465",
            ["99273e6494d6536686efba3c7d57c734", "c89e7f8a766d1fec87a635bd8cdcd7af", "rawclic-reviewed-0643"],
        ),
        ("bp-23f293b98c9d5570", ["73c62441ee23553fa50a2123d5d4e455", "rawclic-reviewed-0360", "rawclic-reviewed-0363"]),
        ("bp-ed9567d915d3e1af", ["rawclic-reviewed-0411"]),
        (
            "bp-0bbfeb07da304c0c",
            [
                "1e2bfd8ca8755fa8abdeb44100d2b3ad",
                "55de5042e33c01694ad578b0abaa1ea0",
                "a47790168efb56f28fb08efbbb7e65ec",
            ],
        ),
        ("bp-6266394c5017e628", ["1e2bfd8ca8755fa8abdeb44100d2b3ad"]),
        (
            "bp-48df3f130afafd5c",
            [
                "0a3c3472a30bea10f3a4f697d16f0e3e",
                "0a3c3472a30bea10f3a4f697d16f0e3e",
                "1e2bfd8ca8755fa8abdeb44100d2b3ad",
                "rawclic-reviewed-0411",
                "rawclic-reviewed-0412",
            ],
        ),
        (
            "bp-9de0ca70214f2aa1",
            [
                "0933486119345c949bf7e8aa44b7815e",
                "66adfd71206e5821bace788e446b26f5",
                "686148d0a840591eb650da866c08aa2f",
                "rawclic-reviewed-0412",
            ],
        ),
        (
            "bp-6accb469572a8963",
            ["66adfd71206e5821bace788e446b26f5", "686148d0a840591eb650da866c08aa2f", "rawclic-reviewed-0412"],
        ),
        (
            "bp-e41074853f6bdec9",
            ["rawclic-reviewed-0409", "rawclic-reviewed-0411", "rawclic-reviewed-0412", "rawclic-reviewed-0412"],
        ),
        (
            "bp-3d01239b6f78c195",
            ["rawclic-reviewed-0409", "rawclic-reviewed-0410", "rawclic-reviewed-0411", "rawclic-reviewed-0412"],
        ),
    ],
)
def test_supplier_reuse_keeps_amount_and_requires_the_exact_purchase(rule_id, codes):
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    resource = audit.load_uvek_technosphere_resource()
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    exact = [entry for entry in audit.reviewed_native_alternatives(decision) if "exchange_match" in entry]
    assert sorted(entry["foregrounds"][0]["code"] for entry in exact) == codes
    for entry in exact:
        (approved,) = entry["foregrounds"]
        reagent = {**dict(zip(audit.FIELDS, source, strict=True)), **entry["exchange_match"], "type": "technosphere"}
        owner = {**dict(zip(audit.FIELDS, approved["identity"], strict=True)), "code": approved["code"]}
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground={**owner, "exchanges": [reagent]}, exchange=reagent
        ) == ("keep", rule_id)
        assert audit.screen_uvek_supplier(
            resource,
            candidates,
            decisions,
            set(),
            foreground={**owner, "exchanges": [reagent, reagent]},
            exchange=reagent,
        ) == ("outside_foreground_scope", rule_id)
        assert native_alternative_factor(entry, candidates[0][1], 1) == 1


@pytest.mark.parametrize(
    "rule_id, native_name, location, amounts, alternatives_only",
    [
        ("bp-0556214c517e8224", "LCD glass, at plant", "GLO", [0.743, 0.99817142], True),
        ("bp-3170af38d412b946", "Assembly, LCD module, at plant", "GLO", [1, 1], True),
        ("bp-3977d3526b1a0617", "Copper oxide, at plant", "RER", [0.001288], False),
    ],
)
def test_shift_display_migrates_only_the_reviewed_exchange(rule_id, native_name, location, amounts, alternatives_only):
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["confidence"] == "medium" and decision.get("alternatives_only", False) == alternatives_only
    alternatives = audit.reviewed_native_alternatives(decision)
    assert [item["exchange_match"]["amount"] for item in alternatives] == amounts
    target = (native_name, native_name, location, "kilogram")
    source = tuple(decision["witnesses"]["source"]["identity"])
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    for item in alternatives:
        (reviewed_owner,) = item["foregrounds"]
        identity = dict(zip(audit.FIELDS, reviewed_owner["identity"], strict=True))
        exchange = {
            **dict(zip(audit.FIELDS, source, strict=True)),
            **item["exchange_match"],
            "type": "technosphere",
        }
        owner = {
            **identity,
            "code": reviewed_owner["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
        }
        doc = audit.document([owner], context)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded and doc.data == [owner]
        (converted,) = result.value.data
        assert len(converted["exchanges"]) == 2
        assert audit._identity(converted["exchanges"][1]) == target
        assert converted["exchanges"][1]["amount"] == exchange["amount"]
        outside = audit.document([{**owner, "code": "unreviewed-display"}], context)
        blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
        assert not blocked.succeeded and blocked.value is outside


@pytest.mark.parametrize(
    ("rule_id", "amounts"),
    [
        ("bp-27ddfb3d3ee28197", [-61.1, -35.1]),
        ("bp-19f2373b8d80cce4", [-554, -276]),
    ],
    ids=["chile-sulfide", "australia-oxide"],
)
def test_kuipers_tailings_keep_the_published_impoundment_and_amounts(rule_id, amounts):
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    source = tuple(decision["witnesses"]["source"]["identity"])
    target = ("Disposal, sulfidic tailings, off-site",) * 2 + ("GLO", "kilogram")
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    approvals = audit.reviewed_native_alternatives(decision)
    assert [item["exchange_match"]["amount"] for item in approvals] == amounts
    for item in approvals:
        (reviewed_owner,) = item["foregrounds"]
        identity = dict(zip(audit.FIELDS, reviewed_owner["identity"], strict=True))
        exchange = {
            **dict(zip(audit.FIELDS, source, strict=True)),
            **item["exchange_match"],
            "database": "ecoinvent-3.12-cutoff",
            "type": "technosphere",
        }
        owner = {
            **identity,
            "code": reviewed_owner["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
        }
        doc = audit.document([owner], context)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded and doc.data == [owner]
        (converted,) = result.value.data
        assert len(converted["exchanges"]) == 2
        linked = converted["exchanges"][1]
        assert audit._identity(linked) == target and linked["amount"] == -exchange["amount"]
        changed = {**owner, "exchanges": [owner["exchanges"][0], {**exchange, "amount": exchange["amount"] + 1}]}
        outside = audit.document([changed], context)
        blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
        assert not blocked.succeeded and blocked.value is outside


@pytest.mark.parametrize(
    ("rule_id", "owner_code", "amounts", "target"),
    [
        (
            "bp-0aaf462b149fd2fc",
            "0a3c3472a30bea10f3a4f697d16f0e3e",
            [0.0008191912163310002, 0.0007778440256013604],
            "Magnesium sulphate, at plant",
        ),
        (
            "bp-dfa75efead55c5e9",
            "rawclic-reviewed-0215",
            [122.0069251920774, 217.9439945738818],
            "Chlorine, liquid, at plant, European 2016 capacity mix",
        ),
    ],
    ids=["perovskite-sulfate", "yanacocha-chlorine"],
)
def test_perovskite_and_yanacocha_separate_purchases_survive_the_hub_route(rule_id, owner_code, amounts, target):
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    options = (*audit.reviewed_native_alternatives(decision), *audit.reviewed_recipe_alternatives(decision))
    reviewed = [item for item in options if item["foregrounds"][0]["code"] == owner_code]
    assert len(reviewed) == 2 and decision["confidence"] == "medium"
    owner = reviewed[0]["foregrounds"][0]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = tuple(decision["witnesses"]["source"]["identity"])
    purchases = [
        {
            **dict(zip(audit.FIELDS, source, strict=True)),
            "type": "technosphere",
            "amount": amount,
            "database": "ecoinvent-3.10-cutoff",
            **({"comment": item["exchange_match"]["comment"]} if item["exchange_match"]["comment"] else {}),
        }
        for item, amount in zip(reviewed, amounts, strict=True)
    ]
    sample = {
        **identity,
        "code": owner_code,
        "exchanges": [{**identity, "type": "production", "amount": 1}, *purchases],
    }
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    doc = audit.document([sample], context)
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and doc.data == [sample]
    (converted,) = [dataset for dataset in result.value.data if dataset["name"] == identity["name"]]
    linked = converted["exchanges"][1:]
    assert all(
        exchange["name"] == target or exchange["name"].startswith(f"{target} [BrightPath UVEK conversion ")
        for exchange in linked
    )
    if purchases[0].get("comment"):
        assert len(linked) == 4
        for purchase in purchases:
            branches = [exchange for exchange in linked if purchase["comment"] in exchange["comment"].splitlines()]
            assert len(branches) == 2
            assert sum(row["amount"] for row in branches) == pytest.approx(purchase["amount"])
    else:
        assert [exchange["amount"] for exchange in linked] == amounts
    outside = audit.document([{**sample, "code": "unreviewed-supplier-use"}], context)
    blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is outside


def test_gold_flocculants_reuse_the_dry_polymer_and_keep_each_dose():
    decisions = audit.load_uvek_quality_review()["decisions"]
    expected = {
        "clic-46fdb4c1893e4f2ca38dcadd33f591e5": [16.08926492755344],
        "clic-fa6db6a4da1d4aa394ff05a8c4101025": [9.61456282282866, 3.128382697232753],
        "clic-1db805fcd1be4336a0b3bf918858255d": [0.145133612029917],
    }
    owners = {}
    sources = {
        "bp-656e502f8a1766b9": decisions["bp-656e502f8a1766b9"]["witnesses"]["source"]["identity"],
        "bp-cc620f28c2eab956": ("market for chemical, organic", "chemical, organic", "GLO", "kilogram"),
    }
    for decision_id, source_identity in sources.items():
        source = dict(zip(audit.FIELDS, source_identity, strict=True))
        decision = decisions[decision_id]
        for scope in audit.reviewed_recipe_alternatives(decision):
            if scope["recipe_id"] != "clic-tailings-polyacrylamide-powder":
                continue
            for code in scope.get("runtime_foreground_codes", {}).keys() & expected.keys():
                (owner,) = scope["foregrounds"]
                identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
                if code not in owners:
                    production = {**identity, "type": "production", "amount": 1}
                    owners[code] = {**identity, "code": code, "exchanges": [production]}
                owners[code]["exchanges"].append(
                    {**source, "type": "technosphere", "database": "ecoinvent-3.10-cutoff", **scope["exchange_match"]}
                )
    assert owners.keys() == expected.keys()
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    doc = audit.document(list(owners.values()), context)
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    (helper,) = [
        d
        for d in result.value.data
        if d.get("brightpath_conversion", {}).get("recipe_id") == "clic-tailings-polyacrylamide-powder"
    ]
    for dataset in result.value.data:
        if dataset["code"] in expected:
            purchases = [e for e in dataset["exchanges"] if e["type"] == "technosphere"]
            assert [e["amount"] for e in purchases] == expected[dataset["code"]]
            assert all(e["input"][1] == helper["code"] for e in purchases)

    owner = next(iter(owners.values()))
    unreviewed = audit.document([{**owner, "code": "unreviewed"}], context)
    blocked = audit.execute_background_migration(unreviewed, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is unreviewed

    alluvial = owners["clic-1db805fcd1be4336a0b3bf918858255d"]
    powder = alluvial["exchanges"][1]
    organic_load = {**powder, "amount": 2.354389706263096, "comment": powder["comment"].replace("row 18", "row 14")}
    mixed = audit.document([{**alluvial, "exchanges": [*alluvial["exchanges"], organic_load]}], context)
    combined = audit.execute_background_migration(mixed, audit.TARGET, provider, audit.POLICY)
    assert combined.succeeded, combined.report.to_json()
    mine, *helpers = combined.value.data
    codes = {row["brightpath_conversion"]["recipe_id"]: row["code"] for row in helpers}
    _, flocculant, sewage = mine["exchanges"]
    assert flocculant["input"][1] == codes["clic-tailings-polyacrylamide-powder"]
    assert sewage["input"][1] == codes["clic-alluvial-septic-treatment"]
    assert (flocculant["amount"], sewage["amount"]) == (powder["amount"], organic_load["amount"])


def test_samarco_separates_dry_flocculants_from_liquid_coagulant():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-cc620f28c2eab956"]
    scopes = {item["recipe_id"]: item for item in audit.reviewed_recipe_alternatives(decision)}
    scope = scopes["clic-samarco-dry-flocculant-blend"]
    wet = scopes["clic-samarco-liquid-coagulant"]
    assert wet["foregrounds"] == scope["foregrounds"]
    assert wet["runtime_foreground_codes"] == scope["runtime_foreground_codes"]
    (owner,) = scope["foregrounds"]
    (code,) = scope["runtime_foreground_codes"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    supply = {
        "name": "market for chemical, organic",
        "reference product": "chemical, organic",
        "location": "GLO",
        "unit": "kilogram",
        "type": "technosphere",
        "database": "ecoinvent-3.10-cutoff",
    }
    powder = {**supply, **scope["exchange_match"]}
    liquid = {**supply, **wet["exchange_match"]}
    assert "row 19." in powder["comment"] and "row 20." in liquid["comment"]
    production = {**identity, "type": "production", "amount": 1}
    foreground = {**identity, "code": code, "exchanges": [production, powder, liquid]}
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    source = audit.document([foreground], context)
    result = audit.execute_background_migration(source, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    converted, *helpers = result.value.data
    recipe_by_code = {row["code"]: row["brightpath_conversion"]["recipe_id"] for row in helpers}
    (blend,) = [row for row in helpers if recipe_by_code[row["code"]] == "clic-samarco-dry-flocculant-blend"]
    assert converted["exchanges"][1]["input"][1] == blend["code"]
    assert converted["exchanges"][1]["amount"] == powder["amount"] == 3.13e-5
    recipe_by_identity = {audit._identity(row): recipe_by_code[row["code"]] for row in helpers}
    assert {recipe_by_identity[audit._identity(row)]: row["amount"] for row in blend["exchanges"][1:]} == pytest.approx(
        {
            "clic-tailings-polyacrylamide-powder": 22.713 / 31.283,
            "clic-bat4ever-dry-polyacrylamide-homopolymer": 0.9 * 8.57 / 31.283,
        }
    )
    (coagulant,) = [row for row in helpers if recipe_by_code[row["code"]] == wet["recipe_id"]]
    assert converted["exchanges"][2]["input"][1] == coagulant["code"] != blend["code"]
    assert converted["exchanges"][2]["amount"] == liquid["amount"] == 1.67e-6
    inputs = {
        recipe_by_identity.get(audit._identity(e), e["name"]): e["amount"]
        for e in coagulant["exchanges"][1:]
        if e["type"] == "technosphere"
    }
    monomers = (
        inputs["Epichlorohydrin, from hypochlorination of allyl chloride, at plant"]
        + inputs["clic-dimethylamine-public-methylamines"]
        + inputs["Ethylenediamine, at plant"]
    )
    assert monomers * 0.999 == pytest.approx(0.5)
    captured = (
        inputs["clic-hazardous-waste-collection-and-incineration"]
        - inputs["clic-virgin-granular-hard-coal-activated-carbon"]
    )
    emitted = sum(e["amount"] for e in coagulant["exchanges"] if e["type"] == "biosphere" and e["unit"] == "kilogram")
    assert emitted + captured == pytest.approx(monomers - 0.5)
    assert source.data == [foreground]
    for changed in ({"comment": powder["comment"]}, {"amount": 2e-6}):
        wrong = [production, powder, {**liquid, **changed}]
        blocked = audit.document([{**foreground, "exchanges": wrong}], context)
        rejected = audit.execute_background_migration(blocked, audit.TARGET, provider, audit.POLICY)
        assert not rejected.succeeded and rejected.value is blocked and not rejected.report.changes
        assert any(issue.path == "datasets[0].exchanges[2]" for issue in rejected.report.issues)


def test_bat4ever_tenke_tailings_use_the_industrial_ore_basis_once():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-tenke-oxide-residue"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    inputs = {e["name"]: e["amount"] for e in recipe["inputs"]}
    area = 236 * 10_000 / 115e9
    assert inputs["Transformation, to dump site"] == inputs["Transformation, from unknown"] == area
    assert inputs["Occupation, dump site"] == pytest.approx(41 * area)
    assert inputs["Polyethylene, HDPE, granulate, at plant"] == inputs["Extrusion, plastic film"]
    assert inputs["Extrusion, plastic film"] * 0.976 == pytest.approx(area * 0.00125 * 940)

    decision = audit.load_uvek_quality_review()["decisions"]["bp-6802d6732817fb7a"]
    assert decision["confidence"] == "medium" and decision["alternatives_only"]
    (scope,) = [s for s in decision["recipe_alternative"] if s["recipe_id"] == key]
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (r, link)
        for r in proof["foreground_quantity_corrections"]
        for link in r["links"]
        if link["consumer_id"] == 3850
    ]
    assert (link["consumer_publication"], link["exchange_index"]) == (6051, 3)
    share = 15_000 * 43_204 / (15_000 * 43_204 + 195_000 * 7_314)
    dry = 6_980 / 7_000 * share
    assert -review["corrected_amount"] == dry
    assert dry * 0.35 / (0.0047 * 0.8) == pytest.approx(28.99902)
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    waste = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "database": link["archived_database"],
        "type": "technosphere",
        "amount": review["archived_amount"],
        "comment": link["archived_comment"],
    }
    rows = [{**identity, "type": "production", "amount": 1}, waste]
    for row in scope["required_inputs"]:
        database = link["archived_database"] if row["type"] == "technosphere" else "biosphere3"
        rows.append({**row, "database": database})
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def convert(code, exchanges):
        data = [{**identity, "code": code, "exchanges": exchanges}]
        original = deepcopy(data)
        result = audit.execute_background_migration(audit.document(data, context), audit.TARGET, provider, audit.POLICY)
        assert data == original
        return result

    for code in (owner["code"], *link["runtime_code_aliases"]):
        result = convert(code, rows)
        assert result.succeeded, result.report.to_json()
        parent = result.value.data[0]
        (helper,) = [d for d in result.value.data if d.get("brightpath_conversion", {}).get("recipe_id") == key]
        (service,) = [e for e in parent["exchanges"] if e["name"] == helper["name"]]
        assert (service["amount"], service["input"][1]) == (dry, helper["code"])
    # A different mine, changed grade, missing input or duplicate waste cannot use this treatment.
    code = owner["code"]
    assert not convert("another-mine", rows).succeeded
    assert not convert(code, [*rows, waste]).succeeded
    assert not convert(code, rows[:-1]).succeeded
    changed = [{**r, "amount": 0.01} if r["name"] == "Cobalt" else r for r in rows]
    assert not convert(code, changed).succeeded


def test_australian_copper_restores_only_the_reviewed_purchases_and_dry_tailings():
    from brightpath.background.clic_preparation import reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    expected = {5: 0.1296, 6: 0.06156, 7: 0.2997, 8: 0.1215, 9: 0.022032, 10: 0.0033048, 11: 0.0022032, 13: 15.2}
    purchases = {}
    for review in proof["background_supplier_corrections"]:
        for link in review["links"]:
            if link["consumer_id"] != 4501 or link["exchange_index"] not in expected:
                continue
            identity = dict(zip(audit.FIELDS, link["runtime_owner"]["identity"], strict=True))
            purchases[link["exchange_index"]] = {
                **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
                "type": "technosphere",
                "database": link["archived_database"],
                "amount": review["archived_amount"],
                "comment": link.get("archived_comment"),
            }
    assert purchases.keys() == expected.keys()
    production = {**identity, "type": "production", "amount": 1}
    exchanges = [production, *(purchases[position] for position in expected)]
    owner = {**identity, "code": "clic-d7b29f7b211140c78dfa2fd92e02ce1f", "exchanges": exchanges}
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    document = audit.document([owner], context)
    result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    assert document.data == [owner]
    (converted,) = [d for d in result.value.data if d["code"] == owner["code"]]
    (xanthate,) = [
        d
        for d in result.value.data
        if d.get("brightpath_conversion", {}).get("recipe_id") == "clic-liquid-sodium-ethyl-xanthate-za"
    ]
    linked = [e for e in converted["exchanges"] if e["type"] == "technosphere"]
    assert [e["amount"] for e in linked] == pytest.approx(list(expected.values()))
    assert [(e["name"], e["location"]) for e in linked[:5]] == [
        ("Electricity, medium voltage, at grid", "AU"),
    ] * 4 + [("Quicklime, milled, loose, at plant", "CH")]
    assert linked[5]["input"][1] == xanthate["code"]
    assert (linked[6]["name"], linked[6]["location"]) == ("Sodium cyanide, at plant", "RER")
    assert purchases[13]["amount"] == -0.037
    assert (linked[7]["name"], linked[7]["amount"]) == ("Disposal, sulfidic tailings, off-site", 15.2)
    assert not reviewed_exchange_edits({**owner, "code": "unreviewed"}, context.technosphere)
    duplicate = {**owner, "exchanges": [*exchanges, dict(purchases[11])]}
    assert set(reviewed_exchange_edits(duplicate, context.technosphere)) == {1, 2, 3, 4, 5, 6, 8}


@pytest.mark.parametrize(
    "recipe_id, version, amount, electricity_location, delivery",
    [
        ("clic-yanacocha-sodium-hydrosulfide-delivered", "3.10", 0.3774915121327522, "PE", 0.925 / 0.43),
        ("clic-us-tungsten-sodium-hydrosulfide-at-plant", "3.10", 0.04987320371935756, "US", None),
        ("clic-us-tungsten-sodium-hydrosulfide-at-plant", "3.12", 0.00099, "US", None),
        ("clic-cobalt-hydrosulfide", "3.10", 0.00735, "CN", 0.174 / 0.43),
    ],
)
def test_hydrosulfide_preserves_active_mass_and_limits_the_helper(
    recipe_id, version, amount, electricity_location, delivery
):
    resource = audit.load_uvek_technosphere_resource()
    decision = audit.load_uvek_quality_review()["decisions"]["bp-0855fe43ba88e1af"]
    (scope,) = [
        scope
        for scope in audit.reviewed_recipe_alternatives(decision)
        if scope["recipe_id"] == recipe_id and scope["exchange_match"]["amount"] == amount
    ]
    (owner,) = scope["foregrounds"]
    (code,) = scope["runtime_foreground_codes"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    purchase = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        **scope["exchange_match"],
        "type": "technosphere",
        "database": f"ecoinvent-{version}-cutoff",
    }
    production = {**identity, "type": "production", "amount": 1}
    dataset = {**identity, "code": code, "exchanges": [production, purchase]}
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", version, "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    doc = audit.document([dataset], context)
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    scope_id = scope["recipe_id"]
    (helper,) = [
        entry for entry in result.value.data if entry.get("brightpath_conversion", {}).get("recipe_id") == scope_id
    ]
    assert resource["recipes"][scope_id]["unit"] == "kilogram"
    assert result.value.data[0]["exchanges"][1]["input"][1] == helper["code"]
    assert result.value.data[0]["exchanges"][1]["amount"] == purchase["amount"] == amount
    (electricity,) = [exchange for exchange in helper["exchanges"] if exchange["unit"] == "kilowatt hour"]
    assert electricity["location"] == electricity_location
    amounts = {ex["name"]: ex["amount"] for ex in helper["exchanges"] if ex["type"] != "production"}
    transport = "Transport, freight, lorry, 32t-40t gross weight, fleet average"
    if delivery is None:
        assert transport not in amounts
    else:
        assert amounts[transport] == pytest.approx(delivery)
    gas = amounts["Hydrogen sulphide, H2S, at plant"]
    loss = 0.001 if recipe_id == "clic-cobalt-hydrosulfide" else 0.05
    assert amounts["Hydrogen sulfide"] == pytest.approx(gas * loss)
    assert gas - amounts["Hydrogen sulfide"] == pytest.approx(34.08 / 56.06)
    unreviewed = audit.document([{**dataset, "code": "unreviewed"}], context)
    blocked = audit.execute_background_migration(unreviewed, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is unreviewed


def test_yanacocha_lime_restores_distinct_water_treatment_and_reclamation_purchases():
    from brightpath.background.clic_preparation import reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    archived_amounts = {2: 830.0642089990904, 52: 1.042794232410917e-08}
    purchases = {}
    for review in proof["background_supplier_corrections"]:
        if review.get("archived_amount") not in archived_amounts.values():
            continue
        (link,) = review["links"]
        position = link["exchange_index"]
        assert link["consumer_id"] == 4539 and review["archived_amount"] == archived_amounts[position]
        identity = dict(zip(audit.FIELDS, link["runtime_owner"]["identity"], strict=True))
        purchases[position] = {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "database": link["archived_database"],
            "amount": review["archived_amount"],
            "comment": link["archived_comment"],
        }
    assert purchases.keys() == archived_amounts.keys()
    production = {**identity, "type": "production", "amount": 1}
    owner = {**identity, "code": "rawclic-reviewed-0215", "exchanges": [production, purchases[2], purchases[52]]}
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    document = audit.document([owner], context)
    result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and document.data == [owner]
    linked = [e for d in result.value.data for e in d["exchanges"] if e["type"] == "technosphere"]
    assert len(linked) == 2
    by_name = {e["name"]: e["amount"] for e in linked}
    assert all(audit._identity(e) == (e["name"],) * 2 + ("CH", "kilogram") for e in linked)
    assert by_name == pytest.approx(
        {"Quicklime, milled, loose, at plant": 83.00642089990904, "Lime, hydrated, loose, at plant": 684.9385356744626}
    )
    assert set(reviewed_exchange_edits(owner, context.technosphere)) == {1, 2}
    assert not reviewed_exchange_edits({**owner, "code": "unreviewed"}, context.technosphere)
    mixed = {**owner, "exchanges": [*owner["exchanges"], dict(purchases[52])]}
    assert set(reviewed_exchange_edits(mixed, context.technosphere)) == {1}


def test_yanacocha_reclamation_separates_equipment_manufacture_from_diesel():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    purchases = {}
    for review in proof["background_supplier_corrections"]:
        for link in review["links"]:
            position = link["exchange_index"]
            if link["consumer_id"] == 4539 and position in (53, 54, 55):
                identity = dict(zip(audit.FIELDS, link["runtime_owner"]["identity"], strict=True))
                purchases[position] = {
                    **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
                    "type": "technosphere",
                    "amount": review["archived_amount"],
                    "comment": link["archived_comment"],
                    "database": link["archived_database"],
                }
    assert set(purchases) == {53, 54, 55}
    owner = {
        **identity,
        "code": "rawclic-reviewed-0215",
        "exchanges": [{**identity, "type": "production", "amount": 1}, *(purchases[i] for i in (53, 54, 55))],
    }
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    document = audit.document([owner], context)
    result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and document.data == [owner]
    linked = [{k: e[k] for k in ("name", "unit", "amount")} for e in result.value.data[0]["exchanges"][1:]]
    assert [(e["name"], e["unit"]) for e in linked] == [
        ("Lorry 40t", "unit"),
        ("Hydraulic digger", "unit"),
        ("Fuel in building machine, hydraulic digger, average", "megajoule"),
    ]
    assert [e["amount"] for e in linked] == pytest.approx([0.000314305622658, 0.000061235534537, 6705.54826425299])
    unrelated = audit.document([{**owner, "code": "another-mine"}], context)
    assert not audit.execute_background_migration(unrelated, audit.TARGET, provider, audit.POLICY).succeeded


def test_yanacocha_extraction_reuses_equipment_supply_without_changing_fuel_energy():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (fuel_review,) = [
        r for r in proof["background_supplier_corrections"] if r.get("archived_amount") == 29511.07677722897
    ]
    (fuel_link,) = fuel_review["links"]
    assert (fuel_link["consumer_id"], fuel_link["exchange_index"]) == (4539, 34)
    identity = dict(zip(audit.FIELDS, fuel_link["runtime_owner"]["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    review = audit.load_uvek_quality_review()["decisions"]["bp-7437485a83a2389d"]
    (truck,) = [
        alt
        for alt in audit.reviewed_native_alternatives(review)
        if alt["exchange_match"]["amount"] == 2.189867888062927
    ]
    machine_exchange = {
        **dict(zip(audit.FIELDS, review["witnesses"]["source"]["identity"], strict=True)),
        **truck["exchange_match"],
        "type": "technosphere",
        "database": "ecoinvent-3.10-cutoff",
    }
    fuel_exchange = {
        **dict(zip(audit.FIELDS, fuel_review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": fuel_review["archived_amount"],
        "comment": fuel_link["archived_comment"],
        "database": fuel_link["archived_database"],
    }
    owner = {**identity, "code": "rawclic-reviewed-0215", "exchanges": [production, machine_exchange, fuel_exchange]}
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    document = audit.document([owner], context)
    result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and document.data == [owner]
    _, equipment, fuel = result.value.data[0]["exchanges"]
    assert (equipment["name"], equipment["unit"]) == ("Lorry 40t", "unit")
    assert equipment["amount"] == pytest.approx(2.189867888062927 * 166866 / 30000 / 16000)
    assert (fuel["name"], fuel["amount"]) == (
        "Fuel in building machine, hydraulic digger, average",
        fuel_exchange["amount"],
    )
    (drill,) = [
        alt
        for alt in audit.reviewed_native_alternatives(review)
        if alt["exchange_match"]["amount"] == 0.5283316978509914
    ]
    exploration = {**machine_exchange, **drill["exchange_match"]}
    for code in ("rawclic-reviewed-0215", "clic-fa6db6a4da1d4aa394ff05a8c4101025"):
        drilling = {**owner, "code": code, "exchanges": [production, exploration]}
        document = audit.document([drilling], context)
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded
        _, equipment = result.value.data[0]["exchanges"]
        assert (equipment["name"], equipment["unit"]) == ("Hydraulic digger", "unit")
        assert equipment["amount"] == pytest.approx(0.5283316978509914 * 5656 / (21695 / 55.8 * 12 * 10) / 15000)
    unreviewed = {**exploration, "comment": "unreviewed drilling exchange"}
    extra = audit.document([{**owner, "exchanges": [*owner["exchanges"], unreviewed]}], context)
    assert not audit.execute_background_migration(extra, audit.TARGET, provider, audit.POLICY).succeeded


def test_yanacocha_liner_resin_and_borrow_clay_keep_separate_masses():
    decisions = audit.load_uvek_quality_review()["decisions"]
    filler_rule = decisions["bp-c0d29ea64f27b6d8"]
    (alternative,) = audit.reviewed_native_alternatives(filler_rule)
    (reviewed_owner,) = alternative["foregrounds"]
    identity = dict(zip(audit.FIELDS, reviewed_owner["identity"], strict=True))
    filler = dict(zip(audit.FIELDS, filler_rule["witnesses"]["source"]["identity"], strict=True))
    resin = dict(zip(audit.FIELDS, decisions["bp-f012209793741f3e"]["witnesses"]["source"]["identity"], strict=True))
    pad_liner = 12.906142817433714
    dataset = {
        **identity,
        "code": reviewed_owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {**resin, "type": "technosphere", "amount": pad_liner},
            {**filler, "type": "technosphere", **alternative["exchange_match"]},
            {**resin, "type": "technosphere", "amount": 0.01987044409859003},
        ],
    }
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    doc = audit.document([dataset], context)
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and doc.data == [dataset]
    assert [(e["name"], e["amount"]) for e in result.value.data[0]["exchanges"][1:]] == [
        ("Polyethylene, LLDPE, granulate, at plant", pad_liner),
        ("Clay, at mine", 2657.635586601537),
        ("Polyethylene, LLDPE, granulate, at plant", 0.01987044409859003),
    ]
    outside = audit.document([{**dataset, "code": "another-filler-use"}], context)
    blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is outside


def test_yanacocha_pad_uses_the_same_throughput_for_material_equipment_and_fuel():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    rows = {
        link["exchange_index"]: (review, link)
        for review in proof["background_supplier_corrections"]
        for link in review["links"]
        if link["consumer_id"] == 4539 and link["exchange_index"] in range(40, 46)
    }
    assert set(rows) == set(range(40, 46))
    scope = rows[44][1]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, scope["identity"], strict=True))
    purchases = [
        {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": review["archived_amount"],
            "database": link["archived_database"],
            "comment": link["archived_comment"],
        }
        for review, link in (rows[i] for i in range(40, 46))
    ]
    owner = {
        **identity,
        "code": scope["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, *purchases],
    }
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    document = audit.document([owner], context)
    converted = audit.execute_background_migration(document, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY)
    assert converted.succeeded and document.data == [owner]
    pad, *deliveries = converted.value.data
    edges = pad["exchanges"][1:]
    hdpe = [e for e in edges if e["name"].startswith("HDPE granulate, delivered to converter")]
    # The GLO split uses six markets and four delivery inventories. Each
    # delivery supplies one kg of HDPE, with distribution counted once.
    assert len(hdpe) == 6 and len(deliveries) == 4
    assert {audit._identity(e) for e in hdpe} == {audit._identity(d) for d in deliveries}
    tonne_km_per_kg = {"GLO": 0.68, "JP": 0.5, "RER": 0.13 + 0.24 + 0.27, "US": 66488 / 103657 * 1.609344}
    assert {d["location"] for d in deliveries} == set(tonne_km_per_kg)
    for delivery in deliveries:
        output, polymer, *freight = delivery["exchanges"]
        assert output["type"] == "production" and output["unit"] == "kilogram" and output["amount"] == 1
        assert polymer["name"] == "Polyethylene, HDPE, granulate, at plant" and polymer["amount"] == 1
        assert all(e["unit"] == "ton kilometer" for e in freight)
        assert sum(e["amount"] for e in freight) == pytest.approx(tonne_km_per_kg[delivery["location"]])
    pad_share = 669000 / 2100000
    assert sum(e["amount"] for e in hdpe) == pytest.approx(purchases[0]["amount"] * 50 * pad_share)
    rest = [e for e in edges if e not in hdpe]
    assert [edge["name"] for edge in rest] == [
        "Lorry 40t",
        "Polyethylene, LLDPE, granulate, at plant",
        "Clay, at mine",
        "Gravel, crushed, at mine",
        "Fuel in building machine, hydraulic digger, average",
    ]
    factors = (pad_share * 62000 / 14000 / 16000, 50 * pad_share, 50 * pad_share, 50 * pad_share, pad_share)
    assert [e["amount"] for e in rest] == pytest.approx(
        [e["amount"] * f for e, f in zip(purchases[1:], factors, strict=True)]
    )


def test_lldpe_production_references_do_not_fall_back_to_conventional_ldpe():
    decisions = audit.load_uvek_quality_review()["decisions"]
    identities = [
        dict(zip(audit.FIELDS, decisions[rule_id]["witnesses"]["source"]["identity"], strict=True))
        for rule_id in ("bp-325a629b394956d9", "bp-164bcaa9029fe5af", "bp-c919019013298815")
    ]
    assert {identity["location"] for identity in identities} == {"RER", "RoW", "US"}
    dataset = {
        **audit.FOREGROUND,
        "exchanges": [
            {**audit.FOREGROUND, "type": "production", "amount": 1},
            *[{**identity, "type": "technosphere", "amount": n} for n, identity in enumerate(identities, 1)],
        ],
    }
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    doc = audit.document([dataset], context)
    result = audit.execute_background_migration(doc, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY)
    assert result.succeeded and doc.data == [dataset]
    linked = result.value.data[0]["exchanges"][1:]
    assert [e["amount"] for e in linked] == [1, 2, 3]
    assert {audit._identity(e) for e in linked} == {
        ("Polyethylene, LLDPE, granulate, at plant",) * 2 + ("RER", "kilogram")
    }


def test_yanacocha_process_groundwater_is_not_municipal_water_or_infrastructure():
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    reviewed = decisions["bp-db195c1b804e5a53"]
    source = dict(zip(audit.FIELDS, reviewed["witnesses"]["source"]["identity"], strict=True))
    options = audit.reviewed_recipe_alternatives(reviewed)
    (scope,) = options[0]["foregrounds"]
    assert len(options) == 3 and reviewed["confidence"] == "medium"
    recipe_id = "clic-yanacocha-process-groundwater-abstraction"
    assert audit.reviewed_helper_provenance(resource)[recipe_id] == "uvek_or_public"
    assert {option["recipe_id"] for option in options} == {recipe_id}
    identity = dict(zip(audit.FIELDS, scope["identity"], strict=True))
    water = [{**source, "type": "technosphere", **option["exchange_match"]} for option in options]
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        r
        for r in proof["background_supplier_corrections"]
        if any(link["consumer_id"] == 4539 and link["exchange_index"] == 28 for link in r["links"])
    ]
    (review_link,) = review["links"]
    network = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "amount": review["archived_amount"],
        "type": "technosphere",
        "database": review_link["archived_database"],
    }
    sample = {
        **identity,
        "code": scope["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, *water, network],
    }
    source_context = audit.BackgroundContext(
        audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE
    )
    provider = audit.PackageCatalogProvider()
    document = audit.document([sample], source_context)
    result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and document.data == [sample]
    converted, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == recipe_id
    assert [edge["type"] for edge in helper["exchanges"]] == ["production", "biosphere"]
    withdrawal = helper["exchanges"][1]
    assert withdrawal["name"] == "Water, well, in ground" and withdrawal["amount"] == 0.001
    links = converted["exchanges"][1:4]
    assert [edge["amount"] for edge in links] == [edge["amount"] for edge in water]
    assert all(edge["input"][1] == helper["code"] for edge in links)
    pipeline = converted["exchanges"][4]
    assert pipeline["name"] == "Water supply network" and pipeline["amount"] == 2 * network["amount"]
    other = audit.document([{**sample, "code": "another-tap-water-user"}], source_context)
    blocked = audit.execute_background_migration(other, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is other


def test_yanacocha_road_construction_uses_three_separate_boundaries():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    purchases = {}
    for review in proof["background_supplier_corrections"]:
        for link in review["links"]:
            position = link["exchange_index"]
            if link["consumer_id"] == 4539 and position in (23, 24, 25):
                identity = dict(zip(audit.FIELDS, link["runtime_owner"]["identity"], strict=True))
                purchases[position] = {
                    **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
                    "type": "technosphere",
                    "amount": review["archived_amount"],
                    "comment": link["archived_comment"],
                    "database": link["archived_database"],
                }
    assert set(purchases) == {23, 24, 25}
    owner = {
        **identity,
        "code": "rawclic-reviewed-0215",
        "exchanges": [{**identity, "type": "production", "amount": 1}, *(purchases[i] for i in (23, 24, 25))],
    }
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    document = audit.document([owner], context)
    result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and document.data == [owner]
    converted, *helpers = result.value.data
    _, haul, service, highway = converted["exchanges"]
    assert [e["amount"] for e in (haul, service, highway)] == pytest.approx([0.01835317849, 0.04588294623, 1.50162369467])
    assert audit._identity(highway) == ("Road", "Road", "CH", "meter-year")
    provenance = audit.reviewed_helper_provenance(audit.load_uvek_technosphere_resource())
    for purchase, name, masses in ((haul, "haul", [5000, 30000]), (service, "service", [2000, 2000])):
        (helper,) = [row for row in helpers if row["code"] == purchase["input"][1]]
        key = f"clic-yanacocha-{name}-road-construction"
        assert helper["brightpath_conversion"]["recipe_id"] == key and provenance[key] == "uvek_or_public"
        materials = {edge["name"]: edge["amount"] for edge in helper["exchanges"] if edge["type"] == "technosphere"}
        assert set(materials) == {
            "Gravel, unspecified, at mine",
            "Clay, at mine",
            "Fuel in building machine, hydraulic digger, average",
        }
        assert [materials[n] for n in ("Gravel, unspecified, at mine", "Clay, at mine")] == masses
    outside = audit.document([{**owner, "code": "unreviewed-mine-road"}], context)
    assert not audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY).succeeded


def test_shandong_magnesia_ball_helper_keeps_the_finished_pellet_mass():
    rule_id = "bp-2c31977a8dd582df"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    resource = audit.load_uvek_technosphere_resource()
    (scope,) = [
        entry
        for entry in audit.reviewed_recipe_alternatives(decision)
        if entry["recipe_id"] == "clic-shandong-light-burned-magnesia-balls"
    ]
    (owner,) = scope["foregrounds"]
    recipe_id = scope["recipe_id"]
    recipe = resource["recipes"][recipe_id]
    assert decision["confidence"] == "medium"
    assert audit.reviewed_helper_provenance(resource)[recipe_id] == "uvek_or_public"
    assert recipe["reference product"] == "light-burned magnesia balls"
    assert [(e["name"], e["amount"]) for e in recipe["inputs"]] == [
        ("Magnesium oxide, at plant", 1.0),
        ("Electricity, medium voltage, at grid", 70 / 3000),
    ]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = tuple(decision["witnesses"]["source"]["identity"])
    purchase = {
        **dict(zip(audit.FIELDS, source, strict=True)),
        "type": "technosphere",
        "amount": scope["exchange_match"]["amount"],
        "database": "ecoinvent-3.10-cutoff",
    }
    assert purchase["amount"] == pytest.approx(2.5 / 610)
    data = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, purchase],
    }
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    original = audit.document([data], context)
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and original.data == [data]
    (refining,) = [ds for ds in result.value.data if ds["name"] == identity["name"]]
    assert refining["exchanges"][1]["reference product"] == recipe["reference product"]
    assert refining["exchanges"][1]["amount"] == purchase["amount"]
    changed = {**data, "exchanges": [data["exchanges"][0], {**purchase, "amount": purchase["amount"] * 2}]}
    outside = audit.document([changed], context)
    blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is outside


def test_tungsten_particleboard_helper_preserves_the_reviewed_purchase():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-4de392911b94b1ac"]
    (scope,) = audit.reviewed_recipe_alternatives(decision)
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    purchase = {**source, "type": "technosphere", "amount": 0.0009414893617021277}
    production = {**identity, "type": "production", "amount": 1}
    dataset = {**identity, "code": owner["code"], "exchanges": [production, purchase]}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    original = audit.document([dataset], context)
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and original.data == [dataset]
    converted, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == scope["recipe_id"]
    assert audit._identity(converted["exchanges"][1]) == audit._identity(helper)
    assert converted["exchanges"][1]["amount"] == purchase["amount"]
    altered = {**dataset, "exchanges": [production, {**purchase, "amount": purchase["amount"] * 2}]}
    outside = audit.document([altered], context)
    blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is outside


def test_lead_and_zinc_municipal_waste_preserves_each_treatment_mass():
    rule_id = "bp-64d27d9b41870b7d"
    recipe_id = "clic-chinese-municipal-waste-treatment-with-collection"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    alternatives = [a for a in audit.reviewed_recipe_alternatives(decision) if a["recipe_id"] == recipe_id]
    assert len(alternatives) == 4
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    resource = audit.load_uvek_technosphere_resource()
    assert audit.reviewed_helper_provenance(resource)[recipe_id] == "uvek_or_public"
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    datasets = {}
    for alternative in alternatives:
        (owner,) = alternative["foregrounds"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        production = {**identity, "type": "production", "amount": 1}
        dataset = datasets.setdefault(owner["code"], {**identity, "code": owner["code"], "exchanges": [production]})
        dataset["exchanges"].append({**source, **alternative["exchange_match"], "type": "technosphere"})

    original = audit.document(list(datasets.values()), context)
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, [issue.code for issue in result.report.issues]
    lead, zinc, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == recipe_id
    for converted, amounts in (
        (lead, (0.0003374286478005773, 0.0007620259562361307)),
        (zinc, (0.0004021357251806187, 0.0009529333274891799)),
    ):
        uses = converted["exchanges"][1:]
        assert tuple(e["amount"] for e in uses) == amounts
        assert all(audit._identity(e) == audit._identity(helper) for e in uses)

    unreviewed = audit.document([{**next(iter(datasets.values())), "code": "unreviewed"}], context)
    blocked = audit.execute_background_migration(unreviewed, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is unreviewed


def test_lead_and_zinc_share_a_scoped_conveyor_freight_helper():
    rule_id = "bp-c7efdf310ddc612a"
    recipe_id = "clic-chinese-mine-conveyor-freight"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    lead, zinc = audit.reviewed_recipe_alternatives(decision)
    resource = audit.load_uvek_technosphere_resource()
    assert audit.reviewed_helper_provenance(resource)[recipe_id] == "uvek_or_public"
    provider = audit.PackageCatalogProvider()
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))

    def foreground(scope):
        (owner,) = scope["foregrounds"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        production = {**identity, "type": "production", "amount": 1}
        purchase = {**source, **scope["exchange_match"], "type": "technosphere"}
        return {**identity, "code": owner["code"], "exchanges": [production, purchase]}

    datasets = [foreground(lead), foreground(zinc)]
    original = audit.document(datasets, context)
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and original.data == datasets, [issue.code for issue in result.report.issues]
    converted_lead, converted_zinc, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == recipe_id
    for converted, expected in zip(
        (converted_lead, converted_zinc), (9.920157308250898e-10, 1.182249841281101e-09), strict=True
    ):
        assert converted["exchanges"][1]["amount"] == expected
        assert audit._identity(converted["exchanges"][1]) == audit._identity(helper)
    assert {e["name"]: e["amount"] for e in helper["exchanges"] if e["type"] == "technosphere"} == {
        "Electricity, medium voltage, at grid": 1.158 / 3.6,
        "Conveyor belt, at plant": 1000 / (1000 * 18 * 365 * 20),
    }

    altered = foreground(lead)
    altered["exchanges"][1]["amount"] *= 10
    outside = audit.document([altered], context)
    blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is outside


def test_genesis_plasticizer_uses_the_reviewed_dibutyl_phthalate_supply():
    rule_id = "bp-2a434912d19a84ef"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    (scope,) = audit.reviewed_recipe_alternatives(decision)
    (owner,) = scope["foregrounds"]
    resource = audit.load_uvek_technosphere_resource()
    assert audit.reviewed_helper_provenance(resource)[scope["recipe_id"]] == "uvek_or_public"
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    purchase = {**source, **scope["exchange_match"], "type": "technosphere"}
    production = {**identity, "type": "production", "amount": 1}
    dataset = {**identity, "code": owner["code"], "exchanges": [production, purchase]}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    original = audit.document([dataset], context)
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and original.data == [dataset], [issue.code for issue in result.report.issues]
    converted, *helpers = result.value.data
    (helper,) = [item for item in helpers if item["brightpath_conversion"]["recipe_id"] == scope["recipe_id"]]
    assert audit._identity(converted["exchanges"][1]) == audit._identity(helper)
    assert converted["exchanges"][1]["amount"] == 2.742
    (release,) = [exchange for exchange in helper["exchanges"] if exchange["name"] == "Dibutyl phthalate"]
    assert (release["type"], tuple(release["categories"]), release["amount"]) == ("biosphere", ("water", "ocean"), 1.25e-7)

    altered = {**dataset, "exchanges": [production, {**purchase, "amount": 2.5}]}
    outside = audit.document([altered], context)
    blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is outside


def test_genesis_thiosulfate_helper_preserves_the_dry_purchase_only():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-5484396eb5e79c5d"]
    (scope,) = audit.reviewed_recipe_alternatives(decision)
    recipe = audit.load_uvek_technosphere_resource()["recipes"][scope["recipe_id"]]
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    amount = 3851.8068
    exchange = {**source, **scope["exchange_match"], "type": "technosphere", "database": "ecoinvent-3.12-cutoff"}
    assert decision["confidence"] == "medium" and exchange["amount"] == amount
    reagents = {e["name"]: e["amount"] for e in recipe["inputs"] if e["type"] == "technosphere"}
    assert reagents["Sulphite, at plant"] + reagents["Secondary sulphur, at refinery"] == pytest.approx(1)
    assert reagents["Secondary sulphur, at refinery"] == pytest.approx(0.2028, abs=0.0001)
    assert reagents["Steam, for chemical processes, at plant"] == 3
    assert reagents["Electricity, medium voltage, at grid"] == pytest.approx(0.15 / 3.6)
    water = reagents["Water, deionised, water balance according to MoeK 2013, at plant"]
    (vapour,) = [e for e in recipe["inputs"] if e["type"] == "biosphere"]
    assert (vapour["name"], vapour["categories"], vapour["unit"]) == ("Water", ["air"], "cubic meter")
    assert vapour["amount"] == pytest.approx(water / 1000)
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    for owner in scope["foregrounds"]:
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        output = {**identity, "type": "production", "amount": 1}
        data = {**identity, "code": owner["code"], "exchanges": [output, exchange]}
        doc = audit.document([data], context)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded and doc.data == [data], [issue.code for issue in result.report.issues]
        (foreground,) = [d for d in result.value.data if d["code"] == owner["code"]]
        assert foreground["exchanges"][1]["reference product"] == "sodium thiosulfate"
        assert foreground["exchanges"][1]["amount"] == amount
    changed = {**data, "exchanges": [output, {**exchange, "amount": amount + 1}]}
    outside = audit.document([changed], context)
    blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is outside


def test_tesla_pack_preserves_the_sealer_and_elastomer_as_separate_rubber_purchases():
    rule_id = "bp-82cb48b8f46820d5"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    owner_code = "2ada7a34283c5e81a8f0ce36d825cbd7"
    reviews = [
        item for item in audit.reviewed_native_alternatives(decision) if item["foregrounds"][0]["code"] == owner_code
    ]
    assert len(reviews) == 2 and decision["confidence"] == "medium"
    scope = {item["exchange_match"]["amount"]: item for item in reviews}
    owner = scope[0.00439]["foregrounds"][0]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    elastomer, sealer = [
        {**source, **scope[amount]["exchange_match"], "type": "technosphere", "database": "ecoinvent-3.12-cutoff"}
        for amount in (0.00024, 0.00439)
    ]
    assert "Elastomer" in elastomer["comment"] and "Sealer" in sealer["comment"]
    production = {**identity, "type": "production", "amount": 1}
    original = {**identity, "code": owner_code, "exchanges": [production, elastomer, sealer]}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    doc = audit.document([original], context)
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and doc.data == [original]
    (converted,) = result.value.data
    assert [(e["name"], e["amount"]) for e in converted["exchanges"][1:]] == [
        ("Synthetic rubber, at plant", 0.00024),
        ("Synthetic rubber, at plant", 0.00439),
    ]
    for changed in (
        {**original, "code": "different-owner"},
        {**original, "exchanges": [production, elastomer, {**sealer, "amount": 0.01}]},
        {**original, "exchanges": [production, elastomer, {**sealer, "comment": "different sealant"}]},
    ):
        outside = audit.document([changed], context)
        blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
        assert not blocked.succeeded and blocked.value is outside


def test_tesla_nca_recipe_matches_only_the_reviewed_finished_cell_purchase():
    rule_id = "bp-d047e80fee36b0c8"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    resource = audit.load_uvek_technosphere_resource()
    (scope,) = audit.reviewed_recipe_alternatives(decision)
    (owner,) = scope["foregrounds"]
    recipe_id = scope["recipe_id"]
    recipe = resource["recipes"][recipe_id]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    assert audit.reviewed_helper_provenance(resource)[recipe_id] == "uvek_or_public"
    inputs = {e["name"]: e for e in recipe["inputs"]}
    assert len(inputs) == 15
    assert inputs["Cathode paste, NCA"]["amount"] == pytest.approx(17.4 / 0.94 / 47.1)
    assert inputs["Electricity mix"]["amount"] == 4
    assert not any("Battery BoP" in name or "Transport," in name for name in inputs)
    materials = [e for name, e in inputs.items() if e["unit"] == "kilogram" and not name.startswith("Water,")]
    assert sum(e["amount"] for e in materials) == pytest.approx(1)

    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    purchase = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        **scope["exchange_match"],
        "type": "technosphere",
        "database": "ecoinvent-3.12-cutoff",
    }
    data = {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, purchase]}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    original = audit.document([data], context)
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and original.data == [data]
    (converted,) = [ds for ds in result.value.data if ds["code"] == owner["code"]]
    linked = converted["exchanges"][1]
    assert linked["name"].startswith(f"{recipe['name']} [BrightPath UVEK conversion ")
    assert linked["amount"] == purchase["amount"] == 3.6828
    for changed in (
        {**data, "code": "different-owner"},
        {**data, "exchanges": [data["exchanges"][0], {**purchase, "amount": 1}]},
        {**data, "exchanges": [data["exchanges"][0], {**purchase, "comment": "unreviewed"}]},
    ):
        outside = audit.document([changed], context)
        blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
        assert not blocked.succeeded and blocked.value is outside


def test_fankou_flotation_keeps_ethyl_and_butyl_suppliers_separate():
    rule_id = "bp-6046387e041ea5c2"
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    resource = audit.load_uvek_technosphere_resource()
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    codes = {"rawclic-reviewed-0101", "rawclic-reviewed-0239", "rawclic-reviewed-0303", "rawclic-reviewed-0702"}
    scopes = [
        entry for entry in audit.reviewed_recipe_alternatives(decision) if entry["foregrounds"][0]["code"] in codes
    ]
    ethyl_recipe = "clic-liquid-sodium-ethyl-xanthate-za"
    butyl_recipe = "clic-fankou-delivered-sodium-butyl-xanthate-powder"
    assert len(scopes) == 2 * len(codes)
    assert audit.reviewed_helper_provenance(resource)[butyl_recipe] == "uvek_or_public"
    for code in sorted(codes):
        by_recipe = {s["recipe_id"]: s for s in scopes if s["foregrounds"][0]["code"] == code}
        (reviewed_owner,) = by_recipe[ethyl_recipe]["foregrounds"]
        exchanges = {
            recipe: {**dict(zip(audit.FIELDS, source, strict=True)), **scope["exchange_match"], "type": "technosphere"}
            for recipe, scope in by_recipe.items()
        }
        ethyl, butyl = exchanges[ethyl_recipe], exchanges[butyl_recipe]
        assert "row 22." in ethyl["comment"]
        assert "row 20." in butyl["comment"]
        assert butyl["amount"] == pytest.approx(ethyl["amount"] * 643 / 77)
        owner = {
            **dict(zip(audit.FIELDS, reviewed_owner["identity"], strict=True)),
            "code": reviewed_owner["code"],
            "exchanges": [butyl, ethyl],
        }
        (alias,) = by_recipe[butyl_recipe]["runtime_foreground_codes"]
        assert by_recipe[ethyl_recipe]["runtime_foreground_codes"] == {alias: code}
        for valid_code in (code, alias):
            valid_owner = {**owner, "code": valid_code}
            for recipe, exchange in exchanges.items():
                assert audit.screen_uvek_supplier(
                    resource, candidates, decisions, set(), foreground=valid_owner, exchange=exchange
                ) == ("keep", rule_id)
                alternative = audit.recipe_alternative_for_owner(
                    decision, audit._reviewed_owner(valid_owner), exchange=exchange, exchanges=owner["exchanges"]
                )
                assert alternative["recipe_id"] == recipe
        wrong_demand = {**butyl, "amount": butyl["amount"] * 2}
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=wrong_demand
        ) == ("outside_foreground_scope", rule_id)


@pytest.mark.parametrize(
    "code,amount,recipe_id",
    [
        ("rawclic-reviewed-0123", 0.15, "clic-fankou-delivered-sodium-butyl-xanthate-powder"),
        ("rawclic-reviewed-0662", 0.002252873563218389, "clic-cantung-delivered-potassium-amyl-xanthate-pellets"),
        ("rawclic-reviewed-0211", 27.3672705680893, "clic-colombia-delivered-potassium-amyl-xanthate-pellets"),
        ("rawclic-reviewed-0197", 109.8265895953757, "clic-liquid-sodium-ethyl-xanthate-za"),
        ("rawclic-reviewed-0294", 0.01 / 1500, "clic-liquid-sodium-ethyl-xanthate-za"),
        ("rawclic-reviewed-0187", 0.0006183787969285395, "clic-liquid-sodium-ethyl-xanthate-za"),
        ("rawclic-reviewed-0650", 0.0344, "clic-liquid-sodium-ethyl-xanthate-za"),
    ],
)
def test_reviewed_xanthate_proxy_preserves_purchase_and_excludes_jiangxi_zinc(code, amount, recipe_id):
    rule_id = "bp-6046387e041ea5c2"
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    (scope,) = [row for row in audit.reviewed_recipe_alternatives(decision) if row["foregrounds"][0]["code"] == code]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = tuple(decision["witnesses"]["source"]["identity"])
    exchange = {**dict(zip(audit.FIELDS, source, strict=True)), "amount": amount, "type": "technosphere"}
    assert scope["exchange_match"]["amount"] == amount
    if scope["exchange_match"]["comment"] is not None:
        exchange["comment"] = scope["exchange_match"]["comment"]
    profile = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    data = {**identity, "code": owner["code"], "exchanges": [{**identity, "type": "production", "amount": 1}, exchange]}
    original = audit.document([data], profile)
    result = audit.execute_background_migration(
        original, audit.TARGET, audit.PackageCatalogProvider(), audit.MigrationPolicy.permissive()
    )
    assert result.succeeded, result.report.to_json()
    converted, *helpers = result.value.data
    (helper,) = [row for row in helpers if row["brightpath_conversion"]["recipe_id"] == scope["recipe_id"]]
    assert scope["recipe_id"] == recipe_id
    assert converted["exchanges"][1]["input"][1] == helper["code"]
    assert converted["exchanges"][1]["amount"] == amount
    assert original.data == [data]
    resource = audit.load_uvek_technosphere_resource()
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    zinc = {
        **data,
        "code": "rawclic-reviewed-0699",
        "name": "mining and concentration of zinc concentrate in jiangxi, china",
        "reference product": "zinc concentrate",
        "location": "CN-JX",
    }
    zinc_exchange = {**exchange, "amount": 0.4 / 1410}
    assert audit.screen_uvek_supplier(
        resource,
        candidates,
        decisions,
        set(),
        foreground={**zinc, "exchanges": [zinc_exchange]},
        exchange=zinc_exchange,
    ) == ("outside_foreground_scope", rule_id)


def test_perovskite_module_reuses_the_converter_only_for_the_reviewed_positive_demand():
    owner = {
        "name": "perovskite photovoltaic module assembly",
        "reference product": "perovskite photovoltaic module",
        "location": "DE",
        "unit": "square meter",
        "code": "clic-8d92ca73d89e478dab221498da57154e",
    }
    purchase = {
        "name": "market for metal part of electronics scrap, in copper, anode",
        "reference product": "metal part of electronics scrap, in copper, anode",
        "location": "GLO",
        "unit": "kilogram",
        "type": "technosphere",
        "amount": 0.005170223902650611,
    }
    inventory = {**owner, "exchanges": [{**owner, "amount": 1, "type": "production"}, purchase]}
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    document = audit.document([inventory], context)
    result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    supplies = [exchange for exchange in converted["exchanges"] if exchange["type"] == "technosphere"]
    converter = "Metal values from electric waste, in blister-copper, at converter"
    assert {audit._identity(exchange) for exchange in supplies} == {(converter, converter, "SE", "kilogram")}
    assert sum(exchange["amount"] for exchange in supplies) == pytest.approx(purchase["amount"])
    assert document.data == [inventory]

    negative = {**purchase, "amount": -purchase["amount"]}
    outside = audit.document([{**inventory, "exchanges": [inventory["exchanges"][0], negative]}], context)
    blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is outside


def test_shandong_sinter_anthracite_uses_the_delivered_coal_mix_for_the_reviewed_purchase():
    from brightpath.background.clic_preparation import reviewed_exchange_edits

    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    owner = {
        "name": "iron sinter production, in shandong, china",
        "reference product": "iron sinter",
        "location": "CN-SD",
        "unit": "kilogram",
        "code": "rawclic-reviewed-0257",
    }
    archived = {
        "name": "market for charcoal",
        "reference product": "charcoal",
        "location": "GLO",
        "unit": "kilogram",
        "database": "ecoinvent-3.10-cutoff",
        "type": "technosphere",
        "amount": 0.03076923076923077,
    }
    dataset = {**owner, "exchanges": [archived]}
    corrected, _, _ = reviewed_exchange_edits(dataset, source)[0]
    coal = ("market for hard coal", "hard coal", "CN", "kilogram")
    assert audit._identity(corrected) == coal
    assert corrected["amount"] == archived["amount"]
    assert dataset["exchanges"][0]["name"] == "market for charcoal"
    assert not reviewed_exchange_edits({**dataset, "code": "other-owner"}, source)

    resource = audit.load_uvek_technosphere_resource()
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[coal])[coal]
    decisions = audit.load_uvek_quality_review()["decisions"]
    rule_id = "bp-0d8a6f1f99941aa5"
    args = resource, candidates, decisions, set()
    assert audit.screen_uvek_supplier(*args, foreground={**owner, "exchanges": [corrected]}, exchange=corrected) == (
        "keep",
        rule_id,
    )
    different = {**corrected, "amount": archived["amount"] * 2}
    assert audit.screen_uvek_supplier(*args, foreground={**owner, "exchanges": [different]}, exchange=different) == (
        audit.OUTSIDE_FOREGROUND_SCOPE,
        rule_id,
    )


def test_nickel_mill_tailings_partition_land_and_groundwater_once():
    from scripts.review_clic_landfill import reviewed_landfill_recipes

    key = "clic-nickel-mill-tailings"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == reviewed_landfill_recipes()[key]
    rows = recipe["inputs"]
    assert len(rows) == 77 and all(e["type"] == "biosphere" and e["amount"] > 0 for e in rows)
    land = {e["name"]: e["amount"] for e in rows if e["categories"] == ["natural resource", "land"]}
    assert land["Transformation, to dump site"] == land["Transformation, from unknown"]
    assert land["Occupation, dump site"] == pytest.approx(130 * land["Transformation, to dump site"], rel=0.0001)
    early, later = (
        {e["name"]: e["amount"] for e in rows if e["categories"] == ["water", c]}
        for c in ("ground-", "ground-, long-term")
    )
    assert len(early) == 37 and early.keys() == later.keys()
    for name, dry_ppm, released in (
        ("Nickel II", 5600, 0.392),
        ("Copper ion", 1600, 0.201),
        ("Iron ion", 370000, 0.0573),
        ("Sulfate", 190000, 96.06 / 32.06),
        ("Phosphate", 170, 94.97 / 30.974),
    ):
        assert early[name] + later[name] == pytest.approx(0.7 * dry_ppm * 1e-6 * released, rel=0.003)


@pytest.mark.parametrize(
    "rid,code,mass",
    [
        ("bp-d6fb992ceeea7782", "c098e59117495aaaa1ec0bd3fb82829a", -1.833333333333333),
        ("bp-1a7bdb91f5c42bbc", "rawclic-reviewed-0410", -1.83333333333333),
    ],
)
def test_nickel_mill_tailings_keep_each_reviewed_quantity_and_exclude_matte_doses(rid, code, mass):
    decision = audit.load_uvek_quality_review()["decisions"][rid]
    assert decision["confidence"] == "medium"
    (entry,) = [a for a in audit.reviewed_recipe_alternatives(decision) if a["foregrounds"][0]["code"] == code]
    assert entry["recipe_id"] == "clic-nickel-mill-tailings"
    (owner,) = entry["foregrounds"]
    assert owner["code"] == code
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    supplier = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    waste = {**supplier, "type": "technosphere", **entry["exchange_match"]}
    assert waste["amount"] == mass
    production = {**identity, "type": "production", "amount": 1}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def run(activity_code, *inputs):
        document = audit.document([{**identity, "code": activity_code, "exchanges": [production, *inputs]}], context)
        return audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)

    conditions = entry["required_inputs"]
    (alias,) = entry["runtime_foreground_codes"]
    for activity_code in (code, alias):
        result = run(activity_code, waste, *conditions)
        assert result.succeeded, result.report.to_json()
        ds, *helpers = result.value.data
        (plant,) = [h for h in helpers if h["brightpath_conversion"]["recipe_id"] == entry["recipe_id"]]
        linked = ds["exchanges"][1]
        assert linked["input"][1] == plant["code"]
        assert linked["amount"] == -mass and linked["unit"] == "kilogram"
    for invalid in (
        run("other", waste, *conditions),
        run(code, waste),
        run(code, waste, waste, *conditions),
        run(code, {**waste, "amount": -6.25}, *conditions),
        run(code, {**waste, "amount": -mass}, *conditions),
        run(code, {**waste, "formula": "other"}, *conditions),
    ):
        assert not invalid.succeeded and not invalid.report.changes


@pytest.mark.parametrize(
    "number,credit_index,waste_index,mass,air,soil",
    [(3881, 27, 29, 6.25, 0.00190625, None), (4735, 41, 39, 6.234375, 0.001901484375, 0.779296875)],
)
def test_nickel_matte_keeps_impoundment_and_signed_credit_separate(number, credit_index, waste_index, mass, air, soil):
    from brightpath.core.policies import MigrationPolicy

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    notes = {
        link["exchange_index"]: (note, link)
        for note in proof["reviewed_supplier_intent_notes"]
        for link in note["links"]
        if link["consumer_id"] == number
    }
    decisions = audit.load_uvek_quality_review()["decisions"]
    acid_id, waste_id = "bp-7532c17fac15ff33", "bp-d6fb992ceeea7782"
    owner = notes[credit_index][1]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    aliases = notes[credit_index][1]["runtime_code_aliases"]
    assert "possible duplicate" in notes[credit_index][0]["basis"]
    # Other foreground-scoped purchases must still work when the archived
    # workbook code is replaced by the published activity code.
    shared = {"bp-5df95a4dc7805fe3", "bp-7546b19438a70c79", "bp-b5637b022f813882", "bp-bdd23386b11f2233"}
    others = {"bp-48df3f130afafd5c", "bp-a3c515458cd0a130"} if number == 3881 else {"bp-42413d0c0ab90f1f"}
    for rule_id in shared | others:
        scope = decisions[rule_id]["foregrounds"]
        for code in (owner["code"], *aliases):
            assert {"code": code, "identity": owner["identity"]} in scope
    assert "overlap" in notes[waste_index][0]["basis"]

    def selected(rid, index):
        note, link = notes[index]
        assert link["runtime_owner"] == owner and link["runtime_code_aliases"] == aliases
        decision = decisions[rid]
        assert decision["confidence"] == "medium"
        (scope,) = [
            a for a in audit.reviewed_recipe_alternatives(decision) if a["foregrounds"][0]["code"] == owner["code"]
        ]
        assert scope["exchange_match"] == {"amount": link["archived_amount"], "comment": link["archived_comment"]}
        supplier = dict(zip(audit.FIELDS, note["archived_identity"], strict=True))
        demand = {**supplier, "type": "technosphere", "database": link["archived_database"], **scope["exchange_match"]}
        return demand, scope["required_inputs"]

    credit, vents = selected(acid_id, credit_index)
    waste, (slag,) = selected(waste_id, waste_index)
    assert credit["amount"] == -0.78125 and waste["amount"] == -mass
    assert slag["name"] == "market for nickel smelter slag"
    assert slag["amount"] == (-0.0375 if number == 3881 else -0.03740625)
    assert [(e["categories"], e["amount"]) for e in vents] == [(["air"], air)] + (
        [(["soil", "agricultural"], soil)] if soil else []
    )
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def execute(code, rows, policy):
        data = [{**identity, "code": code, "exchanges": [production, *rows]}]
        doc = audit.document(deepcopy(data), context)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, policy)
        assert doc.data == data
        if not result.succeeded:
            assert result.value is doc and not result.report.changes
        return result

    for code in (owner["code"], *aliases):
        rows = [slag, waste, credit, *vents]
        result = execute(code, rows, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        parent, *helpers = result.value.data
        by_id = {h["brightpath_conversion"]["recipe_id"]: h["code"] for h in helpers}
        _, landfill, tailings, avoided, *emissions = parent["exchanges"]
        assert landfill["amount"] == -slag["amount"]
        assert tailings["amount"] == mass and tailings["input"][1] == by_id["clic-nickel-mill-tailings"]
        assert avoided["amount"] == -0.78125 and avoided["input"][1] == by_id["clic-delivered-european-sulfuric-acid"]
        assert all(e["name"] == "Sulfuric acid" and e["type"] == "biosphere" for e in emissions)
        assert [e["amount"] for e in emissions] == [e["amount"] for e in vents]
        repeated = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
        assert repeated.succeeded and repeated.value.data == result.value.data
        for i, row in enumerate(rows):
            rid = waste_id if i < 2 else acid_id
            for variant in ([*rows, row], [*rows[:i], {**row, "amount": row["amount"] * 2}, *rows[i + 1 :]]):
                rejected = execute(code, variant, MigrationPolicy.permissive())
                assert not rejected.succeeded and any(
                    issue.details.get("rule_id") == rid for issue in rejected.report.issues
                )
        for variant in [rows[1:], rows[:-1], [slag, waste, {**credit, "comment": None}, *vents]]:
            assert not execute(code, variant, MigrationPolicy.permissive()).succeeded
    assert not execute("wrong owner", rows, MigrationPolicy.permissive()).succeeded


def test_booysendal_concentrate_only_replaces_the_two_archived_nickel_credits():
    from scripts.review_clic_supplier_endpoints import _booysendal_concentrate

    key = "clic-booysendal-pgm-concentrate"
    recipe = audit.load_uvek_technosphere_resource()["recipes"][key]
    assert recipe == _booysendal_concentrate()["recipe"]
    rows = {e.get("name", e.get("recipe")): e["amount"] for e in recipe["inputs"]}
    assert len(rows) == len(recipe["inputs"]) and all(v > 0 for v in rows.values())
    assert not any(
        "smelt" in name.lower() or "refinery" in name.lower() or "tailings, off-site" in name for name in rows
    )
    # Ore balance and the independent North UG2 assay give consistent output.
    solids = 6_834_988 - 411_976 - 5_573_399 - 743_072
    output = 299_703 * 31.1034768 / ((88.54 + 86.94) / 2)
    assert output == pytest.approx(solids, rel=0.004)
    assert rows["Platinum"] * 0.867 * output == pytest.approx(299_703 * 31.1034768 / 1e6)
    grid = rows["Electricity, medium voltage, at grid"]
    assert 2.7 < grid < 3.3
    factor = rows["Electricity, production mix photovoltaic, at plant"] / 1793
    assert 0.85 < factor * output < 0.90
    site = rows["Occupation, dump site"] + rows["Occupation, mineral extraction site"]
    assert site == pytest.approx(804 * 10 * factor)
    assert rows["Water, river"] + rows["Water, well, in ground"] == pytest.approx((1278 + 129) * factor)
    assert rows["Water"] == pytest.approx(2232 * 281 / 4602 * factor)
    assert rows["Sulfate"] == pytest.approx(0.45 * rows["Water"])
    fuel = rows["Diesel, burned in building machine, average"]
    assert rows["Lubricating oil, at plant"] + 0.000514 * fuel == pytest.approx(9174 * 0.874 * factor)
    assert rows["clic-hazardous-mineral-landfill"] == pytest.approx(944 * factor)

    review = audit.load_uvek_quality_review()["decisions"]["bp-9ec925b0abf8b87b"]
    assert review["alternatives_only"] and review["confidence"] == "medium"
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    supplier = dict(zip(audit.FIELDS, review["witnesses"]["source"]["identity"], strict=True))
    for entry, mass, row in zip(review["recipe_alternative"], (-0.032, -0.0008), (182, 429), strict=True):
        (owner,) = entry["foregrounds"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        production = {**identity, "type": "production", "amount": 1}
        credit = {**supplier, "type": "technosphere", **entry["exchange_match"]}
        assert credit["amount"] == mass and credit["comment"].startswith(f"Source 0.Ni!A{row};")
        energy = entry["required_inputs"]

        def convert(code, *inputs):
            dataset = {**identity, "code": code, "exchanges": [production, *inputs]}
            document = audit.document([dataset], source)
            return audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)

        (alias,) = entry["runtime_foreground_codes"]
        for code in (owner["code"], alias):
            result = convert(code, credit, *energy)
            assert result.succeeded, result.report.to_json()
            foreground, *helpers = result.value.data
            (helper,) = [h for h in helpers if h["brightpath_conversion"]["recipe_id"] == key]
            link = foreground["exchanges"][1]
            assert link["input"][1] == helper["code"] and link["amount"] == mass
            assert (link["location"], link["unit"]) == ("ZA", "kilogram")
        for rejected in (
            convert("other", credit, *energy),
            convert(alias, {**credit, "amount": -mass}, *energy),
            convert(alias, {**credit, "comment": "other credit"}, *energy),
            convert(alias, credit),
            convert(alias, credit, credit, *energy),
        ):
            assert not rejected.succeeded and not rejected.report.changes


def test_spodumene_ore_completes_the_mine_and_mill_only_with_the_original_energy_and_reagents():
    from scripts.review_clic_supplier_endpoints import reviewed_spodumene_ore

    decision = audit.load_uvek_quality_review()["decisions"]["bp-4b0b346190c860be"]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    (entry,) = decision["recipe_alternative"]
    (scope,) = entry["foregrounds"]
    (alias,) = entry["runtime_foreground_codes"]
    ore = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    ore.update(type="technosphere", **entry["exchange_match"])
    reagents, fuel = entry["required_inputs"]
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (water,) = [
        link["archived_biosphere_exchange"]
        for review in proof["foreground_quantity_corrections"]
        for link in review["links"]
        if link["consumer_id"] == 3870
    ]
    identity = dict(zip(audit.FIELDS, scope["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)

    def convert(*purchases, code=alias):
        data = {**identity, "code": code, "exchanges": [production, ore, *purchases, water]}
        doc = audit.document([data], source)
        return audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)

    result = convert(reagents, fuel)
    assert result.succeeded, result.report.to_json()
    foreground, *helpers = result.value.data
    assert [e["amount"] for e in foreground["exchanges"]] == [1, 4.5, 0.015, 4.5, 0.003]
    assert water["amount"] == 3e-6
    (mine,) = [ds for ds in helpers if ds["code"] == foreground["exchanges"][1]["input"][1]]
    assert mine["brightpath_conversion"]["recipe_id"] == "clic-spodumene-ore-complement"
    rows = {e.get("name", e.get("recipe")): e["amount"] for e in reviewed_spodumene_ore()["inputs"]}
    assert rows["Spodumene"] + rows["Gangue"] == pytest.approx(1)
    assert 4.5 * rows["Basalt"] == 27
    assert 0.06 / (4.5 * rows["Spodumene"] * 0.0803) == pytest.approx(0.655, abs=0.001)
    assert not any(name.startswith(("Water,", "Diesel,", "Electricity,", "Sodium carbonate")) for name in rows)
    for blocked in (
        convert(fuel),
        convert(reagents),
        convert(reagents, {**fuel, "amount": 1}),
        convert(reagents, fuel, code="unreviewed"),
    ):
        assert not blocked.succeeded and not blocked.report.changes
        assert any(i.code == "migration.uvek_supplier_quality_blocked" for i in blocked.report.issues)


def test_genesis_hydro_recovery_uses_the_allocated_service_only_after_separation():
    from brightpath.background.uvek_quality import _valid_required_inputs
    from scripts.review_clic_supplier_endpoints import reviewed_genesis_lithium_recovery

    decision = audit.load_uvek_quality_review()["decisions"]["bp-6bb55b247c77916b"]
    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    supplier = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    provider = audit.PackageCatalogProvider()
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    packs = {
        "clic-acbdfbeba98042f9b515bee8ae7c7a77": 20 / 3,
        "clic-39e54019c138400baf36afc169348d12": 304 / 45,
        "clic-75c46533c60b48358c9a7dade84558ba": 80 / 9,
        "clic-f22220bb45d84cc8b0bed62124b9d67b": 8.79999928526184,
    }
    for entry in decision["recipe_alternative"]:
        (owner,) = entry["foregrounds"]
        (alias,) = entry["runtime_foreground_codes"]
        count = packs.pop(alias)
        wet = {**supplier, "type": "technosphere", **entry["exchange_match"]}
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        supply = {**identity, "type": "production", "amount": 1}
        lithium_air = "2050" in identity["name"]
        chemistry = "air" if lithium_air else "sulfur"
        key = f"clic-genesis-lithium-{chemistry}-recovery"
        recipe = reviewed_genesis_lithium_recovery(lithium_air=lithium_air)
        assert recipe == audit.load_uvek_technosphere_resource()["recipes"][key]
        service, freight, paper, plastic, *residue, power, heat = recipe["inputs"]
        assert [e["amount"] for e in (service, freight, paper, plastic)] == [1, -0.5, -0.065, -0.065]
        assert [e["amount"] for e in residue] == ([-0.202] if lithium_air else [])
        assert power["amount"] == pytest.approx(-55.283 / 2266.63 if lithium_air else -71.986 / 2492.84)
        assert 0.504 + heat["amount"] == pytest.approx(3.6 * (0.14 + power["amount"]))
        electricity, smelter, slag, *thermal = entry["required_inputs"]
        if lithium_air:
            assert not thermal
            assert electricity["amount"] == pytest.approx(74.733 * count)
            assert smelter["amount"] == pytest.approx(972.65 * count)
            assert slag["amount"] == pytest.approx(-(608.1695 + 287.70987) * count)
        else:
            oxygen, sulfur = thermal
            assert oxygen["amount"] == pytest.approx(1565.72 * count)
            assert sulfur["amount"] == pytest.approx(778.46 * count)
            assert electricity["amount"] == pytest.approx(210.152 * count)
            extra = 181.01806438 if "gas turbine" in identity["name"] else 0
            assert smelter["amount"] == pytest.approx(1027.4 * count + extra)
            assert slag["amount"] == pytest.approx(-390.00104 * count)
        assert not _valid_required_inputs([{**electricity, "amount": -1}])
        assert not _valid_required_inputs([{**slag, "amount": 0}])
        assert not _valid_required_inputs([heat])

        def convert(code, *companions):
            ds = {**identity, "code": code, "exchanges": [supply, wet, *companions]}
            return audit.execute_background_migration(
                audit.document([ds], context), audit.TARGET, provider, audit.POLICY
            )

        for code in (owner["code"], alias):
            result = convert(code, slag, electricity, smelter, *thermal)
            assert result.succeeded, result.report.to_json()
            foreground, *helpers = result.value.data
            (helper,) = [ds for ds in helpers if ds["brightpath_conversion"]["recipe_id"] == key]
            (use,) = [e for e in foreground["exchanges"] if audit._identity(e) == audit._identity(helper)]
            allocated = (1293.98 if lithium_air else 1465.44) * 6.75 * 198 / (6.75 * 198 + 26.517 * 340)
            assert use["amount"] == -wet["amount"] == pytest.approx(count * allocated)
            if thermal:
                (release,) = [e for e in foreground["exchanges"] if e["name"] == "Sulfur dioxide"]
                assert release["amount"] == sulfur["amount"]
        if thermal:
            assert not convert(alias, electricity, smelter, slag, oxygen).succeeded
        for companions in (
            (electricity, smelter),
            (electricity, slag, slag, smelter),
            (electricity, smelter, {**slag, "amount": -slag["amount"]}),
            (electricity, {**smelter, "formula": "metal"}, slag),
            ({**electricity, "amount": 2}, smelter, slag),
        ):
            failed = convert(alias, *companions, *thermal)
            assert not failed.succeeded and not failed.report.changes
    assert not packs


def test_pidgeon_fuel_is_one_complete_production_weighted_mix():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers
    from scripts.review_clic_supplier_endpoints import reviewed_pidgeon_fuel

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    fuel = {
        link["exchange_index"]: {**review, **link}
        for review in proof["background_supplier_combinations"]
        for link in review["links"]
        if link["consumer_id"] == 4675
    }
    assert set(fuel) == {1, 2, 3, 4, 9, 10, 11, 12, 14, 15, 16, 17}
    owner = fuel[1]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.BiosphereProfile("ecoinvent", "3.10"))

    def demand(row):
        return {
            **dict(zip(audit.FIELDS, row["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": row["archived_amount"],
            "comment": row["archived_comment"],
            "database": row["archived_database"],
        }

    supply = {**identity, "type": "production", "amount": 1}
    others = iter(fuel[1]["remaining_inputs"])
    inputs = [demand(fuel[i] if i in fuel else next(others)) for i in range(1, 21)]
    raw = {**identity, "code": owner["code"], "exchanges": [supply, *inputs]}
    original = deepcopy(raw)
    prepared = deepcopy(raw)
    assert not reviewed_clic_exchange_blockers([raw], source)
    assert len(prepare_clic_foregrounds([prepared], source)) == 12
    assert not prepare_clic_foregrounds([prepared], source)
    ref, mix, *rest = prepared["exchanges"]
    assert ref == supply and rest == [e for i, e in enumerate(inputs, 1) if i not in fuel]
    # Independent check against the IMA Table 4 totals less the four electricity inputs.
    power = sum(e["amount"] for e in rest if e["unit"] == "kilowatt hour")
    assert power == pytest.approx(1.23)
    gross = (62_500 * 82.912 + 619_700 * 112.326 + 211_300 * 76.518 + 75_000 * 79.161) / 968_500
    assert mix["amount"] == pytest.approx(gross - 3.6 * power, rel=0.0003)
    for i, change in (
        (0, {"amount": 2}),
        (3, {"formula": "fuel"}),
        (4, {"amount": 40}),
        (5, {"amount": 0.4}),
        (9, {"comment": "other plant"}),
        (17, {"uncertainty type": 2}),
    ):
        modified = deepcopy(raw)
        modified["exchanges"][i].update(change)
        assert reviewed_clic_exchange_blockers([modified], source)
        assert not prepare_clic_foregrounds([modified], source)
    for rows in (
        inputs[1:],
        inputs + [inputs[1]],
        inputs + [{"type": "biosphere", "name": "Carbon dioxide, fossil", "amount": 2}],
    ):
        modified = {**raw, "exchanges": [supply, *rows]}
        assert reviewed_clic_exchange_blockers([modified], source)
        assert not prepare_clic_foregrounds([modified], source)
    assert not prepare_clic_foregrounds([{**raw, "code": "another-plant"}], source)

    provider = audit.PackageCatalogProvider()
    for code, purchases in ((owner["code"], inputs), (fuel[1]["runtime_code_aliases"][0], inputs[::-1])):
        document = audit.document([{**raw, "code": code, "exchanges": [supply, *purchases]}], context)
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        converted, *helpers = result.value.data
        (helper,) = [h for h in helpers if h["brightpath_conversion"]["recipe_id"] == "clic-pidgeon-thermal-energy"]
        (use,) = [e for e in converted["exchanges"] if audit._identity(e) == audit._identity(helper)]
        assert use["amount"] == mix["amount"] and len(converted["exchanges"]) == 10
        assert sum(e["amount"] for e in converted["exchanges"] if e["unit"] == "kilowatt hour") == pytest.approx(power)
    assert raw == original
    recipe = reviewed_pidgeon_fuel()
    assert recipe == audit.load_uvek_technosphere_resource()["recipes"]["clic-pidgeon-thermal-energy"]
    demand_by_name = {e["name"]: e["amount"] * mix["amount"] for e in recipe["inputs"]}
    oven = demand_by_name["Coke oven gas, at plant"]
    assert oven == pytest.approx(74.07614)
    assert demand_by_name["Hard coal mix, at regional storage"] == pytest.approx(-0.04726 * oven)
    assert demand_by_name["Hard coal supply mix"] - 0.04726 * oven == pytest.approx(0.9841592)
    assert demand_by_name["Transport, freight, rail"] == pytest.approx(-0.0024384 * oven)
    assert sum(q for name, q in demand_by_name.items() if name.startswith("Electricity,")) == pytest.approx(0)
    assert demand_by_name["Carbon dioxide, fossil"] == pytest.approx(11.52372)


def test_corn_ethanol_capture_requires_both_sides_of_the_fermentation_balance():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds
    from brightpath.background.uvek_quality import _valid_recipe_alternative
    from scripts.review_clic_supplier_endpoints import reviewed_ammonia_liquid_co2

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    changes = {
        link["exchange_index"]: (review, link)
        for review in proof["foreground_quantity_corrections"]
        for link in review["links"]
        if link["consumer_id"] == 1546
    }
    assert set(changes) == {9, 13}
    review, link = changes[13]
    decision = deepcopy(audit.load_uvek_quality_review()["decisions"]["bp-4d2d56eb915f5068"])
    (entry,) = decision["recipe_alternative"]
    corn, power, outlet = entry["required_inputs"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.8", "cutoff")
    credit = dict(zip(audit.FIELDS, review["archived_identity"], strict=True))
    credit.update(type="technosphere", amount=-2.886603676972371, comment="Co-production of CO2")
    vent = changes[9][1]["archived_biosphere_exchange"]
    supply = {**identity, "type": "production", "amount": 1}
    provider = audit.PackageCatalogProvider()
    doc_context = audit.BackgroundContext(source, audit.BiosphereProfile("ecoinvent", "3.8"))
    raw = {**identity, "code": owner["code"], "exchanges": [supply, corn, power, vent, credit]}
    original = deepcopy(raw)
    gross = 2.85 / (3.785 * 0.789)
    prepared = deepcopy(raw)
    assert len(prepare_clic_foregrounds([prepared], source)) == 2
    assert prepare_clic_foregrounds([prepared], source) == ()
    for single in (credit, vent):
        incomplete = {**raw, "exchanges": [supply, corn, power, single]}
        assert prepare_clic_foregrounds([deepcopy(incomplete)], source) == ()
    reordered = {**raw, "exchanges": [supply, corn, credit, power, vent]}
    assert len(prepare_clic_foregrounds([reordered], source)) == 2
    assert reordered["exchanges"][4] == outlet
    assert prepared["exchanges"][3] == outlet
    assert outlet["amount"] == pytest.approx(gross * 0.025)
    assert prepared["exchanges"][4]["amount"] == pytest.approx(-gross * 0.975)
    assert power["amount"] == 0.3982374747114524

    def convert(dataset):
        doc = audit.document([dataset], doc_context)
        return audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY, {audit._identity(corn)})

    for code in (owner["code"], *link["runtime_code_aliases"]):
        result = convert({**raw, "code": code})
        assert result.succeeded, result.report.to_json()
        foreground, *helpers = result.value.data
        (helper,) = [ds for ds in helpers if ds["code"] == foreground["exchanges"][4]["input"][1]]
        assert helper["brightpath_conversion"]["recipe_id"] == "clic-ammonia-liquid-co2"
        assert [e["amount"] for e in foreground["exchanges"][-2:]] == pytest.approx([gross * 0.025, -gross * 0.975])
    assert raw == original
    for exchanges in (
        [supply, corn, power, credit],
        [supply, corn, power, vent, vent, credit],
        [supply, corn, power, {**outlet, "categories": ["water"]}, credit],
        [supply, corn, {**power, "amount": 1}, vent, credit],
        [supply, corn, power, vent, {**credit, "amount": -credit["amount"]}],
    ):
        result = convert({**raw, "exchanges": exchanges})
        assert not result.succeeded and not result.report.changes
    rows = reviewed_ammonia_liquid_co2()["inputs"]
    (grid,) = [e for e in rows if e["unit"] == "kilowatt hour"]
    assert grid["location"] == "US" and grid["amount"] == pytest.approx(13150 / 90000)
    assert all("storage" not in e["name"].lower() for e in rows)
    outlet["categories"] = []
    assert not _valid_recipe_alternative(decision)


def test_pangang_concentrate_retains_joint_smelting_only_for_the_two_reviewed_purchases():
    from scripts.review_clic_supplier_endpoints import reviewed_pangang_concentrate

    rule = audit.load_uvek_quality_review()["decisions"]["bp-7cfe93d003ef2d8e"]
    assert rule["alternatives_only"] and rule["confidence"] == "medium"
    supplier = dict(zip(audit.FIELDS, rule["witnesses"]["source"]["identity"], strict=True))
    assert supplier["reference product"] == "iron ore concentrate"
    provider = audit.PackageCatalogProvider()
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.9", "cutoff"), audit.OUTPUT_BIOSPHERE)
    amounts = {"pellet": 0.9847, "sinter": 0.7066}
    for entry in rule["recipe_alternative"]:
        (scope,) = entry["foregrounds"]
        (alias,) = entry["runtime_foreground_codes"]
        owner = dict(zip(audit.FIELDS, scope["identity"], strict=True))
        stage = owner["reference product"].split()[-1]
        amount = amounts.pop(stage)
        purchase = {**supplier, "type": "technosphere", "amount": amount}
        production = {**owner, "type": "production", "amount": 1}
        activity = {**owner, "code": alias, "exchanges": [production, purchase]}
        result = audit.execute_background_migration(
            audit.document([activity], context), audit.TARGET, provider, audit.POLICY
        )
        assert result.succeeded, result.report.to_json()
        foreground, *helpers = result.value.data
        _, demand = foreground["exchanges"]
        (concentrate,) = [item for item in helpers if item["code"] == demand["input"][1]]
        assert demand["amount"] == amount
        assert concentrate["brightpath_conversion"]["recipe_id"] == "clic-pangang-iron-concentrate"
        other = {**purchase, "amount": 0.7066 if stage == "pellet" else 0.9847}
        wrong = {**activity, "exchanges": [production, other]}
        document = audit.document([wrong], context)
        blocked = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert not blocked.succeeded and blocked.value is document and not blocked.report.changes
        assert any(i.code == "migration.uvek_supplier_quality_blocked" for i in blocked.report.issues)
    assert not amounts
    inputs = {i.get("recipe", i.get("name")): i["amount"] for i in reviewed_pangang_concentrate()["inputs"]}
    share = inputs["Iron"] / (23.32 * 0.318)
    assert share == pytest.approx(0.048584602)
    assert inputs["Transport, freight, lorry, fleet average"] == pytest.approx(0.08 * share)
    assert inputs["Electricity, high voltage, at grid"] == pytest.approx(899_271_100 / 600_000_000 * share)
    assert inputs["clic-araxa-furnace-graphite-electrode"] == pytest.approx(4950 / 600_000 * share)
    assert inputs["Carbon dioxide, fossil"] == pytest.approx((188_892 + 18_131.85) / 600_000 * share)
    assert inputs["Occupation, dump site"] == pytest.approx(50 * inputs["Transformation, to dump site"])


def test_pangang_coal_approval_keeps_the_sinter_and_blast_furnace_purchases_separate():
    rule_id = "bp-0d8a6f1f99941aa5"
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    resource = audit.load_uvek_technosphere_resource()
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    scopes = {
        entry["exchange_match"]["amount"]: entry
        for entry in audit.reviewed_native_alternatives(decision)
        if entry["foregrounds"][0]["code"] == "rawclic-reviewed-0686"
    }
    assert set(scopes) == {0.0131015521610226, 0.030437949465002}
    sinter_scope = scopes[0.0131015521610226]
    furnace_scope = scopes[0.030437949465002]
    (approved,) = sinter_scope["foregrounds"]
    assert furnace_scope["foregrounds"] == [approved]
    coal = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere"}
    sinter_coal = {**coal, **sinter_scope["exchange_match"]}
    furnace_coal = {**coal, **furnace_scope["exchange_match"]}
    assert "row 30." in sinter_coal["comment"] and "row 39." in furnace_coal["comment"]
    owner = {
        **dict(zip(audit.FIELDS, approved["identity"], strict=True)),
        "code": approved["code"],
        "exchanges": [sinter_coal, furnace_coal],
    }
    for purchase in owner["exchanges"]:
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=purchase
        ) == ("keep", rule_id)
    wrong_stage = {**furnace_coal, "comment": sinter_coal["comment"]}
    assert audit.screen_uvek_supplier(
        resource, candidates, decisions, set(), foreground={**owner, "exchanges": [wrong_stage]}, exchange=wrong_stage
    ) == ("outside_foreground_scope", rule_id)


def test_vanadium_ironmaking_keeps_the_signed_coke_heat_credit():
    rule_id = "bp-8c61b912c6a8bfc0"
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    (scope,) = audit.reviewed_native_alternatives(decision)
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    credit = {**source, "type": "technosphere", "amount": -4.6225}
    production = {**identity, "type": "production", "amount": 1}
    dataset = {**identity, "code": owner["code"], "exchanges": [production, credit]}
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    document = audit.document([dataset], context)
    result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, [issue.code for issue in result.report.issues]
    converted = result.value.data[0]["exchanges"][1]
    assert converted["name"] == "Heat, hard coal coke, at stove 5-15kW"
    assert converted["amount"] == -4.6225

    purchase = {**credit, "amount": 4.6225}
    outside = audit.document([{**dataset, "exchanges": [production, purchase]}], context)
    blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is outside


def test_shandong_softened_water_reuses_the_exact_water_service_only_for_reviewed_doses():
    rule_id = "bp-a09df15b743513da"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    scopes = [
        entry
        for entry in audit.reviewed_native_alternatives(decision)
        if entry["foregrounds"][0]["identity"][2] == "CN-SD"
    ]
    assert {entry["exchange_match"]["amount"] for entry in scopes} == {0.0004461538461538461, 0.1967213114754098}
    for scope in scopes:
        (reviewed_owner,) = scope["foregrounds"]
        assert scope["target_witness"]["identity"][0] == "Water, completely softened, at plant"
        demand = {**dict(zip(audit.FIELDS, source, strict=True)), **scope["exchange_match"], "type": "technosphere"}
        owner = {
            **dict(zip(audit.FIELDS, reviewed_owner["identity"], strict=True)),
            "code": reviewed_owner["code"],
            "exchanges": [demand],
        }
        args = resource, candidates, decisions, set()
        assert audit.screen_uvek_supplier(*args, foreground=owner, exchange=demand) == ("keep", rule_id)
        assert audit.screen_uvek_supplier(*args, foreground=owner, exchange={**demand, "amount": 2}) == (
            "outside_foreground_scope",
            rule_id,
        )


def test_perovskite_diborane_uses_the_active_mass_only_for_the_reviewed_exchange():
    rule_id = "bp-d928e74cf4a70310"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    (scope,) = audit.reviewed_native_alternatives(decision)
    (code,) = scope["runtime_foreground_codes"]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = tuple(decision["witnesses"]["source"]["identity"])
    raw = {
        **dict(zip(audit.FIELDS, source, strict=True)),
        "amount": 1.8380375688383394e-05,
        "comment": "1.21g/liter",
        "type": "technosphere",
    }
    production = {**identity, "amount": 1, "type": "production"}
    dataset = {**identity, "code": code, "exchanges": [production, raw]}
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    doc = audit.document([dataset], context)
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    converted = result.value.data[0]["exchanges"][1]
    assert audit._identity(converted) == tuple(decision["witnesses"]["target"]["identity"])
    assert converted["amount"] == pytest.approx(raw["amount"] * 0.01, rel=1e-12)
    assert doc.data[0]["exchanges"][1]["amount"] == raw["amount"]
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    args = resource, candidates, decisions, set()
    assert audit.screen_uvek_supplier(*args, foreground=dataset, exchange=raw) == ("outside_foreground_scope", rule_id)
    unreviewed = audit.document([{**dataset, "code": "unreviewed"}], context)
    blocked = audit.execute_background_migration(unreviewed, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is unreviewed


def test_perovskite_pecvd_hydrogen_approval_uses_the_reviewed_gas_doses():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    rule_id = "bp-cf83bb724223e5b7"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    (scope,) = [
        entry
        for entry in audit.reviewed_native_alternatives(decision)
        if entry["foregrounds"][0]["code"] == "0aca51ed1c95d8cfd50ff983bf96f000"
        and entry["exchange_match"]["comment"] == "0.08988 kg/m3"
    ]
    (reviewed_owner,) = scope["foregrounds"]
    gas = {**dict(zip(audit.FIELDS, source, strict=True)), **scope["exchange_match"], "type": "technosphere"}
    assert gas["amount"] == 7.95093770152251e-07 and gas["comment"] == "0.08988 kg/m3"
    assert scope["target_witness"]["identity"][0] == "Hydrogen, cracking, APME, at plant"
    workbook_gas = {**gas, "amount": 1.3166496634337839e-06, "comment": "Hydrogen, liquid not available at EI3.10"}
    density_proxy = {**gas, "amount": 0.010540941429458568, "comment": "0.07078 kg/liter"}
    owner = {
        **dict(zip(audit.FIELDS, reviewed_owner["identity"], strict=True)),
        "code": reviewed_owner["code"],
        "exchanges": [gas, workbook_gas, density_proxy],
    }
    args = resource, candidates, decisions, set()
    assert audit.screen_uvek_supplier(*args, foreground=owner, exchange=gas) == ("keep", rule_id)
    assert audit.screen_uvek_supplier(*args, foreground=owner, exchange=workbook_gas) == ("keep", rule_id)
    assert audit.screen_uvek_supplier(*args, foreground=owner, exchange=density_proxy) == (
        "outside_foreground_scope",
        rule_id,
    )
    (change,) = prepare_clic_foregrounds([owner], audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"))
    assert change.details["consumer_publication"] == 4288
    original_gas, original_workbook_gas, corrected = owner["exchanges"]
    assert original_gas == gas and original_workbook_gas == workbook_gas
    assert corrected["amount"] == pytest.approx(1.3385417005930153e-05)
    assert audit.screen_uvek_supplier(*args, foreground=owner, exchange=corrected) == ("keep", rule_id)
    different_amount = {**workbook_gas, "amount": workbook_gas["amount"] * 2}
    assert audit.screen_uvek_supplier(*args, foreground=owner, exchange=different_amount) == (
        "outside_foreground_scope",
        rule_id,
    )


def test_display_glass_restores_barium_and_dry_sodium_carbonate():
    decisions = audit.load_uvek_quality_review()["decisions"]
    barium = decisions["bp-bf25b1ee28b51441"]
    sodium = decisions["bp-bdd23386b11f2233"]
    (barium_scope,) = audit.reviewed_recipe_alternatives(barium)
    (owner,) = barium_scope["foregrounds"]
    (sodium_scope,) = [entry for entry in audit.reviewed_native_alternatives(sodium) if owner in entry["foregrounds"]]
    assert sodium_scope["foregrounds"] == [owner]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    purchases = [
        {
            **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
            **scope["exchange_match"],
            "type": "technosphere",
        }
        for decision, scope in ((barium, barium_scope), (sodium, sodium_scope))
    ]
    activity = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, *purchases],
    }
    profile = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    document = audit.document([activity], profile)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(document, audit.TARGET, provider, audit.MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    ba, na = converted["exchanges"][1:]
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-capacitor-barium-carbonate"
    assert tuple(ba["input"]) == (helper["database"], helper["code"])
    assert ba["amount"] == 0.052585
    assert na["name"] == "Soda, powder, at plant" and na["amount"] == 0.086668
    assert document.data == [activity]


def test_display_glass_restores_exact_oxide_purchases_without_helpers():
    decisions = audit.load_uvek_quality_review()["decisions"]
    entries = (
        ("bp-cc41565f947b6558", "Chromium oxide, flakes, at plant", "RER", 1.082e-05),
        ("bp-746b4e34afee8858", "Zirconium oxide, at plant", "AU", 0.0096298),
    )
    resource = audit.load_uvek_technosphere_resource()
    rules = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)
    purchases = []
    for rule_id, _, _, amount in entries:
        decision = decisions[rule_id]
        assert decision["confidence"] == "medium"
        identity = decision["witnesses"]["source"]["identity"]
        (scope,) = [
            choice
            for choice in audit.reviewed_native_alternatives(decision)
            if choice.get("exchange_match", {}).get("amount") == amount
        ]
        (owner,) = scope["foregrounds"]
        activity = dict(zip(audit.FIELDS, owner["identity"], strict=True), code=owner["code"])
        exchange = {
            **dict(zip(audit.FIELDS, identity, strict=True)),
            **scope["exchange_match"],
            "type": "technosphere",
        }
        assert audit.screen_uvek_supplier(
            resource,
            rules[tuple(identity)],
            decisions,
            set(),
            foreground=activity,
            exchange={**exchange, "amount": 2 * amount},
        ) == (audit.OUTSIDE_FOREGROUND_SCOPE, rule_id)
        purchases.append(exchange)
    activity["exchanges"] = [{**activity, "type": "production", "amount": 1}, *purchases]
    profile = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    document = audit.document([activity], profile)
    result = audit.execute_background_migration(
        document, audit.TARGET, audit.PackageCatalogProvider(), audit.MigrationPolicy.permissive()
    )
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(ex["name"], ex["location"], ex["amount"]) for ex in converted["exchanges"][1:]] == [
        (name, location, amount) for _, name, location, amount in entries
    ]
    assert document.data == [activity]


def test_display_glass_reuses_native_solvents_cullet_and_factory_at_recorded_amounts():
    decisions = audit.load_uvek_quality_review()["decisions"]
    rule_ids = (
        "bp-a008009b852d2901",
        "bp-6e3f61d03dd09ea6",
        "bp-bce58f1fed0f56b1",
        "bp-35868c077b69df9f",
        "bp-2d9efe8f54fd84e5",
        "bp-6ddc2da5f6b3acb3",
        "bp-8be1ae15c0ed8dc7",
        "bp-58981d0406fe685b",
    )
    purchases = []
    expected = []
    resource = audit.load_uvek_technosphere_resource()
    rules = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)
    for rule_id in rule_ids:
        decision = decisions[rule_id]
        source = decision["witnesses"]["source"]["identity"]
        (scope,) = [
            entry
            for entry in audit.reviewed_native_alternatives(decision)
            if entry["foregrounds"][0]["identity"][0] == "glass supply"
        ]
        (owner,) = scope["foregrounds"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        exchange = {
            **dict(zip(audit.FIELDS, source, strict=True)),
            **scope["exchange_match"],
            "type": "technosphere",
        }
        altered = {**exchange, "amount": 2 * exchange["amount"]}
        unrelated = {**identity, "code": owner["code"], "exchanges": [altered]}
        assert audit.screen_uvek_supplier(
            resource,
            rules[tuple(source)],
            decisions,
            set(),
            foreground=unrelated,
            exchange=altered,
        ) == (audit.OUTSIDE_FOREGROUND_SCOPE, rule_id)
        target = tuple(scope["target_witness"]["identity"])
        purchases.append(exchange)
        expected.append((target, abs(exchange["amount"])))
    assert expected[3][0][0] == "Glass production site"
    assert expected[5][0][0] == "Glass, from public collection, unsorted"
    assert expected[5][1] == 0.0087642
    activity = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "amount": 1, "type": "production"}, *purchases],
    }
    profile = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    document = audit.document([activity], profile)
    result = audit.execute_background_migration(
        document, audit.TARGET, audit.PackageCatalogProvider(), audit.MigrationPolicy.permissive()
    )
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [(audit._identity(ex), ex["amount"]) for ex in converted["exchanges"][1:]] == expected
    assert document.data == [activity]


@pytest.mark.parametrize("scope_index", [0, 1])
def test_zinc_coating_sludge_keeps_regional_treatment_and_freight_uncertainty(scope_index):
    import math

    from brightpath.core.policies import PolicyAction

    decisions = audit.load_uvek_quality_review()["decisions"]
    scopes = decisions["bp-121a07b9bf0b887a"]["foregrounds"]
    assert len(scopes) == 2
    assert decisions["bp-0c8337f4e655b1fc"]["foregrounds"] == scopes
    owner = scopes[scope_index]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    activity = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {
                "name": "market for sludge from steel rolling",
                "reference product": "sludge from steel rolling",
                "location": "GLO",
                "unit": "kilogram",
                "type": "technosphere",
                "amount": -9.06e-5,
            },
        ],
    }
    source = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.7", "cutoff"), audit.OUTPUT_BIOSPHERE)
    document = audit.document([activity], source)
    provider = audit.PackageCatalogProvider()
    policy = audit.MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = audit.execute_background_migration(document, audit.TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    foreground, *helpers = result.value.data
    assert {helper["location"] for helper in helpers} == {"CA", "RER", "RoW"}
    assert sum(exchange["amount"] for exchange in foreground["exchanges"][1:]) == pytest.approx(9.06e-5)
    assert all(exchange["amount"] > 0 for exchange in foreground["exchanges"][1:])
    for helper in helpers:
        _, treatment, *collection = helper["exchanges"]
        assert "20% water" in treatment["name"]
        assert treatment["amount"] == pytest.approx(1)
        assert len(collection) == (3 if helper["location"] == "RoW" else 1)
        for leg in collection:
            assert leg["unit"] == "ton kilometer"
            assert leg["uncertainty type"] == 2
            assert leg["negative"] is False
            assert leg["loc"] == pytest.approx(math.log(leg["amount"]))
            assert leg["scale"] ** 2 == pytest.approx(0.17)
    assert document.data == [activity]
    outside = document.replace(data=[{**activity, "code": "different-owner"}])
    blocked = audit.execute_background_migration(outside, audit.TARGET, provider, audit.MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is outside


def test_zinc_coating_soda_ash_keeps_the_published_mass_and_uncertainty():
    from brightpath.core.policies import PolicyAction

    decisions = audit.load_uvek_quality_review()["decisions"]
    (scope,) = [
        entry
        for entry in audit.reviewed_native_alternatives(decisions["bp-b5f918f3f46c2bf1"])
        if entry["foregrounds"][0]["identity"][0] == "zinc coating for hydrogen pipeline"
    ]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    salt = "soda ash, light, crystalline, heptahydrate"
    activity = {
        **identity,
        "code": owner["code"],
        "exchanges": [
            {**identity, "type": "production", "amount": 1},
            {
                "name": f"market for {salt}",
                "reference product": salt,
                "location": "GLO",
                "unit": "kilogram",
                "type": "technosphere",
                "amount": 1,
                "uncertainty type": 2,
                "loc": 0,
                "scale": 0.47,
            },
        ],
    }
    profile = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.7", "cutoff"), audit.OUTPUT_BIOSPHERE)
    document = audit.document([activity], profile)
    provider = audit.PackageCatalogProvider()
    policy = audit.MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    result = audit.execute_background_migration(document, audit.TARGET, provider, policy)
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    purchases = converted["exchanges"][1:]
    assert len(purchases) == 2
    assert sum(ex["amount"] for ex in purchases) == pytest.approx(1)
    assert {audit._identity(ex) for ex in purchases} == {
        ("Soda, powder, at plant", "Soda, powder, at plant", "RER", "kilogram")
    }
    assert all(ex["uncertainty type"] == 2 and ex["scale"] == 0.47 for ex in purchases)
    assert document.data == [activity]
    unrelated = document.replace(data=[{**activity, "code": "different-owner"}])
    rejected = audit.execute_background_migration(unrelated, audit.TARGET, provider, audit.MigrationPolicy.permissive())
    assert not rejected.succeeded and rejected.value is unrelated


def test_display_glass_keeps_the_seven_reviewed_ammonia_purchases():
    from scripts.review_clic_supplier_endpoints import DISPLAY_GLASS_AMMONIA_RULES

    decisions = audit.load_uvek_quality_review()["decisions"]
    rule_ids = (*DISPLAY_GLASS_AMMONIA_RULES, "bp-48df3f130afafd5c", "bp-c050583a8ee4b3d7")
    purchases = []
    for rule_id in rule_ids:
        decision = decisions[rule_id]
        assert decision["confidence"] == "medium"
        (alternative,) = [
            item
            for item in audit.reviewed_native_alternatives(decision)
            if item["foregrounds"][0]["code"] == "1e2bfd8ca8755fa8abdeb44100d2b3ad"
        ]
        (owner,) = alternative["foregrounds"]
        source = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
        purchases.append({**source, **alternative["exchange_match"], "type": "technosphere"})
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    activity = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, *purchases],
    }
    profile = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    document = audit.document([activity], profile)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(document, audit.TARGET, provider, audit.MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert [exc["amount"] for exc in converted["exchanges"][1:]] == [exc["amount"] for exc in purchases]
    assert all(exc["name"] == "Ammonia, liquid, at regional storehouse" for exc in converted["exchanges"][1:])
    assert document.data == [activity]

    different = audit.document([{**activity, "code": "other-display"}], profile)
    blocked = audit.execute_background_migration(different, audit.TARGET, provider, audit.MigrationPolicy.permissive())
    assert not blocked.succeeded and blocked.value is different


def test_scoped_supplier_audit_checks_amounts_after_version_market_split():
    decisions = deepcopy(audit.load_uvek_quality_review()["decisions"])
    resource = audit.load_uvek_technosphere_resource()
    source = ("market for chlorine, gaseous", "chlorine, gaseous", "RoW", "kilogram")
    profile = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    owner = {"code": "synthetic-scoped-purchase", "identity": list(audit._identity(audit.FOREGROUND))}
    gas = {**dict(zip(audit.FIELDS, source, strict=True)), "amount": 2.0, "type": "technosphere", "comment": "gas"}
    output = {**audit.FOREGROUND, "type": "production", "amount": 7}
    snapshot = {**audit.FOREGROUND, "code": owner["code"], "exchanges": [gas, output]}
    original = deepcopy(snapshot)
    lifted, at_hub = audit.lift_scoped_exchanges(profile, snapshot, audit.PackageCatalogProvider())
    assert [e for e in lifted["exchanges"] if e["type"] == "production"] == [output]
    index = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)
    children = [at_hub[0, (*source[:2], loc, source[3])][0] for loc in ("RoW", "US")]
    assert sum(exc["amount"] for exc in children) == 2.0
    for child in children:
        candidates = index[audit._identity(child)]
        ((_, rule),) = candidates
        review = decisions[rule["id"]]
        review["native_alternative"] = [
            {
                "foregrounds": [owner],
                "exchange_match": {"amount": child["amount"], "comment": "gas"},
                "confidence": "medium",
                "target_witness": review["witnesses"]["target"],
                "reason": "Test-only exact split purchase",
                "evidence": ["Synthetic foreground"],
            }
        ]
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=lifted, exchange=child
        ) == ("keep", rule["id"])
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=snapshot, exchange=gas
        ) == ("outside_foreground_scope", rule["id"])
    assert snapshot == original


@pytest.mark.parametrize(
    "code, amount", [("rawclic-reviewed-0294", 0.000186), ("rawclic-reviewed-0699", 0.008127659574468087)]
)
def test_jiangxi_flotation_lime_reuses_quicklime_at_the_archived_mass(code, amount):
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions["bp-aaad45c466e08242"]
    (scope,) = [
        entry for entry in audit.reviewed_native_alternatives(decision) if entry["foregrounds"][0]["code"] == code
    ]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = ("market for lime, packed", "lime, packed", "RoW", "kilogram")
    purchase = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", "amount": amount}
    activity = {**identity, "code": code, "exchanges": [{**identity, "type": "production", "amount": 1}, purchase]}
    profile = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    document = audit.document([activity], profile)
    result = audit.execute_background_migration(document, audit.TARGET, provider, audit.MigrationPolicy.permissive())
    assert result.succeeded, result.report.to_json()
    (converted,) = result.value.data
    assert converted["exchanges"][1]["name"] == "Quicklime, milled, packed, at plant"
    assert converted["exchanges"][1]["amount"] == amount
    assert document.data == [activity]

    for changed in (
        {**activity, "code": "unreviewed-owner"},
        {**activity, "exchanges": [activity["exchanges"][0], {**purchase, "amount": amount * 2}]},
    ):
        original = audit.document([changed], profile)
        blocked = audit.execute_background_migration(
            original, audit.TARGET, provider, audit.MigrationPolicy.permissive()
        )
        assert not blocked.succeeded and blocked.value is original


def test_cerro_matoso_keeps_the_lime_charge_and_includes_dolomite_calcination():
    rule_id = "bp-aaad45c466e08242"
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    (alternative,) = [
        entry for entry in audit.reviewed_recipe_alternatives(decision) if "cerro-matoso" in entry["recipe_id"]
    ]
    (owner,) = alternative["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    old_source = ("market for lime, packed", "lime, packed", "RoW", "kilogram")
    purchase = {
        **dict(zip(audit.FIELDS, old_source, strict=True)),
        **alternative["exchange_match"],
        "type": "technosphere",
    }
    aluminium = {
        "name": "market for aluminium, primary, ingot",
        "reference product": "aluminium, primary, ingot",
        "location": "RoW",
        "unit": "kilogram",
        "amount": 0.006,
        "type": "technosphere",
    }
    activity = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, purchase, aluminium],
    }
    profile = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    document = audit.document([activity], profile)
    result = audit.execute_background_migration(
        document, audit.TARGET, audit.PackageCatalogProvider(), audit.MigrationPolicy.permissive()
    )
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == alternative["recipe_id"]
    assert converted["exchanges"][1]["amount"] == purchase["amount"]
    assert converted["exchanges"][1]["input"][1] == helper["code"]
    (feed,) = [exc for exc in helper["exchanges"] if exc["name"] == "Dolomite, at plant"]
    (process_co2,) = [exc for exc in helper["exchanges"] if exc["type"] == "biosphere"]
    assert feed["amount"] - process_co2["amount"] == pytest.approx(1)
    assert process_co2["name"] == "Carbon dioxide, fossil"
    parts = [exc for exc in converted["exchanges"] if exc["name"] == "Aluminium, primary, at plant"]
    assert len(parts) == 6
    assert sum(exc["amount"] for exc in parts) == pytest.approx(aluminium["amount"])
    assert document.data == [activity]

    changed = {**aluminium, "amount": 0.012}
    changed_doc = audit.document([{**activity, "exchanges": [*activity["exchanges"][:2], changed]}], profile)
    blocked = audit.execute_background_migration(
        changed_doc, audit.TARGET, audit.PackageCatalogProvider(), audit.MigrationPolicy.permissive()
    )
    assert not blocked.succeeded and blocked.value is changed_doc


@pytest.mark.parametrize(
    "owner_code, recipe_id",
    [
        ("rawclic-reviewed-0412", "clic-delivered-european-merchant-hydrogen"),
        ("686148d0a840591eb650da866c08aa2f", "clic-delivered-us-merchant-hydrogen"),
    ],
)
def test_clic_nickel_refining_reuses_delivered_hydrogen_for_the_exact_purchase(owner_code, recipe_id):
    rule_id = "bp-80f398e38b650c04"
    decisions = audit.load_uvek_quality_review()["decisions"]
    resource = audit.load_uvek_technosphere_resource()
    decision = decisions[rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    (alternative,) = [
        scope for scope in audit.reviewed_recipe_alternatives(decision) if scope["foregrounds"][0]["code"] == owner_code
    ]
    (owner,) = alternative["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    demand = {
        **dict(zip(audit.FIELDS, source, strict=True)),
        **alternative["exchange_match"],
        "type": "technosphere",
    }
    activity = {
        **identity,
        "code": owner["code"],
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    assert audit.screen_uvek_supplier(
        resource, candidates, decisions, set(), foreground=activity, exchange={**demand, "amount": demand["amount"] * 2}
    ) == ("outside_foreground_scope", rule_id)
    source_profile = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    document = audit.document([activity], audit.BackgroundContext(source_profile, audit.OUTPUT_BIOSPHERE))
    result = audit.execute_background_migration(
        document, audit.TARGET, audit.PackageCatalogProvider(), audit.MigrationPolicy.permissive()
    )
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == recipe_id
    assert converted["exchanges"][1]["amount"] == demand["amount"]
    assert converted["exchanges"][1]["input"][1] == helper["code"]
    assert document.data == [activity]


@pytest.mark.parametrize(
    ("rule_id", "recipe_id", "discard_amount", "other_discard_amount"),
    [
        (
            "bp-6a25c2f421b746dc",
            "clic-roe-anode-refractory-external-recycling",
            -0.004838975119156464,
            -0.01008233021894493,
        ),
        (
            "bp-67f8423a34757c5d",
            "clic-anode-carbon-landfill-moist",
            -0.01601191846939783,
            -0.001081092645394939,
        ),
        (
            "bp-67f8423a34757c5d",
            "clic-electrolysis-carbon-landfill-hyperarid",
            -0.0007271786662400552,
            -0.004777891402296099,
        ),
        (
            "bp-67f8423a34757c5d",
            "clic-roe-anode-carbon-waste-landfill",
            -0.01008233021894493,
            -0.004838975119156464,
        ),
        (
            "bp-dfd19ab20aef043f",
            "clic-roe-electrolysis-scrubber-sludge-pond",
            -0.005536388669917719,
            -0.004838975119156464,
        ),
        (
            "bp-67f8423a34757c5d",
            "clic-roe-carbon-pot-lining-cryolite-recovery",
            -0.006515947511006691,
            -0.0032579737555033455,
        ),
        (
            "bp-67f8423a34757c5d",
            "clic-roe-electrolysis-scrubber-sludge-pond",
            -0.02275381676899456,
            -0.01137690838449728,
        ),
        (
            "bp-6a25c2f421b746dc",
            "clic-roe-refractory-pot-lining-fluoride-recovery",
            -0.0002484014743001706,
            -0.004838975119156464,
        ),
        (
            "bp-6a25c2f421b746dc",
            "clic-roe-anode-refractory-external-recycling",
            -0.0001551472782719414,
            -0.0000775736391359707,
        ),
        (
            "bp-6a25c2f421b746dc",
            "clic-europe-aluminium-refractory-recycling",
            -0.003151442763676094,
            -0.001380318987964864,
        ),
        (
            "bp-6a25c2f421b746dc",
            "clic-europe-aluminium-refractory-recycling",
            -0.00005811785831638383,
            -0.000465748621661346,
        ),
        (
            "bp-6a25c2f421b746dc",
            "clic-europe-aluminium-refractory-recycling",
            -0.000144363759216037,
            -0.000388777219008382,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-north-america-aluminium-refractory-recycling",
            -0.001190519059226103,
            -0.001194551556387504,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-north-america-aluminium-refractory-recycling",
            -0.0001947715725216876,
            -0.0005947309105780671,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-south-america-aluminium-refractory-recycling",
            -0.001898719753239164,
            -0.0005790478699042379,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-south-america-aluminium-refractory-recycling",
            -0.004561387993149776,
            -0.01355013921764877,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-south-america-aluminium-refractory-recycling",
            -0.001029857499154937,
            -0.00009271258763700178,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-north-america-aluminium-refractory-recycling",
            -0.0001684640233165092,
            -0.00008335641902147441,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-australia-aluminium-refractory-recycling",
            -0.002643422392325161,
            -0.0004640686427778082,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-gulf-cooperation-council-aluminium-refractory-recycling",
            -0.0000645775584845177,
            -0.00169661459392197,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-africa-aluminium-refractory-recycling",
            -0.006437781993591915,
            -0.0032188909967959575,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-africa-aluminium-refractory-recycling",
            -0.0000553010896870314,
            -0.0001636946899114947,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-other-asia-aluminium-refractory-recycling",
            -0.00002595631123073282,
            -0.00001297815561536641,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-other-asia-aluminium-refractory-recycling",
            -0.001288357165222837,
            -0.0053726866771696,
        ),
        (
            "bp-6a25c2f421b746dc",
            "clic-roe-anode-carbon-waste-landfill",
            -0.001391843971633234,
            -0.000695921985816617,
        ),
        (
            "bp-b00edbc7661ba4ab",
            "clic-roe-bauxite-residue-delivery-for-recycling",
            -0.0284071696694258,
            -0.0142035848347129,
        ),
        (
            "bp-fdb0fcdc76e53e4f",
            "clic-other-asia-bauxite-residue-delivery-for-recycling",
            -0.0833370835020909,
            -0.04166854175104545,
        ),
        (
            "bp-fdb0fcdc76e53e4f",
            "clic-south-america-bauxite-residue-delivery-for-recycling",
            -0.000254249660460442,
            -0.000127124830230221,
        ),
        (
            "bp-fdb0fcdc76e53e4f",
            "clic-australian-bauxite-residue-delivery-for-recycling",
            -0.00823151038822556,
            -0.00411575519411278,
        ),
        (
            "bp-fdb0fcdc76e53e4f",
            "clic-global-bauxite-residue-delivery-for-recycling",
            -0.0118203863793662,
            -0.0059101931896831,
        ),
        (
            "bp-ffaef0670fe0ba5c",
            "clic-roe-alumina-natural-gas-combustion",
            0.3522664847129904,
            0.1761332423564952,
        ),
        (
            "bp-e5c0f91e3ad85dad",
            "clic-global-alumina-natural-gas-combustion",
            0.06103173626454002,
            0.03051586813227001,
        ),
        (
            "bp-d072bb271c449f54",
            "clic-australian-alumina-natural-gas-combustion",
            0.1586227603138299,
            0.07931138015691495,
        ),
        (
            "bp-69265956e330a058",
            "clic-alumina-hard-coal-combustion",
            6.414449580583149,
            3.2072247902915745,
        ),
        (
            "bp-69265956e330a058",
            "clic-alumina-hard-coal-combustion",
            3.114466819717202,
            1.557233409858601,
        ),
        (
            "bp-f6c12fce58c094e9",
            "clic-alumina-heavy-fuel-oil-combustion",
            0.02004843315136802,
            0.01002421657568401,
        ),
        (
            "bp-f6c12fce58c094e9",
            "clic-alumina-heavy-fuel-oil-combustion",
            0.0002322609117013238,
            0.0001161304558506619,
        ),
        (
            "bp-ac872f2cef174e08",
            "clic-roe-aluminium-fresh-cathode-carbon-block",
            0.008939705282313934,
            0.005980786161940384,
        ),
        (
            "bp-ef673f7bc19f4581",
            "clic-encapsulated-industrial-sludge-landfill",
            -0.004461222863226829,
            -0.01810822424974421,
        ),
        (
            "bp-e0c46eb6a6d0891b",
            "clic-hazardous-mineral-landfill",
            -0.03476168866366704,
            -0.03953638713968487,
        ),
        ("bp-a526637dbb91dc55", "clic-hazardous-mineral-landfill", -0.001976090070185399, -0.001),
        ("bp-6a25c2f421b746dc", "clic-hazardous-mineral-landfill", -0.000465748621661346, -0.01198556127475394),
        ("bp-6a25c2f421b746dc", "clic-hazardous-mineral-landfill", -0.000388777219008382, -0.000465748621661346),
        ("bp-bff3edbd14ec0e95", "clic-encapsulated-industrial-sludge-landfill", -4.10665372796966e-06, -0.0004),
        (
            "bp-ef673f7bc19f4581",
            "clic-encapsulated-industrial-sludge-landfill",
            -0.003945262457191031,
            -0.004690756821779298,
        ),
        (
            "bp-ef673f7bc19f4581",
            "clic-encapsulated-industrial-sludge-landfill",
            -0.0023494726985712,
            -0.002364844404324653,
        ),
        (
            "bp-bff3edbd14ec0e95",
            "collected-swiss-residual-landfill-3d722e5bec5aacaf",
            -0.004054235571907689,
            -0.0003398500222363351,
        ),
        (
            "bp-bff3edbd14ec0e95",
            "clic-inert-mineral-waste-collection-and-landfill",
            -0.0003398500222363351,
            -0.004054235571907689,
        ),
        (
            "bp-dfd19ab20aef043f",
            "clic-inert-mineral-waste-collection-and-landfill",
            -6.367909414560567e-05,
            -0.001038848916626439,
        ),
        (
            "bp-dfd19ab20aef043f",
            "collected-swiss-residual-landfill-3d722e5bec5aacaf",
            -0.001038848916626439,
            -6.367909414560567e-05,
        ),
        ("bp-454fe7a83cbaa613", "clic-german-electric-steel-slag", -0.00738, -0.193),
        ("bp-454fe7a83cbaa613", "clic-german-electric-steel-slag", -0.193, -0.00738),
        ("bp-0e3c0fc62c6c49be", "clic-converter-slag-including-internal-recovery", -0.18082, -0.261),
        ("bp-e93c13fa81f72e12", "clic-yangtze-copper-waste", -0.000732119607287459, -0.001),
        ("bp-23b58c76349dd100", "clic-yangtze-zinc-kiln-slag", -0.707710953628723, -0.00423118589967255),
        ("bp-aa056a9baa1ba455", "clic-chinese-collected-underground-disposal", -0.00501, -0.05899),
        ("bp-aa056a9baa1ba455", "clic-chinese-collected-underground-disposal", -0.00724270135210345, -0.81),
        ("bp-ac5bc38712aa35c5", "clic-south-china-lead-slag-disposal-with-collection", -0.0399278657472092, -0.04),
        ("bp-aa056a9baa1ba455", "clic-chinese-collected-underground-disposal", -0.81, -0.73),
        ("bp-a526637dbb91dc55", "clic-kirka-tincal-pond", -0.4375, -0.7375),
        ("bp-44f5b32d2b6edbcb", "clic-bandirma-borogypsum", -0.001271983356449376, -0.001950416088765604),
        ("bp-44f5b32d2b6edbcb", "clic-aitik-lime-sludge", -6.329856966756014e-05, -0.001271983356449376),
        ("bp-6caeb0ad6bc7b6b4", "clic-chinese-recovered-chlorine", 0.229, 0.25),
        ("bp-5b5eac621e91686f", "clic-kirka-borax-colombia", 75.04375299360238, 25.014584331200794),
        ("bp-a526637dbb91dc55", "clic-bigadic-colemanite-rejects", -0.349, -0.4171),
        ("bp-a526637dbb91dc55", "clic-kirka-screened-clay-dump", -0.7375, -0.2844),
        ("bp-a526637dbb91dc55", "clic-kirka-screened-clay-dump", -0.2844, -0.7375),
        ("bp-44f5b32d2b6edbcb", "clic-kirka-borax-pentahydrate-pond", -0.001950416088765604, -0.0005764216366158114),
        ("bp-44f5b32d2b6edbcb", "clic-kirka-borax-decahydrate-pond", -0.0005764216366158114, -0.001950416088765604),
        ("bp-44f5b32d2b6edbcb", "clic-ferronickel-sludge-landfill", -1.3869625520111e-05, -0.010),
        ("bp-aa056a9baa1ba455", "clic-chinese-industrial-hazardous-waste-landfill", -0.0044 / 760, -0.00289 / 610),
        ("bp-aa056a9baa1ba455", "clic-chinese-industrial-hazardous-waste-landfill", -0.00289 / 610, -0.0044 / 760),
        (
            "bp-ef673f7bc19f4581",
            "clic-north-american-electrolysis-scrubber-sludge-pond",
            -0.00511120780116068,
            -0.004054235571907689,
        ),
        (
            "bp-ef673f7bc19f4581",
            "clic-encapsulated-industrial-sludge-landfill",
            -0.0001203116814681472,
            -0.004461222863226829,
        ),
        ("bp-4ee8715e8818e111", "clic-bell-bay-silicomanganese-slag-stockpiling", -1.049, -0.65),
        (
            "bp-cd0d149812e04170",
            "clic-inert-mineral-waste-collection-and-landfill",
            -0.0002856636804946827,
            -0.006652447456435539,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-inert-mineral-waste-collection-and-landfill",
            -0.0004640686427778082,
            -0.0005947309105780671,
        ),
        (
            "bp-cd0d149812e04170",
            "clic-inert-mineral-waste-collection-and-landfill",
            -0.0005947309105780671,
            -0.0004640686427778082,
        ),
        ("bp-cd0d149812e04170", "clic-hazardous-mineral-landfill", -2.945543350445537e-05, -0.0001636946899114947),
        ("bp-cd0d149812e04170", "clic-hazardous-mineral-landfill", -0.0001636946899114947, -2.945543350445537e-05),
        ("bp-6607eedf24c54885", "clic-chinese-recovered-carbide-slag", 0.025, 0.024),
        ("bp-0aaf462b149fd2fc", "clic-chinese-magnesium-fluoride", 0.00279, 0.00222),
    ],
)
def test_clic_disposal_resolves_the_exact_exchange(rule_id, recipe_id, discard_amount, other_discard_amount):
    decisions = audit.load_uvek_quality_review()["decisions"]
    resource = audit.load_uvek_technosphere_resource()
    decision = decisions[rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    (scope,) = [
        row
        for row in audit.reviewed_recipe_alternatives(decision)
        if row["recipe_id"] == recipe_id and row.get("exchange_match", {}).get("amount") == discard_amount
    ]
    owner = scope["foregrounds"][0]
    alias = next(code for code, internal in scope["runtime_foreground_codes"].items() if internal == owner["code"])
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    demand = {
        **dict(zip(audit.FIELDS, source, strict=True)),
        "type": "technosphere",
        "amount": discard_amount,
    }
    if scope["exchange_match"]["comment"] is not None:
        demand["comment"] = scope["exchange_match"]["comment"]
    activity = {
        **identity,
        "code": alias,
        "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
    }
    wrong_amount = {**demand, "amount": other_discard_amount}
    assert audit.screen_uvek_supplier(
        resource, candidates, decisions, set(), foreground=activity, exchange=wrong_amount
    ) == ("outside_foreground_scope", rule_id)
    if recipe_id == "clic-yangtze-copper-waste":
        demand.update(name="market for scrap copper", **{"reference product": "scrap copper"})
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    source_document = audit.document([activity], context)
    result = audit.execute_background_migration(
        source_document, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
    )
    assert result.succeeded, result.report.to_json()
    converted, *helpers = result.value.data
    (helper,) = [item for item in helpers if item["brightpath_conversion"]["recipe_id"] == recipe_id]
    assert helper["brightpath_conversion"]["recipe_id"] == recipe_id
    assert converted["exchanges"][1]["amount"] == abs(demand["amount"])
    assert converted["exchanges"][1]["input"][1] == helper["code"]
    assert audit.reviewed_helper_provenance(resource)[recipe_id] == "uvek_or_public"
    assert source_document.data == [activity]


@pytest.mark.parametrize(
    "recipe, recovery, storage, landfill, external",
    [
        ("clic-german-electric-steel-slag", 10.37 / 14.06, 2.22 / 14.06, 1.47 / 14.06, 8.90 / 14.06),
        ("clic-converter-slag-including-internal-recovery", 0.815, 0.070, 0.115, 0.582),
    ],
)
def test_steel_slag_routing_keeps_internal_recovery_and_storage_separate(recipe, recovery, storage, landfill, external):
    recipes = audit.load_uvek_technosphere_resource()["recipes"]
    returned, disposed, haul, loader, area = recipes[recipe]["inputs"]
    assert recipes[returned["recipe"]]["inputs"][0]["zero_burden_supplier"]
    assert returned["amount"] == pytest.approx(recovery)
    assert disposed["amount"] == pytest.approx(landfill)
    assert disposed["name"].endswith("to residual material landfill")
    assert haul["amount"] == pytest.approx(0.1 * external)
    assert loader["amount"] == pytest.approx(0.00019 * 35.8 * storage)
    assert area["amount"] == pytest.approx(0.5 * storage / (2 * 1650))
    assert returned["amount"] + disposed["amount"] + storage == pytest.approx(1)


def test_russian_steel_slag_stops_at_receipt_for_both_furnaces():
    key = "clic-russian-steel-slag-to-recovery"
    decision = audit.load_uvek_quality_review()["decisions"]["bp-454fe7a83cbaa613"]
    (scope,) = [entry for entry in decision["recipe_alternative"] if entry["recipe_id"] == key]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    slag = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        "type": "technosphere",
        "amount": -0.414,
    }
    coal, pellets, scrap, limestone = scope["required_inputs"]
    # The 3.10 workbook still uses the earlier lime identity.
    lime = {**limestone, "name": "market for lime, packed", "reference product": "lime, packed"}
    rows = [slag, coal, pellets, scrap, lime]
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def convert(inputs, code=owner["code"]):
        production = {**identity, "type": "production", "amount": 1}
        data = [{**identity, "code": code, "exchanges": [production, *inputs]}]
        document = audit.document(deepcopy(data), context)
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert document.data == data
        if not result.succeeded:
            assert result.value is document and not result.report.changes
        return result

    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    for code in [owner["code"], *scope["runtime_foreground_codes"]]:
        result = convert(rows, code)
        assert result.succeeded, result.report.to_json()
        converted, *helpers = result.value.data
        (helper,) = [item for item in helpers if item["brightpath_conversion"]["recipe_id"] == key]
        receipt = converted["exchanges"][1]
        assert receipt["amount"] == 0.414 and receipt["input"][1] == helper["code"]
        (rail,) = [exc for exc in helper["exchanges"] if exc["type"] != "production"]
        assert (rail["name"], rail["location"], rail["unit"]) == ("Transport, freight, rail", "RER", "ton kilometer")
        assert receipt["amount"] * rail["amount"] == pytest.approx(0.414 * 2 / 1000)

    assert not convert(rows, "other-steelworks").succeeded
    assert not convert(rows[:-1]).succeeded
    assert not convert([*rows, slag]).succeeded
    assert not convert([{**slag, "amount": -0.193}, *rows[1:]]).succeeded


def test_napba_counts_the_solid_subtotal_once_and_keeps_the_separate_salt_demand():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (review, link)
        for review in proof["background_supplier_combinations"]
        for link in review["links"]
        if link["consumer_id"] == 1328 and link["exchange_index"] == 14
    ]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.9", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    inputs = [
        {
            **dict(zip(audit.FIELDS, row["archived_identity"], strict=True)),
            "type": "technosphere",
            "database": row["archived_database"],
            "amount": row["archived_amount"],
        }
        for row in [*link["required_companions"], review | link]
    ]
    solids = 0.015939785162298284 + 0.03473991637054039
    assert review["archived_amount"] == pytest.approx(-2 * solids)
    assert review["corrected_amount"] == pytest.approx(-solids)
    for code in [owner["code"], *link["runtime_code_aliases"]]:
        production = {**identity, "type": "production", "amount": 1}
        dataset = {**identity, "code": code, "exchanges": [production, *inputs]}
        document = audit.document(deepcopy([dataset]), context)
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert document.data == [dataset]
        assert result.succeeded, result.report.to_json()
        converted, *helpers = result.value.data
        (deposit,) = [
            h for h in helpers if h["brightpath_conversion"]["recipe_id"] == "clic-collected-dry-chemical-residue"
        ]
        amounts = [e["amount"] for e in converted["exchanges"] if e.get("input", (None, None))[1] == deposit["code"]]
        assert sorted(amounts) == pytest.approx([solids, 1.4227])
        for invalid in (inputs[:-2] + inputs[-1:], [*inputs, inputs[-1]], [*inputs, inputs[-2]]):
            changed = audit.document([{**dataset, "exchanges": [production, *invalid]}], context)
            blocked = audit.execute_background_migration(changed, audit.TARGET, provider, audit.POLICY)
            assert not blocked.succeeded and blocked.value is changed and not blocked.report.changes


def test_cathode_residues_use_the_two_distinct_solid_balances_and_one_landfill_service_each():
    recipes = audit.load_uvek_technosphere_resource()["recipes"]
    for label, mass, vanadium in (
        ("phosphate", 0.023742571, 0.05 * 0.09094 * 2 * 50.9415 / 181.88),
        (
            "fluorophosphate",
            0.0099225695,
            (0.19845039725 - 0.18852782775) * 0.138617255 / 0.19845039725 * 50.9415 / 145.9129,
        ),
    ):
        inputs = recipes[f"clic-sib-{label}-residue"]["inputs"]
        releases = {e["name"] for e in inputs if e["type"] == "biosphere"}
        other = {"Nitrate"} if label == "phosphate" else {"Fluoride", "Sodium I"}
        assert releases == {"Vanadium V", "Phosphate"} | other
        mobilised = sum(e["amount"] for e in inputs if e["name"] == "Vanadium V")
        assert mass * mobilised == pytest.approx(vanadium * 0.9798233618)
        assert sum(e["amount"] for e in inputs if e["name"].startswith("Process-specific burdens")) == 1
        assert sum(e["amount"] for e in inputs if e["name"].startswith("Disposal, cement")) == 1
        assert sum(e["amount"] for e in inputs if "lorry" in e["name"]) == pytest.approx(0.05 + 0.4 * 0.04)


def test_yanacocha_water_equipment_preserves_the_gold_allocation_and_excludes_operations():
    from math import pi

    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    pair = {
        link["exchange_index"]: (review, link)
        for review in proof["background_supplier_combinations"]
        for link in review["links"]
        if link["consumer_id"] == 4539 and link.get("correction_group") == [14, 18]
    }
    conventional, osmosis = pair[14][0], pair[18][0]
    owner = pair[14][1]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def purchase(record):
        return {
            **dict(zip(audit.FIELDS, record["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": record["archived_amount"],
            "database": "ecoinvent-3.10-cutoff",
            "comment": record.get("archived_comment"),
        }

    inputs = [purchase(r) for r in pair[14][1]["required_companions"]]
    inputs.extend((purchase(osmosis), purchase(conventional)))
    scale = 1.042794232410917e-5
    assert conventional["archived_amount"] == pytest.approx(0.001 * scale, rel=1e-13)
    assert osmosis["archived_amount"] == pytest.approx(1.71 * 0.8 * scale)
    assert conventional["corrected_amount"] == pytest.approx(0.05 * scale, rel=1e-13)
    assert osmosis["corrected_amount"] == pytest.approx(1.71 * 432 * 37 * scale)
    for code in [owner["code"], *pair[14][1]["runtime_code_aliases"]]:
        production = {**identity, "type": "production", "amount": 1}
        dataset = {**identity, "code": code, "exchanges": [production, *inputs]}
        document = audit.document(deepcopy([dataset]), context)
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert document.data == [dataset]
        assert result.succeeded, result.report.to_json()
        converted, *helpers = result.value.data
        plants = {h["brightpath_conversion"]["recipe_id"]: h for h in helpers}
        demands = {e["input"][1]: e["amount"] for e in converted["exchanges"] if e.get("input")}

        def equipment(name, expected):
            helper = plants["clic-yanacocha-" + name]
            amount = demands[helper["code"]]
            assert amount == pytest.approx(expected, rel=1e-13)
            items = {e["name"]: e["amount"] * amount for e in helper["exchanges"] if e["type"] != "production"}
            assert not any(n.lower().startswith(("electricity", "treatment, sewage", "chlorine")) for n in items)
            return items

        acid = equipment("acid-water-equipment", 93120 * 0.05 * scale)
        conventional_items = equipment("conventional-water-plant", 0.05 * scale)
        membranes = equipment("reverse-osmosis-equipment", 1.71 * 432 * scale * 37)
        concrete = "Concrete, exacting, at plant"
        assert acid[concrete] == pytest.approx(0.05 * scale * 0.25 * (2 + 540 / 1300) * (1502 + pi * 18**2 * 4))
        assert conventional_items[concrete] == pytest.approx(0.05 * scale * 0.25 * 2600 * 275 / 60)
        assert membranes["Glass fibre reinforced plastic, polyester resin, hand lay-up, at plant"] == pytest.approx(
            scale * (1.71 * 432 * 13.5 * 0.12 + 5 * 72 * 76 / 20)
        )
        for index, row in enumerate(inputs):
            changed = [{**e, "amount": e["amount"] * 2} if i == index else e for i, e in enumerate(inputs)]
            for invalid in (changed, [*inputs, row]):
                assert reviewed_clic_exchange_blockers([{**dataset, "exchanges": [production, *invalid]}], source)


def test_south_china_lead_uses_only_the_exact_silver_flotation_residue():
    key = "clic-south-china-silver-flotation-residue"
    decision = audit.load_uvek_quality_review()["decisions"]["bp-6db2628ea4843e68"]
    (scope,) = [entry for entry in decision["recipe_alternative"] if entry["recipe_id"] == key]
    (owner,) = scope["foregrounds"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    purchase = {
        **dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True)),
        "type": "technosphere",
        "amount": 0.7919602321508293,
    }
    assert purchase["name"] == "market for sodium silver thiosulfate"
    rows = [purchase, *scope["required_inputs"]]
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def convert(inputs, code=owner["code"]):
        production = {**identity, "type": "production", "amount": 1}
        data = [{**identity, "code": code, "exchanges": [production, *inputs]}]
        document = audit.document(deepcopy(data), context)
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert document.data == data
        if not result.succeeded:
            assert result.value is document and not result.report.changes
        return result

    assert decision["alternatives_only"] and decision["confidence"] == "medium"
    for code in [owner["code"], *scope["runtime_foreground_codes"]]:
        result = convert(rows, code)
        assert result.succeeded, result.report.to_json()
        converted, *helpers = result.value.data
        (helper,) = [item for item in helpers if item["brightpath_conversion"]["recipe_id"] == key]
        receipt = converted["exchanges"][1]
        assert receipt["input"][1] == helper["code"] and receipt["amount"] == purchase["amount"]
        assert receipt["amount"] * 0.29119 == pytest.approx(0.2306109)
        inputs = [row for row in helper["exchanges"] if row["type"] != "production"]
        assert len(inputs) == 2
        assert {(i["name"], i["location"], i["unit"]): i["amount"] for i in inputs} == {
            ("Diesel, burned in building machine, with particle filter", "GLO", "megajoule"): pytest.approx(
                0.19 * 35.8 / 1000
            ),
            ("Transport, freight, lorry, 16t-32t gross weight, fleet average", "RER", "ton kilometer"): 4 / 1000,
        }

    assert not convert(rows, "other-lead-smelter").succeeded
    assert not convert(rows[:-1]).succeeded
    assert not convert([*rows, purchase]).succeeded
    assert not convert([{**purchase, "amount": 0.79}, *rows[1:]]).succeeded
    assert not convert([{**purchase, "comment": "chemical"}, *rows[1:]]).succeeded


def test_zhangjiagang_residue_restores_the_two_published_masses():
    rule_id = "bp-b9601d1545a9d018"
    recipe_id = "clic-zhangjiagang-lithium-residue-handoff"
    decisions = audit.load_uvek_quality_review()["decisions"]
    resource = audit.load_uvek_technosphere_resource()
    decision = decisions[rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    first, second = audit.reviewed_recipe_alternatives(decision)
    (owner,) = first["foregrounds"]
    (alias,) = first["runtime_foreground_codes"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    demands = [
        {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", **scope["exchange_match"]}
        for scope in (first, second)
    ]
    assert [demand["amount"] for demand in demands] == [-0.01289, -0.00015]
    production = {**identity, "type": "production", "amount": 1}
    activity = {**identity, "code": alias, "exchanges": [production, *demands]}
    for modified_demand in (
        {**demands[0], "amount": -0.0128},
        {**demands[0], "comment": "Unreviewed row"},
        {**demands[0], "formula": "residue"},
        {**demands[0], "uncertainty type": 2},
    ):
        altered = {**activity, "exchanges": [production, modified_demand, demands[1]]}
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=altered, exchange=modified_demand
        ) == ("outside_foreground_scope", rule_id)
    for altered in (
        {**activity, "code": "other-owner"},
        {**activity, "exchanges": [production, demands[0], *demands]},
    ):
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=altered, exchange=demands[0]
        ) == ("outside_foreground_scope", rule_id)

    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    source_document = audit.document([activity], context)
    result = audit.execute_background_migration(
        source_document, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY
    )
    assert result.succeeded, result.report.to_json()
    converted, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == recipe_id
    assert helper["brightpath_conversion"]["zero_burden"]
    assert len(helper["exchanges"]) == 1
    assert [exchange["amount"] for exchange in converted["exchanges"][1:]] == [12.89, 0.15]
    assert all(
        exchange["unit"] == "kilogram" and exchange["input"][1] == helper["code"]
        for exchange in converted["exchanges"][1:]
    )
    assert audit.reviewed_helper_provenance(resource)[recipe_id] == "input_free_cutoff_stock"
    assert source_document.data == [activity]


def test_clic_nickel_residue_uses_one_signed_helper_and_preserves_collection():
    from brightpath.background.uvek_quality import reviewed_recipe_alternatives

    rule_id = "bp-b0f12fa5ff39c420"
    decisions = audit.load_uvek_quality_review()["decisions"]
    resource = audit.load_uvek_technosphere_resource()
    decision = decisions[rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    activities = []
    for alternative in reviewed_recipe_alternatives(decision):
        (owner,) = alternative["foregrounds"]
        exchange = {
            **dict(zip(audit.FIELDS, source, strict=True)),
            **alternative["exchange_match"],
            "type": "technosphere",
        }
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        activity = {
            **identity,
            "code": owner["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
        }
        activities.append(activity)
        wrong_amount = {**exchange, "amount": exchange["amount"] * 2}
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=activity, exchange=wrong_amount
        ) == ("outside_foreground_scope", rule_id)
    assert {row["code"] for row in activities} == {
        "rawclic-reviewed-0409",
        "rawclic-reviewed-0410",
        "rawclic-reviewed-0412",
    }
    original = deepcopy(activities)
    source_profile = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    document = audit.document(activities, audit.BackgroundContext(source_profile, audit.OUTPUT_BIOSPHERE))
    result = audit.execute_background_migration(
        document, audit.TARGET, audit.PackageCatalogProvider(), audit.MigrationPolicy.permissive()
    )
    assert result.succeeded, result.report.to_json()
    *converted, helper = result.value.data
    assert len(converted) == 3
    assert helper["brightpath_conversion"]["recipe_id"] == "clic-collected-average-incineration-residue-landfill"
    assert {row["unit"]: row["amount"] for row in helper["exchanges"] if row["type"] == "technosphere"} == {
        "kilogram": 1,
        "ton kilometer": 0.05,
    }
    for incoming, outgoing in zip(original, converted, strict=True):
        replacement = outgoing["exchanges"][1]
        assert replacement["amount"] == -incoming["exchanges"][1]["amount"]
        assert replacement["input"][1] == helper["code"]
    assert document.data == original


def test_siasteragi_urban_sewage_preserves_volume_and_is_exchange_specific():
    rule_id = "bp-3c10f9aaee8ffe42"
    decisions = audit.load_uvek_quality_review()["decisions"]
    resource = audit.load_uvek_technosphere_resource()
    decision = decisions[rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    (entry,) = [
        item
        for item in audit.reviewed_native_alternatives(decision)
        if item["foregrounds"][0]["code"] == "rawclic-reviewed-0172"
    ]
    (approved,) = entry["foregrounds"]
    owner = {**dict(zip(audit.FIELDS, approved["identity"], strict=True)), "code": approved["code"]}
    demand = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", "amount": -0.00144}
    other = {**demand, "amount": -0.57}
    owner["exchanges"] = [demand, other]
    assert audit.screen_uvek_supplier(resource, candidates, decisions, set(), foreground=owner, exchange=demand) == (
        "keep",
        rule_id,
    )
    assert audit.screen_uvek_supplier(resource, candidates, decisions, set(), foreground=owner, exchange=other) == (
        "outside_foreground_scope",
        rule_id,
    )
    assert demand["amount"] * native_alternative_factor(entry, candidates[0][1], -1) == 0.00144


def test_eucalyptus_skidding_preserves_the_productive_hour_and_exact_scope():
    rule_id = "bp-9b300ab0b7c5fae7"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    assert decision["confidence"] == "high"
    source = ("market for skidding, skidder", "skidding, skidder", "GLO", "hour")
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    (entry,) = audit.reviewed_native_alternatives(decision)
    (approved,) = entry["foregrounds"]
    (runtime_code,) = entry["runtime_foreground_codes"]
    owner = {**dict(zip(audit.FIELDS, approved["identity"], strict=True)), "code": runtime_code}
    demand = {
        **dict(zip(audit.FIELDS, source, strict=True)),
        "type": "technosphere",
        "amount": 4.03e-05,
        "comment": "from ecoinvent's hardwood forestry, eucalyptus ssp., planted forest management",
    }
    owner["exchanges"] = [demand]
    assert entry["target_witness"]["identity"] == ["Skidding", "Skidding", "RER", "year"]
    assert native_alternative_factor(entry, candidates[0][1], 1) == 1
    assert audit.screen_uvek_supplier(resource, candidates, decisions, set(), foreground=owner, exchange=demand) == (
        "keep",
        rule_id,
    )
    for foreground, exchange in (
        ({**owner, "code": "unreviewed"}, demand),
        ({**owner, "exchanges": [demand, demand.copy()]}, demand),
        (owner, {**demand, "amount": 1}),
        (owner, {**demand, "comment": "different use"}),
    ):
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=foreground, exchange=exchange
        ) == ("outside_foreground_scope", rule_id)


def test_eucalyptus_seedling_uses_one_nursery_plant_and_keeps_field_operations_separate():
    rule_id = "bp-3eec0d0114b42e84"
    recipe_id = "clic-galicia-eucalyptus-nursery-delivered"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    source = ("market for eucalyptus seedling, for planting", "eucalyptus seedling, for planting", "GLO", "unit")
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    (entry,) = audit.reviewed_recipe_alternatives(decisions[rule_id])
    assert decisions[rule_id]["confidence"] == "medium"
    assert entry["recipe_id"] == recipe_id
    assert audit.reviewed_helper_provenance(resource)[recipe_id] == "uvek_or_public"
    recipe = resource["recipes"][recipe_id]
    assert recipe["unit"] == "unit"
    assert [(row["unit"], row["amount"]) for row in recipe["inputs"]] == [
        ("unit", 1),
        ("kilogram", 1.08),
        ("ton kilometer", 0.005),
    ]
    assert recipe["inputs"][0]["name"] == "Tree seedling, from unheated greenhouse, 1000 units, at tree nursery"
    (approved,) = entry["foregrounds"]
    (runtime_code,) = entry["runtime_foreground_codes"]
    demand = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", **entry["exchange_match"]}
    assert demand["amount"] == 0.0059070234508831
    owner = {
        **dict(zip(audit.FIELDS, approved["identity"], strict=True)),
        "code": runtime_code,
        "exchanges": [demand],
    }
    assert audit.screen_uvek_supplier(resource, candidates, decisions, set(), foreground=owner, exchange=demand) == (
        "keep",
        rule_id,
    )
    for foreground, exchange in (
        ({**owner, "code": "unreviewed"}, demand),
        (owner, {**demand, "amount": demand["amount"] / 1000}),
    ):
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=foreground, exchange=exchange
        ) == ("outside_foreground_scope", rule_id)


def test_eucalyptus_fertiliser_nutrient_supplies_share_compound_operations_once():
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    nutrient_scopes = (
        ("nitrogen", "N", "bp-5c171acf5ced0f7f", 0.00106, 985857),
        ("phosphorus", "P2O5", "bp-6030fe65ea0adbf4", 0.0017900000000000001, 554382),
        ("potassium", "K2O", "bp-b346144775ff87f2", 0.0014199999999999998, 444853),
    )
    spanish_finishing_power = 0
    for element, nutrient, rule_id, dose, national_tonnes in nutrient_scopes:
        decision = decisions[rule_id]
        (entry,) = audit.reviewed_recipe_alternatives(decision)
        assert entry["recipe_id"] == f"clic-spain-2007-delivered-mineral-{element}"
        assert decision["confidence"] == "medium"
        assert audit.reviewed_helper_provenance(resource)[entry["recipe_id"]] == "uvek_or_public"
        recipe = resource["recipes"][entry["recipe_id"]]
        assert recipe["reference product"] == f"inorganic {element} fertiliser, as {nutrient}"
        assert recipe["location"] == "ES" and recipe["unit"] == "kilogram"
        (power,) = [
            row["amount"]
            for row in recipe["inputs"]
            if row["name"] == "Electricity, medium voltage, at grid" and row["location"] == "ES"
        ]
        spanish_finishing_power += power * national_tonnes
        source = tuple(decision["witnesses"]["source"]["identity"])
        candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
        (approved,) = entry["foregrounds"]
        (runtime_code,) = entry["runtime_foreground_codes"]
        demand = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", **entry["exchange_match"]}
        assert demand["amount"] == dose
        owner = {
            **dict(zip(audit.FIELDS, approved["identity"], strict=True)),
            "code": runtime_code,
            "exchanges": [demand],
        }
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=demand
        ) == ("keep", rule_id)
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground={**owner, "code": "other"}, exchange=demand
        ) == ("outside_foreground_scope", rule_id)
    residual_compound_tonnes = 2284478 - 76840 - 304634 - 0.75 * (99518 - 4615) / 0.44
    assert spanish_finishing_power == pytest.approx(0.034 * residual_compound_tonnes)


@pytest.mark.parametrize(
    "source_code, amount",
    [
        ("0e684d21ca2e9dd6bce55b840f507acd", 1.38393120849261e-05),
        ("rawclic-reviewed-0397", 0.02488698200724792),
        ("rawclic-reviewed-0398", 0.01897381688256603),
    ],
)
def test_reviewed_copper_purchases_reuse_the_existing_pentahydrate_recipe(source_code, amount):
    rule_id = "bp-2fe923231e331f54"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    assert decision["confidence"] == "medium"
    source = ("market for copper sulfate", "copper sulfate", "GLO", "kilogram")
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    (entry,) = [
        row
        for row in audit.reviewed_recipe_alternatives(decision)
        if row["foregrounds"][0]["code"] == source_code
    ]
    assert entry["recipe_id"] == "clic-guangdong-copper-sulfate-pentahydrate"
    assert entry["exchange_match"]["amount"] == amount
    (approved,) = entry["foregrounds"]
    (runtime_code,) = entry["runtime_foreground_codes"]
    demand = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", **entry["exchange_match"]}
    owner = {
        **dict(zip(audit.FIELDS, approved["identity"], strict=True)),
        "code": runtime_code,
        "exchanges": [demand],
    }
    assert audit.screen_uvek_supplier(
        resource, candidates, decisions, set(), foreground=owner, exchange=demand
    ) == ("keep", rule_id)
    for foreground, exchange in (
        (owner, {**demand, "comment": "anhydrous reagent"}),
        (owner, {**demand, "amount": demand["amount"] * 1.56}),
        ({**owner, "code": "other"}, demand),
    ):
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=foreground, exchange=exchange
        ) == ("outside_foreground_scope", rule_id)


@pytest.mark.parametrize(
    "rule_id, amount, supplier",
    [
        ("bp-c18af03acca016b9", -0.2629095739767792, "clic-nickel-sulfate-dry-equivalent"),
        ("bp-8fa6bb43a07f3b4e", -0.07751644409382837, "clic-nmc-precursor-manganese-sulfate"),
        ("bp-a9d3eaa7a7b04898", -0.07666796075655079, "Lithium carbonate, at plant"),
    ],
)
def test_bat4ever_recycling_approval_is_limited_to_the_exact_negative_salt_credit(rule_id, amount, supplier):
    from brightpath.background.uvek_quality import reviewed_native_alternatives

    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    assert decision["confidence"] == "medium"
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    (entry,) = [
        row
        for row in (*audit.reviewed_recipe_alternatives(decision), *reviewed_native_alternatives(decision))
        if row["foregrounds"][0]["code"] == "bcbcbf2db1415a978da13068b6355f56"
    ]
    selected = entry["recipe_id"] if "recipe_id" in entry else entry["target_witness"]["identity"][0]
    assert selected == supplier
    assert entry["exchange_match"]["amount"] == amount
    (approved,) = entry["foregrounds"]
    (runtime_code,) = entry["runtime_foreground_codes"]
    demand = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", **entry["exchange_match"]}
    owner = {**dict(zip(audit.FIELDS, approved["identity"], strict=True)), "code": runtime_code, "exchanges": [demand]}
    assert audit.screen_uvek_supplier(
        resource, candidates, decisions, set(), foreground=owner, exchange=demand
    ) == ("keep", rule_id)
    assert audit.screen_uvek_supplier(
        resource, candidates, decisions, set(), foreground=owner, exchange={**demand, "amount": -amount}
    ) == (audit.OUTSIDE_FOREGROUND_SCOPE, rule_id)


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

    assert audit.screen_uvek_supplier(resource, candidate, decisions, unreviewed) == (
        audit.OUTSIDE_FOREGROUND_SCOPE,
        rule_id,
    )
    assert scopes
    for scope in scopes:
        feeder = {**dict(zip(audit.FIELDS, scope["identity"], strict=True)), "code": scope["code"]}
        assert audit.screen_uvek_supplier(resource, candidate, decisions, unreviewed, foreground=feeder) == (
            "keep",
            rule_id,
        )
        assert audit.screen_uvek_supplier(
            resource, candidate, decisions, unreviewed, foreground={**feeder, "code": "unreviewed"}
        ) == (audit.OUTSIDE_FOREGROUND_SCOPE, rule_id)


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


def test_packaged_vehicle_counterparts_validate_without_source_workbooks():
    proof = json.loads(audit.VEHICLE_ALIASES.read_bytes())
    provider = audit.PackageCatalogProvider()
    dependencies = audit.workbook_dependency_references(proof)
    counterparts = audit.verify_workbook_counterparts(None, proof, dependencies, provider)
    assert counterparts.keys() == dependencies.keys() == {-1, -2, -3, -4}
    codes, names = audit.archive_indices({}, (), {**proof, "aliases": []}, dependencies)
    for rid, dependency in dependencies.items():
        snapshot = dependency["inventory_snapshot"]
        (reference,) = snapshot["exchanges"]
        demand = {**reference, "database": snapshot["database"], "amount": 2.5, "type": "technosphere"}
        owner = {"inventory_snapshot": {"database": snapshot["database"]}}
        assert audit.locate_foreground(owner, demand, codes, names, set(), dependencies) == (
            "foreground_by_workbook_dependency",
            rid,
        )
        other_study = {**demand, "database": "other study"}
        assert audit.locate_foreground(owner, other_study, codes, names, set(), dependencies) == ("background", None)
        assert counterparts[rid]["confidence"] == "medium"
        assert counterparts[rid]["source_workbook_replayed"] is False
        assert not audit.validate_workbook_bindings([{"exchanges": [demand]}], [(demand, rid)], counterparts, provider)
    from brightpath.validation import validate_brightway_inventory

    engine = counterparts[-1]["helper_inventory"]
    assert "buses_simapro_uvek.csv" in engine["comment"] and proof["source"] in engine["comment"]
    document = audit.document([engine], audit.TARGET)
    report = validate_brightway_inventory(document, catalog_provider=provider)
    assert not [issue for issue in report.issues if issue.severity == "error"]
    air = engine["exchanges"][-1]
    assert (air["name"], air["unit"], air["amount"]) == ("Hydrochloric acid", "kilogram", 0.000695)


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


def test_spent_carbon_helpers_keep_the_reviewed_water_and_acid_streams_separate():
    rule_id = "bp-d45f6d5a9aebbea2"
    water_recipe_id = "clic-spent-carbon-adsorbed-water-evaporation"
    acid_recipe_id = "clic-spent-carbon-copper-recovery-acid-moisture"
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    scopes = [
        scope
        for scope in audit.reviewed_recipe_alternatives(decision)
        if scope["recipe_id"] in {water_recipe_id, acid_recipe_id}
    ]
    assert decision["confidence"] == "medium"
    assert [scope["exchange_match"]["amount"] for scope in scopes if scope["recipe_id"] == water_recipe_id] == [
        0.00693,
        8.000000000000001e-7,
        8.000000000000001e-7,
        1.8e-6,
    ]
    (acid_scope,) = [scope for scope in scopes if scope["recipe_id"] == acid_recipe_id]
    assert acid_scope["exchange_match"]["amount"] == 0.00297
    resource = audit.load_uvek_technosphere_resource()
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities={source})[source]
    data = []
    for scope in scopes:
        for owner in scope["foregrounds"]:
            identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
            exchange = {
                **dict(zip(audit.FIELDS, source, strict=True)),
                **scope["exchange_match"],
                "type": "technosphere",
            }
            foreground = {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, exchange],
            }
            assert audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=foreground, exchange=exchange
            ) == ("keep", rule_id)
            assert audit.screen_uvek_supplier(
                resource,
                candidates,
                decisions,
                set(),
                foreground=foreground,
                exchange={**exchange, "amount": 2 * exchange["amount"]},
            ) == ("outside_foreground_scope", rule_id)
        data.append(foreground)
    assert audit.screen_uvek_supplier(resource, candidates, decisions, set()) == ("outside_foreground_scope", rule_id)
    source_context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    document = audit.document(data, source_context)
    result = audit.execute_background_migration(document, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY)
    assert result.succeeded, result.report.to_json()
    converted = result.value.data[: len(data)]
    helpers = {row["brightpath_conversion"]["recipe_id"]: row for row in result.value.data[len(data) :]}
    assert set(helpers) == {water_recipe_id, acid_recipe_id}
    for old, new, scope in zip(data, converted, scopes, strict=True):
        helper = helpers[scope["recipe_id"]]
        assert new["exchanges"][1]["input"][1] == helper["code"]
        assert new["exchanges"][1]["amount"] == old["exchanges"][1]["amount"]
    assert [(row["type"], row["amount"]) for row in helpers[water_recipe_id]["exchanges"]] == [
        ("production", 1),
        ("technosphere", 2.571),
        ("biosphere", 0.001),
    ]
    _, heat, caustic, vapor, stack, effluent = helpers[acid_recipe_id]["exchanges"]
    acid_fraction = 3.65e-5 / (0.03 + 3.65e-5)
    assert heat["amount"] == pytest.approx(2.571 * (1 - acid_fraction))
    assert caustic["amount"] == pytest.approx(0.99 * acid_fraction * 39.997 / 36.461)
    assert (vapor["name"], vapor["amount"]) == ("Water", pytest.approx(0.001 * (1 - acid_fraction)))
    assert (stack["name"], stack["amount"]) == ("Hydrochloric acid", pytest.approx(0.01 * acid_fraction))
    assert (effluent["name"], effluent["amount"]) == ("Chloride", pytest.approx(0.99 * acid_fraction * 35.453 / 36.461))


def test_ronnskar_sulfite_releases_only_the_six_reviewed_positive_purchases():
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    archived_identity = ["market for sodium sulfide", "sodium sulfide", "GLO", "kilogram"]
    ids = {4505, 4632, 4923, 4944, 4959, 5032}
    (review,) = [
        row
        for row in proof["reviewed_supplier_intent_notes"]
        if row["archived_identity"] == archived_identity and {link["consumer_id"] for link in row["links"]} == ids
    ]
    data = []
    for link in review["links"]:
        owner = link["runtime_owner"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        purchase = {
            **dict(zip(audit.FIELDS, archived_identity, strict=True)),
            "type": "technosphere",
            "amount": link["archived_amount"],
            "database": link["archived_database"],
        }
        data.append(
            {
                **identity,
                "code": owner["code"],
                "exchanges": [{**identity, "type": "production", "amount": 1}, purchase],
            }
        )
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    assert not reviewed_clic_exchange_blockers(data, source)
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    original = audit.document(data, context)
    provider = audit.PackageCatalogProvider()
    converted = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert converted.succeeded, converted.report.to_json()
    assert len(converted.value.data) == len(data)
    amounts = [link["archived_amount"] for link in review["links"]]
    assert [(d["exchanges"][1]["name"], d["exchanges"][1]["amount"]) for d in converted.value.data] == [
        ("Sulphite, at plant", amount) for amount in amounts
    ]
    assert [d["exchanges"][1]["amount"] for d in original.data] == amounts
    other_use = audit.document([{**data[0], "code": "unreviewed-sodium-sulfide-purchase"}], context)
    assert not audit.execute_background_migration(other_use, audit.TARGET, provider, audit.POLICY).succeeded
    assert not any(
        row["archived_identity"] == archived_identity and any(link["consumer_id"] == 4951 for link in row["links"])
        for row in proof["open_supplier_intent_reviews"]
    )


@pytest.mark.parametrize("version", ["3.10", "3.12"])
def test_strontium_credit_and_sulfide_purchase_reuse_one_supply_without_netting(version):
    from scripts.review_clic_supplier_endpoints import reviewed_strontium_sulfide_credit

    rule = "bp-6d6bd5e2524913cf"
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (review, link)
        for review in proof["reviewed_supplier_intent_notes"]
        for link in review["links"]
        if link["consumer_id"] == 4951 and link["exchange_index"] == 3
    ]
    assert link["consumer_publication"] == 7152
    assert review["archived_identity"] == ["market for sodium sulfide", "sodium sulfide", "GLO", "kilogram"]
    assert review["archived_amount"] == -0.5
    assert "PR1_SrCO3_GLO / row 33" in link["archived_comment"]
    assert "95% carbonate" in review["basis"]
    assert round(0.95 * 105.989 / 147.628 / 0.80, 2) == 0.85
    assert round(0.95 * 78.046 / 147.628, 2) == -review["archived_amount"]
    decision = audit.load_uvek_quality_review()["decisions"][rule]
    assert decision["confidence"] == "medium"
    purchase, credit = audit.reviewed_recipe_alternatives(decision)
    expected = reviewed_strontium_sulfide_credit()
    assert {key: credit[key] for key in expected} == expected
    assert credit["recipe_id"] == purchase["recipe_id"] == "clic-sodium-sulfide-primary-production"
    assert credit["fingerprint"] == purchase["fingerprint"]
    assert len(purchase["foregrounds"]) == 12
    owner = link["runtime_owner"]
    (alias,) = link["runtime_code_aliases"]
    assert credit["foregrounds"] == [{"code": owner["code"], "identity": owner["identity"]}]
    assert credit["runtime_foreground_codes"] == {alias: owner["code"]}
    assert credit["exchange_match"] == {"amount": -0.5, "comment": link["archived_comment"]}
    assert {owner["code"], alias}.isdisjoint(o["code"] for o in purchase["foregrounds"] + decision["foregrounds"])
    sulfide = dict(zip(audit.FIELDS, review["archived_identity"], strict=True))

    def process(identity, code, exchange):
        output = dict(zip(audit.FIELDS, identity, strict=True))
        return {
            **output,
            "code": code,
            "exchanges": [
                {**output, "type": "production", "amount": 1},
                {**sulfide, "type": "technosphere", **exchange},
            ],
        }

    (buyer,) = [row for row in purchase["foregrounds"] if row["code"] == "rawclic-reviewed-0457"]
    data = [
        process(owner["identity"], owner["code"] if version == "3.10" else alias, credit["exchange_match"]),
        process(buyer["identity"], buyer["code"], {"amount": 0.1}),
    ]
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", version, "cutoff"), audit.OUTPUT_BIOSPHERE)
    doc = audit.document(data, context)
    original = deepcopy(data)
    provider = audit.PackageCatalogProvider()
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    carbonate, mineral, helper = result.value.data
    assert helper["brightpath_conversion"]["recipe_id"] == credit["recipe_id"]
    for row, amount in ((carbonate, -0.5), (mineral, 0.1)):
        production, demand = row["exchanges"]
        assert production["amount"] == 1
        assert demand["amount"] == amount
        assert demand["input"][1] == helper["code"]
    assert link["archived_comment"] in carbonate["exchanges"][1]["comment"]
    assert any(
        issue.code == "migration.uvek_supplier_quality_approved"
        and issue.details.get("rule_id") == rule
        and "freshwater ecotoxicity" in issue.message
        and "from negative to positive" in issue.message
        for issue in result.report.issues
    )
    assert doc.data == original
    repeated = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
    assert repeated.succeeded and repeated.value.data == result.value.data

    for change in ({"amount": 0.5}, {"amount": -0.49}, {"comment": None}, {"code": "other-carbonate"}, None):
        altered = deepcopy(original)
        exchanges = altered[0]["exchanges"]
        if change and "code" in change:
            altered[0].update(change)
        elif change:
            exchanges[1].update(change)
        else:
            exchanges.append(exchanges[1].copy())
        other = doc.replace(data=altered)
        failed = audit.execute_background_migration(other, audit.TARGET, provider, audit.MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is other and not failed.report.changes
        assert any(issue.details.get("rule_id") == rule for issue in failed.report.issues)
    assert doc.data == original


def test_strontium_reductant_uses_coke_only_for_reviewed_heat_exchange():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        row
        for row in proof["background_supplier_corrections"]
        if any(link["consumer_id"] == 4951 and link["exchange_index"] == 1 for link in row["links"])
    ]
    (link,) = review["links"]
    assert link["consumer_publication"] == 7152
    assert link["archived_amount"] == 6.14
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    heat = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "database": link["archived_database"],
        "type": "technosphere",
        "amount": link["archived_amount"],
        "comment": link["archived_comment"],
    }
    production = {**identity, "type": "production", "amount": 1}
    data = [
        {
            **identity,
            "code": code,
            "exchanges": [production.copy(), {**heat, "comment": comment}],
        }
        for code, comment in (
            (owner["code"], None),
            (link["runtime_code_aliases"][0], None),
            (owner["code"], "Separate heat demand"),
            ("unreviewed-heat-user", None),
        )
    ]
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    original = audit.document(data, context)
    result = audit.execute_background_migration(original, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY)
    assert result.succeeded, result.report.to_json()
    assert [(row["exchanges"][1]["name"], row["exchanges"][1]["amount"]) for row in result.value.data] == [
        ("Hard coal coke, at plant", 6.14),
        ("Hard coal coke, at plant", 6.14),
        ("Heat, at hard coal industrial furnace 1-10MW", 6.14),
        ("Heat, at hard coal industrial furnace 1-10MW", 6.14),
    ]
    assert original.data[0]["exchanges"][1] == heat


def test_quzhou_caustic_uses_active_mass_across_version_migration():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        row
        for row in proof["background_supplier_corrections"]
        if any(link["consumer_id"] == 4455 for link in row["links"])
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    demand = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": 1.4684,
        "database": link["archived_database"],
    }
    data = [
        {
            **identity,
            "code": owner["code"],
            "exchanges": [{**identity, "type": "production", "amount": 1}, demand],
        }
    ]
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    profile = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    original = audit.document(data, profile)
    result = audit.execute_background_migration(original, audit.TARGET, audit.PackageCatalogProvider(), audit.POLICY)
    assert result.succeeded, result.report.to_json()
    demands = [x for x in result.value.data[0]["exchanges"] if x["type"] == "technosphere"]
    assert demands and {x["name"] for x in demands} == {"Sodium hydroxide, 50% in H2O, membrane cell, at plant"}
    assert sum(x["amount"] for x in demands) == pytest.approx(0.469888)
    assert original.data[0]["exchanges"][1] == demand
    assert any(
        row["archived_identity"][0] == "market for cobalt acetate"
        and any(link["consumer_id"] == 4455 for link in row["links"])
        for row in proof["open_supplier_intent_reviews"]
    )


def test_yangtze_wastewater_keeps_cake_and_salt_and_returns_neutralization_residue():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (removal,) = [
        link
        for row in proof["inactive_background_supplier_reviews"]
        for link in row["links"]
        if link["consumer_id"] == 4430 and link["exchange_index"] == 5
    ]
    cake = removal["remove_spurious_purchase_when_present"]
    owner = removal["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    slag = {
        **dict(zip(audit.FIELDS, cake["archived_identity"], strict=True)),
        "type": "technosphere",
        "database": cake["archived_database"],
    }
    sludge = {**slag, "amount": -0.00423118589967255, "comment": cake["archived_comment"]}
    salt = {
        **slag,
        "name": "market for inert waste, for final disposal",
        "reference product": "inert waste, for final disposal",
        "location": "RoW",
        "amount": -0.0110881959900242,
    }
    returned = {**slag, "amount": -0.00102668481389113, "comment": removal["archived_comment"]}
    production = {**identity, "type": "production", "amount": 1}
    for code in (owner["code"], *removal["runtime_code_aliases"]):
        activity = {**identity, "code": code, "exchanges": [production, returned, sludge, salt]}
        document = audit.document([activity], context)
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        converted, *helpers = result.value.data
        by_code = {row["code"]: row["brightpath_conversion"]["recipe_id"] for row in helpers}
        supplies = [row for row in converted["exchanges"] if row["type"] == "technosphere"]
        assert [(by_code[row["input"][1]], row["amount"]) for row in supplies] == [
            ("clic-arsenic-sulfide-rigid-landfill", -sludge["amount"]),
            ("clic-chinese-collected-underground-disposal", -salt["amount"]),
        ]
        assert document.data[0]["exchanges"] == [production, returned, sludge, salt]
        assert prepare_clic_foregrounds([activity], source)
        assert activity["exchanges"] == [production, sludge, salt]
        assert not prepare_clic_foregrounds([activity], source)

    for rows in ([sludge, {**salt, "amount": -1}], [returned, salt], [returned, sludge, sludge, salt]):
        changed = audit.document([{**identity, "code": owner["code"], "exchanges": [production, *rows]}], context)
        outcome = audit.execute_background_migration(changed, audit.TARGET, provider, audit.POLICY)
        assert not outcome.succeeded and not outcome.report.changes and outcome.value is changed


def test_siasteragi_copper_keeps_fuel_and_both_solids_and_returns_acid_on_site():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    reviewed = {
        link["exchange_index"]: (r, link)
        for key in (
            "reviewed_supplier_intent_notes",
            "inactive_background_supplier_reviews",
            "background_supplier_corrections",
        )
        for r in proof[key]
        for link in r["links"]
        if link["consumer_id"] == 4496
    }
    assert reviewed.keys() == {4, 5, 8, 9, 10}
    owner = reviewed[4][1]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def purchase(review, link):
        return {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "database": link["archived_database"],
            "amount": link["archived_amount"],
            "comment": link.get("archived_comment"),
        }

    rows = [purchase(*reviewed[i]) for i in (4, 5, 8, 9, 10)]
    assert [r["amount"] for r in rows] == [1.394, 0.0342, -190, -0.57, -0.00576]
    acid = reviewed[9][1]["remove_spurious_purchase_when_present"]
    rows.append(purchase(acid, acid))
    assert rows[-1]["amount"] == 11.4

    def convert(code, exchanges):
        data = [{**identity, "code": code, "exchanges": [{**identity, "type": "production", "amount": 1}, *exchanges]}]
        original = deepcopy(data)
        result = audit.execute_background_migration(audit.document(data, context), audit.TARGET, provider, audit.POLICY)
        assert data == original
        return result

    for code in (owner["code"], *reviewed[4][1]["runtime_code_aliases"]):
        result = convert(code, rows)
        assert result.succeeded, result.report.to_json()
        mapped = [e for e in result.value.data[0]["exchanges"] if e["type"] == "technosphere"]
        assert len(mapped) == 5
        assert [(e["name"], e["amount"]) for e in mapped[:2]] == [
            ("Diesel, fossil, at regional storage", 1.394),
            ("Explosives, tovex, at plant", 0.0342),
        ]
        helpers = {h["brightpath_conversion"]["recipe_id"]: h for h in result.value.data[1:]}
        pad = helpers["clic-siasteragi-lined-heap-capacity"]
        for purchase, recipe_id, amount in (
            (mapped[2], "clic-siasteragi-oxide-ore-storage", 190),
            (mapped[3], "clic-siasteragi-settled-process-solids", 0.00576),
        ):
            service = helpers[recipe_id]
            assert audit._identity(purchase) == audit._identity(service)
            assert purchase["amount"] == amount
            (capacity,) = [e for e in service["exchanges"] if e["type"] == "technosphere"]
            assert audit._identity(capacity) == audit._identity(pad)
            assert capacity["amount"] == 1
        assert mapped[4]["name"].startswith("Sulfuric acid, delivered to Siasteragi")
        assert mapped[4]["amount"] == 11.4

    assert not convert(code, rows[:-1]).succeeded
    assert not convert(code, [*rows, rows[3]]).succeeded
    for position in (2, 4):
        assert not convert(code, rows[:position] + rows[position + 1 :]).succeeded
        assert not convert(code, [*rows, rows[position]]).succeeded
    for i in (0, 2, 3, 4):
        changed = deepcopy(rows)
        changed[i]["amount"] *= 1.02
        rejected = convert(code, changed)
        assert not rejected.succeeded and not rejected.report.changes


def test_siasteragi_uses_reviewed_blasting_material_supplier():
    from brightpath.background.clic_preparation import reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (row, link)
        for row in proof["background_supplier_corrections"]
        for link in row["links"]
        if link["consumer_id"] == 4496 and link["exchange_index"] == 5
    ]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    demand = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": 0.0342,
        "database": link["archived_database"],
    }
    reference = {**identity, "type": "production", "amount": 1}
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    target = ("Explosives, tovex, at plant", "Explosives, tovex, at plant", "CH", "kilogram")
    for code in (owner["code"], *link["runtime_code_aliases"]):
        dataset = {**identity, "code": code, "exchanges": [reference, demand]}
        original = audit.document([dataset], context)
        converted = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert converted.succeeded, converted.report.to_json()
        exchange = converted.value.data[0]["exchanges"][1]
        assert audit._identity(exchange) == target
        assert exchange["amount"] == demand["amount"]
        assert original.data[0]["exchanges"][1] == demand

    assert not reviewed_exchange_edits({**dataset, "code": "unrelated-owner"}, source)
    assert not reviewed_exchange_edits({**dataset, "exchanges": [reference, {**demand, "amount": 0.04}]}, source)


def test_genesis_reuses_unspecified_release_agent_only_for_exact_biofibre_purchases():
    source = ("market for solvent, organic", "solvent, organic", "GLO", "kilogram")
    target = ("Solvents, organic, unspecified, at plant",) * 2 + ("GLO", "kilogram")
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    reviews = [
        (row, link)
        for row in proof["reviewed_supplier_intent_notes"]
        if tuple(row["archived_identity"]) == source
        for link in row["links"]
        if link["consumer_id"] in {4296, 4309}
    ]
    assert {link["consumer_id"] for _, link in reviews} == {4296, 4309}
    provider = audit.PackageCatalogProvider()
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    for review, link in reviews:
        owner = link["runtime_owner"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        demand = {
            **dict(zip(audit.FIELDS, source, strict=True)),
            "type": "technosphere",
            "amount": review["archived_amount"],
            "comment": "Input to biofibre composite manufacture.",
            "database": link["archived_database"],
        }
        reference = {**identity, "type": "production", "amount": 1}
        dataset = {**identity, "code": owner["code"], "exchanges": [reference, demand]}
        original = audit.document([dataset], context)
        converted = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert converted.succeeded, converted.report.to_json()
        assert len(converted.value.data) == 1
        exchange = converted.value.data[0]["exchanges"][1]
        assert audit._identity(exchange) == target
        assert exchange["amount"] == demand["amount"] == 53.6228427
        assert original.data[0]["exchanges"][1] == demand
        for changed in (
            {**dataset, "code": "different-airframe"},
            {**dataset, "exchanges": [reference, {**demand, "comment": "Specified release formulation."}]},
            {**dataset, "exchanges": [reference, {**demand, "amount": 53.7}]},
        ):
            assert not audit.execute_background_migration(
                audit.document([changed], context), audit.TARGET, provider, audit.POLICY
            ).succeeded


@pytest.mark.parametrize("record", [2005, 4554])
def test_graphite_flotation_preserves_water_vapour_when_restoring_water_output(record):
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        row
        for row in proof["background_supplier_corrections"]
        if row["links"][0]["consumer_id"] == record and "elementary_flow" in row["links"][0]
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    profile = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    wastewater = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "database": link["archived_database"],
        "amount": link["archived_amount"],
    }
    tailings = review["required_companion"]
    solids = {
        **dict(zip(audit.FIELDS, tailings["archived_identity"], strict=True)),
        "type": "technosphere",
        "database": tailings["archived_database"],
        "amount": tailings["archived_amount"],
    }
    vapour = {
        "type": "biosphere",
        "name": "Water",
        "categories": ("air",),
        "unit": "cubic meter",
        "amount": 0.000320145,
    }
    dataset = {
        **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
        "code": owner["code"],
        "exchanges": [wastewater, solids, vapour],
    }
    working = deepcopy(dataset)
    assert not reviewed_clic_exchange_blockers([working], profile)
    (change,) = prepare_clic_foregrounds([working], profile)
    water, remaining_solids, remaining_vapour = working["exchanges"]
    assert change.code == "migration.clic_reviewed_exchange"
    assert audit._biosphere_identity(water) == ("Water", ("water",), "cubic meter")
    assert water["type"] == "biosphere" and water["amount"] == 0.021707
    assert remaining_solids == solids and remaining_vapour == vapour
    assert not prepare_clic_foregrounds([working], profile)

    duplicate = {**dataset, "exchanges": [*dataset["exchanges"], deepcopy(water)]}
    assert reviewed_clic_exchange_blockers([duplicate], profile)
    assert not prepare_clic_foregrounds([duplicate], profile)
    changed_context = {**dataset, "exchanges": [wastewater, vapour]}
    assert reviewed_clic_exchange_blockers([changed_context], profile)
    assert not prepare_clic_foregrounds([changed_context], profile)


@pytest.mark.parametrize(
    "record, gas_mass, release_mass",
    [(3862, -0.199, 0.00597), (3863, -0.415, 0.01245)],
)
def test_kuipers_copper_gas_counts_only_its_share_of_the_common_stack(record, gas_mass, release_mass):
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        row
        for row in proof["background_supplier_corrections"]
        if row["links"][0]["consumer_id"] == record and "elementary_flow" in row["links"][0]
    ]
    (link,) = review["links"]
    owner = link["runtime_owner"]
    source = audit.TechnosphereProfile("ecoinvent", "3.12", "cutoff")
    gas = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": gas_mass,
        "database": link["archived_database"],
        "comment": link["archived_comment"],
    }
    companion = review["required_companion"]
    feed = {
        **dict(zip(audit.FIELDS, companion["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": 3.15 if record == 3862 else 1,
        "database": companion["archived_database"],
        "input": tuple(companion["archived_input"]),
        "comment": companion["archived_comment"],
    }
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    for code in (owner["code"], *link["runtime_code_aliases"]):
        original = {**identity, "code": code, "exchanges": [gas, feed]}
        working = deepcopy(original)
        assert not reviewed_clic_exchange_blockers([working], source)
        (change,) = prepare_clic_foregrounds([working], source)
        assert change.details["amount"] == gas_mass and change.details["corrected_amount"] == release_mass
        release, unchanged = working["exchanges"]
        assert release["type"] == "biosphere" and unchanged == feed
        assert audit._biosphere_identity(release) == (
            "Sulfur dioxide",
            ("air", "non-urban air or from high stacks"),
            "kilogram",
        )
        assert release["amount"] == release_mass == pytest.approx(-gas_mass * 0.03)
        assert not prepare_clic_foregrounds([working], source)
        for invalid in (
            [gas],
            [gas, {**feed, "amount": 2}],
            [gas, {**feed, "input": ("another", "feed")}],
            [gas, feed, feed],
            [gas, gas, feed],
            [gas, feed, release],
            [{**gas, "formula": "x"}, feed],
            [{**gas, "amount": -gas_mass}, feed],
        ):
            changed = {**original, "exchanges": invalid}
            assert reviewed_clic_exchange_blockers([changed], source)
            assert not prepare_clic_foregrounds([changed], source)
        for altered in ({**gas, "amount": -1}, {**gas, "comment": "other"}):
            assert not prepare_clic_foregrounds([{**original, "exchanges": [altered, feed]}], source)
        assert not prepare_clic_foregrounds([{**original, "code": "other"}], source)


@pytest.mark.parametrize("record, other_metals, expected", [(4277, 3.215, 4245.6018), (4306, 3.0462, 4237.4994)])
def test_charger_retirement_requires_both_steel_routes_and_separate_residues(record, other_metals, expected):
    from brightpath.background.clic_preparation import (
        prepare_clic_foregrounds,
        reviewed_clic_exchange_blockers,
        reviewed_exchange_edits,
    )

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    rows = {
        link["exchange_index"]: {**review, **link}
        for review in proof["background_supplier_combinations"]
        for link in review["links"]
        if link["consumer_id"] == record
    }
    assert set(rows) == {93, 98, 99}
    owner = rows[93]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    source = audit.TechnosphereProfile("ecoinvent", "3.12", "cutoff")

    def demand(row):
        return {
            **dict(zip(audit.FIELDS, row["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": row["archived_amount"],
            "comment": row["archived_comment"],
            "database": row["archived_database"],
        }

    inputs = [demand(rows[i]) for i in (99, 93, 98)]
    assert inputs[0]["amount"] == -48 * 753.12
    assert inputs[1]["amount"] == (-20432.1544 if record == 4277 else -21018.4264)
    assert inputs[2]["amount"] == -9236.432
    companions = [demand(row) for link in rows.values() for row in link["required_companions"]]
    assert sum(e["amount"] == 0 for e in companions) == 3
    assert expected == pytest.approx(40830.818 * 0.1 + 4 * 2.05 + 48 * other_metals)
    for code in (owner["code"], *rows[93]["runtime_code_aliases"]):
        raw = {**identity, "code": code, "exchanges": [*inputs, *companions]}
        assert not reviewed_clic_exchange_blockers([raw], source)
        prepared = deepcopy(raw)
        prepare_clic_foregrounds([prepared], source)
        core, residue, steel, *_ = prepared["exchanges"]
        assert (core["amount"], residue["amount"], steel["amount"]) == (-48 * 1512.75, -expected, -40830.818)
        assert "ash disposal" in core["comment"] and "converter" in residue["comment"]
        assert not prepare_clic_foregrounds([prepared], source)
        for pos, row in enumerate(raw["exchanges"]):
            altered = deepcopy(raw)
            altered["exchanges"][pos]["amount"] = row["amount"] * 2 or 1
            assert not {0, 1, 2}.intersection(reviewed_exchange_edits(altered, source))
            assert reviewed_clic_exchange_blockers([altered], source)
        assert reviewed_clic_exchange_blockers([{**raw, "exchanges": [*inputs, *companions, companions[0]]}], source)
        assert not reviewed_exchange_edits({**raw, "code": "another-owner"}, source)


@pytest.mark.parametrize(
    "record, position, supplier, factor",
    [
        (4535, 18, "Hydrochloric acid, 30% in H2O, at plant", 0.30),
        (4535, 21, "Disposal, sulfidic tailings, off-site", -(1 - 0.000236 / 100) / 0.70),
        (4537, 5, "clic-alluvial-septic-treatment", 1),
        (4537, 14, "Disposal, sulfidic tailings, off-site", -(0.0082 + 0.0002) / 0.70),
    ],
)
def test_colombian_gold_uses_only_the_reviewed_treatment_and_acid_amounts(record, position, supplier, factor):
    reviews = json.loads(audit.FOREGROUND_RENAMES.read_bytes())["reviewed_supplier_intent_notes"]
    ((review, link),) = [
        (review, link)
        for review in reviews
        for link in review["links"]
        if link["consumer_id"] == record and link["exchange_index"] == position
    ]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    exchange = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": review["archived_amount"] if "archived_amount" in review else link["archived_amount"],
        "database": link["archived_database"],
    }
    if link["archived_comment"]:
        exchange["comment"] = link["archived_comment"]
    source = audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    context = audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def convert(code, *inputs):
        data = [{**identity, "code": code, "exchanges": [{**identity, "type": "production", "amount": 1}, *inputs]}]
        before = deepcopy(data)
        document = audit.document(data, context)
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert document.data == data == before
        return document, result

    for code in (owner["code"], *link["runtime_code_aliases"]):
        _, result = convert(code, exchange)
        assert result.succeeded, [issue.code for issue in result.report.issues]
        converted, *helpers = result.value.data
        _, purchase = converted["exchanges"]
        if position == 5:
            (helper,) = helpers
            assert helper["brightpath_conversion"]["recipe_id"] == supplier
            assert purchase["input"][1] == helper["code"]
            releases = {row["name"]: row["amount"] for row in helper["exchanges"] if row["type"] == "biosphere"}
            assert len(helper["exchanges"]) == 5
            methane = releases["Methane, non-fossil"]
            co2 = releases["Carbon dioxide, non-fossil"]
            toc = releases["TOC, Total Organic Carbon"]
            assert methane == pytest.approx(0.60 * 0.73 * 48 / 180)
            assert toc == pytest.approx(0.40 * 72 / 180)
            assert releases["COD, Chemical Oxygen Demand"] == pytest.approx(toc * 32 / 12)
            assert methane * 12 / 16 + co2 * 12 / 44 + toc == pytest.approx(72 / 180)
        else:
            assert not helpers and purchase["name"] == supplier
        assert purchase["amount"] == pytest.approx(exchange["amount"] * factor)
        assert purchase["amount"] > 0 and purchase["unit"] == "kilogram"

    for code, inputs in (
        ("another-mine", [exchange]),
        (owner["code"], [exchange, deepcopy(exchange)]),
        (owner["code"], [{**exchange, "amount": -exchange["amount"]}]),
        (owner["code"], [{**exchange, "amount": exchange["amount"] * 2}]),
        (owner["code"], [{**exchange, "comment": "Another stream"}]),
    ):
        document, blocked = convert(code, *inputs)
        assert not blocked.succeeded and blocked.value is document and not blocked.report.changes
        assert any(issue.details.get("disposition") == "outside_foreground_scope" for issue in blocked.report.issues)


def test_bolzano_counts_silicate_and_iron_in_one_waste_service():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (review, link)
        for review in proof["background_supplier_combinations"]
        for link in review["links"]
        if link["consumer_id"] == 4678
    ]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}

    def purchase(row):
        return {
            **dict(zip(audit.FIELDS, row["archived_identity"], strict=True)),
            "type": "technosphere",
            "database": row["archived_database"],
            "amount": row["archived_amount"],
            "comment": row["archived_comment"],
        }

    alloy, iron = map(purchase, link["required_companions"])
    silicate = purchase({**link, "archived_identity": review["archived_identity"]})
    assert (alloy["amount"], silicate["amount"], iron["amount"]) == (0.70, -5.26, 0.18)
    context = audit.BackgroundContext(audit.TechnosphereProfile("ecoinvent", "3.10", "cutoff"), audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def convert(code, *inputs):
        row = {**identity, "code": code, "exchanges": [production, *inputs]}
        before = deepcopy(row)
        document = audit.document([row], context)
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY)
        assert document.data == [before] and row == before
        return document, result

    for code in (owner["code"], *link["runtime_code_aliases"]):
        _, result = convert(code, iron, silicate, alloy)
        assert result.succeeded, result.report.to_json()
        mine, *helpers = result.value.data
        _, residue, reducing_alloy = mine["exchanges"]
        codes = {row["brightpath_conversion"]["recipe_id"]: row["code"] for row in helpers}
        assert residue["input"][1] == codes["clic-inert-mineral-waste-collection-and-landfill"]
        assert residue["amount"] == pytest.approx(5.26 + 0.18)
        assert reducing_alloy["input"][1] == codes["clic-ferrosilicon-75-chinese-procurement"]
        assert reducing_alloy["amount"] == 0.70

    for inputs in (
        (silicate, alloy),
        (iron, silicate),
        (iron, silicate, alloy, iron),
        (iron, {**silicate, "amount": -5}, alloy),
        ({**iron, "uncertainty type": 2}, silicate, alloy),
        (iron, silicate, {**alloy, "amount": 0.71}),
    ):
        doc, blocked = convert(owner["code"], *inputs)
        assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
