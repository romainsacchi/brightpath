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
    gas = (
        ("bp-e5c0f91e3ad85dad", 4326),
        ("bp-d072bb271c449f54", 4335),
        ("bp-ffaef0670fe0ba5c", 4350),
    )
    (shared_reason,) = {exclusions[key] for key in gas}
    assert "cover delivery" in shared_reason and "gross or net unspecified" in shared_reason
    extractant = exclusions[("bp-7ef361e0dafa8736", 4781)]
    assert "P507 extractant" in extractant and "separate kerosene" in extractant
    assert "no verified supply for its two main feedstocks" in extractant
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
    tungsten = exclusions[("bp-b415c79ef3395000", 4983)]
    assert "PR1_WC_CN row 53" in tungsten and "0.06041 kg" in tungsten
    assert "0.060 kg of 17% ammonium sulfide" in tungsten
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

    audit.main(tmp_path, "3.12", True, output)

    result = json.loads(output.read_text())
    for record_id in records:
        record = result["datasets"][str(record_id)]
        assert record["direct_findings"] == {"keep": 2}
        assert record["dependency_coverage"]["passed"]


@pytest.mark.parametrize(
    "rule_id, kind, amount",
    [
        ("bp-3696e77f293c5503", "native_alternative", 0.000906),
        ("bp-c4d523bcaba06d16", "recipe_alternative", 0.184375),
        ("bp-aa056a9baa1ba455", "native_alternative", -0.0013),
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
    recipe_id = "clic-shandong-washed-coking-coal-supply"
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
    assert inputs["Hard coal, at mine"] == 1
    assert inputs["Operation, coal freight train, electricity"] == pytest.approx(0.656 * 0.648)
    assert inputs["Operation, coal freight train, diesel"] == pytest.approx(0.656 * 0.352)
    assert inputs["Railway track"] == pytest.approx(0.656 * 9.3e-05)
    assert "Operation, coal freight train, steam" not in inputs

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
    other = migrate({**owner, "code": "unrelated-fuel-oil-buyer"}, purchase)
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
        owner["exchanges"] = [exchange]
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
    owner_id = 3913
    reason = audit.CLIC_24278693_REUSE_EXCLUSIONS[(rule_id, owner_id)]
    assert "proxy for lithium- or magnesium-based organometallic reagents" in reason
    assert "Same mass units do not establish the same chemical function" in reason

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


def test_reviewed_biosphere_quantity_uses_the_exact_resource_exchange():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (correction,) = [
        review for review in proof["foreground_quantity_corrections"] if review["archived_identity"][0] == "Beryllium"
    ]
    (link,) = correction["links"]
    archived = link["archived_biosphere_exchange"]
    exchanges = [{}] * link["exchange_index"] + [archived.copy()]
    latest = {link["consumer_id"]: {"id": link["consumer_publication"], "inventory_snapshot": {"exchanges": exchanges}}}

    quantity_review = {"foreground_quantity_corrections": [correction]}
    revised = audit.apply_reviewed_foreground_amounts(latest, quantity_review, kind="quantity")
    result = revised[link["consumer_id"]]["inventory_snapshot"]["exchanges"][link["exchange_index"]]
    assert result == {**archived, "amount": pytest.approx(1 / 0.87 / 4.77)}
    assert exchanges[-1] == archived

    exchanges[-1] = {**archived, "categories": ["air"]}
    with pytest.raises(ValueError, match="disagrees with publication"):
        audit.apply_reviewed_foreground_amounts(latest, quantity_review, kind="quantity")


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
    generic_purchase = {**activity, "code": "another-remelter"}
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
    other_activity = {**activity, "code": "unreviewed-landfill"}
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


def test_xinjiang_p204_reuses_only_the_exact_published_producer_link():
    from brightpath.background.clic_preparation import reviewed_clic_market_links

    (link,) = [entry for entry in reviewed_clic_market_links() if entry["consumer_id"] == 4447]
    assert (link["consumer_publication"], link["exchange_index"], link["supplier_publication"]) == (6648, 27, 7029)
    assert link["archived_amount"] == 0.6 / 1000
    assert link["supplier_identity"] == ["p204 extractant production", "extractant, P204", "CN", "kilogram"]
    assert link["use_published_producer"] is True
    assert audit.matches_reviewed_clic_producer(tuple(link["archived_identity"]), tuple(link["supplier_identity"]))


def test_tongxiang_exports_two_reviewed_purchases_to_premise_and_keeps_p507_blocked():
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
    (pending,) = [
        entry
        for review in proof["open_supplier_intent_reviews"]
        for entry in review["links"]
        if entry["consumer_id"] == 4452
    ]
    assert (pending["consumer_publication"], pending["exchange_index"], pending["archived_amount"]) == (
        6653,
        11,
        0.001732022222222222,
    )


def test_clic_andrae_reuses_only_the_reviewed_reagent_purchases():
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    index = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)
    acid, cyanide = "bp-7532c17fac15ff33", "bp-ba1de44d9cf37e65"
    source = tuple(decisions[acid]["witnesses"]["source"]["identity"])
    cyanide_source = tuple(decisions[cyanide]["witnesses"]["source"]["identity"])
    alternatives = [
        review
        for review in audit.reviewed_native_alternatives(decisions[acid])
        if review["evidence"][0].startswith("https://doi.org/10.1021/es0709829.s001")
    ]
    dose_by_owner = {
        "rawclic-reviewed-0219": (0.6656876068754984, 18.97209679595171),
        "rawclic-reviewed-0221": (0.6656876068754984, 46.59813248128488),
        "rawclic-reviewed-0618": (0.008638762863248748, 0.2462047416025893),
    }
    assert decisions[acid]["confidence"] == decisions[cyanide]["confidence"] == "medium"
    assert len(alternatives) == 3
    for review in alternatives:
        (scope,) = review["foregrounds"]
        acid_amount, cyanide_amount = dose_by_owner[scope["code"]]
        purchase = {**dict(zip(audit.FIELDS, source, strict=True)), **review["exchange_match"], "type": "technosphere"}
        assert purchase["amount"] == acid_amount
        credit = {**purchase, "amount": -acid_amount}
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
            (credit, index[source], ("outside_foreground_scope", acid)),
            (reagent, index[cyanide_source], ("keep", cyanide)),
        ):
            result = audit.screen_uvek_supplier(
                resource, candidates, decisions, set(), foreground=owner, exchange=demand
            )
            assert result == expected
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


def test_clic_andrae_scopes_keep_mercury_and_quicklime_but_defer_iron():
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
        for (rule_id, outcome), amount in zip(
            ((mercury, "keep"), (iron, "outside_foreground_scope"), (lime, "keep")),
            amounts[code],
            strict=True,
        ):
            source = tuple(decisions[rule_id]["witnesses"]["source"]["identity"])
            demand = {**dict(zip(audit.FIELDS, source, strict=True)), "type": "technosphere", "amount": amount}
            result = audit.screen_uvek_supplier(
                resource, index[source], decisions, set(), foreground={**owner, "exchanges": [demand]}, exchange=demand
            )
            assert result == (outcome, rule_id)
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


def test_clic_south_china_lead_keeps_the_acid_purchase_but_not_the_credit():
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
    credit = {**demand, "amount": -2.72536831621965}
    foreground = {
        **dict(zip(audit.FIELDS, scope["identity"], strict=True)),
        "code": scope["code"],
        "exchanges": [demand, credit],
    }
    assert demand["amount"] == 0.0001511040901129846
    assert audit.screen_uvek_supplier(
        resource, candidates, decisions, set(), foreground=foreground, exchange=demand
    ) == ("keep", rule_id)
    for owner, exchange in (
        (foreground, credit),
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
    }
    market_link = {**market_link, "exchange_index": 0}
    owner = {
        "id": market_link["consumer_publication"],
        "background_family": "ecoinvent",
        "background_version": "3.12",
        "background_system_model": "cutoff",
        "biosphere_family": "ecoinvent",
        "biosphere_version": "3.12",
        "inventory_snapshot": {"exchanges": [demand]},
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
        )
    }
    coverage = dependency_coverage(records, [], "all", published_ids={1, 3, 4, 5})
    water, neutralized = coverage["foreground_supplier_intent_review_groups"]
    assert water["affected_published_inventories"] == [1, 3]
    assert water["links"] == [
        {"consumer_id": 1, "consumer_publication": 11, "exchange_index": 2},
        {"consumer_id": 2, "consumer_publication": 12, "exchange_index": 4},
    ]
    assert neutralized["affected_published_inventories"] == [4]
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
            (service_review,) = reviewed_clic_exchange_blockers([data], source)
            assert service_review.path == "datasets[0].exchanges[1]"
            assert "corrected volume is aggregate" in service_review.message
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

    expected_landfill = {(4348, 14), (4366, 12)}
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    cases = {
        (link["consumer_id"], link["exchange_index"]): (review, link)
        for review in proof["open_supplier_intent_reviews"]
        for link in review["links"]
        if review["archived_identity"][0] == "market for filter dust from Al electrolysis"
        and link["consumer_id"] in {4348, 4357, 4366}
    }
    assert cases.keys() == expected_landfill
    for review, link in cases.values():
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
        for code in (owner["code"], *link.get("runtime_code_aliases", ())):
            dataset = {**dict(zip(audit.FIELDS, owner["identity"], strict=True)), "code": code}
            (issue,) = reviewed_clic_exchange_blockers([{**dataset, "exchanges": [exchange]}], source)
            assert "solid waste for landfilling" in issue.message
            changed = {**exchange, "amount": exchange["amount"] * 2}
            assert not reviewed_clic_exchange_blockers([{**dataset, "exchanges": [changed]}], source)

    rule_id = "bp-cb7ad7a00d051142"
    resource = audit.load_uvek_technosphere_resource()
    decision = audit.load_uvek_quality_review()["decisions"][rule_id]
    assert decision["confidence"] == "medium"
    alternatives = decision["recipe_alternative"]
    assert len(alternatives) == 3
    assert {item["recipe_id"] for item in alternatives} == {"clic-cast-house-filter-dust-recovery-handoff"}
    assert {item["foregrounds"][0]["code"]: item["exchange_match"]["amount"] for item in alternatives} == {
        "rawclic-reviewed-0024": -0.0002789354321095542,
        "rawclic-reviewed-0033": -0.001014288756588817,
        "rawclic-reviewed-0042": -0.000133537492374825,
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
            foreground = {**owner, "code": code, "exchanges": [exchange]}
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
                foreground={**foreground, "exchanges": [changed]},
                exchange=changed,
            )
            assert outcome == ("outside_foreground_scope", rule_id)


def test_iai_industrial_waste_keeps_the_hazardous_treatment_question():
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    groups = [row for row in proof["open_supplier_intent_reviews"] if "The archived pair independently" in row["basis"]]
    linked = [(r, link) for r in groups for link in r["links"]]
    assert len(linked) == 23
    assert {link["consumer_id"] for _, link in linked} == {
        4329,
        4330,
        4335,
        4340,
        4341,
        4345,
        4346,
        4348,
        4359,
        4361,
        4364,
        4366,
    }
    pair = sorted(
        [(row, link) for row, link in linked if link["consumer_id"] == 4340],
        key=lambda match: match[1]["exchange_index"],
    )
    assert [link["exchange_index"] for _, link in pair] == [10, 11]
    owner = pair[0][1]["runtime_owner"]
    ds = {
        **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
        "code": owner["code"],
        "exchanges": [
            {
                **dict(zip(audit.FIELDS, row["archived_identity"], strict=True)),
                "type": "technosphere",
                "amount": link["archived_amount"],
                "database": link["archived_database"],
            }
            for row, link in pair
        ],
    }
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    assert [e["amount"] for e in ds["exchanges"]] == [-0.0001203116814681472] * 2
    assert {i.path for i in reviewed_clic_exchange_blockers([ds], source)} == {"datasets[0].exchanges[1]"}
    assert not reviewed_clic_exchange_blockers([{**ds, "code": "other-refinery"}], source)


def test_iai_cathode_boundary_finding_covers_the_remaining_fresh_carbon_purchases():
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [r for r in proof["open_supplier_intent_reviews"] if "not a finished pot assembly" in r["basis"]]
    assert [link["consumer_id"] for link in review["links"]] == [4331, 4337, 4342, 4347, 4356, 4360, 4365]
    for link in review["links"]:
        owner = link["runtime_owner"]
        exchange = {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "database": link["archived_database"],
            "amount": link["archived_amount"],
        }
        ds = {
            **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
            "code": owner["code"],
            "exchanges": [exchange],
        }
        source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
        (finding,) = reviewed_clic_exchange_blockers([ds], source)
        assert finding.details["consumer_publication"] == link["consumer_publication"]
        assert not reviewed_clic_exchange_blockers([{**ds, "code": "other-smelter"}], source)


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


def test_calcium_roasting_exhaust_is_not_a_refinery_flare_demand():
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((review, link),) = [
        (review, link)
        for review in proof["open_supplier_intent_reviews"]
        for link in review["links"]
        if link["consumer_id"] == 5003 and review["archived_identity"][0] == "market for waste refinery gas"
    ]
    assert (link["consumer_id"], link["consumer_publication"], link["exchange_index"]) == (5003, 7204, 14)
    owner = link["runtime_owner"]
    exchange = {
        **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "database": link["archived_database"],
        "amount": -1019.3145,
    }
    dataset = {
        **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
        "code": owner["code"],
        "exchanges": [exchange, {**exchange, "amount": -1.0}],
    }
    source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    (issue,) = reviewed_clic_exchange_blockers([dataset], source)
    assert issue.code == "migration.clic_supplier_intent_unresolved"
    assert issue.path == "datasets[0].exchanges[0]"
    assert exchange["amount"] == -1019.3145
    assert not reviewed_clic_exchange_blockers([{**dataset, "code": "other-source"}], source)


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


def test_vanadium_oxygen_does_not_replace_the_separate_compressed_air_purchase():
    from scripts.review_clic_supplier_endpoints import reviewed_vanadium_oxygen

    rid, cid = "bp-0e0e697c8c606fbf", 5006
    decision = audit.load_uvek_quality_review()["decisions"][rid]
    resource = audit.load_uvek_technosphere_resource()
    definition = reviewed_vanadium_oxygen()[rid, cid]
    (oxygen,) = decision["recipe_alternative"]
    (air,) = decision["native_alternative"]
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
    (review,) = [r for r in proof["background_supplier_corrections"] if r["links"][0]["consumer_id"] == 4392]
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


def test_route_a_keeps_unverified_coproduct_credits_out_of_runtime_migration():
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    first, second = [
        review for review in proof["open_supplier_intent_reviews"] if review["links"][0]["consumer_id"] == 3828
    ]
    owner = first["links"][0]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    credits = []
    for review, column in zip((first, second), (3, 4), strict=True):
        (link,) = review["links"]
        assert (link["consumer_publication"], link["exchange_index"]) == (6029, column)
        assert link["archived_amount"] < 0
        credits.append(
            {
                **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
                "type": "technosphere",
                "database": link["archived_database"],
                "amount": link["archived_amount"],
                "comment": link["archived_comment"],
            }
        )

    for code in (owner["code"], *first["links"][0]["runtime_code_aliases"]):
        foreground = {**identity, "code": code, "exchanges": credits}
        issues = reviewed_clic_exchange_blockers([foreground], audit.UVEK_IMPORT_SOURCE)
        assert [issue.path for issue in issues] == ["datasets[0].exchanges[0]", "datasets[0].exchanges[1]"]
        assert {issue.code for issue in issues} == {"migration.clic_supplier_intent_unresolved"}
    assert not reviewed_clic_exchange_blockers([{**foreground, "code": "unrelated"}], audit.UVEK_IMPORT_SOURCE)
    changed = [{**credit, "amount": credit["amount"] / 2} for credit in credits]
    assert not reviewed_clic_exchange_blockers([{**foreground, "exchanges": changed}], audit.UVEK_IMPORT_SOURCE)


def test_route_b_corrects_only_the_pentachloride_and_leaves_the_waste_blocked():
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (purchase,) = [
        review for review in proof["background_supplier_corrections"] if review["links"][0]["consumer_id"] == 3829
    ]
    (waste,) = [review for review in proof["open_supplier_intent_reviews"] if review["links"][0]["consumer_id"] == 3829]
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
    (issue,) = reviewed_clic_exchange_blockers([with_waste], context.technosphere)
    assert issue.path == "datasets[0].exchanges[2]"
    assert issue.code == "migration.clic_supplier_intent_unresolved"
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


def test_runtime_clic_exchange_reviews_require_exact_owner_and_fixed_demand():
    from brightpath.background.clic_preparation import (
        prepare_clic_foregrounds,
        reviewed_clic_exchange_blockers,
        reviewed_exchange_edits,
    )

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    # The Mapochs removal also edits its guard exchange and has a dedicated test.
    reviews = [
        (review, link)
        for key in ("background_supplier_corrections", "inactive_background_supplier_reviews")
        for review in proof[key]
        for link in review["links"]
        if "runtime_owner" in link
        and "elementary_flow" not in link
        and not (link["consumer_id"] == 5016 and link.get("remove_spurious_purchase_when_present"))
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
        1411,
        1412,
        1414,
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
        4405,
        4406,
        4409,
        4434,
        4447,
        4455,
        4496,
        4501,
        4505,
        4539,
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
    assert len(reviews) == 281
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
            if link["consumer_id"] == 1530:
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


@pytest.mark.parametrize("record_id", (4330, 4332, 4335, 4340, 4343, 4346, 4350, 4359, 4361, 4364, 4366))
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
        (issue,) = issues
        assert issue.path == f"datasets[0].exchanges[{2 + len(separate)}]"
        (change,) = prepare_clic_foregrounds([dataset], source)
        if review["corrected_amount"] == 0:
            assert dataset["exchanges"] == [production, hazardous]
            assert change.after is None and change.details["corrected_amount"] == 0
        else:
            _, *retained_separate, corrected, retained = dataset["exchanges"]
            assert retained_separate == separate
            assert retained == hazardous
            assert corrected["amount"] + retained["amount"] == total["amount"]

            # Replay the approved treatment with the unresolved rows tested separately.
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
    from brightpath.background.clic_preparation import prepare_clic_foregrounds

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
    (hazard_scope,) = decisions["bp-e0c46eb6a6d0891b"]["recipe_alternative"]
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
        blocked = audit.execute_background_migration(document, audit.TARGET, provider, audit.SCREEN)
        assert not blocked.succeeded
        (issue,) = [issue for stage in blocked.report.stages for issue in stage.issues]
        assert issue.code == "migration.clic_supplier_intent_unresolved"
        assert issue.path == "datasets[0].exchanges[2]"
        assert "hazardous portion" in issue.message
        assert document.data == [dataset]

        reviewed_rows = {**dataset, "exchanges": list(dataset["exchanges"])}
        assert prepare_clic_foregrounds([reviewed_rows], source)
        production, remainder, held_hazard, retained_recycling = reviewed_rows["exchanges"]
        assert held_hazard == hazard
        cleared = audit.document([{**dataset, "exchanges": [production, remainder, retained_recycling]}], context)
        result = audit.execute_background_migration(cleared, audit.TARGET, provider, audit.SCREEN)
        assert result.succeeded, result.report.to_json()
        (foreground,) = [row for row in result.value.data if row["code"] == code]
        amounts = {e["reference product"]: e["amount"] for e in foreground["exchanges"] if e["type"] == "technosphere"}
        assert amounts == {
            "Disposal, inert material, 0% water, to sanitary landfill": -review["corrected_amount"],
            "road delivery of bauxite residue for external recycling": -recycling["amount"],
        }
    resource = audit.load_uvek_technosphere_resource()
    source_identity = audit._identity(hazard)
    index = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source_identity])
    changed = {**hazard, "amount": hazard["amount"] / 2}
    for code, status in ((owner["code"], "outside_foreground_scope"), ("another-owner", "keep")):
        assessment = audit.screen_uvek_supplier(
            resource,
            index[source_identity],
            decisions,
            set(),
            foreground={**coords, "code": code, "exchanges": [changed]},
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


def test_runtime_refuses_known_recycling_intent_even_when_landfill_supplier_is_approved():
    from brightpath.background.clic_preparation import reviewed_clic_exchange_blockers
    from brightpath.core.policies import MigrationPolicy

    reviews = json.loads(audit.FOREGROUND_RENAMES.read_bytes())["open_supplier_intent_reviews"]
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
    (issue,) = result.report.issues
    assert issue.code == "migration.clic_supplier_intent_unresolved"
    assert issue.path == "datasets[0].exchanges[1]" and "dross recycling" in issue.message
    assert document.data == data
    assert not reviewed_clic_exchange_blockers([{**data[0], "code": "different-owner"}], source)
    assert not reviewed_clic_exchange_blockers(data, audit.UVEK_IMPORT_SOURCE)
    reversed_exchange = {**exchange, "amount": -exchange["amount"]}
    assert reviewed_clic_exchange_blockers([{**data[0], "exchanges": [reversed_exchange]}], source)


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
        (4275, 6476, [46], ["separated lithium–sulfur concentrate"]),
        (4282, 6483, [36], ["separated lithium–sulfur concentrate"]),
        (4299, 6500, [35], ["separated lithium–air concentrate"]),
        (4313, 6514, [35], ["separated lithium–air concentrate"]),
        (
            4194,
            6395,
            [7, 9, 10],
            ["roughly 543 times their reported kilograms per group"] * 2 + ["2.60 mg of elemental cobalt"],
        ),
        (
            4276,
            6477,
            [19, 23, 24],
            ["acid and manganese partition", "distinct dehydration stage", "applying its 25% allocation factor"],
        ),
        (1411, 4477, [42], ["common mining, dressing and titanium-slag smelting system"]),
        (1412, 4478, [39], ["common mining, dressing and titanium-slag smelting system"]),
        (
            1328,
            1328,
            [6, 14, 15],
            ["5.90 moles of cyanide", "approximately half the archived mass", "no corresponding stream"],
        ),
        (
            3649,
            5762,
            [1, 4],
            ["dry PTFE resin before forming and cutting", "clean unfilled PTFE forming and cutting rejects"],
        ),
        (3997, 6198, [6], ["end-of-life reactivation"]),
        (3854, 6055, [9], ["saline mother liquor"]),
        (3857, 6058, [9], ["saline mother liquor"]),
        (4010, 6211, [21], ["spent carbon reactivation service"]),
        (
            4277,
            6478,
            [57, 93, 99],
            ["solid thermoplastic polyurethane", "aggregate takes absolute values", "already includes municipal slag"],
        ),
        (4296, 6497, [10], ["Ureol polyurethane board"]),
        (
            4306,
            6507,
            [57, 93, 99],
            ["solid thermoplastic polyurethane", "aggregate takes absolute values", "already includes municipal slag"],
        ),
        (4309, 6510, [10], ["Ureol polyurethane board"]),
        (4314, 6515, [7, 8], ["alumina-silica insulation", "glycine market purchase transport only"]),
        (
            4330,
            6531,
            [10, 13],
            ["carbon or mix in row 91", "hazardous waste as a subset"],
        ),
        (
            4331,
            6532,
            [5, 14, 15],
            ["cathode carbon", "carbon or mix in row 91", "scrubber sludge"],
        ),
        (
            4332,
            6533,
            [1, 13],
            ["alloy additives", "hazardous subtotal"],
        ),
        (4336, 6537, [9], ["carbon or mix in row 91"]),
        (
            4342,
            6543,
            [5, 14, 15, 16],
            [
                "cathode carbon",
                "carbon or mix in row 91",
                "scrubber sludge",
                "IAI row 93",
            ],
        ),
        (
            4343,
            6544,
            [1, 13, 15],
            ["alloy additives", "filter dust under solid waste for landfilling", "hazardous subtotal"],
        ),
        (
            4346,
            6547,
            [13, 14, 17],
            ["carbon or mix in row 91", "scrubber sludge", "hazardous waste as a subset"],
        ),
        (
            4347,
            6548,
            [6, 14, 15, 16, 17],
            [
                "cathode carbon",
                "electrolysis waste alumina",
                "carbon or mix in row 91",
                "scrubber sludge",
                "IAI row 93",
            ],
        ),
        (4350, 6551, [12], ["count the subtotal twice"]),
        (
            4356,
            6557,
            [5, 13, 14, 15],
            [
                "cathode carbon",
                "carbon or mix in row 91",
                "scrubber sludge",
                "IAI row 93",
            ],
        ),
        (
            4359,
            6560,
            [10, 11, 13],
            ["carbon or mix in row 91", "scrubber sludge", "hazardous waste as a subset"],
        ),
        (4369, 6570, [2], ["spent carbide slag"]),
        (4382, 6583, [11], ["dross recycling"]),
        (4406, 6607, [4, 5], ["pumping water back to the Penta plants", "boron-bearing residues"]),
        (4409, 6610, [4, 5], ["boron-bearing residues", "modelled liquid unexplained"]),
        (
            4447,
            6648,
            [13, 14, 16, 22, 26, 28, 29],
            [
                "Equal amounts do not distinguish the two rows",
                "Equal amounts do not distinguish the two rows",
                "separately from 12.45 kg of sodium sulfide",
                "butylamine aerofloat",
                "N902 quantity",
                "verified P507 supply",
                "untreated wastewater",
            ],
        ),
        *[
            (
                consumer_id,
                publication,
                [16, 19, 27, 46, 49],
                [
                    "green liquor separately",
                    "identifies bone glue",
                    "metallic copper powder",
                    "mixed discarded batteries including lead batteries",
                    "17.46% allocation",
                ],
            )
            for consumer_id, publication in [
                (4505, 6706),
                (4632, 6833),
                (4923, 7124),
                (4944, 7145),
                (4959, 7160),
                (5032, 7233),
            ]
        ],
        (1546, 4602, [13], ["carbon retained in distillers grains and corn oil"]),
        (
            4970,
            7171,
            [21, 27],
            ["buyer in case of surplus", "24.6 litres per kilogram of pigment"],
        ),
        (
            4978,
            7179,
            [1, 2, 3, 4],
            ["reduction-and-finishing boundary", "sulfate pigment exchange", "chloride pigment exchange", "precursor"],
        ),
        (
            4979,
            7180,
            [1, 2, 3, 4],
            ["reduction-and-finishing boundary", "sulfate pigment exchange", "chloride pigment exchange", "precursor"],
        ),
        (4511, 6712, [4], ["two different products sold as No. 2 oil"]),
        (4512, 6713, [10, 11], ["points to gelatin", "points to thiourea"]),
        (3993, 6194, [5, 9], ["finishing-only inventory", "unmanaged landfill service"]),
        (
            4535,
            6736,
            [18, 21],
            ["991 tonnes of hydrochloric acid", "site-specific long-term groundwater"],
        ),
        (
            4537,
            6738,
            [5, 10, 14],
            [
                "organic load carried by domestic wastewater",
                "Boron refinery data for 2016–2018",
                "98.7% water content",
            ],
        ),
        (4542, 6743, [2], ["Confirm the native supplier grade"]),
        (4926, 7127, [2], ["Confirm the native supplier grade"]),
        (4941, 7142, [2], ["Confirm the native supplier grade"]),
        (4957, 7158, [2], ["Confirm the native supplier grade"]),
        (4958, 7159, [2], ["Confirm the native supplier grade"]),
        (4509, 6710, [4, 5], ["56% copper matte", "semifinished copper products"]),
        (
            4539,
            6740,
            [7, 14, 18],
            [
                "fractions of a complete plant",
                "a factor of 50 lower",
                "0.8 square metres per system",
            ],
        ),
        (3862, 6063, [9], ["sulfuric acid gas from drying and roasting"]),
        (3863, 6064, [13], ["sulfur dioxide gas from smelting and conversion"]),
        (3913, 6114, [1], ["proxy for an organometallic reagent"]),
        (3971, 6172, [2, 3], ["not a separated mineral residue", "not an isolated combustible fraction"]),
        (3972, 6173, [2, 3], ["not a separated mineral residue", "not an isolated combustible fraction"]),
        (3973, 6174, [2, 3], ["not a separated mineral residue", "not an isolated combustible fraction"]),
        (4101, 6302, [47], ["strontium carbonate"]),
        (4242, 6443, [98, 209], ["metal-body quartz oscillator", "elemental strontium basis"]),
        (1203, 4347, [10], ["carbon-rich first filter cake"]),
        (4377, 6578, [5], ["0.21 kg of mixed solid waste"]),
        (4370, 6571, [3], ["magnesium fluoride"]),
        (4373, 6574, [3], ["cleaned and crushed anode butts"]),
        (4477, 6678, [5, 6, 7], ["gelatin", "thiourea", "barium sulfate"]),
        (4556, 6757, [12], ["calcium sludge from graphite acid purification"]),
        (
            4575,
            6776,
                [8, 9, 11, 12],
                ["PA-14 F 30%", "Bulab 7099", "Magnafloc LT 7990", "cassava starch"],
        ),
        (4504, 6705, [7, 17], ["no NaCl concentration", "unspecified waste sludge"]),
        (4507, 6708, [3, 12], ["semifinished copper products", "wet spent sulphite liquor"]),
        (4554, 6755, [4, 9], ["same dose as pine oil", "requires the unchanged solid-tailings exchange"]),
        (
            4576,
            6777,
            [3, 6, 13, 15],
            [
                "coal for direct injection",
                "shared pound-to-kilogram conversion",
                "upstream energy input",
                "Confirm the denominator, slag type and handling",
            ],
        ),
        (4606, 6807, [3, 4], ["cannot close an iron balance", "does not name a petroleum process"]),
        (4584, 6785, [2, 3], ["0.3204 cubic metres per kilogram", "liquid water density"]),
        (4597, 6798, [2, 4], ["combined flux and lime charge", "external iron-bearing residues"]),
        (4599, 6800, [2, 11], ["combined flux and lime charge", "fill a quarry"]),
        (4675, 6876, [1, 2, 3, 4, 9, 10, 11, 12, 14, 15, 16, 17], ["mutually exclusive"] * 12),
        (
            4682,
            6883,
            [9, 11, 17, 18, 19],
            [
                "selenium dioxide",
                "potassium dichromate",
                "secondary sedimentation outlet",
                "sewage treatment outlet",
                "this exact quantity as tailings wastewater",
            ],
        ),
        (4687, 6888, [17], ["outgoing silicomanganese slag"]),
        (4727, 6928, [7], ["Calcium–silicon is a tapped and finished alloy"]),
        (4734, 6935, [21], ["excludes nickel from its recommended uses"]),
        (4781, 6982, [1, 6], ["calcium fluoride coproduct", "P507"]),
        (4888, 7089, [5], ["1.17 kg of solid waste"]),
        (1771, 1771, [9], ["no industrial-steam variant"]),
        (1772, 1772, [9], ["no industrial-steam variant"]),
        (4951, 7152, [3], ["displaced supplier or mix"]),
        (4976, 7177, [10], ["outgoing mineral-separation wastewater"]),
        (4977, 7178, [10], ["outgoing mineral-separation wastewater"]),
        (
            4982,
            7183,
            [4, 15, 17, 18],
            [
                "reported direct discharge",
                "230 g of dry sludge per litre",
                "26 tonnes",
                "64 kg of waste iron",
            ],
        ),
        (4983, 7184, [6, 21], ["reagent as ammonium sulfide", "Confirm that final route and waste acceptance"]),
        (4405, 6606, [13, 14], ["boron-bearing residues", "mineral concentrator sludge"]),
        (
            4496,
            6697,
            [4, 8, 9, 10],
            [
                "instead name diesel",
                "heap-leach tailings",
                "inert-landfill leachate",
                "no petroleum refining",
            ],
        ),
        (3881, 6082, [27], ["gives no displaced acid production route"]),
        (
            4735,
            6936,
            [23, 41],
            ["dry wood pellets", "gives no displaced acid production route"],
        ),
        (4986, 7187, [4, 6, 11], ["flotation frother", "pine oil dose", "quebracho powder"]),
        (
            4987,
            7188,
            [1, 21],
            ["Alamine 336 as the extraction reagent", "ten times the volume"],
        ),
        (5038, 7239, [10], ["outgoing mineral-separation wastewater"]),
        (5003, 7204, [13, 14], ["reused in leaching and residue washing", "reference gas conditions"]),
        (5006, 7207, [11], ["unnamed desalting agent"]),
        (5023, 7224, [16], ["22.7 times the separately reported freshwater intake"]),
        (4591, 6792, [6, 7], ["paste and mixed salts", "crude benzol"]),
        (4621, 6822, [1, 9], ["lead concentrate and other lead-bearing", "full sulfur balance"]),
        (4622, 6823, [5], ["Confirm material identity, grade and mass basis"]),
        (4625, 6826, [13], ["same mass as inert waste"]),
        (4723, 6924, [13], ["0.010 kilogram of sludge per kilogram of alloy"]),
        (4581, 6782, [1], ["two separate 0.22 t ferrous inputs"]),
        (4582, 6783, [15], ["solidification and disposal in a lined surface landfill"]),
        (
            4583,
            6784,
            [4, 10, 28],
            [
                "pressed dust pellets",
                "silicomanganese",
                "solidification and disposal in a lined surface landfill",
            ],
        ),
        (57, 4206, [2, 3, 4], ["would remove more than the combustion emits"] * 3),
        (1375, 1375, [4, 15], ["The membrane experiment used trimethylchlorosilane", "6.41666 L stream"]),
        (342, 342, [48, 61], ["justify an avoided-production credit"] * 2),
        (
            4521,
            6722,
            [14, 15],
            ["does not identify the treated stream", "does not identify that output"],
        ),
        (4543, 6744, [1, 2], ["zero economic allocation", "only as iron"]),
        (4545, 6746, [1, 2], ["zero economic allocation", "only as iron"]),
        (4942, 7143, [1, 2], ["zero economic allocation", "does not identify the iron form"]),
        (4428, 6629, [5], ["235.32 tonnes"]),
        (
            4974,
            7175,
            [16, 28],
            ["raw residue or the treated filter cake", "vacuum process"],
        ),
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
    assert [issue.code for issue in result.report.issues] == ["migration.clic_supplier_intent_unresolved"] * len(rows)
    assert [issue.details["consumer_publication"] for issue in result.report.issues] == [publication] * len(rows)
    by_path = {issue.path: issue.message for issue in result.report.issues}
    assert len(by_path) == len(rows)
    assert all(reason in by_path[f"datasets[0].exchanges[{i}]"] for i, reason in enumerate(reasons, 1))
    assert not reviewed_clic_exchange_blockers([{**data[0], "code": "different-owner"}], source)
    published_codes = {
        57: "clic-76edcb2e11304935901320b8e59dff8a",
        3881: "clic-e23f43af50ee4ea28707dfc9df1f3505",
        3993: "clic-8fdc77c71f8440999e12a398b8b9b536",
        4052: "clic-235b58f273814b70a1a55aa3d7f780fa",
        4058: "clic-1b570f25042446a0b4ed513bd374ebee",
        4194: "clic-ed024c84532c4378aafa2c69a2f21f98",
        4275: "clic-75c46533c60b48358c9a7dade84558ba",
        4276: "clic-72bd1a0a41b948b59455ca512779a11b",
        4282: "clic-f22220bb45d84cc8b0bed62124b9d67b",
        4299: "clic-acbdfbeba98042f9b515bee8ae7c7a77",
        4313: "clic-39e54019c138400baf36afc169348d12",
        4496: "clic-dbb8355ad64f46c0bf3de65d56a37068",
        4504: "rawclic-reviewed-0180",
        4507: "clic-c02e87dfd96045ee9c412cf992b79ec0",
        4511: "clic-911e59d47fcc41b6b760acbbc62350d8",
        4535: "clic-46fdb4c1893e4f2ca38dcadd33f591e5",
        4537: "clic-1db805fcd1be4336a0b3bf918858255d",
        4554: "clic-f74cb09be8374823beca05ca19bf7616",
        4576: "clic-73356017615d45a59bc0be371d7312d4",
        4606: "clic-47aa3f9c3cb94e8f9662d1371d0767f3",
        4591: "clic-bd10a48da9344c8980f5d669b72b9411",
        4597: "clic-d5daeb8663774702a594340aaf9d306a",
        4621: "clic-9e72de2ad9594676acb841dd66eb279c",
        4622: "clic-07b5edfdc9584f3f9140398b2da77111",
        4625: "clic-c4720fc09bbc450a9b6e963cbfbb99fa",
        4727: "clic-a35e7b24ca8e4e5c984722bf581f25d0",
        4735: "clic-e4a4ba5ce9ba42d2ab1fe8a7f8202ef9",
        4970: "clic-1f0302cd7c944818b9eef3228e2c3747",
        4982: "clic-484dd0215b47427b8fc03cd8fbdb9b28",
        4986: "clic-e911af6b6a0b4ac893178848a969ba6d",
        5003: "clic-97d66fba461a422d8e7cd0e5ef9009d8",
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
    if consumer_id == 4591:
        for exchange in exchanges:
            assert exchange["amount"] < 0
            changed = {**exchange, "comment": "Different product grade and mass basis"}
            assert not reviewed_clic_exchange_blockers([{**data[0], "exchanges": [changed]}], source)
    if consumer_id in {4976, 4977, 5038}:
        incoming = -0.000576913932477413 if consumer_id == 5038 else -0.000648002853067047
        other_amount = {**exchanges[0], "amount": incoming}
        assert not reviewed_clic_exchange_blockers([{**data[0], "exchanges": [other_amount]}], source)
    if consumer_id == 5023:
        domestic = {**exchanges[0], "amount": -0.000460992907801418}
        assert not reviewed_clic_exchange_blockers([{**data[0], "exchanges": [domestic]}], source)
    if consumer_id == 4781:
        other_amount = {**exchanges[0], "amount": 0.05}
        # A positive calcium chloride purchase coexists with the mislabelled
        # negative calcium fluoride credit and must not inherit its block.
        assert not reviewed_clic_exchange_blockers([{**data[0], "exchanges": [other_amount]}], source)
    if consumer_id == 4428:
        runtime = {**data[0], "code": "clic-58a61ab7b83a4b5bafecdeaac9f9a715"}
        (residue,) = reviewed_clic_exchange_blockers([runtime], source)
        assert residue.path == "datasets[0].exchanges[1]"
        changed = {**exchanges[0], "amount": -0.001}
        assert not reviewed_clic_exchange_blockers([{**runtime, "exchanges": [changed]}], source)
    if consumer_id == 4509:
        other_amount = {**exchanges[0], "amount": 1}
        assert not reviewed_clic_exchange_blockers([{**data[0], "exchanges": [other_amount]}], source)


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
        "clic-brazilian-cellulase-fermentation-preparation",
        "clic-aircraft-furnishing-flame-retardant-foam",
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
    "recipe_id",
    [
        "clic-capacitor-barium-carbonate",
        "clic-aircraft-permanent-magnet-recovery-to-sintered-alloy",
        "clic-delivered-european-polycarboxylates-40",
        "clic-chilean-mined-sodium-nitrate",
        "clic-spanish-dry-cooled-20mw-solar-tower",
        "clic-genesis-triple-melt-titanium-stock",
        "clic-temco-ferromanganese-slag-stock-handoff",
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
    owners = (
        (
            "rawclic-reviewed-0148",
            "mining, concentration, production and refining of copper cathode, heap leaching, hydrometallurgical",
            "copper, cathode",
            "ZM",
        ),
        (
            "rawclic-reviewed-0153",
            "copper production and refining, cathode, from scrap recycling",
            "copper, cathode",
            "CN",
        ),
        (
            "rawclic-reviewed-0176",
            "copper production, hydrometallurgical, in chile",
            "copper, cathode",
            "CL",
        ),
    )
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)

    for code, name, product, location in owners:
        owner = {
            "code": code,
            "name": name,
            "reference product": product,
            "location": location,
            "unit": "kilogram",
            "exchanges": [],
        }
        source_flow = {**mapping["source"], "type": "technosphere", "amount": 2}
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
        assert output["amount"] == 2
        assert "brightpath_conversion" not in migrated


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
    blocked = audit.execute_background_migration(mixed, audit.TARGET, provider, audit.POLICY)
    assert not blocked.succeeded and blocked.value is mixed
    assert any(
        issue.path == "datasets[0].exchanges[2]" and issue.code == "migration.clic_supplier_intent_unresolved"
        for issue in blocked.report.issues
    )


def test_samarco_flocculant_preserves_the_dry_blend_and_keeps_the_liquid_coagulant_open():
    decision = audit.load_uvek_quality_review()["decisions"]["bp-cc620f28c2eab956"]
    (scope,) = [
        item
        for item in audit.reviewed_recipe_alternatives(decision)
        if item["recipe_id"] == "clic-samarco-dry-flocculant-blend"
    ]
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
    production = {**identity, "type": "production", "amount": 1}
    foreground = {**identity, "code": code, "exchanges": [production, powder]}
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
    assert source.data == [foreground]
    liquid = {**supply, "amount": 1.67e-6}
    blocked = audit.document([{**foreground, "exchanges": [production, powder, liquid]}], context)
    rejected = audit.execute_background_migration(blocked, audit.TARGET, provider, audit.POLICY)
    assert not rejected.succeeded and rejected.value is blocked
    assert any(
        issue.path == "datasets[0].exchanges[2]" and issue.code == "migration.clic_supplier_intent_unresolved"
        for issue in rejected.report.issues
    )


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
    assert amounts["Hydrogen sulfide"] == pytest.approx(amounts["Hydrogen sulphide, H2S, at plant"] * 0.05)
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
    (pad,) = converted.value.data
    edges = pad["exchanges"][1:]
    hdpe = [e for e in edges if e["name"] == "Polyethylene, HDPE, granulate, at plant"]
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
    alternatives = audit.reviewed_recipe_alternatives(decision)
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
    snapshot = {**audit.FOREGROUND, "code": owner["code"], "exchanges": [gas]}
    original = deepcopy(snapshot)
    lifted, at_hub = audit.lift_scoped_exchanges(profile, snapshot, audit.PackageCatalogProvider())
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
    ],
)
def test_clic_aluminium_resolves_the_exact_exchange(rule_id, recipe_id, discard_amount, other_discard_amount):
    decisions = audit.load_uvek_quality_review()["decisions"]
    resource = audit.load_uvek_technosphere_resource()
    decision = decisions[rule_id]
    source = tuple(decision["witnesses"]["source"]["identity"])
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE, identities=[source])[source]
    (scope,) = [
        row
        for row in audit.reviewed_recipe_alternatives(decision)
        if row["recipe_id"] == recipe_id and row["exchange_match"]["amount"] == discard_amount
    ]
    (owner,) = scope["foregrounds"]
    (alias,) = scope["runtime_foreground_codes"]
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
    air = counterparts[-1]["helper_inventory"]["exchanges"][-1]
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
    scopes = audit.reviewed_recipe_alternatives(decision)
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
    assert any(
        row["archived_identity"] == archived_identity and any(link["consumer_id"] == 4951 for link in row["links"])
        for row in proof["open_supplier_intent_reviews"]
    )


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
