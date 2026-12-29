"""Check the oxide supplied to the two SHIFT6m camera inventories."""

import json
from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_p507 import EXTRACTANT
from scripts.review_clic_scandium import SCANDIUM, reviewed_scandium_oxide


def test_scandium_public_inputs_and_separation_balance():
    resource = load_uvek_technosphere_resource()
    recipe = resource["recipes"][SCANDIUM]
    assert recipe == reviewed_scandium_oxide()
    provenance = audit.reviewed_helper_provenance(resource)
    assert provenance[SCANDIUM] == "uvek_or_public"
    assert SCANDIUM not in audit.unreviewed_recipe_roots(resource, provenance)

    inputs = recipe["inputs"]
    assert all(x["amount"] > 0 for x in inputs)
    native = [x for x in inputs if x.get("type") == "technosphere"]
    supplies = {x["name"]: x["amount"] for x in native}
    assert len(supplies) == len(native)
    # 71.81 joins 27.46 after niobium removal. The cake and liquor split
    # applies to both streams, but not to final oxalate precipitation.
    liquor = 1.22 / 2.22
    tailings = (71.81 + 27.46 - 35.99) * 10_000_000 / 60_000
    assert supplies["Disposal, non-sulfidic tailings, off-site"] == pytest.approx(tailings * liquor)
    assert supplies["Ammonium chloride, at plant"] == pytest.approx(5.33 * 27.46 / 32.24 * liquor)
    assert supplies["Sulphuric acid, liquid, at plant"] == pytest.approx(1767.83 * 0.93 * liquor)
    assert supplies["Soda, powder, at plant"] == pytest.approx(160 / 736 * 6.5 * liquor)
    assert {x["recipe"]: x["amount"] for x in inputs if "recipe" in x} == pytest.approx(
        {EXTRACTANT: 5.33 * liquor, "clic-rare-earth-oxalic-acid": 50.17}
    )
    (emitted,) = [x["amount"] for x in inputs if x.get("name") == "Carbon dioxide, non-fossil"]
    assert emitted * 137.91 == pytest.approx(6 * 44.01)


def test_scandium_only_for_two_camera_purchases_after_reviewed_oxide_correction():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        r for r in proof["background_supplier_corrections"] if r["archived_identity"][0] == "market for scandium oxide"
    ]
    rule = "bp-51812dbeaeebfa05"
    decision = load_uvek_quality_review()["decisions"][rule]
    assert decision["confidence"] == "medium" and decision["alternatives_only"]
    assert [(row["consumer_id"], row["exchange_index"]) for row in review["links"]] == [(4063, 7), (4064, 16)]
    assert review["archived_amount"] == 8.9349e-9
    assert review["corrected_amount"] == 4.467411700252735e-9
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    purchase = dict(zip(audit.FIELDS, review["archived_identity"], strict=True))
    cameras = []
    for row in review["links"]:
        owner = row["runtime_owner"]
        identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
        cameras.append(
            {
                **identity,
                "code": owner["code"],
                "exchanges": [
                    {**identity, "type": "production", "amount": 1},
                    {
                        **purchase,
                        "type": "technosphere",
                        "amount": review["archived_amount"],
                        "database": row["archived_database"],
                        "comment": row["archived_comment"],
                    },
                ],
            }
        )
    for published in (False, True):
        originals = deepcopy(cameras)
        if published:
            for owner, row in zip(originals, review["links"], strict=True):
                (owner["code"],) = row["runtime_code_aliases"]
        doc = audit.document(deepcopy(originals), source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        assert doc.data == originals
        left, right, *helpers = result.value.data
        (oxide,) = [d for d in helpers if d["brightpath_conversion"]["recipe_id"] == SCANDIUM]
        for cam in (left, right):
            exchange = cam["exchanges"][1]
            assert exchange["input"][1] == oxide["code"]
            assert exchange["amount"] == review["corrected_amount"]
        assert (
            audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY).value.data
            == result.value.data
        )

    for changes in (
        {"code": "unknown"},
        {"amount": -review["archived_amount"]},
        {"amount": 1e-8},
        {"comment": "different use"},
        None,
    ):
        altered = deepcopy(cameras[0])
        exchanges = altered["exchanges"]
        if changes is None:
            exchanges.append(exchanges[1].copy())
        elif "code" in changes:
            altered.update(changes)
        else:
            exchanges[1].update(changes)
        doc = audit.document([altered], source)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, MigrationPolicy.permissive())
        assert not result.succeeded and result.value is doc and not result.report.changes
        assert any(issue.details.get("rule_id") == rule for issue in result.report.issues)
