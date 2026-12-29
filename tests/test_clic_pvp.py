"""Only the GENESIS cathode uses these substitutes for its graphite and PVC proxies."""

import json
from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review, reviewed_recipe_alternatives
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_graphene_oxide import OXIDE, RULE as GRAPHITE_RULE, reviewed_graphene_oxide
from scripts.review_clic_pvp import PVP, RULE as PVC_RULE, pvp_inputs, reviewed_pvp


def test_pvp_purifies_monomer_and_dries_polymer_once():
    recipe = reviewed_pvp()
    assert load_uvek_technosphere_resource()["recipes"][PVP] == recipe
    rows = {e["name"]: e["amount"] for e in recipe["inputs"] if e.get("type") == "technosphere"}
    assert not any("Polyvinylchloride" in name for name in rows)
    nvp = 1 / (1 - 0.02 * 0.001)
    assert rows["Butyrolactone"] == pytest.approx(0.9 * nvp)
    assert rows["Potassium hydroxide, at regional storage"] == pytest.approx(0.016 * nvp)
    # The model needs at least one acetylene molecule per vinyl group.
    share = 6285.084 * 47.97 / (6285.084 * 47.97 + 36184.508 * 22.52)
    acetylene = rows["Oxygen, liquid, at plant"] / 35047.962 * 6285.084 * 0.99441795 / share
    assert acetylene == pytest.approx(0.28 * nvp)
    assert acetylene / 26.038 > nvp / 111.14
    assert rows["Transport, barge"] == pytest.approx(0.27)
    assert rows["Transport, freight, rail"] == pytest.approx(0.24)

    # Keep the process water out of the liquid effluent after drying.
    def air_water(inputs):
        return sum(e["amount"] * 1000 for e in inputs if e.get("name") == "Water" and e.get("categories") == ["air"])

    without_dryer = {e["name"]: e["amount"] for e in pvp_inputs(dryer=0) if e.get("type") == "technosphere"}
    energy = sum((rows[k] - without_dryer[k]) * (3.6 if "Electricity" in k else 1) for k in rows)
    assert energy == pytest.approx(4.87 * nvp * (2 + 0.0015 + 0.0007 + 0.0003 * 18.015 / 34.015))
    assert air_water(recipe["inputs"]) > 2
    assert air_water(recipe["inputs"]) == air_water(pvp_inputs(wash=0))


@pytest.mark.parametrize(
    "index, amount, rule, recipe_id, recipe",
    [
        (19, 152.1463686, GRAPHITE_RULE, OXIDE, reviewed_graphene_oxide),
        (23, 60.66595710000001, PVC_RULE, PVP, reviewed_pvp),
    ],
)
def test_genesis_requires_the_cathode_purchase_and_composite_reagent(index, amount, rule, recipe_id, recipe):
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        row
        for row in proof["reviewed_supplier_intent_notes"]
        if any((link["consumer_id"], link["exchange_index"]) == (4276, index) for link in row["links"])
    ]
    decision = load_uvek_quality_review()["decisions"][rule]
    assert decision["confidence"] == "medium"
    (scope,) = (choice for choice in reviewed_recipe_alternatives(decision) if choice["recipe_id"] == recipe_id)
    assert review["basis"] == scope["reason"] == recipe()["rationale"]
    (owner,) = scope["foregrounds"]
    (companion,) = scope["required_inputs"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    proxy = dict(zip(audit.FIELDS, review["archived_identity"], strict=True))
    purchase = {
        **proxy,
        "type": "technosphere",
        "comment": review["links"][0]["archived_comment"],
        "amount": review["archived_amount"],
    }
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)

    def document(rows, code=owner["code"]):
        return audit.document([{**identity, "code": code, "exchanges": [production, *rows]}], source)

    rows = [companion, purchase]
    for code in [owner["code"], *review["links"][0]["runtime_code_aliases"]]:
        original = document(deepcopy(rows), code)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded and original.data == document(rows, code).data
        parent, *helpers = result.value.data
        (powder,) = [d for d in helpers if d["brightpath_conversion"]["recipe_id"] == recipe_id]
        assert parent["exchanges"][-1]["input"][1] == powder["code"]
        assert parent["exchanges"][-1]["amount"] == amount
        again = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
        assert again.succeeded and again.value.data == result.value.data
    bad = [document(rows, "different"), document([*rows, purchase]), document([purchase]), document([*rows, companion])]
    for i, row in enumerate(rows):
        for change in ({"amount": row["amount"] * 2}, {"comment": "other use"}):
            invalid = rows.copy()
            invalid[i] = {**row, **change}
            bad.append(document(invalid))
    for doc in bad:
        failed = audit.execute_background_migration(doc, audit.TARGET, provider, MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is doc and not failed.report.changes
        assert any(issue.details.get("rule_id") == rule for issue in failed.report.issues)
