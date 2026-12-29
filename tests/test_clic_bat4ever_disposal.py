"""Check the distinct BAT4EVER battery and precursor disposal scenarios."""

import json
from copy import deepcopy

import pytest

from brightpath.background.clic_preparation import prepare_clic_foregrounds
from brightpath.background.uvek_quality import _valid_required_inputs, load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_landfill import reviewed_landfill_recipes

LANDFILL = "clic-bat4ever-collected-sanitary-landfill"
INCINERATION = "clic-hazardous-waste-collection-and-incineration"
RULES = ("bp-a526637dbb91dc55", "bp-e0c46eb6a6d0891b")


def test_bat4ever_landfill_includes_one_collection_trip_and_sanitary_treatment():
    recipe = load_uvek_technosphere_resource()["recipes"][LANDFILL]
    assert recipe == reviewed_landfill_recipes()[LANDFILL]
    treatment, truck = recipe["inputs"]
    assert treatment["name"] == "Disposal, inert material, 0% water, to sanitary landfill"
    assert (treatment["amount"], treatment["unit"], treatment["location"]) == (1, "kilogram", "CH")
    assert (truck["amount"], truck["unit"], truck["location"]) == (10 / 1000, "ton kilometer", "RER")


@pytest.mark.parametrize(
    "record, masses",
    [(3971, (0.52, 0.09, 0.07)), (3972, (0.468, 0.116, 0.096)), (3973, (0.5720000000000001, 0.064, 0.044))],
)
def test_bat4ever_disposal_keeps_the_exact_three_way_split(record, masses):
    decisions = load_uvek_quality_review()["decisions"]
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    notes = {
        link["exchange_index"]: (review, link)
        for review in proof["reviewed_supplier_intent_notes"]
        for link in review["links"]
        if (link["consumer_id"], link["consumer_publication"]) == (record, record + 2201)
    }
    assert notes.keys() == {2, 3}
    owner = notes[2][1]["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    shares = {}
    for pos, rule_id in enumerate(RULES, 2):
        note, link = notes[pos]
        decision = decisions[rule_id]
        assert decision["confidence"] == "medium"
        (scope,) = [s for s in decision["recipe_alternative"] if s["foregrounds"][0]["code"] == owner["code"]]
        assert link["runtime_owner"] == owner and scope["reason"] == note["basis"]
        assert note["archived_amount"] == masses[pos - 1] == -scope["exchange_match"]["amount"]
        recycle, other = scope["required_inputs"]
        assert recycle["amount"] == masses[0] and other["amount"] == -masses[4 - pos]
        assert not _valid_required_inputs([other])
        reference = decisions[RULES[3 - pos]]["witnesses"]["source"]
        witness = {**reference, "role": "source"}
        assert witness in decision["dependency_witnesses"]
        assert _valid_required_inputs([other], [witness])
        assert not _valid_required_inputs([other], [{**witness, "reference_outputs": [[1, True]]}])
        assert not _valid_required_inputs([other], [{**witness, "role": "target"}])
        assert not _valid_required_inputs([{**other, "location": "GLO"}], [witness])
        shares[pos] = {
            **dict(zip(audit.FIELDS, note["archived_identity"], strict=True)),
            **scope["exchange_match"],
            "type": "technosphere",
            "database": link["archived_database"],
            "amount": note["archived_amount"],
        }
    rows = [{**identity, "type": "production", "amount": 1}, recycle, shares[2], shares[3]]
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    targets = {tuple(recycle[k] for k in audit.FIELDS)}

    def document(exchanges, code=owner["code"]):
        return audit.document([{**identity, "code": code, "exchanges": deepcopy(exchanges)}], source)

    for code in (owner["code"], *notes[2][1]["runtime_code_aliases"]):
        original = document(rows, code)
        prepared = deepcopy(original.data)
        assert len(prepare_clic_foregrounds(prepared, source.technosphere)) == 2
        assert [e["amount"] for e in prepared[0]["exchanges"]] == [1, masses[0], -masses[1], -masses[2]]
        assert not prepare_clic_foregrounds(prepared, source.technosphere)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY, targets)
        assert result.succeeded and original.data == document(rows, code).data
        parent, *helpers = result.value.data
        assert parent["exchanges"][1]["amount"] == masses[0]
        codes = {ds["code"]: ds["brightpath_conversion"]["recipe_id"] for ds in helpers}
        assert {codes[e["input"][1]]: e["amount"] for e in parent["exchanges"][2:]} == {
            LANDFILL: masses[1],
            INCINERATION: masses[2],
        }
        assert sum(e["amount"] for e in parent["exchanges"][1:]) == pytest.approx(0.68)
        again = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY, targets)
        assert again.succeeded and again.value.data == result.value.data
    for i in (1, 2, 3):
        changed = deepcopy(rows)
        changed[i]["amount"] *= 2
        edited = deepcopy(rows)
        edited[i]["comment"] = "Another treatment split"
        for invalid in (changed, edited, [*rows, rows[i]], rows[:i] + rows[i + 1 :]):
            original = document(invalid)
            failed = audit.execute_background_migration(
                original, audit.TARGET, provider, MigrationPolicy.permissive(), targets
            )
            assert not failed.succeeded and failed.value is original and not failed.report.changes
            assert any(issue.details.get("rule_id") in RULES for issue in failed.report.issues)


def test_route_b_retains_only_the_published_incineration_scenario_with_its_corrected_inputs():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (note,) = [row for row in proof["reviewed_supplier_intent_notes"] if row["links"][0]["consumer_id"] == 3829]
    (link,) = note["links"]
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    decision = load_uvek_quality_review()["decisions"][RULES[1]]
    (scope,) = [entry for entry in decision["recipe_alternative"] if entry["foregrounds"][0]["code"] == owner["code"]]
    assert decision["confidence"] == "medium" and scope["recipe_id"] == INCINERATION
    assert "rounded mass balance" in scope["reason"] and "row 260" in note["basis"]
    assert (link["consumer_publication"], link["exchange_index"], link["archived_amount"]) == (6030, 4, -1.121)
    waste = {
        **dict(zip(audit.FIELDS, note["archived_identity"], strict=True)),
        "type": "technosphere",
        "database": link["archived_database"],
        "amount": link["archived_amount"],
        "comment": link["archived_comment"],
    }
    inputs = scope["required_inputs"]
    rows = deepcopy([{**identity, "type": "production", "amount": 1}, *inputs[:3], waste, *inputs[3:]])
    assert len(rows) == 10
    for pos, key in [(2, "background_supplier_corrections"), (7, "foreground_quantity_corrections")]:
        (change,) = [
            row
            for row in proof[key]
            if any((e["consumer_id"], e["exchange_index"]) == (3829, pos) for e in row["links"])
        ]
        assert rows[pos]["amount"] == change["corrected_amount"]
        recorded = next(e for e in change["links"] if e["consumer_id"] == 3829)
        rows[pos].update(
            database=recorded["archived_database"],
            amount=recorded.get("archived_amount", change.get("archived_amount")),
            comment=recorded["archived_comment"],
        )
    assert rows[2]["amount"] == pytest.approx(0.5614582268)
    assert rows[8]["name"] == "market for spent solvent mixture" and rows[8]["amount"] == pytest.approx(-0.03093948264)
    assert not _valid_required_inputs(inputs)
    assert _valid_required_inputs(inputs, decision["dependency_witnesses"])
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()

    def document(exchanges, code=owner["code"]):
        return audit.document([{**identity, "code": code, "exchanges": deepcopy(exchanges)}], source)

    for code in (owner["code"], *link["runtime_code_aliases"]):
        original = document(rows, code)
        result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
        assert result.succeeded, result.report.to_json()
        assert original.data == document(rows, code).data
        parent, *helpers = result.value.data
        (treatment,) = [ds for ds in helpers if ds["brightpath_conversion"]["recipe_id"] == INCINERATION]
        mapped = parent["exchanges"]
        assert mapped[2]["amount"] == pytest.approx(4.674 * 208.22 / 1000 / 0.97)
        assert mapped[4]["input"][1] == treatment["code"] and mapped[4]["amount"] == 1.121
        assert "rounded mass balance" in mapped[4]["comment"]
        assert mapped[8]["name"].startswith("Disposal, solvents mixture, 16.5% water")
        assert mapped[8]["amount"] == -rows[8]["amount"]
        again = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
        assert again.succeeded and again.value.data == result.value.data
    for pos, update in (
        (4, {"amount": -1.563}),
        (4, {"amount": 1.121}),
        (4, {"comment": "Another waste"}),
        (2, {"amount": 0.50}),
        (8, {"amount": 0.03}),
        (8, {"uncertainty type": 2, "loc": -3.4, "scale": 0.3}),
        (9, {"amount": 0.1}),
    ):
        changed = deepcopy(rows)
        changed[pos].update(update)
        variants = [changed, [*rows, rows[pos]]]
        if pos != 4:
            variants.append(rows[:pos] + rows[pos + 1 :])
        for invalid in variants:
            original = document(invalid)
            result = audit.execute_background_migration(original, audit.TARGET, provider, MigrationPolicy.permissive())
            assert not result.succeeded and result.value is original and not result.report.changes
            assert any(issue.details.get("rule_id") == RULES[1] for issue in result.report.issues)
