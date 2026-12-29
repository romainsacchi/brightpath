"""The gasket buys delivered resin and sends only its cutting loss to treatment."""

import json
from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_gasket import RESIN, RESIN_RULE, TRIM, TRIM_RULE, reviewed_gasket_resin, reviewed_gasket_trim
from scripts.review_clic_tfe import TFE


def test_gasket_resin_separates_monomer_recycle_and_wash_water():
    recipe = load_uvek_technosphere_resource()["recipes"][RESIN]
    assert recipe == reviewed_gasket_resin()["recipe"]
    monomer, *services = recipe["inputs"]
    output = 15999.29
    assert monomer == {"recipe": TFE, "amount": (16231.60 - 222.57 + 16.23) / output}
    rows = {e["name"]: e["amount"] for e in services}
    assert rows["Particulate Matter, > 2.5 um and < 10um"] * output == pytest.approx(2.26)
    # Drive power, separate refrigeration, tower pumps and wastewater service.
    cooling = 16000000 / output * 4.186 * 6 / 36000000
    refrigeration = 1013.89 * 10 * 7200 / (3600 * output * 2)
    treatment = 10.92 / output * 163172 / 78270 + 0.872 * 94907.14 / (1000 * output)
    assert rows["Electricity, medium voltage, at grid"] == pytest.approx(
        64000 / output + refrigeration + cooling * 193.97 + treatment
    )
    assert rows["Heat, hard coal, at cogen, allocation exergy"] == pytest.approx(22, abs=0.01)
    assert rows["Transport, transoceanic container ship"] == 18
    assert rows["Process-specific burdens, hazardous waste incineration plant"] * output == pytest.approx(10.92)
    water_in = sum(e["amount"] for e in services if e["name"].startswith(("Water, deionised", "Tap water")))
    water_out = sum(e["amount"] * 1000 for e in services if e["name"] == "Water")
    acid = 10.92 / output * 0.999 * 2 * 20.006 / 50.007 - rows["Hydrogen fluoride"]
    # The tower inputs and the discharge rows come from independently rounded tables.
    tower_rounding = cooling * (17883.56 - 12008.503 - 5875.05)
    assert water_in - water_out == pytest.approx(
        acid * 7 / 3 + 10.92 / output * 0.999 * 18.015 / 50.007 + tower_rounding - 0.02 / output
    )


def test_gasket_trim_accounts_for_fluorine_carbon_and_dry_scrubber_residue():
    recipe = load_uvek_technosphere_resource()["recipes"][TRIM]
    assert recipe == reviewed_gasket_trim()
    rows = {e["name"]: e["amount"] for e in recipe["inputs"]}
    assert all(e["amount"] > 0 and "recycl" not in e["name"] for e in recipe["inputs"])
    assert all(e.get("categories", [None])[0] != "water" for e in recipe["inputs"])
    emitted = rows["Hydrogen fluoride"] / 20.006
    retained = 2 / 50.007 - emitted
    lime = rows["Lime, hydrated, loose, at plant"] / 74.092
    assert retained * 18.998 == pytest.approx(0.995 * 37.996 / 50.007)
    salt = retained / 2 * 78.074
    assert rows["Disposal, hazardous waste, 0% water, to underground deposit"] == pytest.approx(
        salt + (lime - retained / 2) * 74.092
    )
    assert rows["Carbon dioxide, fossil"] / 44.009 + rows["Carbon monoxide, fossil"] / 28.01 + rows[
        "Methane, fossil"
    ] / 16.043 == pytest.approx(1 / 50.007)


def test_gasket_requires_exact_forming_inputs_and_preserves_the_purchase_and_loss():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    reviews = {
        link["exchange_index"]: row
        for row in proof["reviewed_supplier_intent_notes"]
        for link in row["links"]
        if link["consumer_id"] == 3649
    }
    decisions = load_uvek_quality_review()["decisions"]
    resin, trim = (decisions[rid]["recipe_alternative"] for rid in (RESIN_RULE, TRIM_RULE))
    assert decisions[RESIN_RULE]["alternatives_only"]
    for j, rid, scope in ((1, RESIN_RULE, resin), (4, TRIM_RULE, trim)):
        assert decisions[rid]["confidence"] == "medium"
        assert reviews[j]["basis"] == scope["reason"]
        assert scope["exchange_match"] == {"amount": reviews[j]["archived_amount"], "comment": None}
    (owner,) = resin["foregrounds"]
    assert trim["foregrounds"] == [owner]
    purchase, heat, power = trim["required_inputs"]
    assert resin["required_inputs"] == [heat, power]
    reject = dict(zip(audit.FIELDS, reviews[4]["archived_identity"], strict=True))
    waste = {**reject, **trim["exchange_match"], "type": "technosphere"}
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    production = {**identity, "type": "production", "amount": 1}
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)

    def document(rows, code=owner["code"]):
        return audit.document([{**identity, "code": code, "exchanges": [production, *rows]}], source)

    rows = [purchase, heat, power, waste]
    original = document(deepcopy(rows))
    result = audit.execute_background_migration(original, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded and original.data == document(rows).data
    parent, *helpers = result.value.data
    by_code = {d["code"]: d["brightpath_conversion"]["recipe_id"] for d in helpers}
    _, resin_input, heat_input, power_input, loss = parent["exchanges"]
    assert by_code[resin_input["input"][1]] == RESIN and by_code[loss["input"][1]] == TRIM
    assert list(by_code.values()).count(TFE) == 1
    assert (heat_input["amount"], power_input["amount"]) == (3, 0.2)
    assert resin_input["amount"] == 1 / 0.95 and loss["amount"] == 1 / 0.95 - 1
    again = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
    assert again.succeeded and again.value.data == result.value.data
    bad = [document(rows, "different"), document([*rows, waste]), document(rows[1:]), document([*rows, heat])]
    for i, row in enumerate(rows):
        for change in ({"amount": row["amount"] * 2}, {"comment": "other use"}):
            altered = rows.copy()
            altered[i] = {**row, **change}
            bad.append(document(altered))
    for doc in bad:
        failed = audit.execute_background_migration(doc, audit.TARGET, provider, MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is doc and not failed.report.changes
        assert any(issue.details.get("rule_id") in (RESIN_RULE, TRIM_RULE) for issue in failed.report.issues)
