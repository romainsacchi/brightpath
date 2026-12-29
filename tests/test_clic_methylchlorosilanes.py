"""Check the joint production balance and the specific CLIC 1375 reagent."""

from copy import deepcopy
import json

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_methylchlorosilanes import (
    COPPER_POWDER,
    RULE,
    TRIMETHYL,
    monomer_balance,
    reviewed_trimethylchlorosilane,
    silane_inputs,
)


def test_methylchlorosilane_uses_purified_cut_and_treats_residues_once():
    resource = load_uvek_technosphere_resource()
    recipe = resource["recipes"][TRIMETHYL]
    assert recipe == reviewed_trimethylchlorosilane()["recipe"]
    provenance = audit.reviewed_helper_provenance(resource)
    assert all(provenance[key] == "uvek_or_public" for key in (TRIMETHYL, COPPER_POWDER))
    assert TRIMETHYL not in audit.unreviewed_recipe_roots(resource, provenance)
    rows = recipe["inputs"]
    assert all(row["amount"] > 0 for row in rows)
    assert [row["recipe"] for row in rows if "recipe" in row] == [COPPER_POWDER]
    flows = {x.get("name", x.get("recipe")): x["amount"] for x in rows}

    output = 95_685 + 8740 + 31_730 + 3325 + 2850 + 11_400
    assert output + 6270 == 160_000
    assert flows["MG-silicon, at plant"] * output == pytest.approx(39_065.53, rel=1e-6)
    assert flows["Methylchloride, at plant"] * output == pytest.approx(126_051.83)
    assert flows[COPPER_POWDER] * output == pytest.approx(676.8)
    load = flows["Process-specific burdens, hazardous waste incineration plant"]
    assert load * output == pytest.approx(6270 + 66.03 + 58.10)
    b = monomer_balance()
    assert b["dry_residue"] * output == pytest.approx(2160.7 + 3861.58 + 747.72 - 1000)
    assert b["drying"] + b["condensate"] == pytest.approx(b["hydrolysis_water"])
    assert flows["Disposal, hazardous waste, 0% water, to underground deposit"] > b["dry_residue"]
    assert flows["Methanol"] * output * 1000 == pytest.approx(0.01 * 7200)
    assert flows["Nitrogen oxides"] + 0.000181 * load == pytest.approx(
        (0.4275 + 0.4325) * load * 7200 / ((load * output + 1132.82 + 78.15 + 21.6) * 1000)
    )
    for key in ("steam", "process_power"):
        with pytest.raises(ValueError):
            silane_inputs(**{key: 0})


def test_only_exact_chloromethylation_charge_uses_the_corrected_reagent():
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (note,) = [
        v
        for v in proof["reviewed_supplier_intent_notes"]
        if any((x["consumer_id"], x["exchange_index"]) == (1375, 4) for x in v["links"])
    ]
    (link,) = note["links"]
    decision = load_uvek_quality_review()["decisions"][RULE]
    assert decision["confidence"] == "medium" and decision["alternatives_only"]
    assert note["basis"] == decision["reason"] == reviewed_trimethylchlorosilane()["reason"]
    assert note["archived_amount"] == 2.0229
    owner = link["runtime_owner"]
    identity = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    raw = dict(zip(audit.FIELDS, note["archived_identity"], strict=True))
    assert raw["name"] == "dimethyldichlorosilane production"
    charge = {**raw, "type": "technosphere", "amount": 2.0229}
    release = {
        "name": "Chlorosilane, trimethyl-",
        "categories": ("air",),
        "unit": "kilogram",
        "type": "biosphere",
        "amount": 0.0326,
    }

    def purchase(name, product, amount):
        return {**charge, "name": name, "reference product": product, "amount": amount}

    para = purchase("paraformaldehyde production, for RFB", "paraformaldehyde", 0.5591)
    tin = purchase("tin (IV) chloride production", "tin (IV) chloride", 0.9702)
    resin = purchase("market for polysulfone", "polysulfone", 0.824)
    foreground = {audit._identity(x) for x in (para, tin)}
    source = audit.BackgroundContext(
        audit.TechnosphereProfile("ecoinvent", "3.9", "cutoff"), audit.BiosphereProfile("ecoinvent", "3.9")
    )
    provider = audit.PackageCatalogProvider()
    data = {
        **identity,
        "exchanges": [{**identity, "type": "production", "amount": 1}, charge, release, para, tin, resin],
    }
    for code in (owner["code"], *link["runtime_code_aliases"]):
        expected = {**data, "code": code}
        doc = audit.document([deepcopy(expected)], source)
        lifted, at_hub = audit.lift_scoped_exchanges(source, expected, provider)
        assert at_hub[1, audit._identity(charge)][0]["amount"] == 2.0229
        (at_air,) = [x for x in lifted["exchanges"] if x["type"] == "biosphere"]
        assert at_air["name"] == "Trimethylchlorosilane" and at_air["amount"] == 0.0326
        assert expected["exchanges"][2]["name"] == "Chlorosilane, trimethyl-"
        result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY, foreground)
        assert result.succeeded, result.report.to_json()
        assert doc.data == [expected]
        parent, *helpers = result.value.data
        by_id = {x["brightpath_conversion"]["recipe_id"]: x for x in helpers}
        assert {TRIMETHYL, COPPER_POWDER} <= by_id.keys()
        (link_to_reagent,) = [
            x for x in parent["exchanges"] if x.get("input", (None, None))[1] == by_id[TRIMETHYL]["code"]
        ]
        assert link_to_reagent["amount"] == 2.0229
        (loss,) = [x for x in parent["exchanges"] if x["type"] == "biosphere"]
        assert loss["amount"] == 0.0326
        assert (
            audit.execute_background_migration(
                result.value, audit.TARGET, provider, audit.POLICY, foreground
            ).value.data
            == result.value.data
        )

    for index in range(1, 6):
        other = deepcopy(expected)
        other["exchanges"][index]["amount"] *= 2
        doc = audit.document([other], source)
        blocked = audit.execute_background_migration(
            doc, audit.TARGET, provider, MigrationPolicy.permissive(), foreground
        )
        assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
        assert any(issue.details.get("rule_id") == RULE for issue in blocked.report.issues)
