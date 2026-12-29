"""Polysulfone source, balance and scope checks for the two CLIC purchases."""

import json
from copy import deepcopy

import pytest

from scripts import audit_clic_uvek_2025 as audit
from scripts.clic_chemical_utilities import plant_units
from scripts.review_clic_polysulfone import (
    RESIN,
    RULE,
    SULFONE,
    resin_balance,
    reviewed_polysulfone,
    reviewed_polysulfone_recipes,
    sulfone_balance,
)

_RFB = "baba0e98f3b6ea0b4691b71cf60f9ec1"
_RFB_ALIAS = "clic-cb5506fb78f94933b09cc0eabf96914e"
_DIAPHRAGM = "clic-b66c55e830a543ce9202229ebd8d3b64"


def test_chemical_plant_allocation_accounts_for_line_size_and_life():
    assert plant_units(50_000, 50) == 4e-10
    assert plant_units(50_000) == 8e-10
    for key, annual in ((SULFONE, 1000), (RESIN, 5000)):
        inputs = reviewed_polysulfone_recipes()[key]["inputs"]
        (plant,) = [row for row in inputs if row.get("name") == "Chemical plant, organics"]
        assert plant["amount"] == plant_units(annual)
        assert plant["amount"] * annual * 1000 * 25 == pytest.approx((annual / 50_000) ** 0.6)
        assert plant_units(50_000) < plant["amount"] < 1 / (annual * 1000 * 25)
    with pytest.raises(ValueError):
        plant_units(0)
    with pytest.raises(ValueError):
        plant_units(1000, -1)


def test_public_resin_and_precursor_are_registered_with_exact_native_endpoints():
    authored = reviewed_polysulfone_recipes()
    assert set(authored) == {SULFONE, RESIN}
    resource = audit.load_uvek_technosphere_resource()
    provenance = audit.reviewed_helper_provenance(resource)
    assert not audit.unreviewed_recipe_roots(resource, provenance).intersection(authored)
    provider = audit.PackageCatalogProvider()
    supplies = provider.load_technosphere(audit.UVEK_IMPORT_TARGET).identities
    biosphere = provider.load_biosphere(audit.OUTPUT_BIOSPHERE).identities
    for key, recipe in authored.items():
        assert recipe == resource["recipes"][key] and provenance[key] == "uvek_or_public"
        assert recipe["unit"] == "kilogram"
        assert any("CC BY 4.0" in source for source in recipe["evidence"])
        seen = set()
        for entry in recipe["inputs"]:
            assert entry["amount"] > 0
            if "recipe" in entry:
                identity = entry["recipe"]
                assert provenance[identity] == "uvek_or_public"
            elif entry["type"] == "technosphere":
                identity = audit._identity(entry)
                assert identity in supplies
            else:
                identity = (entry["name"], tuple(entry["categories"]), entry["unit"])
                assert identity in biosphere
            assert identity not in seen
            seen.add(identity)
    root = authored[RESIN]["inputs"]
    assert [row["recipe"] for row in root if "recipe" in row] == [SULFONE]
    assert not any("Butyrolactone" in str(entry) or "polyphenylene" in str(entry).lower() for entry in root)
    assert sum(row["amount"] for row in root if row.get("unit") == "ton kilometer") == pytest.approx(
        19 * resin_balance()["sulfone"] + 0.64
    )


@pytest.mark.parametrize("recovery", [0.90, 0.95, 0.99])
def test_monomer_isolated_mass_reuse_hydrolysis_and_treatment(recovery):
    b = sulfone_balance(recovery=recovery)
    assert b["total_in"] == pytest.approx(b["total_out"])
    assert b["active_sulfoxide"] == pytest.approx(b["sulfoxide"] * 0.989)
    assert b["oxidation_rejects"] == pytest.approx(1 / 0.9754 - 1)
    assert b["reacted"] == pytest.approx(0.89430, abs=1e-5)
    assert b["makeup"] == pytest.approx((1 - recovery) * (b["regenerated"] + b["direct_reuse_charge"]))
    assert b["makeup"] == pytest.approx(b["solvent_waste"] * 0.835 + b["vent"] + b["water_mcb"])
    assert b["hcl"] < 0.03 * b["neutralised"]
    assert b["salt"] == pytest.approx(b["caustic"] * 58.440 / 39.997)
    assert b["deposit"] > b["salt"] + b["aluminium_hydroxide"]
    assert b["caustic"] == pytest.approx(0.85035, abs=1e-5)
    assert b["peroxide"] == pytest.approx(b["active_sulfoxide"] * 45.35 * 0.30 / 54.50)
    assert b["wastewater"] > 4 and b["oxygen"] > 0
    if recovery == 0.95:
        mono = reviewed_polysulfone_recipes()[SULFONE]
        charges = {row.get("name", row.get("recipe")): row["amount"] for row in mono["inputs"]}
        assert charges["Monochlorobenzene, at plant"] == pytest.approx(b["reacted"] + b["makeup"])
        assert charges["Hydrogen peroxide, 50% in H2O, at plant"] == b["peroxide"]
        assert charges["Hydrochloric acid, 30% in H2O, at plant"] == b["hcl"]
        assert charges["clic-anhydrous-aluminium-chloride-zibo-plant-gate"] == b["aluminium_chloride"]


def test_disodium_route_closes_the_polymer_salt_solvent_and_end_cap_balances():
    b = resin_balance()
    assert b["total_in"] == pytest.approx(b["total_out"])
    assert round(b["bisphenol"], 3) == 0.526
    assert round(b["sulfone"], 3) == 0.662
    assert 0.184 < b["caustic"] < 0.185
    assert b["salt"] == pytest.approx(b["caustic"] * 58.44 / 39.997)
    assert b["salt"] + b["scrub_salt"] == pytest.approx(b["filtered"] + b["brine_salt"])
    assert b["cap_used"] + b["vent"] + b["scrub_salt"] * 50.485 / 58.44 == pytest.approx(b["end_cap"])
    assert b["mcb"] + b["dmso"] == pytest.approx(b["solvent_waste"] * 0.835 + b["fugitive"])
    for name in ("mcb", "dmso"):
        assert b[name] == pytest.approx(0.05 * b["circulation_" + name])
        assert resin_balance(recovery=0.99)[name] == pytest.approx(b[name] / 5)
    resin = reviewed_polysulfone_recipes()[RESIN]
    charges = {row.get("name", row.get("recipe")): row["amount"] for row in resin["inputs"]}
    assert charges[SULFONE] == b["sulfone"]
    assert charges["Sodium hydroxide, 50% in H2O, membrane cell, at plant"] == b["caustic"] + b["scrubber"]
    assert charges["Heat, from natural gas"] == pytest.approx(49.5)
    assert 4.78 < charges["Tap water, water balance according to MoeK 2013, at user"] < 20
    assert charges["Dimethyl sulfoxide, at plant"] == b["dmso"]
    assert charges["Chloromethane"] == b["vent"]
    for bad in (-1, 0, 1, 1.1):
        with pytest.raises(ValueError):
            resin_balance(recovery=bad)
        with pytest.raises(ValueError):
            sulfone_balance(oxidation_yield=bad)


def _published_purchase(code):
    rid, publication, index, amount = (
        (3711, 5825, 2, 0.12273783484370895) if code == _DIAPHRAGM else (1375, 1375, 10, 0.824)
    )
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    ((note, link),) = [
        (note, link)
        for note in proof["reviewed_supplier_intent_notes"]
        for link in note["links"]
        if link["consumer_id"] == rid and link["exchange_index"] == index
    ]
    assert link["consumer_publication"] == publication and link["archived_amount"] == amount
    assert link["archived_comment"] is None
    assert link["runtime_owner"]["source_version"] == ("3.12" if rid == 3711 else "3.9")
    assert link.get("runtime_code_aliases", []) == ([_RFB_ALIAS] if rid == 1375 else [])
    d = audit.load_uvek_quality_review()["decisions"][RULE]
    assert d["confidence"] == "medium" and d["alternatives_only"]
    scopes = audit.reviewed_recipe_alternatives(d)
    assert len(scopes) == 2
    (scope,) = [s for s in scopes if s["exchange_match"] == {"amount": amount, "comment": None}]
    identity = link["runtime_owner"]["identity"]
    assert scope["foregrounds"] == [{"code": _RFB if rid == 1375 else _DIAPHRAGM, "identity": identity}]
    assert scope.get("runtime_foreground_codes", {}) == ({_RFB_ALIAS: _RFB} if rid == 1375 else {})
    assert scope["recipe_id"] == RESIN
    assert scope["reason"] == note["basis"] == reviewed_polysulfone()["reason"]
    assert scope["evidence"] == note["evidence"] == reviewed_polysulfone()["evidence"]
    assert note["archived_identity"] == ["market for polysulfone", "polysulfone", "GLO", "kilogram"]
    owner = dict(zip(audit.FIELDS, identity, strict=True))
    resin = dict(zip(audit.FIELDS, note["archived_identity"], strict=True))
    return [
        {
            **owner,
            "code": code,
            "exchanges": [
                {**owner, "type": "production", "amount": 1},
                {**resin, "type": "technosphere", "amount": amount},
            ],
        }
    ]


@pytest.mark.parametrize("code", [_DIAPHRAGM, _RFB, _RFB_ALIAS])
def test_only_the_published_resin_purchase_migrates_without_changing_mass(code):
    data = _published_purchase(code)
    original = deepcopy(data)
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    doc = audit.document(data, source)
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    parent, *helpers = result.value.data
    by_id = {row["brightpath_conversion"]["recipe_id"]: row for row in helpers}
    assert len(by_id) == len(helpers) and {RESIN, SULFONE} <= by_id.keys()
    edge = parent["exchanges"][1]
    assert edge["amount"] == original[0]["exchanges"][1]["amount"]
    assert edge["input"][1] == by_id[RESIN]["code"]
    (nested,) = [e for e in by_id[RESIN]["exchanges"] if audit._identity(e) == audit._identity(by_id[SULFONE])]
    assert nested["amount"] == pytest.approx(resin_balance()["sulfone"])
    assert original == data == doc.data
    repeat = audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY)
    assert repeat.succeeded and repeat.value.data == result.value.data


def test_unreviewed_resin_demands_fail_transactionally_even_with_permissive_policy():
    data = _published_purchase(_DIAPHRAGM)
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    provider = audit.PackageCatalogProvider()
    amount = data[0]["exchanges"][1]["amount"]
    for change in (
        {"amount": -amount},
        {"amount": 0.824},
        {"amount": amount + 1e-5},
        {"comment": "another grade"},
        {"code": "other"},
        {"unit": "gram"},
        None,
    ):
        changed = deepcopy(data)
        if change is None:
            changed[0]["exchanges"].append(changed[0]["exchanges"][1].copy())
        elif "code" in change:
            changed[0].update(change)
        else:
            changed[0]["exchanges"][1].update(change)
        doc = audit.document(changed, source)
        before = deepcopy(doc.data)
        failed = audit.execute_background_migration(doc, audit.TARGET, provider, audit.MigrationPolicy.permissive())
        assert not failed.succeeded and failed.value is doc and not failed.report.changes
        if change != {"unit": "gram"}:
            assert any(i.details.get("rule_id") == RULE for i in failed.report.issues)
        assert doc.data == before
