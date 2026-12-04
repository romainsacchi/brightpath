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


def test_shandong_coke_hard_coal_does_not_reuse_thermal_coal_approval():
    reason = audit.CLIC_24278693_REUSE_EXCLUSIONS[("bp-0d8a6f1f99941aa5", 4584)]

    assert "1.333 kg" in reason
    assert "coke-production feedstock" in reason
    assert "coking-coal grade and supply basis" in reason
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    rule_id = "bp-0d8a6f1f99941aa5"
    mapping = next(row for row in resource["replace"] if row["id"] == rule_id)
    source = tuple(audit._identity(mapping["source"]))
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[source]
    owner = {
        "name": "coke production, in shandong, china",
        "reference product": "coke, measured as mass",
        "location": "CN-SD",
        "unit": "kilogram",
        "code": "rawclic-reviewed-0260",
    }
    exchange = {**mapping["source"], "type": "technosphere", "amount": 1.333333333333333}
    owner["exchanges"] = [exchange]

    assert audit.screen_uvek_supplier(
        resource, candidates, decisions, set(), foreground=owner, exchange=exchange
    ) == (audit.OUTSIDE_FOREGROUND_SCOPE, rule_id)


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


def test_sofc_aircraft_slag_stays_blocked_until_the_quantity_basis_is_reconciled():
    rule_id = "bp-70c0f1e1bcc8e6a1"
    owner_id = 4312
    reason = audit.CLIC_24278693_REUSE_EXCLUSIONS[(rule_id, owner_id)]
    assert "slag total still differs" in reason
    assert "aluminium treatment's reference quantity" in reason

    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    mapping = next(row for row in resource["replace"] if row["id"] == rule_id)
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[tuple(audit._identity(mapping["source"]))]
    owner = {
        "code": "20b6d1693d53c96ec11c7637e8f95f0e",
        "name": "treatment of used aircraft, regional, solid oxide fuel cell and battery hybrid, 2050 technology",
        "reference product": "used aircraft, regional, solid oxide fuel cell and battery hybrid, 2050 technology",
        "location": "GLO",
        "unit": "unit",
    }
    exchange = {**mapping["source"], "type": "technosphere", "amount": -1}
    owner["exchanges"] = [exchange]

    assert audit.screen_uvek_supplier(
        resource, candidates, decisions, set(), foreground=owner, exchange=exchange
    ) == (audit.INFORMATION_LOSS, rule_id)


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
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[tuple(audit._identity(mapping["source"]))]
    owner = {
        "code": "6dce8f9f884553e3a929e6df6d50ed17",
        "name": "3-aminophenylboronic acid production",
        "reference product": "3-aminophenylboronic acid",
        "location": "GLO",
        "unit": "kilogram",
    }
    exchange = {**mapping["source"], "type": "technosphere", "amount": 1}
    owner["exchanges"] = [exchange]

    assert audit.screen_uvek_supplier(
        resource, candidates, decisions, set(), foreground=owner, exchange=exchange
    ) == (audit.OUTSIDE_FOREGROUND_SCOPE, rule_id)


def test_polymer_production_waste_does_not_reuse_the_airport_municipal_waste_helper():
    rule_id = "bp-b5bf651194b1a5a3"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    assert decision["confidence"] == "medium"
    assert decision["family"] == "non-hazardous mixed municipal waste treatment for the published GENESIS airport inventories"
    assert len(decision["foregrounds"]) == 5

    mapping = next(row for row in resource["replace"] if row["id"] == rule_id)
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[tuple(audit._identity(mapping["source"]))]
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
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[tuple(audit._identity(mapping["source"]))]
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

    assert audit.screen_uvek_supplier(
        resource, candidates, decisions, set(), foreground=owner, exchange=exchange
    ) == ("keep", rule_id)


def test_genesis_powerplant_composite_does_not_reuse_pack_or_airframe_targets():
    rule_id = "bp-03942baa1554f280"
    resource = audit.load_uvek_technosphere_resource()
    decisions = audit.load_uvek_quality_review()["decisions"]
    decision = decisions[rule_id]
    reason = audit.CLIC_24278693_REUSE_EXCLUSIONS[(rule_id, 4268)]
    assert "nacelle and propeller manufacture" in reason
    assert "fibre architecture, resin system, forming route" in reason
    assert decision["confidence"] == "medium"
    assert decision["recipe_alternative"]["recipe_id"] == "clic-genesis-airframe-carbon-epoxy-prepreg"

    mapping = next(row for row in resource["replace"] if row["id"] == rule_id)
    candidates = audit.reviewed_candidates(resource, audit.UVEK_IMPORT_SOURCE)[tuple(audit._identity(mapping["source"]))]
    owners = (
        (
            4268,
            "050092cf6b7fec5e197342f0aba59e9a",
            "powerplant production, for regional aircraft, conventional turboprop, 2030 technology",
            "powerplant, for regional aircraft, conventional turboprop, 2030 technology",
        ),
        (
            4291,
            "0e3443feef3b33c892828488ddfb566c",
            "powerplant production, for regional aircraft, conventional turboprop, 2040 technology",
            "powerplant, for regional aircraft, conventional turboprop, 2040 technology",
        ),
    )
    for owner_id, code, name, product in owners:
        reason = audit.CLIC_24278693_REUSE_EXCLUSIONS[(rule_id, owner_id)]
        assert "fibre architecture, resin system, forming route" in reason
        owner = {
            "code": code,
            "name": name,
            "reference product": product,
            "location": "RER",
            "unit": "unit",
        }
        # Synthetic positive marker only; no archived composite quantity is included.
        exchange = {**mapping["source"], "type": "technosphere", "amount": 1}
        owner["exchanges"] = [exchange]
        assert audit.screen_uvek_supplier(
            resource, candidates, decisions, set(), foreground=owner, exchange=exchange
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


@pytest.mark.parametrize("kind", ["market", "product_correction", "producer", "regional_producer"])
def test_reviewed_foreground_supplier_preserves_the_exchange_and_pins_both_publications(kind):
    source_identity = ("market for an oxide", "oxide", "GLO", "kilogram")
    target_identity = ("market for an oxide, 2023 supply mix", *source_identity[1:])
    corrects_product = kind == "product_correction"
    if corrects_product:
        target_identity = ("production of another oxide", "another oxide", "CN", "kilogram")
    if kind in {"producer", "regional_producer"}:
        source_identity = ("market for an oxide", "oxide", "RoW", "kilogram")
        producer_region = "CN" if kind == "regional_producer" else "GLO"
        target_identity = ("production of the oxide", "oxide", producer_region, "kilogram")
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
    review = {"basis": "Reviewed purchase", "evidence": ["Public inventory"], "links": [link]}
    if kind in {"producer", "regional_producer"}:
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
    if kind in {"producer", "regional_producer"}:
        with pytest.raises(ValueError, match="Reviewed foreground binding disagrees"):
            audit.apply_reviewed_foreground_suppliers(
                latest, {section: [{**review, "use_published_producer": False}]}, provider
            )
        inaccurate.append(("supplier_identity", ["production of the oxide", "another oxide", "GLO", "kilogram"]))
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
        "amount": review.get("archived_amount", float(sign)),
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
    "consumer_id, version, corrected",
    [
        (4065, "3.12", False),
        (74, "3.6", False),
        (1316, "3.9", False),
        (1316, "3.9", True),
        (1396, "3.9", True),
        (1318, "3.9", True),
    ],
    ids=[
        "shift-battery",
        "carma-aluminium",
        "pvdf-acetic-acid",
        "pvdf-waste-treatment",
        "vrfb-copper-treatment",
        "hard-carbon-wastewater",
    ],
)
def test_background_supplier_correction_preserves_the_archive_and_requires_the_exact_catalog(
    consumer_id, version, corrected
):
    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    (review,) = [
        item
        for item in proof["background_supplier_corrections"]
        if ("corrected_amount" in item) == corrected
        and any(link["consumer_id"] == consumer_id for link in item["links"])
    ]
    proof = {"background_supplier_corrections": [review]}
    link = review["links"][0]
    archived, target = tuple(review["archived_identity"]), tuple(link["supplier_identity"])
    demand = {
        **dict(zip(audit.FIELDS, archived, strict=True)),
        "type": "technosphere",
        "amount": review["archived_amount"],
        "comment": "Archived provider note.",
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
            **dict(zip(audit.FIELDS, owner.get("identity", ()))),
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


def test_runtime_clic_exchange_reviews_require_exact_owner_and_fixed_demand():
    from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_exchange_edits

    proof = json.loads(audit.FOREGROUND_RENAMES.read_bytes())
    reviews = [
        (review, link)
        for key in ("background_supplier_corrections", "inactive_background_supplier_reviews")
        for review in proof[key]
        for link in review["links"]
        if "runtime_owner" in link
    ]
    owner_ids = {40, 42, 45, 74, 1136, 1139, 1316, 1318, 1396, 1399, 2060, 3878, 4434}
    assert {link["consumer_id"] for _, link in reviews} == owner_ids
    assert len(reviews) == 15
    for review, link in reviews:
        owner = link["runtime_owner"]
        source = audit.TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
        exchange = {
            **dict(zip(audit.FIELDS, review["archived_identity"], strict=True)),
            "type": "technosphere",
            "amount": review["archived_amount"],
            "comment": "Supplier note",
        }
        if link["archived_database"] is not None:
            exchange["database"] = link["archived_database"]
        dataset = {
            **dict(zip(audit.FIELDS, owner["identity"], strict=True)),
            "code": owner["code"],
            "exchanges": [exchange],
        }
        other = {**dataset, "code": "another-dataset"}
        changed = {**dataset, "exchanges": [{**exchange, "amount": exchange["amount"] + 1}]}
        ambiguous = {**dataset, "exchanges": [exchange, exchange.copy()]}
        assert not prepare_clic_foregrounds([other, changed, ambiguous], source)
        if review.get("restore_treatment_demand") and exchange["amount"] > 0:
            target = [*link["supplier_identity"]]
            target[2] = "CH"
            invalid = {**review, "links": [{**link, "supplier_identity": target}]}
            assert not reviewed_exchange_edits(dataset, source, proof={"background_supplier_corrections": [invalid]})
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
        else:
            assert dataset["exchanges"] == []
        assert not prepare_clic_foregrounds([dataset], source)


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
        "clic-shift-asian-liquid-epoxy",
        "clic-western-us-medium-voltage-electricity",
        "clic-zambia-medium-voltage-electricity-2022",
        "clic-capacitor-barium-carbonate",
        "clic-battery-vinylene-carbonate",
        "clic-nmc-precursor-manganese-sulfate",
        "clic-nmc111-manganese-sulfate",
        "clic-rare-earth-oxalic-acid",
        "clic-rare-earth-dried-sludge",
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


def test_packaged_helper_provenance_rejects_changed_inputs():
    resource = audit.load_uvek_technosphere_resource()
    recipe_id = "clic-capacitor-barium-carbonate"
    original = resource["recipes"][recipe_id]
    first, *remaining = original["inputs"]
    altered = {**original, "inputs": [{**first, "amount": first["amount"] * 2}, *remaining]}
    assert recipe_id not in audit.reviewed_helper_provenance({"recipes": {recipe_id: altered}})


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
