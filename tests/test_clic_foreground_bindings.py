"""Confirm CLIC market bindings require available suppliers and exact consumers."""

import json
from copy import deepcopy
from dataclasses import replace
from math import nextafter, inf

from brightpath import BiosphereProfile, TechnosphereProfile
from brightpath.background.clic_preparation import CLIC_FOREGROUND_REVIEWS, prepare_clic_foregrounds
from scripts import audit_clic_uvek_2025 as audit


def _identity(fields):
    return dict(zip(audit.FIELDS, fields, strict=True))


def _demand(link):
    return {
        **_identity(link["archived_identity"]),
        "type": "technosphere",
        "amount": link["archived_amount"],
        "database": link["archived_database"],
        "comment": link["archived_comment"],
    }


def _dataset(link):
    owner = link["runtime_owner"]
    return {**_identity(owner["identity"]), "code": owner["code"], "exchanges": [_demand(link)]}


def _source(link):
    return TechnosphereProfile("ecoinvent", link["runtime_owner"]["source_version"], "cutoff")


def _entries():
    proof = json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes())
    return [
        l
        for section in ("foreground_market_reviews", "foreground_supplier_corrections")
        for review in proof[section]
        for l in review["links"]
    ]


def test_cross_inventory_bindings_require_a_declared_foreground_supplier():
    entries = _entries()
    assert len(entries) == 53 and len({l["consumer_id"] for l in entries}) == 29
    for link in entries:
        source = _source(link)
        consumer = _dataset(link)
        (demand,) = consumer["exchanges"]
        target = tuple(link["supplier_identity"])
        original = deepcopy(consumer)
        assert not prepare_clic_foregrounds([consumer], source, target=audit.TARGET)
        assert not prepare_clic_foregrounds([consumer], source, foreground_targets=(target,))
        assert not prepare_clic_foregrounds(
            [consumer],
            source,
            foreground_targets=(target,),
            target=audit.BackgroundContext(source, audit.OUTPUT_BIOSPHERE),
        )
        assert consumer == original

        def apply(data):
            return prepare_clic_foregrounds([data], source, foreground_targets=(target,), target=audit.TARGET)

        if target == audit._identity(demand):
            # The coal methanol producer is already addressed by its exact identity.
            assert link["consumer_id"] == 2155 and not apply(consumer)
            continue
        for code in (consumer["code"], *link["runtime_code_aliases"]):
            current = {**deepcopy(consumer), "code": code}
            (change,) = apply(current)
            (bound,) = current["exchanges"]
            assert audit._identity(bound) == target
            assert change.details["supplier_id"] == link["supplier_id"]
            assert change.details["supplier_publication"] == link["supplier_publication"]
            assert "database" not in bound and "input" not in bound
            assert bound["amount"] == demand["amount"] and bound["comment"] == demand["comment"]
            after = deepcopy(current)
            assert not apply(current) and current == after

        assert not apply({**consumer, "code": "unreviewed"})
        assert not apply({**consumer, "exchanges": [demand, deepcopy(demand)]})
        for changed in (
            {"comment": "other"},
            {"formula": "x"},
            {"amount": -demand["amount"]},
            {"amount": demand["amount"] * 1.00000000001},
            {"database": "other"},
            {"input": ("new", "key")},
            {"code": "new"},
        ):
            assert not apply({**consumer, "exchanges": [{**demand, **changed}]})
        assert consumer == original


def test_bundled_supplier_requires_one_matching_reference_and_key():
    link = next(l for l in _entries() if l["consumer_id"] == 2068 and l["exchange_index"] == 5)
    database, code = link["supplier_key"]
    target = _identity(link["supplier_identity"])
    reference = {**target, "amount": 1, "type": "production"}
    supplier = {**target, "database": database, "code": code, "exchanges": [reference]}
    owner = _dataset(link)

    def bind(*suppliers):
        data = [deepcopy(owner), *deepcopy(suppliers)]
        changes = prepare_clic_foregrounds(data, _source(link), target=audit.TARGET)
        return changes, data[0]["exchanges"][0]

    changes, exchange = bind(supplier)
    assert len(changes) == 1
    assert exchange["database"] == database and exchange["input"] == (database, code)
    assert audit._identity(exchange) == tuple(link["supplier_identity"])
    assert not bind(supplier, supplier)[0]
    for mutation in (
        {"code": "unreviewed"},
        {"database": "unreviewed"},
        {"exchanges": []},
        {"exchanges": [reference, reference]},
        {"exchanges": [{**reference, "amount": -1}]},
        {"exchanges": [{**reference, "formula": "quantity"}]},
    ):
        assert not bind({**supplier, **mutation})[0]


def test_archived_electrolyzer_links_survive_transactional_migration():
    links = sorted([l for l in _entries() if l["consumer_id"] == 2068], key=lambda l: l["exchange_index"])
    first = links[0]
    assert [l["exchange_index"] for l in links] == [5, 6, 7]
    source = audit.BackgroundContext(_source(first), BiosphereProfile("ecoinvent", "3.9"))
    identity = _identity(first["runtime_owner"]["identity"])
    targets = {tuple(l["supplier_identity"]) for l in links}
    provider = audit.PackageCatalogProvider()
    rows = [{**identity, "type": "production", "amount": 1}, *map(_demand, links)]
    for code in (first["runtime_owner"]["code"], *first["runtime_code_aliases"]):
        data = [{**identity, "code": code, "exchanges": deepcopy(rows)}]
        document = audit.document(data, source)
        partial = audit.execute_background_migration(
            document, audit.TARGET, provider, audit.POLICY, {tuple(links[1]["supplier_identity"])}
        )
        assert not partial.succeeded and partial.value is document and not partial.report.changes
        result = audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY, targets)
        assert result.succeeded, result.report.to_json()[:1500]
        (activity,) = result.value.data
        assert [(audit._identity(e), e["amount"]) for e in activity["exchanges"][1:]] == [
            (tuple(l["supplier_identity"]), l["archived_amount"]) for l in links
        ]
        assert document.data == data
        assert (
            audit.execute_background_migration(document, audit.TARGET, provider, audit.POLICY, targets).value.data
            == result.value.data
        )


def test_copper_ion_correction_requires_the_archived_flow_and_biosphere_bridge():
    (review,) = json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes())["foreground_biosphere_name_corrections"]
    owner = review["runtime_owner"]
    original = review["archived_exchange"]
    profile = BiosphereProfile("ecoinvent", "3.12")
    source = _source(review)

    def prepare(rows, code=owner["code"], biosphere=profile, target=audit.TARGET):
        dataset = {**_identity(owner["identity"]), "code": code, "exchanges": deepcopy(rows)}
        changes = prepare_clic_foregrounds([dataset], source, source_biosphere=biosphere, target=target)
        return dataset["exchanges"], changes

    for code in (owner["code"], *review["runtime_code_aliases"]):
        rows, changes = prepare([original], code)
        assert len(changes) == 1 and rows == [{**original, "name": "Copper ion"}]
        assert not prepare(rows, code)[1]
    assert not prepare([original], code="other")[1]
    assert not prepare([original, original])[1]
    assert not prepare([original], biosphere=audit.OUTPUT_BIOSPHERE)[1]
    assert not prepare([original], target=replace(audit.TARGET, biosphere=profile))[1]
    for edit in (
        {"amount": nextafter(original["amount"], inf)},
        {"categories": ["water"]},
        {"comment": "other"},
        {"input": ("biosphere", "user")},
        {"CAS number": "user"},
    ):
        assert not prepare([{**original, **edit}])[1]
