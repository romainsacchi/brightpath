"""Exercise the exact Excel serialization paths for reviewed CLIC exchanges."""

import json
from copy import deepcopy
from math import inf, nextafter

import pytest

from brightpath import TechnosphereProfile
from brightpath.background import clic_preparation as preparation, uvek_quality as quality
from brightpath.migrations.resources import load_technosphere_resources

_FIELDS = ("name", "reference product", "location", "unit")
_SERVICE = "bp-faa3dea4ec86b897"


def _excel(amount):
    return float(format(amount, ".16g"))


@pytest.mark.parametrize(
    "section,consumer,position,expected",
    [
        ("foreground_quantity_corrections", 1535, 2, 0.03220092989303049),
        ("background_supplier_corrections", 1568, 6, 0.3741),
        ("background_supplier_corrections", 339, 49, 1.8380375688383392e-07),
    ],
)
def test_archived_correction_survives_excel_with_exact_owner_and_value(section, consumer, position, expected):
    proof = json.loads(preparation.CLIC_FOREGROUND_REVIEWS.read_bytes())
    ((review, link),) = [
        (r, item)
        for r in proof[section]
        for item in r["links"]
        if item["consumer_id"] == consumer and item["exchange_index"] == position
    ]
    owner = link["runtime_owner"]
    source = TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
    original = link.get("archived_amount", review.get("archived_amount"))
    written = _excel(original)
    assert written != original
    purchase = dict(zip(_FIELDS, review["archived_identity"], strict=True))
    purchase.update(
        type="technosphere",
        amount=written,
        database=review.get("archived_database", link["archived_database"]),
        comment=link.get("archived_comment"),
    )
    if review.get("archived_input"):
        purchase["input"] = tuple(review["archived_input"])
    dataset = dict(zip(_FIELDS, owner["identity"], strict=True), code=owner["code"], exchanges=[purchase])
    before = deepcopy(dataset)

    def changes(rows):
        return preparation.reviewed_exchange_edits({**dataset, "exchanges": rows}, source)

    for value in (original, written):
        corrected, *_ = changes([{**purchase, "amount": value}])[0]
        assert corrected["amount"] == expected
    for value in (nextafter(min(original, written), -inf), nextafter(max(original, written), inf), -written, True):
        assert not changes([{**purchase, "amount": value}])
    assert not changes([purchase, purchase])
    assert not changes([{**purchase, "database": "other"}])
    assert not preparation.reviewed_exchange_edits({**dataset, "code": "other"}, source)
    assert dataset == before


def test_split_amounts_match_packaged_version_rule_and_only_its_excel_round_trips():
    resources = load_technosphere_resources("cutoff")
    (rule,) = [
        rule
        for rule in resources["3.10", "3.11"]["disaggregate"]
        if rule["source"]["name"] == "market for waste aluminium" and rule["source"]["location"] == "RoW"
    ]
    factors = {target["location"]: target["allocation"] for target in rule["targets"]}
    decisions = quality.load_uvek_quality_review()["decisions"]
    (scope,) = quality.reviewed_recipe_alternatives(decisions[_SERVICE])
    aluminium = [row for row in scope["required_inputs"] if "source_split" in row]
    assert len(aluminium) == len(factors) == 2
    for row in aluminium:
        amount = -3.9857213559708595e-05
        share = factors[row["location"]]
        assert row["source_split"] == {"amount": amount, "allocation": share}
        assert row["amount"] == amount * share
        expected = {value for x in (amount, _excel(amount)) for value in (x * share, _excel(x * share))}
        assert quality._reviewed_amounts(row) == expected
        assert _excel(amount) * share not in {row["amount"], _excel(row["amount"])}
        for accepted in expected:
            assert quality._matches_exchange({"type": "technosphere", "amount": accepted}, row)
        for rejected in (nextafter(min(expected), -inf), nextafter(max(expected), inf), -row["amount"], True):
            assert not quality._matches_exchange({"type": "technosphere", "amount": rejected}, row)
        assert not quality._matches_exchange({**row, "comment": "different"}, row)


def test_split_requires_consistent_evidence_and_disjoint_reviews():
    (scope,) = quality.reviewed_recipe_alternatives(quality.load_uvek_quality_review()["decisions"][_SERVICE])
    row = scope["required_inputs"][-1]
    match = {key: row[key] for key in ("amount", "comment", "source_split")}
    assert quality._valid_exchange_match(match)
    for split in (
        None,
        {},
        {"allocation": 1},
        {"allocation": True},
        {"amount": "1"},
        {"amount": inf},
        {"amount": -2},
        {"extra": 1},
    ):
        bad = {**match["source_split"], **split} if split else split
        assert not quality._valid_exchange_match({**match, "source_split": bad})
    split = match["source_split"]
    written = _excel(split["amount"]) * split["allocation"]
    direct = {"comment": match["comment"], "amount": written}
    assert not quality._matches_exchange(
        {"type": "technosphere", "amount": written, "source_split": split}, {**direct, "amount": match["amount"]}
    )
    first = {"foregrounds": scope["foregrounds"], "exchange_match": match}
    second = {"foregrounds": scope["foregrounds"], "exchange_match": direct}
    assert not quality._alternative_scopes_are_disjoint([first, second])
    assert quality._alternative_scopes_are_disjoint(
        [first, {**second, "exchange_match": {**direct, "comment": "independent"}}]
    )


def test_only_static_zero_accepts_an_external_label_after_key_removal():
    proof = json.loads(preparation.CLIC_FOREGROUND_REVIEWS.read_bytes())
    zeros = proof["fixed_zero_demand_review"]
    for consumer in (2117, 3165):
        (link,) = [item for item in zeros["links"] if item["consumer_id"] == consumer]
        owner = link["runtime_owner"]
        source = TechnosphereProfile("ecoinvent", owner["source_version"], "cutoff")
        identity = dict(zip(_FIELDS, owner["identity"], strict=True))
        supplier = next(
            zeros["suppliers"][s] for s in link["fixed_zeros"].values() if zeros["suppliers"][s].get("archived_input")
        )
        key = tuple(supplier["archived_input"])
        encoded = supplier["archived_database"] or key[0]
        zero = {
            **dict(zip(_FIELDS, supplier["archived_identity"], strict=True)),
            "amount": 0,
            "type": "technosphere",
            "database": encoded,
            "comment": supplier["archived_comment"],
        }

        def changes(*rows):
            return preparation.reviewed_exchange_edits(
                {**identity, "code": owner["code"], "exchanges": list(rows)}, source
            )

        assert changes(zero)[0][0] is None
        assert changes({**zero, "input": key})[0][0] is None
        assert not changes(zero, zero)
        for modification in (
            {"amount": 1.0e-30},
            {"formula": "quantity"},
            {"loc": 1},
            {"uncertainty type": 2},
            {"database": "other"},
            {"input": (key[0], "other")},
            {"code": "other"},
        ):
            assert not changes({**zero, **modification})


def test_only_default_biosphere_label_preserves_the_paired_fermentation_correction():
    proof = json.loads(preparation.CLIC_FOREGROUND_REVIEWS.read_bytes())
    changes = {
        link["exchange_index"]: (r, link)
        for r in proof["foreground_quantity_corrections"]
        for link in r["links"]
        if link["consumer_id"] == 1546
    }
    vent = changes[9][1]["archived_biosphere_exchange"]
    review, link = changes[13]
    credit = {
        **dict(zip(_FIELDS, review["archived_identity"], strict=True)),
        "type": "technosphere",
        "amount": review["archived_amount"],
        "comment": link["archived_comment"],
        "database": "ecoinvent-3.8-cutoff",
    }
    source = TechnosphereProfile("ecoinvent", "3.8", "cutoff")
    owner = link["runtime_owner"]
    data = {**dict(zip(_FIELDS, owner["identity"], strict=True)), "code": owner["code"]}

    def edits(exchange):
        return preparation.reviewed_exchange_edits({**data, "exchanges": [credit, exchange]}, source)

    assert sorted(edits(vent)) == [0, 1]
    assert sorted(edits({**vent, "database": "biosphere"})) == [0, 1]
    for modified in (
        {"database": "other"},
        {"input": ("biosphere", "user")},
        {"amount": nextafter(vent["amount"], inf)},
    ):
        assert not edits({**vent, **modified})
