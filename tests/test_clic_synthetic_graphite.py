"""Check the distinct synthetic graphite purchases, bases and plant boundaries."""

from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_synthetic_graphite import ANODE, POWDER, reviewed_graphite_recipes

ROW = "bp-6738809955ecd4d5"
CHINA = "bp-82479bd5f6b8b893"


def test_graphite_powder_precedes_coating_and_consumes_one_stage_of_crucibles():
    recipes = dict(reviewed_graphite_recipes())
    assert set(recipes) == {POWDER, ANODE}
    package = load_uvek_technosphere_resource()
    assert {k: package["recipes"][k] for k in recipes} == recipes
    provenance = audit.reviewed_helper_provenance(package)
    assert all(provenance[k] == "uvek_or_public" for k in recipes)
    coke, vessel, packing, mill, drying, stack = recipes[POWDER]["inputs"]
    powder, pitch, finishing, heat, coating, board, pallet, bag, film = recipes[ANODE]["inputs"]
    assert powder == {"recipe": POWDER, "amount": 1.62}
    assert coke["recipe"] == "clic-anode-grade-calcined-petroleum-coke"
    assert vessel["recipe"] == "clic-synthetic-graphite-crucible"
    assert pitch["recipe"] == "clic-medium-temperature-coal-tar-pitch"
    assert packing["name"] == "Hard coal coke, at plant" and packing["unit"] == "megajoule"
    batch = powder["amount"]
    assert [batch * x["amount"] for x in (coke, vessel, packing)] == pytest.approx([2.029, 0.433, 0.791 * 28.6])
    assert batch * 0.60 + pitch["amount"] * 0.55 == pytest.approx(1, abs=0.0001)
    assert mill["location"] == finishing["location"] == "CN"
    assert mill["unit"] == finishing["unit"] == "kilowatt hour"
    assert batch * mill["amount"] + finishing["amount"] == pytest.approx(32.628)
    assert drying["unit"] == heat["unit"] == "megajoule"
    assert batch * drying["amount"] + heat["amount"] == pytest.approx(2.781 * 3.6)
    assert stack["name"] == coating["name"] == "Carbon dioxide, fossil"
    assert batch * stack["amount"] == pytest.approx(0.791 * 0.47 * 0.85 * 44 / 12)
    assert coating["amount"] == pytest.approx(0.051 * 0.35 * 44 / 12)
    assert board["amount"] == 0.02 and pallet["amount"] == pytest.approx(0.0008)
    assert pallet["unit"] == "unit" and bag["amount"] == film["amount"] == 0.001


def _plate_freight():
    """CLIC 1382 records road and rail delivery separately from the resin."""
    return [
        {
            "name": f"market for {product}",
            "reference product": product,
            "location": location,
            "unit": "ton kilometer",
            "type": "technosphere",
            "amount": amount,
            "comment": comment,
        }
        for product, location, amount, comment in (
            ("transport, freight, lorry, 16-32 metric ton, diesel, EURO 5", "RER", 0.1, "Transport, lorry"),
            ("transport, freight, train, fleet average", "Europe without Switzerland", 0.21, "Transport, train"),
        )
    ]


@pytest.mark.parametrize("recipe,mass,partners", [(POWDER, 0.88, [0.14]), (ANODE, 1.325966850828729, [0.0428, 0.0855])])
def test_graphite_service_requires_the_reviewed_use_and_retains_the_other_ingredients(recipe, mass, partners):
    decisions = load_uvek_quality_review()["decisions"]
    decision = decisions[ROW]
    assert decision["confidence"] == decisions[CHINA]["confidence"] == "medium"
    assert {o["identity"][0] for o in decision["foregrounds"]} == {"anode paste, LTO"}
    choices = {k["recipe_id"]: k for k in decision["recipe_alternative"]}
    assert set(choices) == {"clic-genesis-graphene-oxide", ANODE, POWDER}
    chosen = choices[recipe]
    assert chosen["exchange_match"]["amount"] == mass
    (owner,) = chosen["foregrounds"]
    (published,) = chosen["runtime_foreground_codes"]
    assert chosen["runtime_foreground_codes"][published] == owner["code"]
    other = chosen["required_inputs"]
    freight = _plate_freight() if recipe == POWDER else []
    if recipe == POWDER:
        # The 0.14 kg GLO binder demand is disaggregated on the way to 3.12.
        assert len({x["location"] for x in other}) == len(other) == 7
        assert all(x["name"].startswith("market for polypropylene") for x in other)
        assert sum(x["amount"] for x in other) == pytest.approx(partners[0])
    else:
        assert [round(x["amount"], 4) for x in other] == partners
    material = dict(zip(audit.FIELDS, decision["witnesses"]["source"]["identity"], strict=True))
    purchase = {**material, "type": "technosphere", **chosen["exchange_match"]}
    key = dict(zip(audit.FIELDS, owner["identity"], strict=True))
    ref = {**key, "type": "production", "amount": 1}
    provider = audit.PackageCatalogProvider()
    context = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)

    def convert(code, inputs, *, delivery=None):
        legs = freight if delivery is None else delivery
        raw = [{**key, "code": code, "exchanges": [ref, *inputs, *legs]}]
        doc = audit.document(deepcopy(raw), context)
        result = audit.execute_background_migration(doc, audit.TARGET, provider, MigrationPolicy.permissive())
        assert doc.data == raw
        if not result.succeeded:
            assert result.value is doc and not result.report.changes
        return result

    for code in (owner["code"], published):
        outcome = convert(code, [purchase, *other])
        assert outcome.succeeded, outcome.report.to_json()
        parent, *helpers = outcome.value.data
        by_recipe = {h["brightpath_conversion"]["recipe_id"]: h for h in helpers}
        assert len(helpers) == len(by_recipe)
        assert "clic-synthetic-graphite-crucible" in by_recipe and POWDER in by_recipe
        assert (ANODE in by_recipe) == (recipe == ANODE)
        assert parent["exchanges"][1]["input"][1] == by_recipe[recipe]["code"]
        converted = parent["exchanges"][1:]
        assert [x["amount"] for x in converted] == [
            mass,
            *(x["amount"] for x in other),
            *(x["amount"] for x in freight),
        ]
        if recipe == POWDER:
            assert [x["name"] for x in converted[1:8]] == ["Polypropylene, granulate, at plant"] * 7
            assert [x["unit"] for x in converted[8:]] == ["ton kilometer", "ton kilometer"]
    for leg in freight:
        incomplete = convert(published, [purchase, *other], delivery=[leg])
        assert not incomplete.succeeded
        blocked = [i.details for i in incomplete.report.issues if i.code == "migration.uvek_supplier_quality_blocked"]
        assert {tuple(i["source"]) for i in blocked} == {tuple(x[field] for field in audit.FIELDS) for x in other}
        assert all(i["disposition"] == "outside_foreground_scope" for i in blocked)
    assert not convert("another-paste", [purchase, *other]).succeeded
    assert not convert(published, [purchase, *other[:-1]]).succeeded
    assert not convert(published, [purchase, {**other[0], "amount": other[0]["amount"] * 2}, *other[1:]]).succeeded
    assert not convert(published, [{**purchase, "amount": 1.0}, *other]).succeeded
    assert not convert(published, [{**purchase, "comment": "other material"}, *other]).succeeded
