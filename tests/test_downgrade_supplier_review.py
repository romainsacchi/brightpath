import pytest

from brightpath.background.catalogs import InMemoryCatalogProvider, TechnosphereCatalog
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile
from scripts.review_downgrade_suppliers import build_overrides


def _context(version):
    return BackgroundContext(
        TechnosphereProfile("ecoinvent", version, "cutoff"),
        BiosphereProfile("ecoinvent", "3.1"),
    )


def _fixture():
    source, target = _context("3.13"), _context("3.12")
    old = ("market for product", "product", "GLO", "kilogram")
    existing = ("market for product, grade A", "product, grade A", "CN", "kilogram")
    missing = ("market for product, grade A", "product, grade A", "DE", "kilogram")
    missing_producer = ("production of product, grade A", "product, grade A", "DE", "kilogram")
    provider = InMemoryCatalogProvider(
        technosphere=[
            TechnosphereCatalog(source.technosphere, {existing, missing, missing_producer}),
            TechnosphereCatalog(target.technosphere, {existing, old}),
        ]
    )
    rule = {
        "source_product": "product, grade A",
        "source_unit": "kg",
        "target": old,
        "rationale": "Compare with the generic product from the older release.",
    }
    return source, target, provider, rule, missing, missing_producer


def test_supplier_assumptions_only_fill_missing_matches_and_preserve_supplier_role_by_default():
    source, target, provider, rule, missing, _producer = _fixture()
    result, stats = build_overrides(source, target, provider, [rule])
    assert stats == {"matched_selectors": 2, "already_matched": 1, "added_by_assumption": 1}
    assert [r.source for r in result.replacements] == [missing]
    assert result.replacements[0].target == rule["target"]


def test_supplier_assumptions_can_explicitly_select_a_producer_and_factor():
    source, target, provider, rule, _missing, producer = _fixture()
    scoped = {**rule, "source_activity": producer[0], "source_location": "DE", "amount_factor": 0.5}
    result, stats = build_overrides(source, target, provider, [scoped])
    assert stats["added_by_assumption"] == 1
    assert result.replacements[0].source == producer
    assert result.replacements[0].amount_factor == 0.5


@pytest.mark.parametrize(
    "edit, error",
    [
        ({"source_location": "JP"}, "No exact source exchanges"),
        ({"target": ("missing", "product", "GLO", "kilogram")}, "absent from the exact target"),
        ({"target": ("market for product", "product", "GLO", "gram")}, "explicit amount_factor"),
    ],
)
def test_supplier_assumptions_reject_invalid_or_unused_selectors(edit, error):
    source, target, provider, rule, _, _ = _fixture()
    with pytest.raises(ValueError, match=error):
        build_overrides(source, target, provider, [{**rule, **edit}])


def test_supplier_assumptions_reject_overlapping_selector_definitions():
    source, target, provider, rule, missing, _ = _fixture()
    with pytest.raises(ValueError, match="overlap"):
        build_overrides(source, target, provider, [rule, {**rule, "source_location": missing[2]}])
