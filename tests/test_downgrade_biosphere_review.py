import pytest

from brightpath.background.catalogs import BiosphereCatalog, InMemoryCatalogProvider
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile
from scripts.review_downgrade_biosphere import build_overrides


def _context(version):
    return BackgroundContext(
        TechnosphereProfile("ecoinvent", "3.13", "cutoff"),
        BiosphereProfile("ecoinvent", version),
    )


def test_biosphere_review_only_generates_overrides_for_unresolved_exact_substance_and_unit():
    source, target = _context("3.13"), _context("3.10.1")
    forest, farm = ("soil", "forestry"), ("soil", "agricultural")
    provider = InMemoryCatalogProvider(
        biosphere=[
            BiosphereCatalog(
                source.biosphere,
                {
                    ("link can be retained", forest, "kilogram"),
                    ("compound", forest, "kilogram"),
                    ("wrong unit", forest, "gram"),
                    ("different medium", ("air",), "kilogram"),
                },
            ),
            BiosphereCatalog(
                target.biosphere,
                {
                    ("link can be retained", forest, "kilogram"),
                    ("link can be retained", farm, "kilogram"),
                    ("compound", farm, "kilogram"),
                    ("wrong unit", farm, "kilogram"),
                    ("different medium", farm, "kilogram"),
                },
            ),
        ]
    )
    overrides, counts = build_overrides(
        source, target, provider, [("soil/forestry", "soil/agricultural", "Sensitivity test, not equivalent exposure.")]
    )
    assert counts == {"omitted_before": 3, "added_by_assumption": 1, "omitted_after": 2}
    rule = overrides.replacements[0]
    assert rule.source == ("compound", forest, "kilogram")
    assert rule.target == ("compound", farm, "kilogram")
    assert rule.amount_factor is None
    assert "not equivalent exposure" in rule.rationale


@pytest.mark.parametrize(
    "assumption",
    [
        ("air", "soil", "Does not preserve medium"),
        ("water/ground-, long-term", "water/ground-", "Does not preserve the time horizon"),
        ("natural resource/in ground", "natural resource/in water", "Not an emission"),
    ],
)
def test_biosphere_assumption_does_not_apply_cross_medium_or_long_term_proxies(assumption):
    with pytest.raises(ValueError):
        build_overrides(_context("3.13"), _context("3.10.1"), InMemoryCatalogProvider(), [assumption])
