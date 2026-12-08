from uuid import UUID

import pytest
from openpyxl import Workbook

from brightpath.background.catalogs import InMemoryCatalogProvider, TechnosphereCatalog
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile
from scripts.review_downgrade_correspondence import build_overrides


def _context(version):
    return BackgroundContext(
        TechnosphereProfile("ecoinvent", version, "apos"),
        BiosphereProfile("ecoinvent", version),
    )


def _identity(name, product="product", geo="CH", unit="kilogram"):
    return name, product, geo, unit


def _ref(activity, product=200):
    return str(UUID(int=activity)), str(UUID(int=product))


def _workbook(tmp_path, older, newer, entries, *, legacy=False):
    book = Workbook()
    sheet = book.active
    sheet.title = "APOS"
    cols = [
        "Activity UUID",
        "Activity Name",
        "Product UUID",
        "Product Name",
        "Geography",
        "Unit",
        "Special Activity Type",
    ]
    if legacy:
        cols = [name.replace("UUID", "ID") for name in cols]
    prefix = "eiv" if legacy else ""
    sheet.append([prefix + older, *[None] * (len(cols) - 1), prefix + newer])
    sheet.append(cols + cols + ["Replacement amount", "Status", "The mapped datasets represent the same dataset"])
    for old, new, old_ref, new_ref, status, amount, same in entries:
        sides = [[ref[0], ident[0], ref[1], *ident[1:], "ordinary"] for ident, ref in ((old, old_ref), (new, new_ref))]
        sheet.append([*sides[0], *sides[1], amount, status, same])
    path = tmp_path / f"publisher-{older}-{newer}.xlsx"
    book.save(path)
    return path


def _provider(*catalogs):
    return InMemoryCatalogProvider(
        technosphere=[
            TechnosphereCatalog(_context(version).technosphere, set(references), references=references)
            for version, references in catalogs
        ]
    )


def _row(old, new, old_ref, new_ref, status="same dataset available, activity name changed", amount=1, same=True):
    return old, new, old_ref, new_ref, status, amount, same


def test_publisher_rename_is_applied_through_a_verified_unchanged_intermediate(tmp_path):
    old, mid, new = _identity("old name "), _identity("old name "), _identity("new name")
    a, b, c = _ref(1), _ref(2), _ref(3)
    provider = _provider(("3.1", {old: a}), ("3.2", {mid: b}), ("3.3", {new: c}))
    w1 = _workbook(tmp_path, "3.1", "3.2", [_row(old, mid, a, b, "same dataset available")], legacy=True)
    w2 = _workbook(tmp_path, "3.2", "3.3", [_row(mid, new, b, c)])
    result, counts = build_overrides([w1, w2], _context("3.3"), _context("3.1"), provider)
    assert counts == {"additional_links": 1, "stronger_evidence": 0}
    rule = result.replacements[0]
    assert (rule.source, rule.target) == (new, old)
    assert all(f"{w.name}, SHA-256" in rule.rationale for w in (w1, w2))


@pytest.mark.parametrize(
    "rejected",
    ("multiple", "scaled", "not_same", "remodeled", "ref_mismatch", "other_geography", "conflicting_path"),
)
def test_publisher_rename_rejects_ambiguous_or_changed_datasets(tmp_path, rejected):
    old, another, mid, new = map(_identity, ("old name", "another old name", "interim", "new name"))
    if rejected == "other_geography":
        new = _identity("new name", geo="DE")
    a, b, c, other = _ref(1), _ref(2), _ref(3), _ref(4)
    provider = _provider(("3.1", {old: a, another: other}), ("3.2", {mid: b}), ("3.3", {new: c}))
    entries = [
        _row(
            old,
            new,
            a,
            _ref(5) if rejected == "ref_mismatch" else c,
            (
                "dataset deleted, replaced by market activity"
                if rejected == "remodeled"
                else "same dataset available, activity name changed"
            ),
            0.5 if rejected == "scaled" else 1,
            rejected != "not_same",
        )
    ]
    if rejected == "multiple":
        entries.append(_row(another, new, other, c))
    workbook_paths = [_workbook(tmp_path, "3.1", "3.3", entries)]
    if rejected == "conflicting_path":
        workbook_paths.extend(
            (
                _workbook(tmp_path, "3.1", "3.2", [_row(another, mid, other, b)]),
                _workbook(tmp_path, "3.2", "3.3", [_row(mid, new, b, c)]),
            )
        )
    result, counts = build_overrides(workbook_paths, _context("3.3"), _context("3.1"), provider)
    assert result is None and not any(counts.values())


def test_publisher_workbook_must_reach_the_exact_requested_release(tmp_path):
    a, b = _ref(1), _ref(2)
    old, new = _identity("old name"), _identity("new name")
    provider = _provider(("3.1", {old: a}), ("3.2", {old: a}), ("3.3", {new: b}))
    w = _workbook(tmp_path, "3.2", "3.3", [_row(old, new, a, b)])
    with pytest.raises(ValueError, match="No catalog-backed publisher correspondence chain"):
        build_overrides([w], _context("3.3"), _context("3.1"), provider)


@pytest.mark.parametrize("renamed_product", [False, True])
def test_legacy_direct_match_requires_an_exact_product_name(tmp_path, renamed_product):
    old = _identity("older name")
    new = _identity("newer name", product="different product" if renamed_product else "product")
    a, b = _ref(1), _ref(2)
    provider = _provider(("3.1", {old: a}), ("3.2", {new: b}))
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "APOS"
    sheet.append(["legacy summary"])
    sheet.append(["eiv3.1", *[None] * 5, "eiv3.2"])
    heads = ["activityID", "activity name", "product name", "geography", "unit", "special activity type"]
    sheet.append(
        [
            *heads,
            "amount of the replacement",
            *heads,
            "direct match",
            "dataset has been deleted, no replacement suggested",
            "replaced by how many activities",
        ]
    )
    sheet.append([a[0], *old, "ordinary", 1, b[0], *new, "ordinary", 1, None, 1])
    path = tmp_path / "early-correspondence.xlsx"
    workbook.save(path)
    bundle, counts = build_overrides([path], _context("3.2"), _context("3.1"), provider)
    assert counts["additional_links"] == (0 if renamed_product else 1)
    if not renamed_product:
        assert bundle.replacements[0].target == old
