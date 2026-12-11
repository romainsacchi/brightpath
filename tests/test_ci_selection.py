"""Check that CI routes archive changes correctly."""

import pytest

from scripts.ci_archive_selection import archive_targets


def write_file(root, path, content=""):
    destination = root / path
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(content, encoding="utf-8")
    return destination


def test_archived_evidence_selects_direct_and_indirect_tests(tmp_path):
    evidence = "brightpath/data/export/uvek_widget_review.json"
    script = "scripts/review_uvek_widget.py"
    direct = "tests/test_uvek_widget.py"
    indirect = "tests/test_uvek_buyer.py"
    write_file(tmp_path, script, 'PATH = "uvek_widget_review.json"')
    write_file(tmp_path, direct, "from scripts.review_uvek_widget import PATH")
    write_file(tmp_path, indirect, "from test_uvek_widget import fixture")
    write_file(tmp_path, "tests/test_uvek_unrelated.py")
    ordinary = "tests/test_file_format.py"
    write_file(tmp_path, ordinary)
    assert archive_targets(tmp_path, [evidence]) == [indirect, direct]
    assert archive_targets(tmp_path, [script]) == [indirect, direct]
    assert archive_targets(tmp_path, [direct]) == [indirect, direct]
    assert archive_targets(tmp_path, ["docs/about.rst"]) == []
    assert archive_targets(tmp_path, [ordinary]) == []


@pytest.mark.parametrize(
    "path",
    [
        "brightpath/data/export/uvek_unreferenced_review.json",
        "brightpath/data/migrations/uvek/archive/ecoinvent.json.gz",
        "tests/conftest.py",
        "tests/uvek_review_helpers.py",
        "scripts/generate_uvek_migration_resources.py",
        "brightpath/background/reference_signs.py",
    ],
)
def test_shared_or_unattributed_archive_changes_select_all(tmp_path, path):
    assert archive_targets(tmp_path, [path]) is None
