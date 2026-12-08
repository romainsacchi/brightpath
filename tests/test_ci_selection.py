"""Check that CI reuses only matching wheel audits and routes archive changes correctly."""

from zipfile import ZipFile, ZipInfo

import pytest

from scripts.ci_archive_selection import archive_targets
from scripts.ci_audit_key import AUDIT_FILES, audit_key


def write_file(root, path, content=""):
    destination = root / path
    destination.parent.mkdir(parents=True, exist_ok=True)
    destination.write_text(content, encoding="utf-8")
    return destination


def write_wheel(path, content, year):
    with ZipFile(path, "w") as wheel:
        wheel.writestr(ZipInfo("brightpath/example.py", (year, 1, 1, 0, 0, 0)), content)


def test_audit_key_uses_payload_not_build_timestamp(tmp_path):
    for name in AUDIT_FILES:
        write_file(tmp_path, name)
    first, second = tmp_path / "one.whl", tmp_path / "two.whl"
    write_wheel(first, "original", 2025)
    write_wheel(second, "original", 2026)
    environment = {"python": "3.12.1", "dependencies": [["example", "1.0"]]}
    original = audit_key(first, tmp_path, environment)
    assert audit_key(second, tmp_path, environment) == original

    write_wheel(second, "changed", 2026)
    assert audit_key(second, tmp_path, environment) != original
    assert audit_key(first, tmp_path, {**environment, "python": "3.12.2"}) != original
    assert audit_key(first, tmp_path, {**environment, "dependencies": [["example", "1.1"]]}) != original


@pytest.mark.parametrize("name", AUDIT_FILES)
def test_any_audit_script_or_baseline_change_invalidates_key(tmp_path, name):
    for audit_file in AUDIT_FILES:
        write_file(tmp_path, audit_file)
    wheel = tmp_path / "package.whl"
    write_wheel(wheel, "original", 2026)
    original = audit_key(wheel, tmp_path, {})
    write_file(tmp_path, name, "modified")
    assert audit_key(wheel, tmp_path, {}) != original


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
