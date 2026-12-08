import importlib.util
import json
from pathlib import Path

from brightpath import DATA_DIR

SCRIPT_PATH = Path(__file__).resolve().parents[1] / "scripts" / "generate_migration_manifest.py"
SCRIPT_SPEC = importlib.util.spec_from_file_location("generate_migration_manifest", SCRIPT_PATH)
SCRIPT_MODULE = importlib.util.module_from_spec(SCRIPT_SPEC)
assert SCRIPT_SPEC.loader is not None
SCRIPT_SPEC.loader.exec_module(SCRIPT_MODULE)


def test_packaged_migration_manifest_matches_every_resource():
    directory = DATA_DIR / "migrations"
    expected = SCRIPT_MODULE.build_manifest(directory)
    packaged = json.loads((directory / "RESOURCE_MANIFEST.json").read_text(encoding="utf-8"))

    assert packaged == expected
    assert len(packaged["resources"]) == 33
    assert {item["path"] for item in packaged["resources"]} >= {
        "ecoinvent/biosphere/ecoinvent-3.11-biosphere-ecoinvent-3.12-biosphere.json",
        "ecoinvent/biosphere/ecoinvent-3.12-biosphere-ecoinvent-3.13-biosphere.json",
        "ecoinvent/cutoff/ecoinvent-3.12-cutoff-ecoinvent-3.13-cutoff.json",
        "ecoinvent/biosphere/ecoinvent-3.13-biosphere-ecoinvent-3.12-biosphere.json",
        "ecoinvent/cutoff/ecoinvent-3.13-cutoff-ecoinvent-3.12-cutoff.json",
        "ecoinvent/biosphere/ecoinvent-3.12-biosphere-ecoinvent-3.11-biosphere.json",
        "ecoinvent/cutoff/ecoinvent-3.12-cutoff-ecoinvent-3.11-cutoff.json",
        "ecoinvent/biosphere/ecoinvent-3.11-biosphere-ecoinvent-3.10-biosphere.json",
        "ecoinvent/cutoff/ecoinvent-3.11-cutoff-ecoinvent-3.10-cutoff.json",
    }
    history = "uvek/archive/ecoinvent-to-uvek-2025.json.gz"
    assert history in {item["path"] for item in packaged["resources"]}
    uvek_resources = [
        item for item in packaged["resources"] if item["path"].startswith("uvek/") and item["path"] != history
    ]
    assert {item["path"] for item in uvek_resources} == {
        "uvek/ecoinvent-to-ecoinvent-3.10-biosphere.json",
        "uvek/ecoinvent-to-ecoinvent-3.10-biosphere-v2.json",
        "uvek/ecoinvent-to-uvek-2025.json",
        "uvek/ecoinvent-3.12-to-uvek-2025-quality.json",
        "uvek/uvek-2025-to-ecoinvent-3.12-cutoff.json",
        "uvek/uvek-2025-cutoff-to-uvek-2026-cutoff.json",
        "uvek/uvek-2026-cutoff-to-uvek-2025-cutoff.json",
        "uvek/uvek-2026-biosphere-to-ecoinvent-3.10-biosphere.json",
        "uvek/ecoinvent-3.10-biosphere-to-uvek-2026-biosphere.json",
    }
    assert {item["status"] for item in uvek_resources} == {"active"}
