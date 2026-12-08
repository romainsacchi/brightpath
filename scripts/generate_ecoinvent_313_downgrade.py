"""Generate the conservative, explicit ecoinvent 3.13 to 3.12 edges."""

import json
from collections import Counter
from pathlib import Path

from brightpath import DATA_DIR
from brightpath.background import PackageCatalogProvider
from brightpath.core.context import TechnosphereProfile
from brightpath.migrations.resources import load_technosphere_resources
from brightpath.units import normalize_unit


def identity(side):
    return side["name"], side["reference product"], side["location"], normalize_unit(side["unit"])


def reverse_replacements(forward, older, newer):
    """Keep one-to-one replacements with unchanged product UUID, region and unit."""
    sources = Counter(identity(r["source"]) for r in [*forward["replace"], *forward["disaggregate"]])
    targets = Counter(identity(r["target"]) for r in forward["replace"])
    targets.update(identity(t) for r in forward["disaggregate"] for t in r["targets"])
    replacements = []
    for rule in forward["replace"]:
        prior, current = identity(rule["source"]), identity(rule["target"])
        if (
            set(rule) != {"source", "target"}
            or sources[prior] != 1
            or targets[current] != 1
            or current in older.identities
            or prior in newer.identities
            or prior[1:] != current[1:]
            or prior not in older.references
            or current not in newer.references
            or older.references[prior][1] != newer.references[current][1]
        ):
            continue
        fields = ("name", "reference product", "location", "unit")
        replacements.append(
            {"source": dict(zip(fields, current, strict=True)), "target": dict(zip(fields, prior, strict=True))}
        )
    return sorted(replacements, key=lambda rule: identity(rule["source"]))


def main(directory):
    provider = PackageCatalogProvider()
    older, newer = (provider.load_technosphere(TechnosphereProfile("ecoinvent", v, "cutoff")) for v in ("3.12", "3.13"))
    forward = load_technosphere_resources("cutoff")[("3.12", "3.13")]
    for kind, replacements in (("cutoff", reverse_replacements(forward, older, newer)), ("biosphere", [])):
        source_id, target_id = f"ecoinvent-3.13-{kind}", f"ecoinvent-3.12-{kind}"
        resource = {
            "name": f"{source_id}-{target_id}",
            "description": "Conservative downgrade. Only exact shared identities and independently selected rules are used.",
            "source_id": source_id,
            "target_id": target_id,
            "reverse_policy": "explicit_only",
            "require_exact_links": True,
            "licenses": forward["licenses"],
            "contributors": forward["contributors"],
            "replace": replacements,
            "disaggregate": [],
            "delete": [],
        }
        path = directory / "ecoinvent" / kind / f"{resource['name']}.json"
        path.write_text(json.dumps(resource, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main(Path(DATA_DIR) / "migrations")
