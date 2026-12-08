"""Generate the conservative, explicit ecoinvent cut-off downgrade edges."""

import json
from collections import Counter
from pathlib import Path

from brightpath import DATA_DIR
from brightpath.background import PackageCatalogProvider
from brightpath.core.context import TechnosphereProfile
from brightpath.migrations.resources import load_technosphere_resources
from brightpath.units import normalize_unit

REVIEWED_312_RENAMES = {
    "yarn production, cotton, spinning, for knitting",
    "yarn production, cotton, spinning, for weaving",
}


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


def write_downgrade(directory, newer_version, older_version, approved_names=None):
    provider = PackageCatalogProvider()
    older, newer = (
        provider.load_technosphere(TechnosphereProfile("ecoinvent", v, "cutoff"))
        for v in (older_version, newer_version)
    )
    forward = load_technosphere_resources("cutoff")[(older_version, newer_version)]
    replacements = reverse_replacements(forward, older, newer)
    if approved_names is not None:
        replacements = [r for r in replacements if r["source"]["name"] in approved_names]
        if {r["source"]["name"] for r in replacements} != approved_names:
            raise ValueError("The approved downgrade names no longer match the exact catalog evidence.")
    for kind, rules in (("cutoff", replacements), ("biosphere", [])):
        source_id, target_id = f"ecoinvent-{newer_version}-{kind}", f"ecoinvent-{older_version}-{kind}"
        resource = {
            "name": f"{source_id}-{target_id}",
            "description": "Conservative downgrade. Only exact shared identities and independently selected rules are used.",
            "source_id": source_id,
            "target_id": target_id,
            "reverse_policy": "explicit_only",
            "require_exact_links": True,
            "licenses": forward["licenses"],
            "contributors": forward["contributors"],
            "replace": rules,
            "disaggregate": [],
            "delete": [],
        }
        path = directory / "ecoinvent" / kind / f"{resource['name']}.json"
        path.write_text(json.dumps(resource, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    directory = Path(DATA_DIR) / "migrations"
    write_downgrade(directory, "3.13", "3.12")
    write_downgrade(directory, "3.12", "3.11", REVIEWED_312_RENAMES)
