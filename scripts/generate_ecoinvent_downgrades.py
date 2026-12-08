"""Generate the conservative, explicit ecoinvent cut-off downgrade edges."""

import json
from collections import Counter
from pathlib import Path

from brightpath import DATA_DIR
from brightpath.background import PackageCatalogProvider
from brightpath.core.context import BiosphereProfile, TechnosphereProfile
from brightpath.migrations.resources import load_biosphere_resources, load_technosphere_resources
from brightpath.units import normalize_unit

REVIEWED_312_RENAMES = {
    f"yarn production, cotton, spinning, for {use}": f"yarn production, cotton, ring spinning, for {use}"
    for use in ("knitting", "weaving")
}

# Release 3.11 change report, tables 1, 16 and 83. These
# selections retain the same activity scope rather than reversing every
# technical candidate. The catalog checks below still apply to each row.
REVIEWED_311_RENAMES = {
    "2,3-dimethylbutane to generic market for solvent, organic": (
        "2,3-dimethylbutan to generic market for solvent, organic"
    ),
    "celery production": "celery675 production",
    **{
        f"electricity, {variant}, import from {code}{suffix}": f"electricity, {variant}, import from {origin}{suffix}"
        for variant, code, origin, suffix in (
            ("high voltage, biofuels", "DE", "Germany", ""),
            ("high voltage, hydro, reservoir", "FR", "France", ""),
            ("high voltage, hydro, reservoir", "FR", "France", ", renewable energy products"),
            ("high voltage, hydro, run-of-river", "FR", "France", ""),
            ("high voltage, hydro, run-of-river", "FR", "France", ", renewable energy products"),
            ("high voltage, natural gas", "DE", "Germany", ""),
            ("high voltage, nuclear", "FR", "France", ""),
            ("high voltage, wind power", "DE", "Germany", ""),
            ("high voltage, wind power", "DE", "Germany", ", renewable energy products"),
            ("low voltage, photovoltaic", "DE", "Germany", ""),
            ("medium voltage, municipal waste incineration", "DE", "Germany", ""),
        )
    },
    "fly ash brick production": "flyash brick production",
    "formaldehyde production, methanol oxidation": "formaldehyde production, methanol oxidation",
    "hard coal, import from AU": "hard coal, import from Australia",
    "hard coal, import from ID": "hard coal, import from Indonesia",
    "heat, from municipal waste incineration to generic market for heat, district or industrial, other than natural gas": (
        "heat, from municipal waste incineration to generic market for heat district or industrial, other than natural gas"
    ),
    "hydrocarbons purification, molecular sieve separation of naphtha": (
        "hydrocarbons purification, molecular sieve separation of naphtha"
    ),
    "lettuce production": "lettuce361 production",
    "lettuce production, in heated greenhouse": "lettuce360 production, in heated greenhouse",
    "synthetic fuel production, from coal, high temperature Fischer-Tropsch operations": (
        "synthetic fuel production, from coal, high temperature Fisher-Tropsch operations"
    ),
    "treatment of waste tin sheet, sanitary landfill": "treatment of scrap tin sheet, sanitary landfill",
}

# Table 3. Figure 1 additionally distinguishes the two carbon stock flows
# and confirms that the renamed stock-decrease exchange remains an input.
REVIEWED_311_FLOWS = {
    "Bromochlorodifluoromethane": "Methane, bromochlorodifluoro-, Halon 1211",
    "Bromomethane": "Methane, bromo-, Halon 1001",
    "Bromotrifluoromethane": "Methane, bromotrifluoro-, Halon 1301",
    "Carbon, organic, decrease in soil or biomass stock": "Carbon, organic, in soil or biomass stock",
    "Pyrethrin II": "Pyrethrin",
    "Pyrethrins": "Pyrethrum",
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


def biosphere_renames(older, newer, approved_flows):
    """Keep documented names that share one UUID, exact compartment and unit."""
    rules = []
    found = set()
    old_counts = Counter(older.references.values())
    new_counts = Counter(newer.references.values())
    for (name, categories, unit), uuid in sorted(newer.references.items()):
        if name not in approved_flows:
            continue
        source = (name, categories, unit)
        target = (approved_flows[name], categories, unit)
        if source in older.identities or target in newer.identities:
            continue
        if older.references.get(target) != uuid or old_counts[uuid] != 1 or new_counts[uuid] != 1:
            continue
        fields = ("name", "categories", "unit")
        rules.append(
            {
                "source": {**dict(zip(fields, source, strict=True)), "uuid": uuid},
                "target": {**dict(zip(fields, target, strict=True)), "uuid": uuid},
            }
        )
        found.add(name)
    if found != set(approved_flows):
        raise ValueError("The approved flow names no longer match the exact UUID and compartment evidence.")
    return rules


def reviewed_tissue_paper_reverse(older, newer):
    """Keep the separately reviewed tissue-paper output out of the generic inverse."""
    source = ("tissue paper production, recycled", "tissue paper", "RER", "kilogram")
    target = ("tissue paper production", *source[1:])
    original = newer.references.get(source)
    replacement = older.references.get(target)
    if not original or not replacement or original[1] != replacement[1]:
        raise ValueError("The reviewed tissue-paper output no longer has the same product UUID.")
    fields = ("name", "reference product", "location", "unit")
    review_id = "recycled-tissue-paper-output"
    return (
        {
            "source": dict(zip(fields, source, strict=True)),
            "target": dict(zip(fields, target, strict=True)),
            "review_ref": review_id,
        },
        {
            review_id: {
                "rationale": (
                    "Both releases represent the same recycled, deinked tissue-paper output, product UUID, "
                    "region and unit. Reverse only the tissue-paper output rename, not the upstream waste-paper rules."
                ),
                "evidence": ["docs/recycled-paper-migration.rst"],
            }
        },
    )


def write_downgrade(directory, newer_version, older_version, approved_names=None, *, approved_flows=None, patch=None):
    provider = PackageCatalogProvider()
    older, newer = (
        provider.load_technosphere(TechnosphereProfile("ecoinvent", v, "cutoff"))
        for v in (older_version, newer_version)
    )
    forward = load_technosphere_resources("cutoff")[(older_version, newer_version)]
    replacements = reverse_replacements(forward, older, newer)
    if approved_names is not None:
        replacements = [
            r for r in replacements if approved_names.get(r["source"]["name"]) == r["target"]["name"].strip()
        ]
        if {r["source"]["name"] for r in replacements} != set(approved_names):
            raise ValueError("The approved downgrade name pairs no longer match the exact catalog evidence.")
    older_bio, newer_bio = (
        provider.load_biosphere(BiosphereProfile("ecoinvent", v)) for v in (older_version, newer_version)
    )
    if patch is not None:
        patch_tech = provider.load_technosphere(TechnosphereProfile("ecoinvent", patch, "cutoff"))
        patch_bio = provider.load_biosphere(BiosphereProfile("ecoinvent", patch))
        if (
            older.identities != patch_tech.identities
            or {k: v[1] for k, v in older.references.items()} != {k: v[1] for k, v in patch_tech.references.items()}
            or older_bio.identities != patch_bio.identities
            or older_bio.references != patch_bio.references
        ):
            raise ValueError("The patch no longer shares the series' supplier identities and biosphere UUIDs.")
    reviews = {}
    if (newer_version, older_version) == ("3.11", "3.10"):
        paper, reviews = reviewed_tissue_paper_reverse(older, newer)
        replacements.insert(0, paper)
    biosphere = biosphere_renames(older_bio, newer_bio, approved_flows or {})
    bio_forward = load_biosphere_resources()[(older_version, newer_version)]
    for kind, rules, upstream in (("cutoff", replacements, forward), ("biosphere", biosphere, bio_forward)):
        source_id, target_id = f"ecoinvent-{newer_version}-{kind}", f"ecoinvent-{older_version}-{kind}"
        resource = {
            "name": f"{source_id}-{target_id}",
            "description": "Conservative downgrade. Only exact shared identities and independently selected rules are used.",
            "source_id": source_id,
            "target_id": target_id,
            "reverse_policy": "explicit_only",
            "require_exact_links": True,
            "licenses": upstream["licenses"],
            "contributors": upstream["contributors"],
            "replace": rules,
            "disaggregate": [],
            "delete": [],
        }
        if kind == "cutoff" and reviews:
            resource["reviews"] = reviews
        path = directory / "ecoinvent" / kind / f"{resource['name']}.json"
        path.write_text(json.dumps(resource, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


if __name__ == "__main__":
    directory = Path(DATA_DIR) / "migrations"
    write_downgrade(directory, "3.13", "3.12")
    write_downgrade(directory, "3.12", "3.11", REVIEWED_312_RENAMES)
    write_downgrade(directory, "3.11", "3.10", REVIEWED_311_RENAMES, approved_flows=REVIEWED_311_FLOWS, patch="3.10.1")
