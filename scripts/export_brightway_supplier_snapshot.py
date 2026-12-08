"""Export only unmatched suppliers for one adjacent downgrade from linked Brightway data."""

import argparse
import json
import os
from pathlib import Path

from brightpath.background.catalogs import CompositeCatalogProvider, DirectoryCatalogProvider, PackageCatalogProvider
from brightpath.background.downgrade_candidates import DowngradeCandidates, forced_downgrade_contexts
from brightpath.background.forced_downgrade import _choose, _correspondence_maps, _identity, _read_catalog
from brightpath.background.supplier_snapshots import snapshot_amounts, snapshot_dataset, snapshot_header
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile


def _verified_nodes(database, catalog, axis):
    nodes, refs, identities = {}, {}, set()
    for node in database:
        data = node.as_dict()
        if axis == "technosphere":
            reference = data.get("activity"), data.get("flow")
        else:
            reference = node.key[1]
            data["categories"] = tuple(
                category for category in data["categories"] if category not in {"unspecified", "(unspecified)"}
            )
        identity = _identity(data, axis)
        if identity in identities or not catalog.references.get(identity) or catalog.references[identity] != reference:
            raise ValueError(f"Brightway {axis} database does not match the exact source catalog (at {node.key[1]}).")
        refs[node.key] = reference
        nodes[identity] = node
        identities.add(identity)
    if not identities or (axis == "technosphere" and identities != catalog.identities):
        raise ValueError(f"Brightway {axis} database does not contain the required exact source identities.")
    # The release's biosphere catalog may cover multiple system models.
    # Every installed flow is checked above and every linked input below.
    # Unused catalog entries need not be installed in this project.
    return nodes, refs


def export_snapshot(technosphere_db, biosphere_db, source, target, provider):
    """Build a numerical snapshot without modifying either Brightway database."""
    if (
        len(forced_downgrade_contexts(source, target)) != 2
        or source.technosphere == target.technosphere
        or source.technosphere.version != source.biosphere.version
    ):
        raise ValueError("Choose an adjacent downgrade for the linked source release and system model.")
    newer, older = (_read_catalog(provider, "technosphere", context.technosphere) for context in (source, target))
    biosphere = _read_catalog(provider, "biosphere", source.biosphere)
    nodes, tech_refs = _verified_nodes(technosphere_db, newer, "technosphere")
    _, bio_refs = _verified_nodes(biosphere_db, biosphere, "biosphere")
    index = DowngradeCandidates(technosphere=older)
    maps = _correspondence_maps(source.technosphere, target.technosphere, "technosphere", adjacent_only=True)
    tech_by_reference = {reference: identity for identity, reference in newer.references.items()}
    bio_by_reference = {reference: identity for identity, reference in biosphere.references.items()}
    suppliers = []
    for key, node in sorted(nodes.items()):
        reference = tech_refs[node.key]
        if _choose(index, key, "technosphere", maps, reference) is not None:
            continue
        rows = []
        for exchange in node.exchanges():
            kind = exchange["type"]
            linked = tuple(exchange["input"])
            if kind == "biosphere" and linked in bio_refs and exchange.get("flow") == bio_refs[linked]:
                refs = {"flow": bio_refs[linked]}
            elif kind in {"production", "technosphere", "substitution"} and linked in tech_refs:
                refs = {"activity": exchange.get("activity"), "flow": exchange.get("flow")}
                if tuple(refs.values()) != tech_refs[linked]:
                    raise ValueError(
                        f"Brightway exchange link does not match its original UUIDs (supplier {reference})."
                    )
            else:
                raise ValueError(f"Unverified Brightway exchange link (supplier {reference}).")
            rows.append({"type": kind, **refs, **snapshot_amounts(exchange)})
        snapshot_dataset(rows, reference, tech_by_reference, bio_by_reference)
        suppliers.append({"activity": reference[0], "flow": reference[1], "exchanges": rows})
    return {**snapshot_header(source.technosphere), "suppliers": suppliers}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--technosphere-db", required=True)
    parser.add_argument("--biosphere-db", required=True)
    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument(
        "--target-biosphere", help="Override only if this adjacent step uses a different biosphere release."
    )
    parser.add_argument("--system-model", required=True)
    parser.add_argument("--catalog-dir", type=Path, action="append", default=[])
    parser.add_argument("--output", type=Path, required=True, help="New local JSON file. Keep it private.")
    args = parser.parse_args()

    import bw2data as bd

    if args.project not in bd.projects:
        parser.error("Brightway project not found.")
    bd.projects.set_current(args.project, writable=False)
    if args.technosphere_db not in bd.databases or args.biosphere_db not in bd.databases:
        parser.error("Both named Brightway databases must exist in the chosen project.")
    provider = CompositeCatalogProvider(
        [*(DirectoryCatalogProvider(path) for path in args.catalog_dir), PackageCatalogProvider()]
    )
    source, target = (
        BackgroundContext(
            TechnosphereProfile("ecoinvent", version, args.system_model), BiosphereProfile("ecoinvent", bio_version)
        )
        for version, bio_version in ((args.source, args.source), (args.target, args.target_biosphere or args.target))
    )
    if args.output.exists():
        parser.error("Output already exists. Choose a new file.")
    payload = export_snapshot(
        bd.Database(args.technosphere_db), bd.Database(args.biosphere_db), source, target, provider
    )
    with open(args.output, "x", encoding="utf-8", opener=lambda path, flags: os.open(path, flags, 0o600)) as file:
        json.dump(payload, file, allow_nan=False, separators=(",", ":"))
        file.write("\n")
    print(f"Exported {len(payload['suppliers']):,} local suppliers for {source.technosphere.label()}.")


if __name__ == "__main__":
    main()
