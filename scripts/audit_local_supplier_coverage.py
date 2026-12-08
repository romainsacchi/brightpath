"""Measure how many downgrade gaps can use a selected subset of a linked source archive."""

import argparse
import json
from collections import Counter, defaultdict, deque
from pathlib import Path

from brightpath.background.catalogs import catalog_provider_from_environment
from brightpath.background.downgrade_candidates import DowngradeCandidates, forced_downgrade_context_error
from brightpath.background.forced_downgrade import KINDS, _choose, _correspondence_maps, _identity, _read_catalog
from brightpath.background.local_suppliers import _read_supplier, _supplier_directory, _supplier_file
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile


def audit_local_supplier_coverage(directory, source, target, provider):
    """Return aggregate coverage and the subset of local files usable together.

    Existing automatic matches still use their usual target suppliers. A new
    local supplier must have every input available automatically or through
    another usable local file. The audit checks links, not calculated impacts.
    """
    error = forced_downgrade_context_error(source, target)
    if error or source.technosphere == target.technosphere:
        raise ValueError(error or "A local supplier audit requires an older technosphere target.")
    root = _supplier_directory(directory)
    new = _read_catalog(provider, "technosphere", source.technosphere)
    old = _read_catalog(provider, "technosphere", target.technosphere)
    old_bio = _read_catalog(provider, "biosphere", target.biosphere)
    new_bio = _read_catalog(provider, "biosphere", source.biosphere)
    index = DowngradeCandidates(technosphere=old, biosphere=old_bio)
    maps = {
        axis: _correspondence_maps(getattr(source, axis), getattr(target, axis), axis) for axis in set(KINDS.values())
    }
    matches = {
        key: _choose(index, key, "technosphere", maps["technosphere"], new.references.get(key))
        for key in new.identities
    }
    gaps = {key for key, match in matches.items() if match is None}
    source_by_reference = {ref: key for key, ref in new.references.items()}
    available_files, blockers = {}, defaultdict(set)
    dependents = defaultdict(set)
    counts = Counter()
    decisions = defaultdict(Counter)
    unmapped_flows = set()
    for key in sorted(gaps):
        reference = new.references.get(key)
        if reference is None:
            blockers[key].add("missing_source_reference")
            continue
        path = _supplier_file(root, reference)
        if not path.is_file():
            blockers[key].add("missing_local_file")
            continue
        try:
            dataset = _read_supplier(path, key, reference, source.technosphere.system_model, source_by_reference)
        except (OSError, ValueError, TypeError):
            blockers[key].add("invalid_local_file")
            continue
        available_files[key] = path
        for exchange in dataset["exchanges"]:
            axis = KINDS.get(exchange.get("type"))
            if not axis:
                continue
            identity = _identity(exchange, axis)
            if axis == "technosphere":
                if identity in gaps:
                    dependents[identity].add(key)
                    decisions[key]["local_supplier_dependency"] += 1
                elif identity not in matches:
                    blockers[key].add("unverified_technosphere_input")
                else:
                    decisions[key][f"technosphere:{matches[identity].basis}"] += 1
            else:
                match = _choose(index, identity, axis, maps[axis], new_bio.references.get(identity))
                if match is None:
                    blockers[key].add("unmapped_elementary_flow")
                    unmapped_flows.add(identity)
                else:
                    decisions[key][f"biosphere:{match.basis}"] += 1

    direct = set(blockers)
    for reasons in blockers.values():
        counts.update(reasons)
    blocked = direct.copy()
    queue = deque(direct)
    while queue:
        for parent in dependents[queue.popleft()] - blocked:
            blocked.add(parent)
            queue.append(parent)
    usable = gaps - blocked
    used = tuple(sorted(available_files[key] for key in usable))
    linked = Counter()
    for key in usable:
        linked.update(decisions[key])
    return {
        "system_model": source.technosphere.system_model,
        "source": source.technosphere.version,
        "target": target.technosphere.version,
        "source_supplier_identities": len(new.identities),
        "automatic_matches": len(new.identities) - len(gaps),
        "original_supplier_gaps": len(gaps),
        "usable_local_suppliers": len(used),
        "unresolved_supplier_gaps": len(blocked),
        "direct_blockers": dict(sorted(counts.items())),
        "blocked_by_dependency_only": len(blocked - direct),
        "distinct_unmapped_elementary_flows_in_local_suppliers": len(unmapped_flows),
        "usable_local_input_decisions": dict(sorted(linked.items())),
    }, used


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source_directory", type=Path)
    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--system-model", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--selection-file", type=Path, help="Write usable filenames for selecting files locally.")
    args = parser.parse_args()
    if args.selection_file is not None and args.output.resolve() == args.selection_file.resolve():
        parser.error("Use separate report and selection paths.")
    source, target = [
        BackgroundContext(TechnosphereProfile("ecoinvent", v, args.system_model), BiosphereProfile("ecoinvent", v))
        for v in (args.source, args.target)
    ]
    report, files = audit_local_supplier_coverage(
        args.source_directory, source, target, catalog_provider_from_environment()
    )
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(report, stream, indent=2)
        stream.write("\n")
    if args.selection_file is not None:
        with args.selection_file.open("x", encoding="utf-8") as stream:
            stream.writelines(f"{path.name}\n" for path in files)
    print(
        f"{report['usable_local_suppliers']} of {report['original_supplier_gaps']} supplier gaps can use local files."
    )


if __name__ == "__main__":
    main()
