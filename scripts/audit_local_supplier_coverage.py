"""Measure how many downgrade gaps can use a selected subset of a linked source archive."""

import argparse
import json
from collections import Counter, defaultdict, deque
from pathlib import Path
from uuid import UUID

from brightpath.background.catalogs import catalog_provider_from_environment
from brightpath.background.downgrade_candidates import DowngradeCandidates, forced_downgrade_context_error
from brightpath.background.forced_downgrade import KINDS, _choose, _correspondence_maps, _identity, _read_catalog
from brightpath.background.local_suppliers import _read_supplier, _supplier_directory, _supplier_file
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile


def audit_local_supplier_coverage(
    directory, source, target, provider, *, retain_source_biosphere=False, snapshot=False
):
    """Return aggregate coverage and the subset of local files usable together.

    Existing automatic matches still use their usual target suppliers. A new
    local supplier must have every input available automatically or through
    another usable local file. If opted in, source-only elementary flows with
    verified UUIDs are treated as dependencies on a separate source database.
    A snapshot uses the evaluated numerical amounts, not the source formulas.
    The audit checks links, not calculated impacts.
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
    flows = {
        key: _choose(index, key, "biosphere", maps["biosphere"], new_bio.references.get(key))
        for key in new_bio.identities
    }
    carry = set()
    if retain_source_biosphere:
        for key, ref in new_bio.references.items():
            if key not in flows or flows[key] is not None:
                continue
            try:
                UUID(ref)
            except (AttributeError, TypeError, ValueError):
                continue
            carry.add(key)
    source_by_reference = {ref: key for key, ref in new.references.items()}
    available_files, blockers = {}, defaultdict(set)
    dependents = defaultdict(set)
    counts = Counter()
    decisions = defaultdict(Counter)
    unmapped_flows = set()
    ignored_placeholders = {}
    snapshot_counts = {}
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
            dataset = _read_supplier(
                path, key, reference, source.technosphere.system_model, source_by_reference, snapshot=snapshot
            )
        except (OSError, ValueError, TypeError):
            blockers[key].add("invalid_local_file")
            continue
        available_files[key] = path
        ignored_placeholders[key] = dataset["ecospold2"].get("ignored_zero_placeholders", 0)
        if snapshot:
            snapshot_counts[key] = dataset["ecospold2"]["fixed_amount_snapshot"]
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
                match = flows.get(identity)
                if match is not None:
                    decisions[key][f"biosphere:{match.basis}"] += 1
                elif identity in carry:
                    decisions[key]["biosphere:carried_source"] += 1
                else:
                    blockers[key].add("unmapped_elementary_flow")
                    unmapped_flows.add(identity)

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
    snapshot_totals = Counter()
    for key in usable:
        linked.update(decisions[key])
        if snapshot:
            snapshot_totals.update(snapshot_counts[key])
    report = {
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
        "source_elementary_flow_identities": len(flows),
        "automatic_elementary_flow_matches": sum(match is not None for match in flows.values()),
        "elementary_flows_requiring_source_database": len(carry),
        "unresolved_elementary_flows": sum(match is None for match in flows.values()) - len(carry),
        "usable_local_zero_placeholders_excluded": sum(ignored_placeholders[key] for key in usable),
        "usable_local_input_decisions": dict(sorted(linked.items())),
    }
    if snapshot:
        report["fixed_amount_snapshot"] = dict(sorted(snapshot_totals.items()))
    return report, used


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source_directory", type=Path)
    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--system-model", required=True)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--selection-file", type=Path, help="Write usable filenames for selecting files locally.")
    parser.add_argument(
        "--retain-source-biosphere",
        action="store_true",
        help="Allow the same verified external source-flow bindings as a Brightway downgrade.",
    )
    parser.add_argument(
        "--local-supplier-snapshot",
        action="store_true",
        help="Audit the fixed archived amounts, dropping formulas and unresolved zero placeholders.",
    )
    args = parser.parse_args()
    if args.selection_file is not None and args.output.resolve() == args.selection_file.resolve():
        parser.error("Use separate report and selection paths.")
    source, target = [
        BackgroundContext(TechnosphereProfile("ecoinvent", v, args.system_model), BiosphereProfile("ecoinvent", v))
        for v in (args.source, args.target)
    ]
    report, files = audit_local_supplier_coverage(
        args.source_directory,
        source,
        target,
        catalog_provider_from_environment(),
        retain_source_biosphere=args.retain_source_biosphere,
        snapshot=args.local_supplier_snapshot,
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
