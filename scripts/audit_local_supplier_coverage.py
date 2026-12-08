"""Measure how many downgrade gaps can use a selected subset of a linked source archive."""

import argparse
import json
from collections import Counter, defaultdict, deque
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from brightpath.background.catalogs import catalog_provider_from_environment
from brightpath.background.downgrade_candidates import (
    DowngradeCandidates,
    ecoinvent_migration_range_error,
    ecoinvent_release_order,
    forced_downgrade_context_error,
    previous_ecoinvent_release,
)
from brightpath.background.forced_downgrade import KINDS, _choose, _correspondence_maps, _identity, _read_catalog
from brightpath.background.local_suppliers import (
    _read_supplier,
    _restore_archived_biosphere_labels,
    _supplier_directory,
    _supplier_file,
)
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile


@dataclass(frozen=True, slots=True)
class _SupplierEvidence:
    path: Path
    inputs: tuple
    ignored_placeholders: int
    snapshot_counts: tuple


class _SourceArchive:
    """Cache only local supplier links and aggregate metadata across target audits."""

    def __init__(self, directory, source, provider, snapshot):
        self.root = _supplier_directory(directory)
        self.profile = source.technosphere
        self.technosphere = _read_catalog(provider, "technosphere", source.technosphere)
        self.biosphere = _read_catalog(provider, "biosphere", source.biosphere)
        self.by_reference = {ref: key for key, ref in self.technosphere.references.items()}
        self.biosphere_by_reference = {ref: key for key, ref in self.biosphere.references.items()}
        self.snapshot = snapshot
        self.records = {}

    def evidence(self, key):
        if key not in self.records:
            self.records[key] = self._read(key)
        return self.records[key]

    def _read(self, key):
        reference = self.technosphere.references.get(key)
        if reference is None:
            return "missing_source_reference"
        path = _supplier_file(self.root, reference)
        if not path.is_file():
            return "missing_local_file"
        try:
            dataset = _read_supplier(
                path, key, reference, self.profile.system_model, self.by_reference, snapshot=self.snapshot
            )
        except (OSError, ValueError, TypeError):
            return "invalid_local_file"
        _restore_archived_biosphere_labels(dataset, self.biosphere_by_reference)
        meta = dataset["ecospold2"]
        return _SupplierEvidence(
            path,
            tuple(
                (axis, _identity(exchange, axis))
                for exchange in dataset["exchanges"]
                if (axis := KINDS.get(exchange.get("type")))
            ),
            meta.get("ignored_zero_placeholders", 0),
            tuple(meta.get("fixed_amount_snapshot", {}).items()),
        )


def _supplier_matches(new, old, index=None):
    if index is None:
        index = DowngradeCandidates(technosphere=old)
    adjacent = previous_ecoinvent_release(new.profile.version, new.profile.system_model) == old.profile.version
    rules = _correspondence_maps(new.profile, old.profile, "technosphere", adjacent_only=adjacent)
    return {key: _choose(index, key, "technosphere", rules, new.references.get(key)) for key in new.identities}


def older_catalog_targets(source, provider):
    """Return older exact profiles with both catalogs available for the same system model."""
    if source.technosphere.family != "ecoinvent" or source.biosphere.family != "ecoinvent":
        return []
    source_version = ecoinvent_release_order(source.technosphere.version)
    biosphere_version = ecoinvent_release_order(source.biosphere.version)
    biosphere = set(provider.biosphere_profiles())
    if source_version is None or biosphere_version is None:
        return []
    targets = []
    for tech in provider.technosphere_profiles():
        version = ecoinvent_release_order(tech.version)
        bio = BiosphereProfile("ecoinvent", tech.version)
        if (
            tech.family == "ecoinvent"
            and tech.system_model == source.technosphere.system_model
            and version is not None
            and version < source_version
            and (bio == source.biosphere or version < biosphere_version)
            and bio in biosphere
        ):
            target = BackgroundContext(tech, bio)
            if not ecoinvent_migration_range_error(source, target):
                targets.append(target)
    return sorted(targets, key=lambda x: ecoinvent_release_order(x.technosphere.version), reverse=True)


def required_local_supplier_filenames(source, targets, provider):
    """Return archive-relative paths for all catalog gaps on the supplied routes."""
    new = _read_catalog(provider, "technosphere", source.technosphere)
    required = set()
    for target in targets:
        error = forced_downgrade_context_error(source, target)
        if error or source.technosphere == target.technosphere:
            raise ValueError(error or "Local supplier selection requires an older technosphere target.")
        old = _read_catalog(provider, "technosphere", target.technosphere)
        required.update(
            "datasets/" + _supplier_file(Path(), ref).name
            for key, match in _supplier_matches(new, old).items()
            if match is None and (ref := new.references.get(key))
        )
    return sorted(required)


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
    archive = _SourceArchive(directory, source, provider, snapshot)
    return _audit_route(archive, source, target, provider, retain_source_biosphere=retain_source_biosphere)


def audit_local_supplier_routes(directory, source, targets, provider, *, retain_source_biosphere=False, snapshot=False):
    """Yield reports and selections for several targets, parsing each source file once."""
    archive = _SourceArchive(directory, source, provider, snapshot)
    for target in targets:
        yield _audit_route(archive, source, target, provider, retain_source_biosphere=retain_source_biosphere)


def _audit_route(archive, source, target, provider, *, retain_source_biosphere):
    error = forced_downgrade_context_error(source, target)
    if error or source.technosphere == target.technosphere:
        raise ValueError(error or "A local supplier audit requires an older technosphere target.")
    new = archive.technosphere
    old = _read_catalog(provider, "technosphere", target.technosphere)
    old_bio = _read_catalog(provider, "biosphere", target.biosphere)
    new_bio = archive.biosphere
    index = DowngradeCandidates(technosphere=old, biosphere=old_bio)
    matches = _supplier_matches(new, old, index)
    gaps = {key for key, match in matches.items() if match is None}
    adjacent_bio = previous_ecoinvent_release(new_bio.profile.version) == old_bio.profile.version
    bio_rules = _correspondence_maps(new_bio.profile, old_bio.profile, "biosphere", adjacent_only=adjacent_bio)
    flows = {
        key: _choose(index, key, "biosphere", bio_rules, new_bio.references.get(key)) for key in new_bio.identities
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
    available_files, blockers = {}, defaultdict(set)
    dependents = defaultdict(set)
    counts = Counter()
    decisions = defaultdict(Counter)
    unmapped_flows = set()
    for key in sorted(gaps):
        record = archive.evidence(key)
        if isinstance(record, str):
            blockers[key].add(record)
            continue
        available_files[key] = record
        for axis, identity in record.inputs:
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
    used = tuple(sorted(available_files[key].path for key in usable))
    linked = Counter()
    snapshot_totals = Counter()
    for key in usable:
        linked.update(decisions[key])
        if archive.snapshot:
            snapshot_totals.update(dict(available_files[key].snapshot_counts))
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
        "usable_local_zero_placeholders_excluded": sum(available_files[key].ignored_placeholders for key in usable),
        "usable_local_input_decisions": dict(sorted(linked.items())),
    }
    if archive.snapshot:
        report["fixed_amount_snapshot"] = dict(sorted(snapshot_totals.items()))
    return report, used


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source_directory", type=Path)
    parser.add_argument("--source", required=True)
    route = parser.add_mutually_exclusive_group(required=True)
    route.add_argument("--target")
    route.add_argument("--all-older-targets", action="store_true")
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
    if args.all_older_targets and args.selection_file is not None:
        parser.error("--selection-file needs a single --target.")
    if args.selection_file is not None and args.output.resolve() == args.selection_file.resolve():
        parser.error("Use separate report and selection paths.")

    def context(version):
        return BackgroundContext(
            TechnosphereProfile("ecoinvent", version, args.system_model), BiosphereProfile("ecoinvent", version)
        )

    source = context(args.source)
    provider = catalog_provider_from_environment()
    targets = older_catalog_targets(source, provider) if args.all_older_targets else [context(args.target)]
    if not targets:
        parser.error("No older profiles with both catalogs are available for this system model.")
    reports = []
    for report, files in audit_local_supplier_routes(
        args.source_directory,
        source,
        targets,
        provider,
        retain_source_biosphere=args.retain_source_biosphere,
        snapshot=args.local_supplier_snapshot,
    ):
        reports.append(report)
        print(
            f"{report['source']} to {report['target']}: {report['usable_local_suppliers']} of "
            f"{report['original_supplier_gaps']} supplier gaps can use local files.",
            flush=True,
        )
        if args.selection_file is not None:
            with args.selection_file.open("x", encoding="utf-8") as stream:
                stream.writelines(f"{path.name}\n" for path in files)
    with args.output.open("x", encoding="utf-8") as stream:
        json.dump(reports if args.all_older_targets else reports[0], stream, indent=2)
        stream.write("\n")


if __name__ == "__main__":
    main()
