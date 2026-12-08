"""Select CLIC inventories to replay after specific supplier or foreground changes."""

import argparse
from collections import defaultdict
import json
from pathlib import Path

from scripts.compare_clic_uvek_coverage import coverage_passes


def plan_replay(report, rule_ids=(), dataset_ids=()):
    """Follow observed affected inventory IDs through all downstream consumers.

    Unseen rules may be newly added or only visible after another change.
    A focused replay checks the known uses, not full archive coverage.
    """
    if report["scope"] != "all" or not report.get("archive_sha256"):
        raise ValueError("Use a full CLIC audit report with an archive digest.")
    coverage_passes(report)
    published = {int(key) for key in report["datasets"]}
    rows = {int(key): row for key, row in (report["datasets"] | report.get("workbook_dependencies", {})).items()}
    roots = set(dataset_ids)
    if unknown := roots - rows.keys():
        raise ValueError(f"Changed dataset IDs absent from the report: {sorted(unknown)}.")
    rules = set(rule_ids)
    owners = defaultdict(set)
    for entry in report["priority_suppliers"]:
        if entry["rule_id"] in rules:
            owners[entry["rule_id"]].update(map(int, entry["dataset_ids"]))
    if owners:
        roots.update(set().union(*owners.values()))
    if unknown := roots - rows.keys():
        raise ValueError(f"Supplier owners absent from the report: {sorted(unknown)}.")
    consumers = defaultdict(set)
    for owner, row in rows.items():
        for supplier in map(int, row["declared_foreground_suppliers"]):
            if supplier not in rows:
                raise ValueError(f"Dataset {owner} links to missing foreground {supplier}.")
            consumers[supplier].add(owner)
    affected = set(roots)
    pending = list(roots)
    while pending:
        fresh = consumers[pending.pop()] - affected
        affected.update(fresh)
        pending.extend(fresh)
    return {
        "archive_sha256": report["archive_sha256"],
        "baseline_manifest_sha256": report.get("migration_manifest_sha256"),
        "direct_dataset_ids": sorted(roots),
        "unseen_rule_ids": sorted(rules - owners.keys()),
        "replay_dataset_ids": sorted(affected & published),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("baseline", type=Path)
    parser.add_argument("--rule-id", action="append", default=[], help="Repeat for each changed mapping rule.")
    parser.add_argument("--dataset-id", type=int, action="append", default=[], help="Repeat for each changed foreground.")
    args = parser.parse_args()
    if not args.rule_id and not args.dataset_id:
        parser.error("Provide a changed rule or dataset.")
    try:
        plan = plan_replay(json.loads(args.baseline.read_bytes()), args.rule_id, args.dataset_id)
    except (KeyError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(plan, indent=2))


if __name__ == "__main__":
    main()
