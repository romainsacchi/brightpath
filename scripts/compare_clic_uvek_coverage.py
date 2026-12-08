"""Compare inventory-level passes from two full CLIC-to-UVEK dry-run audits."""

import argparse
import json
from pathlib import Path

from scripts.audit_clic_uvek_2025 import PASSED_STATUSES


def coverage_passes(report):
    """Reconcile summary counts with successful published inventories."""
    rows = report["datasets"]
    individual = {key for key, row in rows.items() if (row.get("dry_run") or {}).get("status") in PASSED_STATUSES}
    complete = {key for key, row in rows.items() if row["dependency_coverage"]["passed"] is True}
    # Historical full dry-run reports lack the flag. Screen-only reports never emit conversions.
    dry_runs_requested = report.get("dry_runs_requested")
    if dry_runs_requested is None:
        dry_runs_requested = any(p.get("dry_runs") for p in report["profiles"].values())
    if not dry_runs_requested:
        raise ValueError("Both reports must include dry runs.")
    for field, passed in (("verified_individually", individual), ("verified_with_dependencies", complete)):
        if report["coverage"][field] != len(passed):
            raise ValueError(f"{field} does not match the inventory-level results.")
    if not complete <= individual:
        raise ValueError("An inventory cannot pass with dependencies without passing individually.")
    return individual, complete


def compare_coverage(before, after):
    """Report gains and losses separately so equal totals cannot hide regressions."""
    if before["scope"] != "all" or after["scope"] != "all":
        raise ValueError("Both reports must cover the full archive.")
    for key in ("archive_sha256", "migration_target"):
        if not before.get(key) or before[key] != after.get(key):
            raise ValueError(f"The reports differ in {key}.")
    if before["datasets"].keys() != after["datasets"].keys():
        raise ValueError("The reports do not cover the same published inventory IDs.")
    evidence_fields = (
        "workbook_evidence_sha256",
        "premise_workbook_evidence_sha256",
        "foreground_rename_evidence_sha256",
    )
    report = {
        "archive_sha256": before["archive_sha256"],
        "published_inventories": len(before["datasets"]),
        "migration_manifest_sha256": {
            "before": before.get("migration_manifest_sha256"),
            "after": after.get("migration_manifest_sha256"),
        },
        "changed_evidence_inputs": [field for field in evidence_fields if before.get(field) != after.get(field)],
    }
    for label, old, new in zip(
        ("individual", "with_dependencies"), coverage_passes(before), coverage_passes(after), strict=True
    ):
        report[label] = {
            "before": len(old),
            "after": len(new),
            "gained_ids": sorted(int(key) for key in new - old),
            "lost_ids": sorted(int(key) for key in old - new),
        }
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before", type=Path)
    parser.add_argument("after", type=Path)
    args = parser.parse_args()
    try:
        comparison = compare_coverage(json.loads(args.before.read_bytes()), json.loads(args.after.read_bytes()))
    except (KeyError, ValueError) as exc:
        parser.error(str(exc))
    print(json.dumps(comparison, indent=2))
    return int(any(comparison[key]["lost_ids"] for key in ("individual", "with_dependencies")))


if __name__ == "__main__":
    raise SystemExit(main())
