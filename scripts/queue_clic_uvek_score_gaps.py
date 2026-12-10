"""Join a CLIC score-gap list to replay evidence without extending approvals."""

import argparse
import csv
import json
from collections import Counter
from pathlib import Path

HEADER = ("name", "reference product", "location", "ecoinvent version")
CROSSWALK_BLOCKS = {"reject", "outside_foreground_scope", "migration.technosphere_information_loss"}


def read_gaps(stream):
    """Read and validate the exact activity, product, region and version rows."""
    rows = csv.reader((line for line in stream if not line.startswith("#")), delimiter="\t")
    if tuple(next(rows, ())) != HEADER:
        raise ValueError("Unexpected CLIC score-gap columns.")
    identities = set()
    for row in rows:
        if len(row) != len(HEADER) or not all(row) or tuple(row) in identities:
            raise ValueError("Expected unique score-gap identities with all four fields populated.")
        identities.add(tuple(row))
    return identities


def build_queue(identities, strict_report, score_rows, *, previous_queue=None):
    """Rank known cases while retaining the separate archive and scoring IDs."""
    if strict_report["scope"] != "all" or not strict_report.get("archive_sha256"):
        raise ValueError("Use a full CLIC audit with an archive digest.")
    listed = {key: {"identity": key, "crosswalk": [], "approved_replay_uses": [], "scoring": []} for key in identities}
    previously_observed = set()
    if previous_queue is not None:
        if previous_queue["archive_sha256"] != strict_report["archive_sha256"]:
            raise ValueError("The earlier queue must describe the same CLIC archive.")
        previously_observed = {
            tuple(entry["identity"])
            for entry in previous_queue["queue"]
            if entry["crosswalk"] or entry["scoring"] or entry.get("approved_replay_uses")
        }
    for finding in strict_report["priority_suppliers"]:
        outcome = finding["outcome"]
        if outcome not in CROSSWALK_BLOCKS and outcome != "keep":
            continue
        *triple, unit = finding["identity"]
        key = (*triple, "3.12")
        if key not in listed:
            continue
        if outcome == "keep":
            listed[key]["approved_replay_uses"].append(
                {
                    "unit": unit,
                    "rule_id": finding["rule_id"],
                    "archive_dataset_ids": sorted(map(int, finding["dataset_ids"])),
                }
            )
        else:
            listed[key]["crosswalk"].append(
                {
                    "unit": unit,
                    "disposition": outcome,
                    "rule_id": finding["rule_id"],
                    "archive_dataset_ids": sorted(map(int, finding["dataset_ids"])),
                    "dependent_system_count": finding["dependent_systems"],
                    "sole_observed_blocker_count": finding["systems_with_only_this_observed_blocker"],
                    "sole_observed_blocker_dataset_ids": sorted(
                        map(int, finding["dataset_ids_with_only_this_observed_blocker"])
                    ),
                }
            )
    version_ids = set()
    for row in score_rows:
        version_id = row["version_id"]
        if version_id in version_ids:
            raise ValueError(f"Duplicate scoring version ID {version_id}.")
        version_ids.add(version_id)
        for code, version, identity in row["blockers"]:
            *triple, unit = identity
            key = (*triple, version)
            if key in listed:
                listed[key]["scoring"].append({"version_id": version_id, "issue": code, "unit": unit})

    unverified = [
        key
        for key, entry in listed.items()
        if key not in previously_observed
        and not (entry["crosswalk"] or entry["approved_replay_uses"] or entry["scoring"])
    ]
    if unverified:
        raise ValueError(f"{len(unverified)} listed identities have no matching evidence.")

    def rank(entry):
        crosswalk = entry["crosswalk"]
        scope_limited = any(row["disposition"] == "outside_foreground_scope" for row in crosswalk)
        return (
            -max((row["sole_observed_blocker_count"] for row in crosswalk), default=0),
            -int(scope_limited),
            -len({i for row in crosswalk for i in row["archive_dataset_ids"]}),
            -len({row["version_id"] for row in entry["scoring"]}),
            entry["identity"],
        )

    queue = sorted(listed.values(), key=rank)
    for entry in queue:
        entry["crosswalk"].sort(key=lambda row: (row["unit"], row["disposition"], row["rule_id"] or ""))
        entry["approved_replay_uses"].sort(key=lambda row: (row["unit"], row["rule_id"] or ""))
        entry["scoring"].sort(key=lambda row: (row["version_id"], row["issue"], row["unit"]))
        if entry["crosswalk"]:
            entry["replay_status"] = "mixed_uses" if entry["approved_replay_uses"] else "blocked_uses"
        elif entry["approved_replay_uses"]:
            entry["replay_status"] = "only_approved_uses_observed"
        else:
            entry["replay_status"] = "not_observed_at_exact_version"
    return {
        "archive_sha256": strict_report["archive_sha256"],
        "migration_manifest_sha256": strict_report.get("migration_manifest_sha256"),
        "identities": len(queue),
        "replay_status_counts": dict(sorted(Counter(entry["replay_status"] for entry in queue).items())),
        "queue": queue,
    }


def read_scoring(paths):
    for path in paths:
        with path.open(encoding="utf-8") as stream:
            for line in stream:
                yield json.loads(line)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gaps", type=Path)
    parser.add_argument("strict_report", type=Path)
    parser.add_argument("score_reports", type=Path, nargs="*")
    parser.add_argument("--previous-queue", type=Path, help="Use an earlier queue as historical evidence only.")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.gaps.open(encoding="utf-8") as stream:
        identities = read_gaps(stream)
    report = json.loads(args.strict_report.read_bytes())
    previous = json.loads(args.previous_queue.read_bytes()) if args.previous_queue else None
    queue = build_queue(identities, report, read_scoring(args.score_reports), previous_queue=previous)
    args.output.write_text(json.dumps(queue, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"Joined {len(identities)} listed score gaps to their exact replay evidence.")


if __name__ == "__main__":
    main()
