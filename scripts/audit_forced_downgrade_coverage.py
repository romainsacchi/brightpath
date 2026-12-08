"""Count evidence levels for adjacent exact ecoinvent downgrade steps."""

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path

from brightpath.background.catalogs import catalog_provider_from_environment
from brightpath.background.downgrade_candidates import (
    DowngradeCandidates,
    ecoinvent_release_order,
    previous_ecoinvent_release,
)
from brightpath.background.forced_downgrade import _choose, _correspondence_maps, _read_catalog


def coverage(provider):
    """Screen every exact source identity; omissions never count as mapped."""
    groups = defaultdict(list)
    for profile in provider.technosphere_profiles():
        if profile.family == "ecoinvent" and ecoinvent_release_order(profile.version) is not None:
            groups["technosphere", profile.system_model].append(profile)
    groups["biosphere", None] = [
        profile
        for profile in provider.biosphere_profiles()
        if profile.family == "ecoinvent" and ecoinvent_release_order(profile.version) is not None
    ]
    result = []
    for (axis, model), profiles in groups.items():
        profiles.sort(key=lambda profile: ecoinvent_release_order(profile.version))
        estimators, catalogs = {}, {}
        for profile in profiles:
            catalogs[profile] = _read_catalog(provider, axis, profile)
            estimators[profile] = DowngradeCandidates(**{axis: catalogs[profile]})
        by_version = {profile.version: profile for profile in profiles}
        for source in profiles:
            expected = previous_ecoinvent_release(source.version, model)
            if expected is None:
                continue
            target = by_version.get(expected)
            if target is None:
                result.append(
                    {
                        "axis": axis,
                        "system_model": model,
                        "source": source.version,
                        "target": expected,
                        "status": "missing_adjacent_catalog",
                    }
                )
                continue
            counts = Counter()
            rules = _correspondence_maps(source, target, axis, adjacent_only=True)
            for key in catalogs[source].identities:
                source_reference = catalogs[source].references.get(key)
                match = _choose(estimators[target], key, axis, rules, source_reference)
                counts[match.basis if match else "omitted"] += 1
            total = len(catalogs[source].identities)
            assert counts.total() == total
            result.append(
                {
                    "axis": axis,
                    "system_model": model,
                    "source": source.version,
                    "target": target.version,
                    "status": "screened",
                    "total_source_identities": total,
                    "mapped": total - counts["omitted"],
                    "omitted": counts["omitted"],
                    "decision_counts": dict(sorted(counts.items())),
                }
            )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    findings = coverage(catalog_provider_from_environment())
    args.output.write_text(json.dumps(findings, indent=2) + "\n", encoding="utf-8")
    screened = sum(row["status"] == "screened" for row in findings)
    print(f"Screened {screened} adjacent steps. {len(findings) - screened} lack the required adjacent catalog.")
