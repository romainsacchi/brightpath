"""Count evidence levels for every exact ecoinvent downgrade pair available to a provider."""

import argparse
import json
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path

from brightpath.background.catalogs import catalog_provider_from_environment
from brightpath.background.downgrade_candidates import DowngradeCandidates
from brightpath.background.forced_downgrade import _choose, _correspondence_maps, _read_catalog


def coverage(provider):
    """Screen every exact source identity; omissions never count as mapped."""
    groups = defaultdict(list)
    for profile in provider.technosphere_profiles():
        if profile.family == "ecoinvent":
            groups["technosphere", profile.system_model].append(profile)
    groups["biosphere", None] = [profile for profile in provider.biosphere_profiles() if profile.family == "ecoinvent"]
    result = []
    for (axis, model), profiles in groups.items():
        profiles.sort(key=lambda profile: tuple(map(int, profile.version.split("."))))
        estimators, catalogs = {}, {}
        for profile in profiles:
            catalogs[profile] = _read_catalog(provider, axis, profile)
            estimators[profile] = DowngradeCandidates(**{axis: catalogs[profile]})
        for target, source in combinations(profiles, 2):
            counts = Counter()
            rules = _correspondence_maps(source, target, axis)
            for key in catalogs[source].identities:
                uuid = catalogs[source].references.get(key) if axis == "biosphere" else None
                match = _choose(estimators[target], key, axis, rules, uuid)
                counts[match.basis if match else "omitted"] += 1
            total = len(catalogs[source].identities)
            assert counts.total() == total
            result.append(
                {
                    "axis": axis,
                    "system_model": model,
                    "source": source.version,
                    "target": target.version,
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
    print(f"Screened {len(findings)} axis-specific routes.")
