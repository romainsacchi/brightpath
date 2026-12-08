"""Apply explicit same-medium compartment assumptions to omitted ecoinvent biosphere flows."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from brightpath.background.catalogs import catalog_provider_from_environment
from brightpath.background.downgrade_candidates import DowngradeCandidates, forced_downgrade_context_error
from brightpath.background.forced_downgrade import _choose, _correspondence_maps, _read_catalog
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile
from brightpath.core.downgrade import DowngradeOverride, DowngradeOverrides


def _parse_assumptions(assumptions):
    result = {}
    for original, replacement, rationale in assumptions:
        origin, target = (tuple(part.strip() for part in value.split("/")) for value in (original, replacement))
        if not all((*origin, *target)) or origin == target or origin[0] != target[0]:
            raise ValueError("Each assumption must change a compartment without changing receiving medium.")
        if origin[0] not in {"air", "water", "soil"}:
            raise ValueError("Bulk compartment assumptions are limited to emissions to air, water or soil.")
        if any("long-term" in name.casefold() for name in origin) != any(
            "long-term" in name.casefold() for name in target
        ):
            raise ValueError("Bulk compartment assumptions cannot change whether an emission is long-term.")
        if origin in result or not rationale.strip():
            raise ValueError("Provide one nonempty rationale and replacement per source compartment.")
        result[origin] = target, rationale.strip()
    return result


def build_overrides(source, target, provider, assumptions):
    """Generate reviewable exceptions for exact names and units missing in the original compartment."""
    error = forced_downgrade_context_error(source, target)
    if error or source.biosphere == target.biosphere:
        raise ValueError(error or "A compartment assumption requires a biosphere downgrade.")
    scopes = _parse_assumptions(assumptions)
    newer, older = (_read_catalog(provider, "biosphere", context.biosphere) for context in (source, target))
    index = DowngradeCandidates(biosphere=older)
    correspondences = _correspondence_maps(newer.profile, older.profile, "biosphere")
    counts = {"omitted_before": 0, "added_by_assumption": 0, "omitted_after": 0}
    rules = []
    for identity in sorted(newer.identities):
        if _choose(index, identity, "biosphere", correspondences, newer.references.get(identity)) is not None:
            continue
        counts["omitted_before"] += 1
        name, categories, unit = identity
        if categories in scopes:
            intended_categories, rationale = scopes[categories]
            candidate = name, intended_categories, unit
            if candidate in older.identities:
                rules.append(
                    DowngradeOverride(
                        "biosphere",
                        identity,
                        candidate,
                        f"Scenario assumption, same flow name and unit but different receiving compartment. {rationale}",
                    )
                )
                continue
        counts["omitted_after"] += 1
    counts["added_by_assumption"] = len(rules)
    return (DowngradeOverrides(source, target, rules) if rules else None), counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--system-model", required=True)
    parser.add_argument("--source-biosphere")
    parser.add_argument("--target-biosphere")
    parser.add_argument(
        "--assume",
        nargs=3,
        action="append",
        required=True,
        metavar=("FROM", "TO", "RATIONALE"),
        help="Slash-delimited compartment paths followed by a written scenario assumption. Repeat as needed.",
    )
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    contexts = [
        BackgroundContext(
            TechnosphereProfile("ecoinvent", version, args.system_model),
            BiosphereProfile("ecoinvent", biosphere or version),
        )
        for version, biosphere in ((args.source, args.source_biosphere), (args.target, args.target_biosphere))
    ]
    bundle, counts = build_overrides(*contexts, catalog_provider_from_environment(), args.assume)
    if bundle is not None:
        with args.output.open("x", encoding="utf-8") as destination:
            json.dump(bundle.to_dict(), destination, indent=2)
            destination.write("\n")
    print(json.dumps(counts))


if __name__ == "__main__":
    main()
