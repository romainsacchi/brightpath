"""Build an opt-in receiving-market proxy for missing ecoinvent fuel import routes."""

import argparse
import json
from collections import Counter
from pathlib import Path

from brightpath.background.catalogs import catalog_provider_from_environment
from brightpath.background.downgrade_candidates import DowngradeCandidates, forced_downgrade_contexts
from brightpath.background.forced_downgrade import _choose, _correspondence_maps, _read_catalog
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile
from brightpath.core.downgrade import DowngradeOverride, DowngradeOverrides

_FUELS = {"hard coal": "kilogram", "natural gas, high pressure": "cubic meter"}


def build_scenario(source, target, provider):
    """Use an exact same-location fuel market only when an import link cannot migrate."""
    if len(forced_downgrade_contexts(source, target)) != 2 or source.technosphere == target.technosphere:
        raise ValueError("A fuel import proxy requires one adjacent technosphere downgrade step.")
    newer, older = (_read_catalog(provider, "technosphere", context.technosphere) for context in (source, target))
    candidates = DowngradeCandidates(technosphere=older)
    correspondence = _correspondence_maps(newer.profile, older.profile, "technosphere", adjacent_only=True)
    rules = []
    considered = Counter()
    by_fuel = Counter()
    for identity in sorted(newer.identities):
        name, product, destination, unit = identity
        prefix = f"{product}, import from "
        if (
            _FUELS.get(product) != unit
            or not name.startswith(prefix)
            or not (origin := name.removeprefix(prefix).strip())
        ):
            continue
        considered["import_routes_screened"] += 1
        if _choose(candidates, identity, "technosphere", correspondence, newer.references.get(identity)) is not None:
            considered["already_matched"] += 1
            continue
        replacement = (f"market for {product}", product, destination, unit)
        if replacement not in older.identities:
            considered["no_exact_receiving_market"] += 1
            continue
        rationale = (
            f"Receiving-market sensitivity case. Substitute the {target.technosphere.version} "
            f"market mix for {product} delivered in {destination}, preserving the amount and unit. "
            f"The older mix does not preserve the specific exporter {origin}, transport mode or distance, "
            "or the associated losses. This is not an equivalent import route."
        )
        rules.append(DowngradeOverride("technosphere", identity, replacement, rationale))
        by_fuel[product] += 1
    considered["added_by_assumption"] = len(rules)
    return (
        (DowngradeOverrides(source, target, rules) if rules else None),
        dict(considered),
        dict(sorted(by_fuel.items())),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default="3.11")
    parser.add_argument("--target", default="3.10.1")
    parser.add_argument("--system-model", required=True)
    parser.add_argument("--source-biosphere")
    parser.add_argument("--target-biosphere")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    contexts = [
        BackgroundContext(
            TechnosphereProfile("ecoinvent", release, args.system_model),
            BiosphereProfile("ecoinvent", biosphere or release),
        )
        for release, biosphere in ((args.source, args.source_biosphere), (args.target, args.target_biosphere))
    ]
    bundle, counts, by_fuel = build_scenario(*contexts, catalog_provider_from_environment())
    if bundle:
        with args.output.open("x", encoding="utf-8") as stream:
            json.dump(bundle.to_dict(), stream, indent=2)
            stream.write("\n")
    print(json.dumps({"counts": counts, "added_by_fuel": by_fuel}))


if __name__ == "__main__":
    main()
