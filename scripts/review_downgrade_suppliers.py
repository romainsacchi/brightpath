"""Expand explicit product or activity substitutions into exact local downgrade overrides."""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from pathlib import Path

from brightpath.background.catalogs import catalog_provider_from_environment
from brightpath.background.downgrade_candidates import (
    DowngradeCandidates,
    _is_generic_market,
    _is_truncated_market,
    forced_downgrade_context_error,
)
from brightpath.background.forced_downgrade import _choose, _correspondence_maps, _read_catalog
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile
from brightpath.core.downgrade import DowngradeOverride, DowngradeOverrides


def _rule(
    *,
    source_product,
    source_unit,
    target,
    rationale,
    source_activity=None,
    source_location=None,
    amount_factor=None,
):
    # Reuse the exact replacement validator for units, amount factors and authored rationale.
    selector = (
        source_activity if source_activity is not None else f"market for {source_product}",
        source_product,
        source_location if source_location is not None else "GLO",
        source_unit,
    )
    return (
        DowngradeOverride("technosphere", selector, target, rationale, amount_factor),
        source_activity is not None,
        source_location is not None,
    )


def build_overrides(source, target, provider, assumptions):
    """Use exact selectors to fill previously unresolved supplies with an explicit approved target."""
    error = forced_downgrade_context_error(source, target)
    if error or source.technosphere == target.technosphere:
        raise ValueError(error or "A supplier assumption requires a technosphere downgrade.")
    if not isinstance(assumptions, list) or not assumptions:
        raise ValueError("Provide a non-empty list of supplier assumptions.")
    newer, older = (_read_catalog(provider, "technosphere", context.technosphere) for context in (source, target))
    candidates = DowngradeCandidates(technosphere=older)
    maps = _correspondence_maps(newer.profile, older.profile, "technosphere")
    scopes = defaultdict(list)
    for number, assumption in enumerate(assumptions, start=1):
        prototype, explicit_activity, explicit_location = _rule(**assumption)
        if prototype.target not in older.identities:
            raise ValueError(f"The reviewed supplier is absent from the exact target catalog: {prototype.target!r}.")
        _activity, product, _location, unit = prototype.source
        scopes[product, unit].append((number, prototype, explicit_activity, explicit_location))

    replacements, visited = [], set()
    counts = {"matched_selectors": 0, "already_matched": 0, "added_by_assumption": 0}
    for key in sorted(newer.identities):
        activity, product, location, unit = key
        selected = []
        for number, rule, explicit_activity, explicit_location in scopes.get((product, unit), ()):
            if explicit_location and location != rule.source[2]:
                continue
            if explicit_activity and activity != rule.source[0]:
                continue
            if not explicit_activity and not (
                _is_generic_market(activity, product) or _is_truncated_market(activity, product)
            ):
                continue
            selected.append((number, rule))
        if not selected:
            continue
        if len(selected) != 1:
            raise ValueError(f"Supplier assumptions overlap for {key!r}.")
        number, chosen = selected[0]
        visited.add(number)
        counts["matched_selectors"] += 1
        if _choose(candidates, key, "technosphere", maps, newer.references.get(key)) is not None:
            counts["already_matched"] += 1
            continue
        replacements.append(
            DowngradeOverride("technosphere", key, chosen.target, chosen.rationale, chosen.amount_factor)
        )
    unrecognized = set(range(1, len(assumptions) + 1)) - visited
    if unrecognized:
        bad = ", ".join(map(str, sorted(unrecognized)))
        raise ValueError(f"No exact source exchanges match supplier assumptions {bad}.")
    counts["added_by_assumption"] = len(replacements)
    return (DowngradeOverrides(source, target, replacements) if replacements else None), counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("assumptions", type=Path)
    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--system-model", required=True)
    parser.add_argument("--source-biosphere")
    parser.add_argument("--target-biosphere")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    contexts = [
        BackgroundContext(
            TechnosphereProfile("ecoinvent", version, args.system_model),
            BiosphereProfile("ecoinvent", biosphere or version),
        )
        for version, biosphere in ((args.source, args.source_biosphere), (args.target, args.target_biosphere))
    ]
    assumptions = json.loads(args.assumptions.read_text(encoding="utf-8"))
    bundle, counts = build_overrides(*contexts, catalog_provider_from_environment(), assumptions)
    if bundle is not None:
        with args.output.open("x", encoding="utf-8") as destination:
            json.dump(bundle.to_dict(), destination, indent=2)
            destination.write("\n")
    print(json.dumps(counts))


if __name__ == "__main__":
    main()
