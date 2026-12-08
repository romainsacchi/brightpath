"""Build an opt-in 3.13 to 3.12 scenario for the new pharmaceutical treatment services."""

import argparse
import json
from collections import Counter
from pathlib import Path

from brightpath.background.catalogs import catalog_provider_from_environment
from brightpath.background.forced_downgrade import _read_catalog
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile
from scripts.review_downgrade_suppliers import build_overrides

_PHARMA_WATER = "wastewater from pharmaceutical production"
_AVERAGE_WATER = "wastewater, average"
_PHARMA_SLUDGE = "WWT, WW from pharmaceutical production"
_AVERAGE_SLUDGE = "WWT, WW, average"
_PHARMA_INCINERATOR_RESIDUE = "MSWI-WWT, WW from pharmaceutical production"
_AVERAGE_INCINERATOR_RESIDUE = "MSWI-WWT, WW, average"
_SCOPE = {"RER", "RAS", "RNA", "RLA"}


def _candidate(activity, product, hazardous_solvent):
    if activity in (f"market for {_PHARMA_WATER}", f"treatment of {_PHARMA_WATER}, wastewater treatment"):
        if product == _PHARMA_WATER:
            return activity.replace(_PHARMA_WATER, _AVERAGE_WATER), _AVERAGE_WATER, "average_wastewater"
        return None  # The older average treatment does not offer the same heat product.
    for source, target, kinds in (
        (_PHARMA_SLUDGE, _AVERAGE_SLUDGE, ("sewage sludge, ",)),
        (_PHARMA_INCINERATOR_RESIDUE, _AVERAGE_INCINERATOR_RESIDUE, ("bottom ash, ", "residues, ")),
    ):
        if source in activity and activity.removeprefix("market for ").removeprefix("treatment of ").startswith(kinds):
            if not activity.startswith(("market for ", "treatment of ")) or activity.endswith("unsanitary landfill"):
                return None
            return activity.replace(source, target), product.replace(source, target), "average_sludge_or_residue"
    if hazardous_solvent and product == "waste solvent":
        if activity == "market for waste solvent":
            return "market for spent solvent mixture", "spent solvent mixture", "hazardous_solvent"
        if activity == "treatment of waste solvent, municipal incineration":
            return (
                "treatment of spent solvent mixture, hazardous waste incineration",
                "spent solvent mixture",
                "hazardous_solvent",
            )
    return None


_BASES = {
    "average_wastewater": (
        "3.13 pharmaceutical wastewater scenario. Treat the same volume as average wastewater in 3.12. "
        "The generic treatment does not represent pharmaceutical contaminants or their removal."
    ),
    "average_sludge_or_residue": (
        "3.13 pharmaceutical wastewater scenario. Use the 3.12 average-wastewater treatment chain with the same "
        "treatment method, moisture class where applicable and requested reference output. "
        "The generic composition does not represent pharmaceutical contaminants."
    ),
    "hazardous_solvent": (
        "3.13 waste-solvent sensitivity scenario. Assume the same mass is handled as spent solvent mixture "
        "through the older hazardous-waste incineration chain instead of municipal incineration. "
        "This deliberately changes the disposal route and does not substitute its recovered heat or power."
    ),
}


def build_scenario(model, provider, *, hazardous_solvent=False):
    """Generate only exact catalog-backed links for the named sensitivity scenario."""
    source, target = [
        BackgroundContext(TechnosphereProfile("ecoinvent", v, model), BiosphereProfile("ecoinvent", v))
        for v in ("3.13", "3.12")
    ]
    newer, older = (_read_catalog(provider, "technosphere", context.technosphere) for context in (source, target))
    assumptions, considered = [], Counter()
    for activity, product, location, unit in sorted(newer.identities):
        if location not in _SCOPE:
            continue
        candidate = _candidate(activity, product, hazardous_solvent)
        if candidate is None:
            continue
        name, replacement_product, basis = candidate
        considered[basis] += 1
        regions = (location, "Europe without Switzerland", "RoW") if location == "RER" else (location, "RoW")
        for region in regions:
            identity = (name, replacement_product, region, unit)
            if identity in older.identities:
                context = f" Geography {location} is represented by {region}." if region != location else ""
                assumptions.append(
                    {
                        "source_activity": activity,
                        "source_product": product,
                        "source_location": location,
                        "source_unit": unit,
                        "target": identity,
                        "rationale": _BASES[basis] + context,
                    }
                )
                break
        else:
            considered["no_target_with_requested_output"] += 1
    if not assumptions:
        return None, dict(considered)
    bundle, stats = build_overrides(source, target, provider, assumptions)
    return bundle, {**considered, **stats}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--system-model", required=True)
    parser.add_argument("--include-hazardous-solvent-proxy", action="store_true")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    bundle, counts = build_scenario(
        args.system_model,
        catalog_provider_from_environment(),
        hazardous_solvent=args.include_hazardous_solvent_proxy,
    )
    if bundle is not None:
        with args.output.open("x", encoding="utf-8") as stream:
            json.dump(bundle.to_dict(), stream, indent=2)
            stream.write("\n")
    print(json.dumps(counts))


if __name__ == "__main__":
    main()
