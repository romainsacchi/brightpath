"""Build a mass-based, same-chemistry proxy scenario for ecoinvent 3.13 EV packs."""

import argparse
import json
import re
from collections import Counter
from pathlib import Path

from brightpath.background.catalogs import catalog_provider_from_environment
from brightpath.background.downgrade_candidates import ecoinvent_release_order
from brightpath.background.forced_downgrade import _read_catalog
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile
from scripts.review_downgrade_suppliers import build_overrides

_PACK = re.compile(r"battery pack, (LFP|NCA|NMC111|NMC532|NMC622|NMC811)-G, (75|100) kWh, Energy configuration")


def build_scenario(target_version, model, provider):
    """Keep the battery chemistry, mass and supply role without asserting equal capacity."""
    version = ecoinvent_release_order(target_version)
    if version is None or version >= (3, 13):
        raise ValueError("Provide an exact older ecoinvent version for the 3.13 pack scenario.")
    source, target = [
        BackgroundContext(TechnosphereProfile("ecoinvent", v, model), BiosphereProfile("ecoinvent", v))
        for v in ("3.13", target_version)
    ]
    newer, older = (_read_catalog(provider, "technosphere", context.technosphere) for context in (source, target))
    assumptions, counts = [], Counter()
    for activity, product, location, unit in sorted(newer.identities):
        match = _PACK.fullmatch(product)
        if match is None or unit != "kilogram":
            continue
        chemistry, capacity = match.groups()
        suffix = f"Li-ion, {chemistry}, rechargeable"
        if version < (3, 11):
            suffix += ", prismatic"
        target_product = f"battery, {suffix}"
        if activity == f"market for {product}":
            target_activities = (f"market for {target_product}",)
        elif activity == product.replace("battery pack,", "battery pack production,", 1):
            target_activities = (f"battery production, {suffix}",)
            if version < (3, 11) and chemistry in {"NCA", "NMC811"}:
                target_activities += (f"battery production, {chemistry}, Li-ion, rechargeable, prismatic",)
        else:
            continue

        for region in dict.fromkeys((location, "RoW", "GLO")):
            candidates = ((name, target_product, region, unit) for name in target_activities)
            matches = [candidate for candidate in candidates if candidate in older.identities]
            if len(matches) == 1:
                geography = f" Geography {location} is represented by {region}." if region != location else ""
                assumptions.append(
                    {
                        "source_activity": activity,
                        "source_product": product,
                        "source_location": location,
                        "source_unit": unit,
                        "target": matches[0],
                        "rationale": (
                            f"Mass-based battery-pack sensitivity case. Substitute the same mass of the older "
                            f"assembled {chemistry} rechargeable battery for the {capacity} kWh pack. "
                            "This keeps the chemistry but does not preserve nominal capacity, energy density, "
                            "or pack and module design." + geography
                        ),
                    }
                )
                break
        else:
            counts["no_matching_chemistry_and_role"] += 1
    if not assumptions:
        return None, dict(counts)
    bundle, stats = build_overrides(source, target, provider, assumptions)
    return bundle, {**counts, **stats}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True)
    parser.add_argument("--system-model", required=True)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    bundle, counts = build_scenario(args.target, args.system_model, catalog_provider_from_environment())
    if bundle is not None:
        with args.output.open("x", encoding="utf-8") as stream:
            json.dump(bundle.to_dict(), stream, indent=2)
            stream.write("\n")
    print(json.dumps(counts))


if __name__ == "__main__":
    main()
