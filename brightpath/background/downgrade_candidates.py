"""Deterministic catalog candidates for explicitly requested ecoinvent downgrades."""

from collections import defaultdict
from dataclasses import dataclass
from itertools import zip_longest

from brightpath.background.catalogs import BiosphereIdentity, TechnosphereIdentity


def forced_downgrade_context_error(source, target):
    """Return a scope error when force would change a family, model or upgrade an axis."""
    if source.technosphere.system_model != target.technosphere.system_model:
        return "Forced downgrades cannot change the declared system model."
    for axis in ("technosphere", "biosphere"):
        origin, destination = getattr(source, axis), getattr(target, axis)
        if origin.family != "ecoinvent" or destination.family != "ecoinvent":
            return "Forced downgrades work only between ecoinvent backgrounds."
        if origin == destination:
            continue
        original_parts, target_parts = origin.version.split("."), destination.version.split(".")
        if not all(part.isascii() and part.isdecimal() for part in (*original_parts, *target_parts)):
            return "Forced downgrades require numeric ecoinvent release versions."
        comparison = next(
            ((a, b) for a, b in zip_longest(map(int, original_parts), map(int, target_parts), fillvalue=0) if a != b),
            (0, 0),
        )
        if comparison[0] <= comparison[1]:
            return f"Forced downgrades require an older {axis} target."
    return None


@dataclass(frozen=True)
class DowngradeCandidate:
    identity: TechnosphereIdentity | BiosphereIdentity
    basis: str


class DowngradeCandidates:
    """Index one exact target catalog per axis, without mutating inventories."""

    def __init__(self, *, technosphere=None, biosphere=None):
        self.technosphere = technosphere
        self.biosphere = biosphere
        self._supplier_geographies = defaultdict(dict)
        self._markets = defaultdict(list)
        self._biosphere_by_uuid = defaultdict(list)
        if technosphere is not None:
            for name, product, location, unit in sorted(technosphere.identities):
                identity = (name, product, location, unit)
                self._supplier_geographies[name, product, unit][location] = identity
                if name in (f"market for {product}", f"market group for {product}"):
                    self._markets[product, unit, location].append(identity)
        if biosphere is not None:
            for identity, identifier in sorted(biosphere.references.items()):
                self._biosphere_by_uuid[identifier].append(identity)

    def supplier(self, identity):
        """Keep the supplier or select the same activity, product and unit in RoW or GLO."""
        if self.technosphere is None:
            return None
        if identity in self.technosphere.identities:
            return DowngradeCandidate(identity, "exact_identity")
        name, product, original_location, unit = identity
        alternatives = self._supplier_geographies.get((name, product, unit), {})
        for location in ("RoW", "GLO"):
            if location in alternatives:
                return DowngradeCandidate(alternatives[location], "same_activity_broader_geography")
        if name in (f"market for {product}", f"market group for {product}"):
            for location in dict.fromkeys((original_location, "RoW", "GLO")):
                matches = self._markets.get((product, unit, location), ())
                if len(matches) == 1:
                    return DowngradeCandidate(matches[0], "same_product_generic_market")
        elif (
            " production" in name
            and ", import from " not in name
            and not name.startswith(("treatment ", "waste ", "market ", "recycling "))
            and not product.startswith(("waste ", "scrap ", "used "))
        ):
            for location in dict.fromkeys((original_location, "RoW", "GLO")):
                matches = self._markets.get((product, unit, location), ())
                if len(matches) == 1:
                    return DowngradeCandidate(matches[0], "production_replaced_by_product_market")
        return None

    def flow(self, identity, *, source_uuid=None):
        """Keep the flow or find the same substance, unit and receiving compartment."""
        if self.biosphere is None:
            return None
        if identity in self.biosphere.identities:
            return DowngradeCandidate(identity, "exact_identity")
        name, categories, unit = identity
        matches = [k for k in self._biosphere_by_uuid.get(source_uuid, ()) if k[1:] == (categories, unit)]
        if len(matches) == 1:
            return DowngradeCandidate(matches[0], "same_uuid_compartment_unit")
        for depth in range(len(categories) - 1, 0, -1):
            parent = (name, categories[:depth], unit)
            if parent in self.biosphere.identities:
                return DowngradeCandidate(parent, "same_name_parent_compartment")
        return None
