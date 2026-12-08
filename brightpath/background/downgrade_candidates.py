"""Deterministic catalog candidates for explicitly requested ecoinvent downgrades."""

from collections import defaultdict
from dataclasses import dataclass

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
        origin_key = ecoinvent_release_order(origin.version)
        target_key = ecoinvent_release_order(destination.version)
        if origin_key is None or target_key is None:
            return "Forced downgrades require numeric ecoinvent release versions."
        if origin_key <= target_key:
            return f"Forced downgrades require an older {axis} target."
    return None


def ecoinvent_release_order(version):
    """Order numeric releases without treating historical 3.01 as version 3.1."""
    if version == "3.01":
        return (3, 0, 1)
    parts = version.split(".")
    if not all(part.isascii() and part.isdecimal() for part in parts):
        return None
    order = list(map(int, parts))
    while len(order) > 1 and not order[-1]:
        order.pop()
    return tuple(order)


def _is_generic_market(name, product):
    return name in (f"market for {product}", f"market group for {product}")


def _is_ordinary_production(name, product):
    return (
        " production" in name
        and ", import from " not in name
        and not name.startswith(("treatment ", "waste ", "market ", "recycling "))
        and not product.startswith(("waste ", "scrap ", "used "))
    )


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
        self._supplier_by_activity_product = defaultdict(list)
        self._supplier_by_product = defaultdict(list)
        self._biosphere_by_uuid = defaultdict(list)
        self._biosphere_compartments = defaultdict(list)
        if technosphere is not None:
            for name, product, location, unit in sorted(technosphere.identities):
                identity = (name, product, location, unit)
                self._supplier_geographies[name, product, unit][location] = identity
                if _is_generic_market(name, product):
                    self._markets[product, unit, location].append(identity)
                reference = technosphere.references.get(identity)
                if reference:
                    activity_id, product_id = reference
                    self._supplier_by_activity_product[activity_id, product_id, location, unit].append(identity)
                    self._supplier_by_product[product_id, unit].append(identity)
        if biosphere is not None:
            for identity in sorted(biosphere.identities):
                name, _categories, unit = identity
                self._biosphere_compartments[" ".join(name.split()), unit].append(identity)
            for identity, identifier in sorted(biosphere.references.items()):
                self._biosphere_by_uuid[identifier].append(identity)

    def supplier(self, identity, *, source_reference=None):
        """Keep the supplier or select the same activity, product and unit in RoW or GLO."""
        if self.technosphere is None:
            return None
        if identity in self.technosphere.identities:
            return DowngradeCandidate(identity, "exact_identity")
        name, product, original_location, unit = identity
        if source_reference:
            match = self._supplier_by_reference(identity, source_reference)
            if match:
                return match
        alternatives = self._supplier_geographies.get((name, product, unit), {})
        for location in ("RoW", "GLO"):
            if location in alternatives:
                return DowngradeCandidate(alternatives[location], "same_activity_broader_geography")
        if _is_generic_market(name, product):
            for location in dict.fromkeys((original_location, "RoW", "GLO")):
                matches = self._markets.get((product, unit, location), ())
                if len(matches) == 1:
                    return DowngradeCandidate(matches[0], "same_product_generic_market")
        elif _is_ordinary_production(name, product):
            for location in dict.fromkeys((original_location, "RoW", "GLO")):
                matches = self._markets.get((product, unit, location), ())
                if len(matches) == 1:
                    return DowngradeCandidate(matches[0], "production_replaced_by_product_market")
        return None

    def _supplier_by_reference(self, identity, source_reference):
        name, product, location, unit = identity
        activity_id, product_id = source_reference
        matches = self._supplier_by_activity_product.get((activity_id, product_id, location, unit), ())
        if len(matches) == 1:
            return DowngradeCandidate(matches[0], "same_activity_and_product_uuid")
        alternatives = self._supplier_by_product.get((product_id, unit), ())
        for region in dict.fromkeys((location, "RoW", "GLO")):
            matches = [k for k in alternatives if k[0] == name and k[2] == region]
            if len(matches) == 1:
                return DowngradeCandidate(matches[0], "same_activity_name_product_uuid")
        if _is_generic_market(name, product) or _is_ordinary_production(name, product):
            for region in dict.fromkeys((location, "RoW", "GLO")):
                matches = [k for k in alternatives if k[2] == region and _is_generic_market(k[0], k[1])]
                if len(matches) == 1:
                    return DowngradeCandidate(matches[0], "same_product_uuid_generic_market")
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
        same_substance = self._biosphere_compartments.get((" ".join(name.split()), unit), ())
        matches = [k for k in same_substance if k[1] == categories]
        if len(matches) == 1:
            return DowngradeCandidate(matches[0], "same_name_spacing_compartment")
        if categories and categories[0] in {"air", "water", "soil"}:
            descendants = [
                k for k in same_substance if len(k[1]) > len(categories) and k[1][: len(categories)] == categories
            ]
            if len(descendants) == 1 and not any(
                "long-term" in part.lower() for part in descendants[0][1][len(categories) :]
            ):
                return DowngradeCandidate(descendants[0], "same_name_unique_child_compartment")
        return None
