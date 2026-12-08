"""Deterministic catalog candidates for explicitly requested ecoinvent downgrades."""

from collections import defaultdict
from dataclasses import dataclass

from brightpath.background.catalogs import BiosphereIdentity, TechnosphereIdentity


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
        self._biosphere_by_uuid = defaultdict(list)
        if technosphere is not None:
            for name, product, location, unit in sorted(technosphere.identities):
                self._supplier_geographies[name, product, unit][location] = (name, product, location, unit)
        if biosphere is not None:
            for identity, identifier in sorted(biosphere.references.items()):
                self._biosphere_by_uuid[identifier].append(identity)

    def supplier(self, identity):
        """Keep the supplier or select the same activity, product and unit in RoW or GLO."""
        if self.technosphere is None:
            return None
        if identity in self.technosphere.identities:
            return DowngradeCandidate(identity, "exact_identity")
        name, product, _location, unit = identity
        alternatives = self._supplier_geographies.get((name, product, unit), {})
        for location in ("RoW", "GLO"):
            if location in alternatives:
                return DowngradeCandidate(alternatives[location], "same_activity_broader_geography")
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
