"""Deterministic catalog candidates for explicitly requested ecoinvent downgrades."""

import re
import unicodedata
from collections import defaultdict
from dataclasses import dataclass, replace

from brightpath.background.catalogs import BiosphereIdentity, TechnosphereIdentity
from brightpath.core.context import BackgroundContext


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


MINIMUM_ECOINVENT_MIGRATION_RELEASE = "3.5"
_MINIMUM_ECOINVENT_ORDER = ecoinvent_release_order(MINIMUM_ECOINVENT_MIGRATION_RELEASE)


def ecoinvent_migration_range_error(source, target):
    """Reject a changing ecoinvent axis when either endpoint predates support."""
    for axis in ("technosphere", "biosphere"):
        a, b = getattr(source, axis), getattr(target, axis)
        if a == b or a.family != "ecoinvent" or b.family != "ecoinvent":
            continue
        versions = (ecoinvent_release_order(a.version), ecoinvent_release_order(b.version))
        if any(v is not None and v < _MINIMUM_ECOINVENT_ORDER for v in versions):
            return (
                f"ecoinvent {MINIMUM_ECOINVENT_MIGRATION_RELEASE} is the earliest supported conversion release. "
                f"The requested {axis} migration is {a.version} to {b.version}."
            )
    return None


# Exact supported release order, not the set of catalogs installed on this machine.
_V3_RELEASES = (
    MINIMUM_ECOINVENT_MIGRATION_RELEASE,
    "3.6",
    "3.7",
    "3.7.1",
    "3.8",
    "3.9",
    "3.9.1",
    "3.10",
    "3.10.1",
    "3.11",
    "3.12",
    "3.13",
)
_TECH_RELEASES = {
    "cutoff": _V3_RELEASES,
    "consequential": _V3_RELEASES,
    "apos": tuple(version for version in _V3_RELEASES if version != "3.9"),
    "en15804": _V3_RELEASES[_V3_RELEASES.index("3.8") :],
}


def previous_ecoinvent_release(version, system_model=None):
    """Return the next older exact release for a model, or for the shared biosphere."""
    releases = _V3_RELEASES if system_model is None else _TECH_RELEASES.get(system_model, ())
    if version not in releases or (index := releases.index(version)) == 0:
        return None
    return releases[index - 1]


def forced_downgrade_contexts(source, target):
    """Return the source followed by each adjacent, exact release context."""
    if problem := ecoinvent_migration_range_error(source, target) or forced_downgrade_context_error(source, target):
        raise ValueError(problem)

    def profiles(origin, destination, releases, label):
        if origin == destination:
            return ()
        if origin.version not in releases or destination.version not in releases:
            raise ValueError(
                f"No published {label} release sequence is known for {origin.version} to {destination.version}."
            )
        start, stop = releases.index(origin.version), releases.index(destination.version)
        return tuple(replace(origin, version=version) for version in reversed(releases[stop:start]))

    tech = profiles(
        source.technosphere,
        target.technosphere,
        _TECH_RELEASES.get(source.technosphere.system_model, ()),
        source.technosphere.system_model + " technosphere",
    )
    bio = profiles(source.biosphere, target.biosphere, _V3_RELEASES, "biosphere")
    route = [source]
    ti = bi = 0
    while ti < len(tech) or bi < len(bio):
        prior = route[-1]
        # Start together when both axes leave the same release. In particular,
        # an APOS archive for 3.9.1 still has 3.9.1 elementary flows even
        # though its next technosphere is 3.8, not 3.9.
        tech_order = ecoinvent_release_order(prior.technosphere.version) if ti < len(tech) else ()
        bio_order = ecoinvent_release_order(prior.biosphere.version) if bi < len(bio) else ()
        next_tech = tech[ti] if tech_order and tech_order >= bio_order else prior.technosphere
        next_bio = bio[bi] if bio_order and bio_order >= tech_order else prior.biosphere
        ti += next_tech != prior.technosphere
        bi += next_bio != prior.biosphere
        route.append(BackgroundContext(next_tech, next_bio))
    return tuple(route)


MARKET_PREFIXES = ("market for ", "market group for ")
# Transport renames in the ecoinvent 3.11 Change Report, activity and product tables.
_DIESEL_LORRY = re.compile(
    r"transport, freight, lorry, (3\.5-7\.5|7\.5-16|16-32|>32) metric ton, diesel, (EURO [1-6]|unregulated)"
)
_LORRY_AGGREGATION = re.compile(
    r"transport, freight, lorry, all sizes, EURO ([1-6]) to generic market for transport, freight, lorry, unspecified"
)
_REFRIGERATED_LORRY = re.compile(
    r"transport, freight, lorry with (?:refrigeration|ref\.) machine, (3\.5-7\.5|7\.5-16) ton, "
    r"diesel, EURO ([3-6]), (R134a refrigerant|CO2, liq\. ref\.), (cooling|freezing)"
)
_LEGACY_TRANSPORT_LABELS = {
    "transport, freight, train, fleet average": "transport, freight train",
    "transport, freight, train, diesel": "transport, freight train, diesel",
    "transport, freight, train, diesel, with particle filter": "transport, freight train, diesel, with particle filter",
    "transport, freight, train, electric": "transport, freight train, electricity",
    "transport, freight, train, steam": "transport, freight train, steam",
    "transport, passenger, train, fleet average": "transport, passenger train",
    "transport, passenger, train, electric high-speed": "transport, passenger train, high-speed",
    "transport, freight, tractor and trailer, diesel, agricultural": "transport, tractor and trailer, agricultural",
    "transport, passenger, bus, diesel, regular": "transport, regular bus",
    "transport, passenger, coach, diesel": "transport, passenger coach",
    "transport, passenger, tram, electric": "transport, tram",
    "transport, passenger, trolleybus, electric": "transport, trolleybus",
    "transport, freight, light commercial vehicle, fleet average": "transport, freight, light commercial vehicle",
    "transport, freight, light commercial vehicle, diesel, unregulated": (
        "transport, freight, light commercial vehicle, unregulated"
    ),
    "transport, freight, lorry, diesel, unspecified": "transport, freight, lorry, unspecified",
    "transport, passenger, bicycle, electric": "transport, passenger, electric bicycle",
    "transport, passenger, bicycle, electric, electricity from renewable energy products": (
        "transport, passenger, electric bicycle, electricity from renewable energy products"
    ),
    "transport, passenger, scooter, electric": "transport, passenger, electric scooter",
    "transport, passenger, motor scooter, fleet average": "transport, passenger, motor scooter",
    "transport, helicopter, kerosene": "transport, helicopter",
    "transport, helicopter, kerosene, LTO cycle": "transport, helicopter, LTO cycle",
    **{
        f"transport, freight, light commercial vehicle, EURO {standard}, fleet average": (
            f"transport, freight, light commercial vehicle, EURO{standard}"
        )
        for standard in (1, 2)
    },
    **{
        f"transport, passenger, aircraft, {distance} haul": f"transport, passenger aircraft, {distance} haul"
        for distance in ("very short", "short", "medium", "long")
    },
    **{
        f"transport, passenger, train, electric, {suffix}": f"transport, passenger train, {suffix}"
        for suffix in ("long-distance", "regional", "urban")
    },
    **{
        f"transport, freight, inland waterways, {vessel}, diesel": f"transport, freight, inland waterways, {vessel}"
        for vessel in ("barge", "barge tanker")
    },
    **{
        new.format(mode=mode): old.format(mode=mode)
        for mode in ("cooling", "freezing")
        for new, old in (
            (
                "transport, freight, inland waterways, barge with reefer, diesel, {mode}",
                "transport, freight, inland waterways, barge with reefer, {mode}",
            ),
            (
                "transport, freight, lorry with reefer, diesel, {mode}, fleet average",
                "transport, freight, lorry with reefer, {mode}",
            ),
            (
                "transport, freight, train with reefer, {mode}, fleet average",
                "transport, freight, train with reefer, {mode}",
            ),
            (
                "transport, freight, sea, container ship with reefer, heavy fuel oil, {mode}",
                "transport, freight, sea, container ship with reefer, {mode}",
            ),
        )
    },
    **{
        f"transport, freight, sea, {vessel}, heavy fuel oil": f"transport, freight, sea, {vessel}"
        for vessel in ("bulk carrier for dry goods", "container ship", "ferry", "tanker for petroleum")
    },
}
# Tables 79–80 of the 3.11 Change Report. Table 81 changed the fate of other
# scrap flows and is not a rename from disposal to recycling.
_METAL_WASTE_TYPES = (
    ("", ("aluminium", "copper", "steel", "tin sheet"), ("municipal incineration", "municipal incineration FAE")),
    ("", ("steel",), ("inert material landfill",)),
    ("", ("tin sheet",), ("sanitary landfill",)),
    ("bottom ash, MSWI, ", ("aluminium", "copper", "steel", "tin sheet"), ("slag compartment",)),
    ("bottom ash, MSWI[F], ", ("aluminium", "copper", "steel", "tin sheet"), ("slag compartment",)),
    ("bottom ash, MSWI-WWT-SLF, ", ("tin sheet",), ("slag compartment",)),
    ("leachate, SLF, ", ("tin sheet",), ("wastewater treatment",)),
    ("residues, MSWI, ", ("tin sheet",), ("residual material landfill",)),
    ("residues, MSWI[F], ", ("tin sheet",), ("residual material landfill",)),
    ("residues, MSWI-WWT-SLF, ", ("tin sheet",), ("residual material landfill",)),
    ("sewage sludge, 70% water, WWT-SLF, ", ("tin sheet",), ("municipal incineration",)),
    ("sewage sludge, 97% water, WWT-SLF, ", ("tin sheet",), ("landfarming",)),
)
_METAL_WASTE_PRODUCTS = {
    f"{prefix}waste {metal}": f"{prefix}scrap {metal}"
    for prefix, metals, _methods in _METAL_WASTE_TYPES
    for metal in metals
}
_METAL_WASTE_ACTIVITIES = {
    # Older aluminium markets distinguished waste for landfill and scrap for
    # incineration. The report renames the incinerators, not the generic market.
    **{
        f"market for {new}": f"market for {old}"
        for new, old in _METAL_WASTE_PRODUCTS.items()
        if new != "waste aluminium"
    },
    **{
        f"treatment of {prefix}waste {metal}, {method}": f"treatment of {prefix}scrap {metal}, {method}"
        for prefix, metals, methods in _METAL_WASTE_TYPES
        for metal in metals
        for method in methods
    },
}

# ecoinvent 3.9 split CN-SGCC into these six grids, excluding the separate CN-CSG.
_SGCC_SUBGRIDS = frozenset({"CN-CCG", "CN-ECGC", "CN-NCGC", "CN-NECG", "CN-NWG", "CN-SWG"})
_COUNTRY_GRIDS = {
    "BR": frozenset({"North-eastern grid", "Northern grid", "Southern grid", "South-eastern/Mid-western grid"}),
    "IN": frozenset({"Eastern grid", "North-eastern grid", "Northern grid", "Southern grid", "Western grid"}),
    "US": frozenset({"ASCC", "FRCC", "HICC", "MRO", "NPCC", "RFC", "SERC", "SPP", "TRE", "WECC"}),
    "CA": frozenset({"AB", "BC", "MB", "NB", "NF", "NL", "NS", "NT", "NU", "ON", "PE", "QC", "SK", "YK", "YT"}),
    "CN": frozenset({"CSG", "SGCC"}) | frozenset(region.removeprefix("CN-") for region in _SGCC_SUBGRIDS),
}


# ecoinvent 3.9 Change Report, Table 4. These are unit label changes, not general gas volume conversions.
_GAS_VOLUME_RELABELS = {
    "3ed5f377-344f-423a-b5ec-9a9a1162b944": (
        "Gas, mine, off-gas, process, coal mining",
        "Gas, mine, off-gas, process, coal mining",
    ),
    "7c337428-fb1b-45c7-bbb2-2ee4d29e17ba": ("Gas, natural", "Gas, natural, in ground"),
}
_ORE_ELEMENTS = frozenset(
    {
        "Antimony",
        "Arsenic",
        "Bromine",
        "Cadmium",
        "Chromium",
        "Cobalt",
        "Copper",
        "Gold",
        "Indium",
        "Iodine",
        "Iron",
        "Lead",
        "Magnesium",
        "Manganese",
        "Mercury",
        "Molybdenum",
        "Nickel",
        "Palladium",
        "Platinum",
        "Rhodium",
        "Silver",
        "Tin",
        "Tungsten",
        "Zinc",
        "Zirconium",
    }
)


def _legacy_resource_element(name, categories, unit):
    """Recognize an old ecoinvent resource label decorated with its concentration."""
    if unit != "kilogram" or categories not in {("natural resource", "in ground"), ("natural resource", "in water")}:
        return None
    element, comma, annotation = name.partition(", ")
    if not comma or element not in _ORE_ELEMENTS or "%" not in annotation:
        return None
    if categories[-1] == "in ground" and " in ore," in annotation and annotation.endswith(", in ground"):
        return element
    if categories[-1] == "in water" and re.fullmatch(r"\d+(?:\.\d+)?% in water", annotation):
        return element
    return None


def _broader_supplier_regions(location):
    """Return documented containing electricity regions before global proxies."""
    if location in _SGCC_SUBGRIDS:
        yield "CN-SGCC"
    country, _separator, region = location.partition("-")
    if region in _COUNTRY_GRIDS.get(country, ()):
        yield country
    yield "RoW"
    yield "GLO"


def _is_generic_market(name, product):
    return name in (f"market for {product}", f"market group for {product}")


def _is_truncated_market(name, product):
    if "(...)" not in name:
        return False
    for prefix in MARKET_PREFIXES:
        if name.startswith(prefix):
            short, marker, suffix = name.removeprefix(prefix).rpartition("(...)")
            return bool(
                marker and len(short) >= 35 and product.startswith(short) and re.fullmatch(r"(?:_\d+)?", suffix)
            )
    return False


def _is_ordinary_production(name, product):
    return (
        " production" in name
        and ", import from " not in name
        and not name.startswith(("treatment ", "waste ", "market ", "recycling "))
        and not product.startswith(("waste ", "scrap ", "used "))
    )


def _legacy_transport_label(label):
    prefix = next((prefix for prefix in MARKET_PREFIXES if label.startswith(prefix)), "")
    suffix = label.removeprefix(prefix)
    if match := _DIESEL_LORRY.fullmatch(suffix):
        size, emission_class = match.groups()
        return f"{prefix}transport, freight, lorry {size} metric ton, {emission_class.replace('EURO ', 'EURO')}"
    if match := _LORRY_AGGREGATION.fullmatch(suffix):
        return suffix.replace(f"EURO {match[1]}", f"EURO{match[1]}") if not prefix else label
    if match := _REFRIGERATED_LORRY.fullmatch(suffix):
        size, standard, refrigerant, mode = match.groups()
        if refrigerant == "CO2, liq. ref.":
            refrigerant = "carbon dioxide, liquid refrigerant"
        return f"{prefix}transport, freight, lorry with refrigeration machine, {size} ton, EURO{standard}, {refrigerant}, {mode}"
    return prefix + _LEGACY_TRANSPORT_LABELS.get(suffix, suffix)


_PASSENGER_CAR = re.compile(
    r"transport, passenger, car, (diesel|natural gas|petrol), (small|medium|large) size, (EURO [3-5])"
)
_CAR_FLEET = re.compile(r"transport, passenger, (car(?:, EURO [3-5]| with internal combustion engine)?), fleet average")
_SMALL_REFRIGERATED_LORRY = re.compile(
    r"transport, freight, small lorry with refrigeration machine, EURO ([3-6]), "
    r"(CO2|R134a) refrigerant, (cooling|freezing) to generic market"
)
_EXTRA_311_TRANSPORT_NAMES = {
    ("kilometer", "transport, passenger, car, electric"): "transport, passenger car, electric",
    (
        "kilometer",
        "transport, passenger, car, liquefied petroleum gas, medium size, EURO 5",
    ): "transport, passenger car, medium size, liquefied petroleum gas, EURO 5",
    (
        "ton kilometer",
        "transport, freight, sea, tanker for liquid goods other than petroleum and liquefied natural gas, HFO",
    ): "transport, freight, sea, tanker for liquid goods other than petroleum and liquefied natural gas",
    ("person kilometer", "transport, passenger, aircraft, unspecified"): "transport, passenger aircraft, unspecified",
    (
        "person kilometer",
        "transport, passenger, aircraft, all distances to generic market for transport, passenger, aircraft, unspecified",
    ): "transport, passenger aircraft, all distances to generic market for transport, passenger aircraft, unspecified",
    **{
        (
            "ton kilometer",
            f"transport, freight, sea, tanker for {cargo}, heavy fuel oil",
        ): f"transport, freight, sea, tanker for {cargo}"
        for cargo in ("liquefied natural gas", "liquid goods other than petroleum and liquefied natural gas")
    },
}


def _legacy_311_transport_gap_labels(name, product, unit):
    """Reverse narrowly scoped transport renames documented for ecoinvent 3.11."""
    if unit == "ton kilometer" and (match := _SMALL_REFRIGERATED_LORRY.fullmatch(name)):
        standard, refrigerant, mode = match.groups()
        prefix = "transport, freight, lorry with refrigeration machine"
        if product == f"{prefix}, diesel, {mode}, fleet average":
            return (
                f"transport, freight, small lorry with refrigeration machine, EURO{standard}, "
                f"{refrigerant} refrigerant, {mode} to generic market",
                f"{prefix}, {mode}",
            )

    def legacy(label):
        prefix = next((prefix for prefix in MARKET_PREFIXES if label.startswith(prefix)), "")
        suffix = label.removeprefix(prefix)
        if unit == "kilometer":
            if match := _PASSENGER_CAR.fullmatch(suffix):
                fuel, size, standard = match.groups()
                return f"{prefix}transport, passenger car, {size} size, {fuel}, {standard}"
            if match := _CAR_FLEET.fullmatch(suffix):
                return f"{prefix}transport, passenger {match[1]}"
        if unit == "ton kilometer" and suffix.startswith("transport, freight, lorry with refrigeration machine"):
            corrected = suffix.replace("refrigeration machine. ", "refrigeration machine, ").replace(",CO2,", ", CO2,")
            if _REFRIGERATED_LORRY.fullmatch(corrected):
                return prefix + _legacy_transport_label(corrected)
        if unit == "hour" and suffix == "transport, helicopter, kerosene":
            return prefix + "transport, helicopter"
        if unit == "unit" and suffix == "transport, helicopter, kerosene, LTO cycle":
            return prefix + "transport, helicopter, LTO cycle"
        return prefix + _EXTRA_311_TRANSPORT_NAMES.get((unit, suffix), suffix)

    older_name, older_product = legacy(name), legacy(product)
    if (
        name == product == "transport, passenger, car, liquefied petroleum gas, medium size, EURO 5"
        and unit == "kilometer"
    ):
        older_name = older_name.replace("liquefied petroleum gas,", "liquefied petroleum gas (LPG),")
    return older_name, older_product


def _supplier_label_key(identity):
    name, product, location, unit = identity
    return tuple(unicodedata.normalize("NFC", " ".join(label.split())) for label in (name, product)) + (location, unit)


@dataclass(frozen=True)
class DowngradeCandidate:
    identity: TechnosphereIdentity | BiosphereIdentity
    basis: str


class DowngradeCandidates:
    """Index one exact target catalog per axis, without mutating inventories."""

    def __init__(self, *, technosphere=None, biosphere=None):
        self.technosphere = technosphere
        self.biosphere = biosphere
        self._legacy_311_labels = False
        self._supplier_geographies = defaultdict(dict)
        self._supplier_by_label_format = defaultdict(list)
        self._markets = defaultdict(list)
        self._truncated_markets = defaultdict(list)
        self._supplier_by_activity_product = defaultdict(list)
        self._supplier_by_name_and_product_id = defaultdict(list)
        self._markets_by_product_id = defaultdict(list)
        self._truncated_markets_by_product_id = defaultdict(list)
        self._biosphere_by_uuid = defaultdict(list)
        self._biosphere_compartments = defaultdict(list)
        self._biosphere_elements = defaultdict(list)
        if technosphere is not None:
            version = ecoinvent_release_order(technosphere.profile.version)
            self._legacy_311_labels = (
                technosphere.profile.family == "ecoinvent" and version is not None and version < (3, 11)
            )
            for name, product, location, unit in sorted(technosphere.identities):
                identity = (name, product, location, unit)
                self._supplier_geographies[name, product, unit][location] = identity
                self._supplier_by_label_format[_supplier_label_key(identity)].append(identity)
                is_market = _is_generic_market(name, product)
                is_truncated_market = not is_market and _is_truncated_market(name, product)
                if is_market:
                    self._markets[product, unit, location].append(identity)
                elif is_truncated_market:
                    self._truncated_markets[product, unit, location].append(identity)
                reference = technosphere.references.get(identity)
                if reference:
                    activity_id, product_id = reference
                    self._supplier_by_activity_product[activity_id, product_id, location, unit].append(identity)
                    self._supplier_by_name_and_product_id[name, product_id, location, unit].append(identity)
                    if is_market:
                        self._markets_by_product_id[product_id, unit, location].append(identity)
                    elif is_truncated_market:
                        self._truncated_markets_by_product_id[product_id, unit, location].append(identity)
        if biosphere is not None:
            release = ecoinvent_release_order(biosphere.profile.version)
            legacy = biosphere.profile.family == "ecoinvent" and release is not None and release < (3, 6)
            for identity in sorted(biosphere.identities):
                name, categories, unit = identity
                if legacy:
                    element = _legacy_resource_element(name, categories, unit)
                    if element:
                        self._biosphere_elements[element, categories, unit].append(identity)
                self._biosphere_compartments[" ".join(name.split()), unit].append(identity)
            for identity, identifier in sorted(biosphere.references.items()):
                self._biosphere_by_uuid[identifier].append(identity)

    def supplier(self, identity, *, source_reference=None):
        """Keep the supplier or select a catalog-backed proxy without changing the product or unit."""
        if self.technosphere is None:
            return None
        if identity in self.technosphere.identities:
            return DowngradeCandidate(identity, "exact_identity")
        name, product, original_location, unit = identity
        if source_reference:
            match = self._supplier_by_reference(identity, source_reference)
            if match:
                return match
        formatting = self._supplier_by_label_format.get(_supplier_label_key(identity), ())
        if len(formatting) == 1:
            reference = self.technosphere.references.get(formatting[0])
            if not reference or not source_reference or source_reference[1] == reference[1]:
                return DowngradeCandidate(formatting[0], "same_supplier_label_format")
        if self._legacy_311_labels:
            if candidate := self._documented_311_supplier_rename(identity):
                return candidate
        alternatives = self._supplier_geographies.get((name, product, unit), {})
        for location in _broader_supplier_regions(original_location):
            if location in alternatives:
                basis = (
                    "same_activity_broader_geography"
                    if location in {"RoW", "GLO"}
                    else "same_activity_containing_electricity_region"
                )
                return DowngradeCandidate(alternatives[location], basis)
        is_market = _is_generic_market(name, product) or _is_truncated_market(name, product)
        if is_market or _is_ordinary_production(name, product):
            for location in dict.fromkeys((original_location, *_broader_supplier_regions(original_location))):
                matches = self._markets.get((product, unit, location), ())
                if len(matches) == 1:
                    basis = "same_product_generic_market" if is_market else "production_replaced_by_product_market"
                    return DowngradeCandidate(matches[0], basis)
                if not matches:
                    truncated = self._truncated_markets.get((product, unit, location), ())
                    if len(truncated) == 1:
                        return DowngradeCandidate(truncated[0], "same_product_legacy_truncated_market")
        if self._legacy_311_labels:
            return self._documented_311_supplier_rename(identity, extra_transport=True)
        return None

    def _documented_311_supplier_rename(self, identity, *, extra_transport=False):
        name, product, original_location, unit = identity
        if extra_transport:
            old_name, old_product = _legacy_311_transport_gap_labels(name, product, unit)
            basis = "documented_transport_rename"
        elif unit in {"ton kilometer", "person kilometer", "kilometer"}:
            old_name, old_product = map(_legacy_transport_label, (name, product))
            basis = "documented_transport_rename"
        elif unit in {"kilogram", "cubic meter"} and name in _METAL_WASTE_ACTIVITIES:
            old_name = _METAL_WASTE_ACTIVITIES[name]
            old_product = _METAL_WASTE_PRODUCTS.get(product, product)
            basis = "documented_metal_waste_rename"
        else:
            return None
        if (old_name, old_product) == (name, product):
            return None
        for location in dict.fromkeys((original_location, "RoW", "GLO")):
            target = (old_name, old_product, location, unit)
            if target in self.technosphere.identities:
                method = basis if location == original_location else f"{basis}_broader_geography"
                return DowngradeCandidate(target, method)
            if basis == "documented_transport_rename" and old_name == f"market for {old_product}":
                matches = [
                    candidate
                    for candidate in self._truncated_markets.get((old_product, unit, location), ())
                    if candidate[0].startswith("market for ")
                ]
                if len(matches) == 1:
                    method = basis if location == original_location else f"{basis}_broader_geography"
                    return DowngradeCandidate(matches[0], method)
        return None

    def _supplier_by_reference(self, identity, source_reference):
        name, product, location, unit = identity
        activity_id, product_id = source_reference
        matches = self._supplier_by_activity_product.get((activity_id, product_id, location, unit), ())
        if len(matches) == 1:
            return DowngradeCandidate(matches[0], "same_activity_and_product_uuid")
        regions = tuple(dict.fromkeys((location, *_broader_supplier_regions(location))))
        for region in regions:
            matches = self._supplier_by_name_and_product_id.get((name, product_id, region, unit), ())
            if len(matches) == 1:
                return DowngradeCandidate(matches[0], "same_activity_name_product_uuid")
        if (
            _is_generic_market(name, product)
            or _is_truncated_market(name, product)
            or _is_ordinary_production(name, product)
        ):
            for region in regions:
                matches = self._markets_by_product_id.get((product_id, unit, region), ())
                if len(matches) == 1:
                    return DowngradeCandidate(matches[0], "same_product_uuid_generic_market")
                if not matches:
                    truncated = self._truncated_markets_by_product_id.get((product_id, unit, region), ())
                    if len(truncated) == 1:
                        return DowngradeCandidate(truncated[0], "same_product_uuid_legacy_truncated_market")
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
        gas_labels = _GAS_VOLUME_RELABELS.get(source_uuid)
        if gas_labels and self.biosphere.profile.family == "ecoinvent":
            older_version = ecoinvent_release_order(self.biosphere.profile.version)
            newer_name, older_name = gas_labels
            if (
                older_version is not None
                and older_version < (3, 9)
                and (name, categories, unit) == (newer_name, ("natural resource", "in ground"), "standard cubic meter")
            ):
                older_key = (older_name, categories, "cubic meter")
                if self.biosphere.references.get(older_key) == source_uuid:
                    return DowngradeCandidate(older_key, "documented_gas_unit_label")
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
        # The reported kilograms refer to the named element, not to the mass of ore or water.
        resources = self._biosphere_elements.get(identity, ())
        if len(resources) == 1:
            return DowngradeCandidate(resources[0], "same_element_legacy_concentration")
        return None
