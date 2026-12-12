from __future__ import annotations

import ast
import base64
import csv
import datetime
import hashlib
import json
import logging
import math
import re
import tempfile
import unicodedata
from copy import deepcopy
from dataclasses import dataclass, field
from numbers import Real
from pathlib import Path

import bw2io
from bw2io.compatibility import SIMAPRO_BIOSPHERE
from bw2io.extractors.simapro_csv import SimaProCSVExtractor, to_number
from bw2io.strategies.simapro import normalize_simapro_formulae

from brightpath.background.catalogs import (
    CatalogIntegrityError,
    CatalogNotFoundError,
    CatalogProvider,
    PackageCatalogProvider,
    catalog_provider_from_environment,
)
from brightpath.core.context import (
    BackgroundContext,
    BiosphereProfile,
    FormatProfile,
    InventoryContext,
)
from brightpath.exceptions import SimaProSerializationError
from brightpath.formats.simapro_sodium_identity import SodiumIdentityGuard
from brightpath.formats.simapro_water_ions import WaterIonIdentityGuard
from brightpath.models import (
    BackgroundProfile,
    InventoryDocument,
    InventoryFormat,
    Issue,
    default_biosphere_profile,
)
from brightpath.profiles import (
    format_simapro_technosphere_name,
    parse_simapro_technosphere_name,
)
from brightpath.profiles.biosphere_categories import (
    is_native_uvek_biosphere,
    restore_native_categories,
    wire_categories,
)
from brightpath.profiles.simapro_biosphere import (
    resolve_ecoinvent_flow_name,
    restore_final_waste_flow,
    validate_ecoinvent_flow,
)
from brightpath.profiles.simapro_categories import (
    SimaProCategoryMode,
    coerce_simapro_category_mode,
    resolve_simapro_category,
    split_simapro_category,
)
from brightpath.profiles.simapro_category_types import resolve_category_type
from brightpath.profiles.simapro_waste import resolve_classified_waste
from brightpath.units import normalize_unit
from brightpath.utils import (
    ALLOWED_BIOSPHERE_CATEGORIES,
    check_simapro_inventory,
    collect_unused_exchanges,
    convert_sd_to_sd2,
    escape_spreadsheet_formula,
    find_production_exchange,
    flag_exchanges,
    get_simapro_biosphere,
    get_simapro_fields_list,
    get_simapro_headers,
    get_simapro_subcompartments,
    get_simapro_units,
    inspect_brightway_inventory,
    is_a_waste_treatment,
    is_activity_waste_treatment,
    is_blacklisted,
    load_biosphere_correspondence,
    load_simapro_brightway_biosphere_mapping,
)

from .simapro_biosphere_identity import SUPPORTED_VERSIONS, NativeBiosphereNames

logger = logging.getLogger(__name__)
_INVENTORY_PATH_PATTERN = re.compile(r"^(?P<path>activity\[\d+\](?:\.exchanges\[\d+\])?):")
_DETECTED_SYSTEM_MODELS_KEY = "simapro detected system models"
_SIMAPRO_NUMBER_FORMAT = ".15g"
_SIMAPRO_PROCESS_IDENTIFIER_PATTERN = re.compile(r"^.{8}[0-9]{15}$")
_SIMAPRO_GENERATED_IDENTIFIER_PREFIX = "BRTPATH0"
# Desktop 9.5 rejects identifiers whose first ten numeric digits overflow a
# signed 32-bit integer. This boundary separates every accepted/rejected ID
# before the supplied import log's 999-error cap; see the reference evidence.
_SIMAPRO_IDENTIFIER_INTEGER_MAX = 2**31 - 1
_SIMAPRO_CATEGORY_PATH_LIMIT = 255
_SIMAPRO_CATEGORY_COMPONENT_LIMIT = 60
_SIMAPRO_SYSTEM_DESCRIPTION_NAME_LIMIT = 50
_ACTIVITY_IDENTITY_FIELDS = ("name", "reference product", "location", "unit")
_ACTIVITY_METADATA_LIMIT = 65536
_LATIN1_TEXT_REPLACEMENTS = str.maketrans(
    {
        "\u00a0": " ",
        "\u2002": " ",
        "\u2003": " ",
        "\u2004": " ",
        "\u2005": " ",
        "\u2006": " ",
        "\u2007": " ",
        "\u2008": " ",
        "\u2009": " ",
        "\u200a": " ",
        "\u202f": " ",
        "\u200b": "",
        "\u200c": "",
        "\u200d": "",
        "\ufeff": "",
        "\u2010": "-",
        "\u2011": "-",
        "\u2012": "-",
        "\u2013": "-",
        "\u2014": "-",
        "\u2015": "-",
        "\u2212": "-",
        "\u2018": "'",
        "\u2019": "'",
        "\u201a": "'",
        "\u201b": "'",
        "\u201c": '"',
        "\u201d": '"',
        "\u201e": '"',
        "\u201f": '"',
        "\u2026": "...",
        "\u2022": "*",
        "\u2043": "-",
        "\u2190": "<-",
        "\u2192": "->",
        "\u2194": "<->",
        "\u2264": "<=",
        "\u2265": ">=",
        "\u03bc": "µ",
    }
)


class _Formula(str):
    pass


def _retain_wire_expression(exchange, line, amount_index, settings, *, unit_index=None):
    """Keep an explicit native arithmetic expression after numeric evaluation.

    bw2io evaluates constant expressions while detecting numeric cells. That
    evaluation is valid, but losing the expression is not necessary. Ordinary
    numeric and percentage literals remain ordinary values.
    """
    if exchange.get("formula") or not isinstance(exchange.get("amount"), Real):
        return exchange
    if unit_index is not None and exchange.get("unit") == line[amount_index]:
        amount_index = unit_index  # bw2io accepts swapped unit/value columns.
    value = str(line[amount_index])
    numeric = value.strip().removesuffix("%").replace(",", ".")
    try:
        float(numeric)
    except ValueError:
        exchange["formula"] = normalize_simapro_formulae(value, settings)
    return exchange


class _ExpressionPreservingSimaProExtractor(SimaProCSVExtractor):
    """Read native doubled normal SD and preserve native value-cell expressions."""

    @classmethod
    def create_distribution(cls, amount, kind, field1, field2, field3):
        result = super().create_distribution(amount, kind, field1, field2, field3)
        if kind == "Normal":
            # SimaPro CSV stores 2*SD, not variance. The upstream bw2io
            # extractor takes sqrt(field1); correct only this local boundary.
            result["scale"] = 0.5 * to_number(field1)
        return result

    @classmethod
    def parse_biosphere_flow(cls, line, category, pm):
        result = super().parse_biosphere_flow(line, category, pm)
        return _retain_wire_expression(result, line, 3, pm, unit_index=2)

    @classmethod
    def parse_input_line(cls, line, category, pm):
        result = super().parse_input_line(line, category, pm)
        return _retain_wire_expression(result, line, 2, pm, unit_index=1)

    @classmethod
    def parse_final_waste_flow(cls, line, pm):
        result = super().parse_final_waste_flow(line, pm)
        return _retain_wire_expression(result, line, 3, pm, unit_index=2)

    @classmethod
    def parse_reference_product(cls, line, pm):
        result = super().parse_reference_product(line, pm)
        return _retain_wire_expression(result, line, 2, pm, unit_index=1)

    @classmethod
    def parse_waste_treatment(cls, line, pm):
        result = super().parse_waste_treatment(line, pm)
        return _retain_wire_expression(result, line, 2, pm)


def _parameter_comment(parameter):
    payload = json.dumps(parameter, ensure_ascii=True, allow_nan=False, separators=(",", ":"))
    encoded = base64.b64encode(payload.encode("utf-8")).decode("ascii")
    return f"{parameter.get('comment') or ''} [BrightPath parameter v1:{encoded}]".strip()


def _restore_parameter_metadata(parameter):
    comment = parameter.get("comment") or ""
    match = re.search(r" \[BrightPath parameter v1:([A-Za-z0-9+/=]+)\]$", " " + comment)
    if not match or len(match[1]) > 65536:
        return
    try:
        metadata = json.loads(base64.b64decode(match[1], validate=True))
    except (ValueError, UnicodeError):
        return
    if (
        not isinstance(metadata, dict)
        or str(metadata.get("name", "")).casefold() != str(parameter.get("name", "")).casefold()
    ):
        return
    native = deepcopy(parameter)
    for key in ("name", "formula", "amount", "uncertainty type", "loc", "scale", "shape", "minimum", "maximum"):
        if key in native and key in metadata:
            metadata[key] = native[key]
    metadata["comment"] = comment[: max(0, match.start() - 1)].rstrip()
    if not metadata["comment"]:
        metadata.pop("comment")
    parameter.clear()
    parameter.update(metadata)


def _exchange_amount(exchange, amount):
    if not exchange.get("formula"):
        return _format_simapro_number(amount)
    if amount != exchange["amount"]:
        if amount != -exchange["amount"]:
            raise SimaProSerializationError("Cannot preserve a formula through an unknown amount transformation.")
        return _Formula(f"-({exchange['formula']})")
    return _Formula(str(exchange["formula"]))


def _validate_activity_identity(identity):
    if (
        not isinstance(identity, dict)
        or set(identity) != set(_ACTIVITY_IDENTITY_FIELDS)
        or any(not isinstance(value, str) or not value.strip() or len(value) > 4096 for value in identity.values())
    ):
        raise ValueError("Invalid BrightPath activity identity metadata.")


def _uvek_foreground_link_name(identity):
    """Bind an export-only label to all four original foreground identity fields."""

    payload = json.dumps(identity, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]
    return f"{identity['name']} [BrightPath fg {digest}]/{identity['location']} U"


def _ecoinvent_case_foreground_link_name(identity, profile):
    """Distinct native product label bound to the full exact foreground identity."""
    _validate_activity_identity(identity)
    payload = json.dumps(identity, ensure_ascii=True, sort_keys=True, separators=(",", ":"))
    digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]
    return format_simapro_technosphere_name(
        name=identity["name"],
        reference_product=f"{identity['reference product']} [BrightPath fg {digest}]",
        location=identity["location"],
        unit=identity["unit"],
        profile=profile,
    )


def _restore_activity_identity(dataset, profile):
    comment = dataset.get("comment") or ""
    if "[BrightPath activity " not in comment:
        return False
    match = re.search(r"(?:^| )\[BrightPath activity v1:([A-Za-z0-9+/=]+)\]$", comment)
    if not match or len(match[1]) > _ACTIVITY_METADATA_LIMIT:
        raise ValueError("Invalid or oversized BrightPath activity identity metadata.")
    try:
        identity = json.loads(base64.b64decode(match[1], validate=True))
    except (ValueError, UnicodeError, RecursionError) as error:
        raise ValueError("Invalid BrightPath activity identity metadata.") from error
    _validate_activity_identity(identity)
    link_name = format_simapro_technosphere_name(
        name=identity["name"],
        reference_product=identity["reference product"],
        location=identity["location"],
        unit=identity["unit"],
        profile=profile,
    )
    allowed_names = {_latin1_safe_cell(link_name).strip()}
    if profile.normalized().family == "uvek":
        allowed_names.add(_latin1_safe_cell(_uvek_foreground_link_name(identity)).strip())
    elif profile.normalized().family == "ecoinvent":
        allowed_names.add(_latin1_safe_cell(_ecoinvent_case_foreground_link_name(identity, profile)).strip())
    if str(dataset["simapro name"]).strip() not in allowed_names or normalize_unit(identity["unit"]) != normalize_unit(
        dataset["unit"]
    ):
        raise ValueError("BrightPath activity identity metadata conflicts with the native SimaPro product row.")
    dataset.update({key: identity[key] for key in ("name", "reference product", "location")})
    dataset["comment"] = comment[: match.start()].rstrip()
    return True


def _restore_local_activity_links(data, restored):
    local = {}
    for dataset in data:
        key = (dataset["simapro name"], normalize_unit(dataset["unit"]))
        if key in local:
            raise ValueError("Ambiguous foreground SimaPro product name and unit.")
        local[key] = dataset
    for dataset in data:
        for exchange in dataset.get("exchanges", []):
            if exchange.get("type") != "technosphere":
                continue
            key = (exchange["simapro name"], normalize_unit(exchange["unit"]))
            supplier = local.get(key)
            if supplier is not None and id(supplier) in restored:
                for identity_field in ("name", "reference product", "location"):
                    exchange[identity_field] = supplier[identity_field]
                exchange["product"] = supplier["reference product"]


def _dataset_link_name(dataset):
    production = next(
        (e for e in dataset.get("exchanges", []) if isinstance(e, dict) and e.get("type") == "production"), {}
    )
    return (
        dataset.get("simapro name")
        or production.get("simapro name")
        or production.get("name")
        or dataset.get("name")
        or dataset.get("simapro metadata", {}).get("Process name", "")
    )


def _annotated_foreground_identities(data, profile):
    """Resolve verified local products before consulting a native background index."""
    local = {}
    for dataset in data:
        candidate = {
            "simapro name": _dataset_link_name(dataset),
            "unit": dataset.get("unit", ""),
            "comment": dataset.get("simapro metadata", {}).get("Comment") or dataset.get("comment", ""),
        }
        if not _restore_activity_identity(candidate, profile):
            continue
        key = (candidate["simapro name"], normalize_unit(candidate["unit"]))
        if key in local:
            raise ValueError("Ambiguous foreground SimaPro product name and unit.")
        local[key] = tuple(candidate[field] for field in ("name", "reference product", "location"))
    return local


@dataclass
class SimaProRenderResult:
    """In-memory SimaPro rows and any format-specific rendering issues."""

    rows: list[list]
    issues: list[Issue] = field(default_factory=list)

    @property
    def has_errors(self) -> bool:
        """Whether rendering produced at least one error issue."""

        return any(issue.severity == "error" for issue in self.issues)


_WIRE_WATER_FORMULA = "_brightpath_wire_water_formula"
_NATIVE_BIOSPHERE_WIRE = "_brightpath_native_biosphere_wire"


def _mark_wire_water_formulas(data):
    """Remember the wire unit before bw2io's numeric water migration."""
    for dataset in data:
        for exchange in dataset.get("exchanges", []):
            if (
                str(exchange.get("name", "")).casefold() == "water"
                and exchange.get("type") == "biosphere"
                and exchange.get("formula")
                and normalize_unit(exchange.get("unit", "")) == "kilogram"
            ):
                exchange[_WIRE_WATER_FORMULA] = str(exchange["formula"])


def _restore_water_formula_units(data):
    """Keep expressions on the same volume basis as bw2io's converted amount."""
    for dataset in data:
        for exchange in dataset.get("exchanges", []):
            wire_formula = exchange.pop(_WIRE_WATER_FORMULA, None)
            if wire_formula is None or normalize_unit(exchange.get("unit", "")) != "cubic meter":
                continue
            scaled_formula = f"({wire_formula}) * 0.001"
            if exchange.get("formula") not in {wire_formula, scaled_formula}:
                raise ValueError("Cannot verify the formula after the SimaPro water unit conversion.")
            # Undo the exact wrapper emitted by our writer, preserving the source
            # expression. Otherwise retain the full wire expression and its units.
            match = re.fullmatch(r"\((.*)\) \* 1000", wire_formula, flags=re.DOTALL)
            if match:
                try:
                    ast.parse(match[1], mode="eval")
                except (SyntaxError, ValueError, RecursionError):
                    match = None
            exchange["formula"] = match[1] if match else scaled_formula


def load_simapro_csv(
    path: str | Path,
    *,
    background_profile: BackgroundProfile | None = None,
    biosphere_profile: BiosphereProfile | None = None,
    context: InventoryContext | None = None,
    database_name: str | None = None,
    catalog_provider: CatalogProvider | None = None,
    decode_native_uncertainty: bool = True,
) -> InventoryDocument:
    """Load and normalize a SimaPro CSV export into canonical inventory data.

    ``catalog_provider`` must supply the exact declared biosphere profile. This
    keeps SimaPro name normalization tied to the inventory context instead of
    applying a fixed ecoinvent release to every file. Available exact
    technosphere identities also restore casing lost by display-name parsing.
    Recognized native uncertainty parameter graphs are decoded after ordinary
    identity, sign and unit normalization. Set ``decode_native_uncertainty`` to
    false to inspect the literal imported parameter graph instead.
    """

    source = Path(path).expanduser()
    if not source.is_file():
        raise FileNotFoundError(f"SimaPro CSV file not found: {source}")
    if source.suffix.lower() != ".csv":
        raise ValueError("SimaPro inventories must use a .csv filename.")

    if context is not None:
        if context.format.format_id != InventoryFormat.SIMAPRO_CSV.value:
            raise ValueError("Explicit context format must be simapro_csv.")
        profile = BackgroundProfile.from_technosphere_profile(context.background.technosphere)
        if background_profile is not None and background_profile.normalized() != profile:
            raise ValueError("background_profile conflicts with context.technosphere.")
        if biosphere_profile is not None and biosphere_profile != context.background.biosphere:
            raise ValueError("biosphere_profile conflicts with context.biosphere.")
    else:
        if background_profile is None:
            raise TypeError("background_profile or context must be provided.")
        profile = background_profile.normalized()
        technosphere = profile.to_technosphere_profile()
        context = InventoryContext(
            format=FormatProfile(InventoryFormat.SIMAPRO_CSV.value, encoding="latin-1"),
            background=BackgroundContext(
                technosphere=technosphere,
                biosphere=biosphere_profile or default_biosphere_profile(technosphere),
            ),
        )
    name = database_name or source.stem
    with tempfile.TemporaryDirectory(prefix="brightpath_") as directory:
        cleaned_path = Path(directory) / f"{source.stem}_cleaned.csv"
        cleaned = check_simapro_inventory(source, output_path=cleaned_path)
        global_parameter_scopes = _read_global_parameter_scopes(cleaned)
        if "default-units" not in bw2io.migrations:
            bw2io.create_core_migrations()
        importer = bw2io.SimaProCSVImporter(
            filepath=cleaned, name=name, extractor=_ExpressionPreservingSimaProExtractor
        )
        if is_native_uvek_biosphere(context.background.biosphere):
            # The generic migration converts SimaPro Water kg to the ecoinvent
            # volume convention. Native UVEK 2026 declares Water in kg; its
            # literal catalog identity must retain its original mass basis.
            # Keep all other normalizers and the exact native unit/name guards.
            importer.strategies = [
                strategy
                for strategy in importer.strategies
                if not (
                    getattr(strategy, "func", None) is bw2io.strategies.migrate_exchanges
                    and (getattr(strategy, "keywords", None) or {}).get("migration") == "simapro-water"
                )
            ]
        # Keep the wire label before bw2io applies version-independent aliases.
        for dataset in importer.data:
            for exchange in dataset.get("exchanges", []):
                if exchange.get("type") == "biosphere":
                    exchange.setdefault("simapro name", exchange["name"])
                    if is_native_uvek_biosphere(context.background.biosphere):
                        exchange[_NATIVE_BIOSPHERE_WIRE] = (tuple(exchange.get("categories") or ()), exchange["unit"])
        _mark_wire_water_formulas(importer.data)
        importer.apply_strategies()
        _restore_water_formula_units(importer.data)
        detected_system_models = detect_simapro_system_models(importer.data)
        global_parameters = deepcopy(getattr(importer, "global_parameters", None))
        database_parameters, project_parameters = _split_global_parameters(
            global_parameters,
            global_parameter_scopes,
        )
        global_parameter_names = _normalize_parameter_identifiers(
            [*(database_parameters or []), *(project_parameters or [])]
        )
        try:
            data = normalize_simapro_import_data(
                importer.data,
                background_profile=profile,
                biosphere_profile=context.background.biosphere,
                database_name=name,
                catalog_provider=catalog_provider,
                parameter_name_mapping=global_parameter_names,
            )
            if decode_native_uncertainty:
                from .simapro_native_uncertainty import decode

                data = decode(data)
        except Exception as exc:
            if not hasattr(exc, "partial_data"):
                _attach_partial_data(exc, importer.data)
            raise

    metadata = deepcopy(getattr(importer, "metadata", {}) or {})
    if detected_system_models:
        metadata[_DETECTED_SYSTEM_MODELS_KEY] = sorted(detected_system_models)

    return InventoryDocument(
        data=data,
        context=context,
        database_name=name,
        metadata=metadata,
        database_parameters=database_parameters,
        project_parameters=project_parameters,
    )


def normalize_simapro_import_data(
    data: list[dict],
    *,
    background_profile: BackgroundProfile,
    biosphere_profile: BiosphereProfile | None = None,
    database_name: str,
    biosphere_flows=None,
    biosphere_correspondence=None,
    version_mapping=None,
    parameter_name_mapping=None,
    catalog_provider: CatalogProvider | None = None,
) -> list[dict]:
    """Return canonical data parsed from `bw2io.SimaProCSVImporter` output."""

    normalized = deepcopy(data)
    profile = background_profile.normalized()
    selected_biosphere = biosphere_profile or default_biosphere_profile(profile)
    sodium_identity = SodiumIdentityGuard(selected_biosphere, {}, catalog_provider)
    water_ions = WaterIonIdentityGuard(selected_biosphere, catalog_provider)
    reference_version = selected_biosphere.version
    technosphere_identities = None
    if catalog_provider is not None:
        try:
            technosphere_identities = catalog_provider.load_technosphere(profile.to_technosphere_profile()).identities
        except CatalogNotFoundError:
            technosphere_identities = frozenset()
    technosphere_wire_index = {}
    if profile.family == "ecoinvent" and technosphere_identities:
        for name, product, location, unit in technosphere_identities:
            label = format_simapro_technosphere_name(
                name=name, reference_product=product, location=location, unit=unit, profile=profile
            )
            key = (_latin1_safe_cell(label).strip(), normalize_unit(unit))
            technosphere_wire_index.setdefault(key, set()).add((name, product, location))
    native_catalog_identities = None
    selected_catalog = None
    if biosphere_flows is None:
        if catalog_provider is None:
            raise TypeError(
                "catalog_provider or biosphere_flows must be provided for exact SimaPro biosphere normalization."
            )
        catalog = catalog_provider.load_biosphere(selected_biosphere)
        selected_catalog = catalog
        native_catalog_identities = catalog.identities
        identities = catalog.identities
        if is_native_uvek_biosphere(selected_biosphere):
            identities = ((name, wire_categories(categories), unit) for name, categories, unit in identities)
        biosphere_flows = _simapro_biosphere_reference(identities)
    if is_native_uvek_biosphere(selected_biosphere):
        if native_catalog_identities is None and catalog_provider is not None:
            native_catalog_identities = catalog_provider.load_biosphere(selected_biosphere).identities
        biosphere_flows = frozenset(
            (name, wire_categories((root,))[0], subcompartment) for name, root, subcompartment in biosphere_flows
        )
    biosphere_unit_index = {}
    biosphere_wire_index = {}
    if selected_biosphere.family == "ecoinvent" and native_catalog_identities is not None:
        wire_units = get_simapro_units()
        wire_names = get_simapro_biosphere()
        for name, categories, unit in native_catalog_identities:
            value = {"name": name, "categories": categories, "unit": unit}
            label = resolve_ecoinvent_flow_name(value, wire_names.get(name, name))
            wire_key = (_latin1_safe_cell(label), tuple(categories), normalize_unit(wire_units.get(unit, unit)))
            biosphere_wire_index.setdefault(wire_key, set()).add(name)
            for candidate in {unit, normalize_unit(wire_units.get(unit, unit))}:
                biosphere_unit_index.setdefault((name, tuple(categories), candidate), set()).add(unit)
    native_biosphere_wire_index = {}
    if is_native_uvek_biosphere(selected_biosphere) and native_catalog_identities is not None:
        for identity in native_catalog_identities:
            native_biosphere_wire_index.setdefault(_native_biosphere_wire_key(*identity), set()).add(identity)
    if selected_catalog is not None and selected_catalog.profile != selected_biosphere:
        raise ValueError("Native SimaPro names require the exact selected biosphere catalog.")
    native_biosphere_names = NativeBiosphereNames(selected_catalog) if selected_catalog is not None else None
    if biosphere_correspondence is None:
        biosphere_correspondence = load_biosphere_correspondence()
    if version_mapping is None:
        version_mapping = load_simapro_brightway_biosphere_mapping(reference_version)
    parameter_name_mapping = parameter_name_mapping or {}

    restored_identities = set()
    try:
        local_identities = _annotated_foreground_identities(normalized, profile)
        for dataset in normalized:
            dataset.pop("filename", None)
            simapro_metadata = dataset.setdefault("simapro metadata", {})
            comment = simapro_metadata.pop("Comment", None)
            if comment not in (None, ""):
                dataset["comment"] = comment
            for key, value in simapro_metadata.items():
                if key not in {"Process name", "Category type"}:
                    dataset.setdefault(key.lower(), value)

            # SimaPro's metadata ``Process name`` is a display label such as
            # ``market for electricity GLO``. The fully qualified link name
            # in the Products/Waste treatment row carries the canonical
            # product, activity, geography, and system-model identity.
            raw_dataset_name = _dataset_link_name(dataset)
            dataset["simapro name"] = raw_dataset_name
            local_identity = local_identities.get((raw_dataset_name, normalize_unit(dataset.get("unit", ""))))
            if local_identity is None:
                local_identity = parse_simapro_technosphere_name(
                    raw_dataset_name,
                    unit=str(dataset.get("unit") or ""),
                    profile=profile,
                    technosphere_identities=technosphere_identities,
                )
                dataset["name"], dataset["reference product"], dataset["location"] = local_identity
                _restore_catalog_technosphere_identity(dataset, raw_dataset_name, technosphere_wire_index)
            else:
                dataset["name"], dataset["reference product"], dataset["location"] = local_identity
            dataset["database"] = database_name
            if _restore_activity_identity(dataset, profile):
                restored_identities.add(id(dataset))
            local_parameter_names = _normalize_parameter_identifiers(dataset.get("parameters") or [])
            formula_name_mapping = {**parameter_name_mapping, **local_parameter_names}
            for parameter in dataset.get("parameters") or []:
                if isinstance(parameter, dict) and parameter.get("formula"):
                    parameter["formula"] = _replace_parameter_identifiers(
                        str(parameter["formula"]),
                        formula_name_mapping,
                    )

            converted_exchanges = []
            for exchange in dataset.get("exchanges", []):
                if exchange.get("formula"):
                    exchange["formula"] = _replace_parameter_identifiers(
                        str(exchange["formula"]),
                        formula_name_mapping,
                    )
                raw_exchange_name = exchange.get("simapro name") or exchange.get("name", "")
                exchange["simapro name"] = raw_exchange_name
                if is_simapro_final_waste_flow(exchange):
                    restore_final_waste_flow(exchange)
                    converted_exchanges.append(exchange)
                    continue

                exchange_type = exchange.get("type")
                if exchange_type == "production":
                    exchange["name"] = dataset["name"]
                    exchange["product"] = dataset["reference product"]
                    exchange["reference product"] = dataset["reference product"]
                    exchange["location"] = dataset["location"]
                    exchange["database"] = database_name
                    _restore_simapro_category(dataset, exchange)
                    category = dataset.get("simapro metadata", {}).get("Category type")
                    waste = (
                        str(category).strip().lower() == "waste treatment"
                        if category
                        else is_a_waste_treatment(exchange["name"], profile.family)
                    )
                    if waste:
                        exchange = _reflect_simapro_exchange(exchange)

                elif exchange_type in {"technosphere", "substitution"}:
                    local_identity = local_identities.get((raw_exchange_name, normalize_unit(exchange.get("unit", ""))))
                    if local_identity is None:
                        local_identity = parse_simapro_technosphere_name(
                            raw_exchange_name,
                            unit=str(exchange.get("unit") or ""),
                            profile=profile,
                            technosphere_identities=technosphere_identities,
                        )
                    name, product, location = local_identity
                    exchange["name"] = name
                    exchange["product"] = product
                    exchange["reference product"] = product
                    exchange["location"] = location
                    _restore_catalog_technosphere_identity(exchange, raw_exchange_name, technosphere_wire_index)
                    exchange.pop("input", None)
                    categories = exchange.get("categories") or ()
                    section = categories if isinstance(categories, str) else categories[0] if categories else ""
                    waste = (
                        section == "Waste to treatment"
                        if section in {"Waste to treatment", "Materials/fuels", "Electricity/heat", "Avoided products"}
                        else is_a_waste_treatment(name, profile.family)
                    )
                    if waste:
                        exchange = _reflect_simapro_exchange(exchange)
                    if exchange_type == "substitution":
                        exchange["type"] = "technosphere"
                        exchange = _reflect_simapro_exchange(exchange)

                elif exchange_type == "biosphere":
                    if water_ions.restore_wire_identity(exchange, raw_exchange_name, allowed_flows=biosphere_flows):
                        exchange.pop("input", None)
                        converted_exchanges.append(exchange)
                        continue
                    if sodium_identity.restore_wire_identity(
                        exchange, raw_exchange_name, allowed_flows=biosphere_flows
                    ):
                        exchange.pop("input", None)
                        converted_exchanges.append(exchange)
                        continue
                    if native_biosphere_names is not None:
                        native_identity = native_biosphere_names.identity_from_wire(exchange, raw_exchange_name)
                        if native_identity is not None:
                            exchange.update(
                                name=native_identity[0], categories=native_identity[1], unit=native_identity[2]
                            )
                            exchange.pop("input", None)
                            converted_exchanges.append(exchange)
                            continue
                    if is_native_uvek_biosphere(selected_biosphere):
                        categories, unit = exchange.pop(
                            _NATIVE_BIOSPHERE_WIRE, (exchange["categories"], exchange["unit"])
                        )
                        # Preserve an already valid parsed native identity. A
                        # literal wire label can itself name a different native
                        # flow; it is not evidence to overwrite valid parsing.
                        key = _native_biosphere_wire_key(exchange["name"], exchange["categories"], exchange["unit"])
                        matches = native_biosphere_wire_index.get(key, ())
                        if not matches:
                            key = _native_biosphere_wire_key(raw_exchange_name, categories, unit)
                            matches = native_biosphere_wire_index.get(key, ())
                        if len(matches) != 1:
                            reason = "Ambiguous" if matches else "No exact"
                            raise ValueError(f"{reason} native UVEK SimaPro biosphere identity for {key!r}.")
                        native_name, native_categories, native_unit = next(iter(matches))
                        if normalize_unit(exchange["unit"]) != normalize_unit(native_unit):
                            raise ValueError(f"Native UVEK SimaPro biosphere unit changed during import for {key!r}.")
                        exchange.update(name=native_name, categories=native_categories, unit=native_unit)
                        exchange.pop("input", None)
                        converted_exchanges.append(exchange)
                        continue
                    if tuple(exchange.get("categories") or ()) == ("water", "fossilwater"):
                        if selected_catalog is None and catalog_provider is not None:
                            selected_catalog = catalog_provider.load_biosphere(selected_biosphere)
                        _restore_fossil_water_context(exchange, selected_biosphere, selected_catalog)
                    wire_key = (
                        raw_exchange_name,
                        tuple(exchange["categories"]),
                        normalize_unit(exchange["unit"]),
                    )
                    candidates = biosphere_wire_index.get(wire_key, ())
                    # A shared label (e.g. Sodium/Sodium, ion before 3.9) is
                    # insufficient evidence to override existing alias parsing.
                    if len(candidates) == 1:
                        exchange["name"] = next(iter(candidates))
                    else:
                        exchange.update(
                            format_biosphere_exchange(
                                exchange,
                                reference_version,
                                biosphere_flows,
                                biosphere_correspondence,
                                version_mapping=version_mapping,
                            )
                        )
                    _restore_catalog_biosphere_unit(exchange, biosphere_unit_index)
                    exchange.pop("input", None)

                converted_exchanges.append(exchange)
            dataset["exchanges"] = converted_exchanges

        if restored_identities:
            _restore_local_activity_links(normalized, restored_identities)
        restore_native_categories(normalized, selected_biosphere, identities=native_catalog_identities)
        return normalized
    except Exception as exc:
        _attach_partial_data(exc, normalized)
        raise


# Public SimaPro9.4 -> ecoinventEFv3.7 Water row is exact (=): native
# E0F21491-61BA-44CF-B0A1-0A3670B63F8D, Emissions to water/fossilwater, kg;
# target UUID below, water/fossil well, m3; factor0.001 (existing quantity rule).
# brightway-lca/simapro_ecoinvent_elementary_flows commit
# f81c05f0aa6724dd3db07a59cad155b8d2d0f7c1, Mapping/Output/Mapped_files/
# SimaProv94-ecoinventEFv3.7.csv. This does not establish native3.12 vendor binding.
_FOSSIL_WATER_IDENTITY = ("Water", ("water", "fossil well"), "cubic meter")
_FOSSIL_WATER_UUID = "2256a142-8242-4b4f-b9aa-a167803989ca"


def _require_fossil_water_reference(profile, catalog):
    if profile.family != "ecoinvent" or catalog is None or catalog.profile != profile:
        raise ValueError("Fossil-water context requires the exact declared ecoinvent biosphere catalog.")
    matches = [
        identity
        for identity in catalog.identities
        if identity[:2] == _FOSSIL_WATER_IDENTITY[:2] and normalize_unit(identity[2]) == "cubic meter"
    ]
    if len(matches) != 1 or catalog.references.get(matches[0]) != _FOSSIL_WATER_UUID:
        raise ValueError("Missing, ambiguous or unverified exact fossil-water catalog reference.")
    return matches[0]


def _restore_fossil_water_context(exchange, profile, catalog):
    exact = (exchange["name"], tuple(exchange.get("categories") or ()), exchange["unit"])
    if catalog is not None and exact in catalog.identities:
        return  # An already valid native identity takes precedence over an alias.
    target = _require_fossil_water_reference(profile, catalog)
    if exchange["name"] != target[0] or normalize_unit(exchange["unit"]) != normalize_unit(target[2]):
        raise ValueError("No exact fossil-water context match for the parsed name and unit.")
    recorded = exchange.get("flow_id") or exchange.get("code")
    linked = exchange.get("input")
    if not recorded and isinstance(linked, (tuple, list)) and len(linked) == 2:
        recorded = linked[1]
    if recorded and recorded != _FOSSIL_WATER_UUID:
        raise ValueError("Recorded biosphere identity conflicts with the fossil-water context.")
    exchange["categories"] = target[1]


def _native_biosphere_wire_key(name, categories, unit):
    """Normalize wire syntax only; retain native names and subcompartments."""

    categories = tuple(categories or ())
    if categories:
        categories = wire_categories((SIMAPRO_BIOSPHERE.get(categories[0], categories[0]), *categories[1:]))
    if len(categories) == 2 and categories[1] in {"", "unspecified"}:
        categories = categories[:1]
    return name, categories, normalize_unit(unit)


def _restore_catalog_technosphere_identity(value, label, index):
    """Restore only a unique exact forward-rendered catalog identity."""

    candidates = index.get((str(label).strip(), normalize_unit(value.get("unit", ""))), ())
    if len(candidates) > 1:
        raise ValueError(f"Ambiguous exact-catalog SimaPro technosphere identity: {label!r}.")
    if candidates:
        name, product, location = next(iter(candidates))
        value.update(name=name, location=location, **{"reference product": product})
        if "product" in value:
            value["product"] = product


def _restore_catalog_biosphere_unit(exchange, index):
    """Recover a unit label collapsed on the wire, without rescaling quantities."""

    key = (exchange["name"], tuple(exchange.get("categories") or ()), normalize_unit(exchange.get("unit", "")))
    candidates = index.get(key, ())
    if len(candidates) > 1:
        raise ValueError(f"Ambiguous exact-catalog SimaPro biosphere unit for {exchange['name']!r}.")
    if not candidates:
        return False
    exchange["unit"] = next(iter(candidates))
    return True


def _simapro_biosphere_reference(identities) -> frozenset[tuple[str, str, str]]:
    """Project exact catalog identities into the SimaPro matching key."""

    return frozenset(
        (
            name,
            categories[0],
            categories[1] if len(categories) > 1 else "unspecified",
        )
        for name, categories, _unit in identities
        if categories
    )


def write_simapro_csv(
    document: InventoryDocument,
    path: str | Path,
    *,
    category_mode: SimaProCategoryMode | str = SimaProCategoryMode.PRESERVE,
    catalog_provider: CatalogProvider | None = None,
    stock_catalog=None,
    stock_version: str | None = None,
    check_subcompartments: bool = False,
) -> tuple[Path, SimaProRenderResult]:
    """Write CSV; optional stock checks run only with an explicit stock_version."""
    if stock_version is not None and stock_catalog is None:
        raise ValueError("An explicit stock_version requires a matching stock_catalog.")
    destination = Path(path).expanduser()
    if destination.suffix == "":
        destination = destination.with_suffix(".csv")
    if destination.suffix.lower() != ".csv":
        raise ValueError("SimaPro exports must use a .csv filename.")
    destination = destination.resolve()
    result = render_simapro_rows(document, category_mode=category_mode, catalog_provider=catalog_provider)
    if result.has_errors:
        detail = "\n".join(issue.message for issue in result.issues if issue.severity == "error")
        raise SimaProSerializationError(f"SimaPro rendering failed:\n{detail}")

    if stock_version is not None:
        from brightpath.core.reports import OperationKind, OperationReport
        from brightpath.exceptions import InventoryValidationError

        from .simapro_stock import validate_simapro_stock_rows

        report = validate_simapro_stock_rows(
            result.rows,
            stock_catalog=stock_catalog,
            stock_version=stock_version,
            check_subcompartments=check_subcompartments,
        )
        if report.has_errors:
            raise InventoryValidationError(report=OperationReport(OperationKind.VALIDATE, stages=(report,)))

    destination.parent.mkdir(parents=True, exist_ok=True)

    try:
        with destination.open("w", newline="", encoding="latin-1") as handle:
            writer = csv.writer(handle, delimiter=";")
            for row in result.rows:
                writer.writerow([_latin1_safe_cell(value) for value in row])
    except UnicodeEncodeError as exc:
        raise SimaProSerializationError(
            "SimaPro CSV uses Latin-1 encoding and the inventory contains unsupported characters."
        ) from exc
    return destination, result


def _latin1_safe_cell(value):
    cell = value if isinstance(value, _Formula) else escape_spreadsheet_formula(value)
    if isinstance(cell, _Formula):
        return _Formula(_latin1_safe_text(str(cell)))
    if isinstance(cell, str):
        return _latin1_safe_text(cell)
    return cell


def _latin1_safe_text(value: str) -> str:
    translated = (
        value.replace("\r\n", "\x7f").replace("\r", "\x7f").replace("\n", "\x7f").translate(_LATIN1_TEXT_REPLACEMENTS)
    )
    try:
        translated.encode("latin-1")
    except UnicodeEncodeError:
        pass
    else:
        return translated

    normalized_parts: list[str] = []
    for char in translated:
        if ord(char) <= 255:
            normalized_parts.append(char)
            continue
        compatibility = unicodedata.normalize("NFKD", char).translate(_LATIN1_TEXT_REPLACEMENTS)
        replacement = "".join(item for item in compatibility if ord(item) <= 255 and unicodedata.category(item) != "Mn")
        if replacement:
            normalized_parts.append(replacement)
            continue
        if unicodedata.category(char).startswith("Z"):
            normalized_parts.append(" ")
            continue
        normalized_parts.append("?")
    return "".join(normalized_parts)


def render_simapro_rows(
    document: InventoryDocument,
    *,
    category_mode: SimaProCategoryMode | str = SimaProCategoryMode.PRESERVE,
    catalog_provider: CatalogProvider | None = None,
) -> SimaProRenderResult:
    return _SimaProRenderer(document, category_mode=category_mode, catalog_provider=catalog_provider).render()


def is_simapro_final_waste_flow(exchange: dict) -> bool:
    categories = exchange.get("categories") or exchange.get("simapro category") or ""
    if isinstance(categories, (tuple, list)):
        categories = "/".join(str(item) for item in categories)
    return exchange.get("type") in {"technosphere", "substitution"} and "Final waste flows" in str(categories)


def detect_simapro_system_models(data: list[dict]) -> frozenset[str]:
    """Return ecoinvent system-model markers found in preserved SimaPro names."""

    detected = set()
    for dataset in data:
        if not isinstance(dataset, dict):
            continue
        metadata = dataset.get("simapro metadata") or {}
        names = [
            dataset.get("simapro name"),
            metadata.get("Process name") if isinstance(metadata, dict) else None,
            dataset.get("name"),
        ]
        names.extend(
            exchange.get("simapro name") or exchange.get("name")
            for exchange in dataset.get("exchanges", [])
            if isinstance(exchange, dict)
        )
        for name in names:
            normalized = str(name or "").lower()
            if "cut-off, u" in normalized or "cutoff, u" in normalized:
                detected.add("cutoff")
            if "consequential, u" in normalized:
                detected.add("consequential")
    return frozenset(detected)


def format_biosphere_exchange(
    exchange,
    ecoinvent_version,
    biosphere_flows,
    biosphere_mapping,
    copy: bool = True,
    version_mapping=None,
):
    exchange = deepcopy(exchange) if copy else exchange
    version_mapping = version_mapping or {}
    categories = exchange.get("categories")
    if not categories:
        raise ValueError(f"Biosphere exchange {exchange.get('name')} is missing categories.")
    if not isinstance(categories, (tuple, list)):
        raise ValueError(f"Biosphere exchange {exchange.get('name')} categories must be a tuple or list.")
    if categories[0] not in ALLOWED_BIOSPHERE_CATEGORIES:
        raise ValueError(f"Biosphere exchange {exchange.get('name')} has unsupported category {categories[0]!r}.")

    if "in ground" in exchange["name"]:
        if ecoinvent_version not in {"3.5", "3.6", "3.7", "3.8"}:
            exchange["name"] = exchange["name"].replace(", in ground", "")
        exchange["categories"] = ("natural resource", "in ground")
    if exchange["name"].startswith("Water, well"):
        exchange["name"] = "Water, well, in ground"
    if exchange["name"].startswith("Water, lake"):
        exchange["name"] = "Water, lake"
    if exchange["name"].startswith("Water, cooling"):
        exchange["name"] = "Water, cooling, unspecified natural origin"
    if exchange["name"].startswith("Water,") and "in air" not in exchange["name"]:
        exchange["categories"] = ("natural resource", "in water")

    _apply_biosphere_name_normalizers(exchange, ecoinvent_version, version_mapping)
    key = _biosphere_key(exchange)
    if key not in biosphere_flows:
        category_mapping = biosphere_mapping.get(exchange["categories"][0], {})
        if exchange["name"] in category_mapping:
            exchange["name"] = category_mapping[exchange["name"]]
            key = _biosphere_key(exchange)

    if key not in biosphere_flows:
        alternatives = {
            "natural resource": ("in ground", "biotic", "in air", "land"),
            "soil": ("agricultural", "forestry", "industrial"),
            "air": (
                "low population density, long-term",
                "lower stratosphere + upper troposphere",
                "non-urban air or from high stacks",
                "urban air close to ground",
            ),
        }
        for subcategory in alternatives.get(exchange["categories"][0], ()):
            candidate = (key[0], key[1], subcategory)
            if candidate in biosphere_flows:
                exchange["categories"] = (exchange["categories"][0], subcategory)
                break

    if exchange["categories"] == ("natural resource", "in ground") and ecoinvent_version in {
        "3.5",
        "3.6",
        "3.7",
        "3.8",
    }:
        if "in ground" not in exchange["name"]:
            exchange["name"] += ", in ground"
    return exchange


def _has_simapro_input_value(exchange: dict) -> bool:
    # A zero nominal value can still carry a formula or an active distribution.
    # Only formula-free, inactive zero placeholders may be omitted.
    return (
        exchange["amount"] != 0
        or bool(exchange.get("formula"))
        or int(exchange.get("uncertainty type") or 0) not in {0, 1}
    )


def _simapro_input_exchanges(activity: dict, exchange_type: str, category: str | None = None):
    for exchange in activity["exchanges"]:
        if exchange["type"] != exchange_type or not _has_simapro_input_value(exchange):
            continue
        if exchange_type == "biosphere":
            categories = exchange.get("categories")
            if not categories:
                raise ValueError(f"Biosphere exchange {exchange.get('name')} is missing categories.")
            if categories[0] != category:
                continue
        yield exchange


# Reviewed exact native elementary-flow contracts; active unsupported inputs must be refused.
_REVIEWED_UVEK_BLACKLIST_BIOSPHERE = {
    ("ecoinvent", "3.10"): {
        (
            "Occupation, traffic area, road network",
            ("natural resource", "land"),
            "square meter-year",
        ): "26efe47c-92a5-4dea-b4d0-eac13e418a58",
        ("Oxygen", ("air",), "kilogram"): "9ec076d9-6d9f-4a0b-9851-730626ed4319",
        ("Oxygen", ("natural resource", "in air"), "kilogram"): "af01e564-f816-4906-bd4f-b7c932f926b9",
        (
            "Radon-220",
            ("air", "non-urban air or from high stacks"),
            "kilo Becquerel",
        ): "e70d3563-78c4-42cf-8cf3-5ac42c499589",
        ("Radon-222", ("air",), "kilo Becquerel"): "cb3265f8-49a0-4b09-9bd9-c374370c4cc4",
        (
            "Radon-222",
            ("air", "non-urban air or from high stacks"),
            "kilo Becquerel",
        ): "1551f1cd-7cb7-4f68-a628-cb9301323c7b",
        ("Radon-222", ("air", "urban air close to ground"), "kilo Becquerel"): "6fd55524-c309-4eb8-bff6-9c606e3a82d7",
    },
    ("uvek", "2026"): {
        ("Occupation, traffic area, road network", ("natural resource", "land"), "square meter-year"): None,
        ("Oxygen", ("air", "unspecified"), "kilogram"): None,
    },
}


class _SimaProRenderer:
    def __init__(
        self,
        document: InventoryDocument,
        *,
        category_mode: SimaProCategoryMode | str = SimaProCategoryMode.PRESERVE,
        catalog_provider: CatalogProvider | None = None,
    ) -> None:
        self.catalog_provider = catalog_provider
        self._native_biosphere_names = None
        self.document = document
        self.profile = document.background_profile.normalized()
        self.category_mode = coerce_simapro_category_mode(category_mode)
        self.generated_at = datetime.datetime.now()
        self.fields = get_simapro_fields_list()
        self.units = get_simapro_units()
        self.headers = get_simapro_headers()
        self.biosphere = get_simapro_biosphere()
        self.sodium_identity = SodiumIdentityGuard(
            document.context.background.biosphere, self.biosphere, self.catalog_provider
        )
        self.water_ions = WaterIonIdentityGuard(
            document.context.background.biosphere, getattr(self, "catalog_provider", None)
        )
        self.subcompartments = get_simapro_subcompartments()
        self.inventories = self.document.data
        self._foreground_link_names = {}
        native_biosphere_issues = []
        if is_native_uvek_biosphere(document.context.background.biosphere):
            for dataset_index, dataset in enumerate(self.inventories):
                for exchange_index, exchange in enumerate(dataset.get("exchanges", [])):
                    if exchange.get("type") == "biosphere":
                        exchange["categories"] = wire_categories(exchange.get("categories"))
                        if (
                            _has_simapro_input_value(exchange)
                            and exchange["categories"]
                            and exchange["categories"][0] not in ALLOWED_BIOSPHERE_CATEGORIES
                        ):
                            native_biosphere_issues.append(
                                Issue(
                                    severity="error",
                                    code="simapro_native_compartment_unsupported",
                                    message="The native UVEK biosphere compartment has no supported SimaPro section.",
                                    path=f"activity[{dataset_index}].exchanges[{exchange_index}]",
                                )
                            )
        self.category_issues = self._resolve_categories()
        self.category_issues.extend(self._apply_category_paths())
        self.category_issues.extend(native_biosphere_issues)

    def render(self) -> SimaProRenderResult:
        issues = [*self.category_issues, *self._preflight_issues()]
        if any(issue.severity == "error" for issue in issues):
            return SimaProRenderResult(rows=[], issues=issues)

        try:
            self._validate_local_link_names()
            self._waste_suppliers = {}
            supplier_labels = {}
            process_identifiers = set()
            for activity in self.inventories:
                key = _supplier_identity(activity)
                label = _latin1_safe_text(self._format_technosphere(activity)).casefold()
                if label in supplier_labels and supplier_labels[label] != key:
                    raise SimaProSerializationError(
                        f"Ambiguous SimaPro supplier label {label!r}: {supplier_labels[label]!r} and {key!r}."
                    )
                supplier_labels[label] = key
                waste = _simapro_activity_is_waste(activity, self.profile.family)
                if key in self._waste_suppliers and self._waste_suppliers[key] != waste:
                    raise SimaProSerializationError(f"Conflicting SimaPro supplier categories for {key!r}.")
                self._waste_suppliers[key] = waste
                identifier = self._process_identifier_rows(activity)[0][0]
                if identifier in process_identifiers:
                    raise SimaProSerializationError(f"Duplicate SimaPro process identifier {identifier!r}.")
                process_identifiers.add(identifier)
            rows = self._header_rows()
            inventories = [flag_exchanges(activity) for activity in self.inventories]
            for activity in inventories:
                rows.extend(self._activity_rows(activity))
            rows.extend(self._metadata_rows())
            rows.extend(self._global_parameter_rows())
        except (KeyError, SimaProSerializationError, TypeError, ValueError) as exc:
            issues.append(
                Issue(
                    severity="error",
                    code="simapro_serialization_failed",
                    message=str(exc),
                )
            )
            return SimaProRenderResult(rows=[], issues=issues)

        for item in collect_unused_exchanges(inventories):
            issues.append(
                Issue(
                    severity="warning",
                    code="simapro_exchange_unused",
                    message=(
                        f"Exchange {item['exchange']!r} in activity {item['activity']!r} "
                        "was not represented in SimaPro output."
                    ),
                )
            )
        return SimaProRenderResult(rows=rows, issues=issues)

    def _preflight_issues(self) -> list[Issue]:
        issues = []
        sodium_guard = self.sodium_identity
        if self.profile.family not in {"ecoinvent", "uvek"}:
            issues.append(
                Issue(
                    severity="error",
                    code="simapro_background_unsupported",
                    message=f"SimaPro output does not support background family {self.profile.family!r}.",
                )
            )
        elif self.profile.family == "ecoinvent" and self.profile.system_model not in {"cutoff", "consequential"}:
            issues.append(
                Issue(
                    severity="error",
                    code="simapro_system_model_unsupported",
                    message=(
                        "SimaPro ecoinvent names support only cut-off and consequential system models; "
                        f"got {self.profile.system_model!r}."
                    ),
                )
            )

        errors, _warnings = inspect_brightway_inventory(
            self.inventories,
            require_simapro_category=True,
            validate_units=True,
        )
        for message in errors:
            match = _INVENTORY_PATH_PATTERN.match(message)
            if "simapro category" in message:
                code = "simapro_category_missing"
            elif "unknown activity unit" in message or "unknown exchange unit" in message:
                code = "simapro_unit_unsupported"
            else:
                code = "simapro_inventory_invalid"
            issues.append(
                Issue(
                    severity="error",
                    code=code,
                    message=message,
                    path=match.group("path") if match else "",
                )
            )

        issues.extend(self._parameter_issues(self.document.database_parameters, "database_parameters"))
        issues.extend(self._parameter_issues(self.document.project_parameters, "project_parameters"))
        system = self.document.metadata.get("system description")
        if isinstance(system, dict):
            issues.extend(
                self._text_limit_issues(
                    system.get("name", ""),
                    _SIMAPRO_SYSTEM_DESCRIPTION_NAME_LIMIT,
                    "System description name",
                    "metadata.system description.name",
                )
            )
            category = system.get("category") or system.get("Category") or "Others"
            issues.extend(self._category_path_issues(category, "metadata.system description.category"))
        for activity_index, activity in enumerate(self.inventories):
            if isinstance(activity, dict):
                try:
                    production = find_production_exchange(activity)
                    kind, subcategory = _split_simapro_category(production["simapro category"])
                    issues.extend(self._category_path_issues(subcategory, f"activity[{activity_index}].exchanges"))
                    if kind == "waste treatment":
                        for field_name in ("Multiple output allocation", "Substitution allocation"):
                            value = self._activity_metadata_rows(field_name, activity)[0][0]
                            if value not in (None, "", "Unspecified"):
                                issues.append(
                                    Issue(
                                        severity="error",
                                        code="simapro_metadata_not_allowed",
                                        message=f"{field_name!r} is not allowed for waste treatment; preserve its meaning in a comment or supply Waste treatment allocation.",
                                        path=f"activity[{activity_index}]",
                                    )
                                )
                except (KeyError, TypeError, ValueError) as exc:
                    if production := next(
                        (
                            exchange
                            for exchange in activity.get("exchanges", [])
                            if isinstance(exchange, dict) and exchange.get("type") == "production"
                        ),
                        None,
                    ):
                        if production.get("simapro category"):
                            issues.append(
                                Issue(
                                    severity="error",
                                    code="simapro_category_invalid",
                                    message=str(exc),
                                    path=f"activity[{activity_index}].exchanges",
                                )
                            )
                system_name = self._activity_metadata_rows("System description", activity)[0][0]
                issues.extend(
                    self._text_limit_issues(
                        system_name,
                        _SIMAPRO_SYSTEM_DESCRIPTION_NAME_LIMIT,
                        "System description reference",
                        f"activity[{activity_index}]",
                    )
                )
                if self.document.context.background.biosphere.family == "ecoinvent":
                    for exchange_index, exchange in enumerate(activity.get("exchanges", [])):
                        if not isinstance(exchange, dict) or exchange.get("type") != "biosphere":
                            continue
                        try:
                            validate_ecoinvent_flow(exchange)
                            sodium_issue = sodium_guard.issue(
                                exchange, f"activity[{activity_index}].exchanges[{exchange_index}]"
                            )
                            if sodium_issue is not None:
                                issues.append(sodium_issue)
                        except (ValueError, TypeError) as error:
                            issues.append(
                                Issue(
                                    severity="error",
                                    code="simapro_biosphere_unresolved",
                                    message=str(error),
                                    path=f"activity[{activity_index}].exchanges[{exchange_index}]",
                                )
                            )
                issues.extend(
                    self._parameter_issues(
                        activity.get("parameters"),
                        f"activity[{activity_index}].parameters",
                    )
                )
        return issues

    @staticmethod
    def _text_limit_issues(value, limit, label, path):
        length = len(_latin1_safe_text(str(value or "")))
        if length <= limit:
            return []
        return [
            Issue(
                severity="error",
                code="simapro_text_too_long",
                message=f"{label} is {length} characters; SimaPro allows at most {limit}.",
                path=path,
                suggested_fix="Use a shorter label and retain the full description in documentation.",
            )
        ]

    def _category_path_issues(self, category, path):
        issues = self._text_limit_issues(category, _SIMAPRO_CATEGORY_PATH_LIMIT, "Category path", path)
        for component in re.split(r"[/\\]", category):
            issues.extend(
                self._text_limit_issues(
                    component,
                    _SIMAPRO_CATEGORY_COMPONENT_LIMIT,
                    "Category folder name",
                    path,
                )
            )
        return issues

    def _apply_category_paths(self) -> list[Issue]:
        """Apply caller-supplied folders without changing the category type."""
        issues = []
        for index, activity in enumerate(self.inventories):
            if not isinstance(activity, dict) or "simapro category path" not in activity:
                continue
            try:
                path = activity["simapro category path"]
                if not isinstance(path, str) or not path.strip():
                    raise ValueError("simapro category path must be a non-empty string.")
                parts = [part.strip() for part in re.split(r"[/\\]", path)]
                if any(not part or part in {".", ".."} for part in parts):
                    raise ValueError("simapro category path must contain non-empty folder names.")
                production = find_production_exchange(activity)
                if not production.get("simapro category"):
                    continue  # Folder metadata cannot resolve an unknown waste status.
                kind, _ = _split_simapro_category(production["simapro category"])
                production["simapro category"] = "/".join([kind, *parts])
            except (KeyError, TypeError, ValueError) as error:
                issues.append(
                    Issue(
                        severity="error",
                        code="simapro_category_path_invalid",
                        message=str(error),
                        path=f"activity[{index}]",
                    )
                )
        return issues

    def _resolve_classification_categories(self) -> list[Issue]:
        issues = []
        for index, activity in enumerate(self.inventories):
            if not isinstance(activity, dict):
                continue
            try:
                production = find_production_exchange(activity)
                explicit_type = (activity.get("simapro metadata") or {}).get("Category type")
                if not production.get("simapro category") and explicit_type:
                    kind, _ = _split_simapro_category(explicit_type)
                    production["simapro category"] = kind + "/Classified"
                resolution = resolve_classified_waste(activity)
                if resolution.rule == "explicit_category":
                    continue
                detail = f"{resolution.rule}; ISIC={resolution.isic!r}; CPC={resolution.cpc!r}"
                if resolution.waste is None:
                    issues.append(
                        Issue(
                            severity="error",
                            code="simapro_waste_unresolved",
                            message=f"Waste status requires an explicit SimaPro category: {detail}.",
                            path=f"activity[{index}]",
                        )
                    )
                    continue
                category_resolution = resolve_category_type(activity, resolution)
                category = category_resolution.category_type
                if category is None:
                    issues.append(
                        Issue(
                            severity="error",
                            code="simapro_category_type_unresolved",
                            message=f"Non-waste status does not determine Category type: {category_resolution.rule}; {detail}.",
                            path=f"activity[{index}]",
                            suggested_fix="Supply an explicit SimaPro category for this reference product.",
                        )
                    )
                    continue
                detail += f"; category rule={category_resolution.rule}"
                production["simapro category"] = category + "/Classified"
                issues.append(
                    Issue(
                        severity="warning",
                        code="simapro_waste_classified",
                        message=f"Selected {category!r}: {detail}.",
                        path=f"activity[{index}]",
                    )
                )
            except (KeyError, TypeError, ValueError) as error:
                issues.append(
                    Issue(
                        severity="error",
                        code="simapro_waste_unresolved",
                        message=str(error),
                        path=f"activity[{index}]",
                    )
                )
        return issues

    def _resolve_categories(self) -> list[Issue]:
        if self.category_mode is SimaProCategoryMode.PRESERVE:
            return []

        if self.category_mode is SimaProCategoryMode.INFER_CLASSIFICATIONS:
            return self._resolve_classification_categories()

        issues = []
        for activity_index, activity in enumerate(self.inventories):
            if not isinstance(activity, dict):
                continue
            try:
                production = find_production_exchange(activity)
                current = production.get("simapro category", "")
                resolution = resolve_simapro_category(
                    activity,
                    profile=self.profile,
                    current_category=current,
                )
            except (KeyError, TypeError):
                continue
            except ValueError as error:
                issues.append(
                    Issue(
                        severity="error",
                        code="simapro_category_inference_failed",
                        message=str(error),
                        path=f"activity[{activity_index}].exchanges",
                        suggested_fix="Verify the category resource integrity and the supplied category syntax.",
                    )
                )
                continue

            production_index = next(
                (index for index, exchange in enumerate(activity.get("exchanges") or ()) if exchange is production),
                0,
            )
            path = f"activity[{activity_index}].exchanges[{production_index}]"
            if resolution.changed:
                production["simapro category"] = resolution.category
                candidates = ", ".join(repr(candidate) for candidate in resolution.candidates)
                issues.append(
                    Issue(
                        severity="warning",
                        code="simapro_category_inferred",
                        message=(
                            f"Replaced SimaPro category {resolution.original_category or '<missing>'!r} with "
                            f"{resolution.category!r} using {resolution.method} "
                            f"(confidence {resolution.confidence:.3f}; candidates: {candidates or 'none'})."
                        ),
                        path=path,
                    )
                )
            elif resolution.method == "catalog_unavailable":
                issues.append(
                    Issue(
                        severity="warning",
                        code="simapro_category_catalog_unavailable",
                        message=resolution.reason,
                        path=path,
                        suggested_fix="Preserve the supplied category or provide a supported exact SimaPro category catalog.",
                    )
                )
            elif resolution.method == "unresolved" and current:
                issues.append(
                    Issue(
                        severity="warning",
                        code="simapro_category_unresolved",
                        message=(
                            f"Could not replace unobserved SimaPro category {resolution.original_category!r}: "
                            f"{resolution.reason}"
                        ),
                        path=path,
                        suggested_fix="Choose one of the reported reference candidates or preserve the custom category.",
                    )
                )
        return issues

    def _header_rows(self):
        project_name = str(self.document.metadata.get("Project") or self.document.database_name or "brightpath")
        replacements = {
            "today_date": self.generated_at.strftime("%d.%m.%Y"),
            "today_time": self.generated_at.strftime("%H:%M:%S"),
            "project_name": project_name,
            "process_count": str(len(self.document.data)),
        }
        rows = []
        for item in self.headers:
            rendered = item
            for source, target in replacements.items():
                rendered = rendered.replace(source, target)
            rows.append([rendered])
        rows.append([])
        return rows

    def _metadata_rows(self):
        rows = []
        metadata = self.document.metadata
        for metadata_field in ("System description", "Literature reference"):
            value = metadata.get(metadata_field.lower())
            if not isinstance(value, dict):
                continue
            value = dict(value)
            if metadata_field == "System description":
                # Native definitions require a category independently of the
                # process category. Preserve custom metadata and caller input.
                category = value.pop("category", None) or value.pop("Category", None) or "Others"
                name = value.pop("name", None) or value.pop("Name", None)
                value = {"Name": name, "Category": category.replace("/", "\\"), **value}
            rows.extend([[metadata_field], []])
            for key, item in value.items():
                rows.extend([[key], [item], []])
            rows.extend([[], ["End"], []])
        return rows

    def _global_parameter_rows(self):
        rows = self._parameter_rows(self.document.database_parameters, scope="Database")
        rows.extend(self._parameter_rows(self.document.project_parameters, scope="Project"))
        return rows

    def _activity_rows(self, activity: dict):
        rows = []
        dataset_link_name = ""
        is_waste = _simapro_activity_is_waste(activity, self.profile.family)
        for field_name in self.fields:
            if is_waste and field_name in {"Multiple output allocation", "Substitution allocation"}:
                continue
            if not is_waste and field_name == "Waste treatment allocation":
                continue
            if is_waste and field_name == "Products":
                continue
            if not is_waste and field_name == "Waste treatment":
                continue

            if field_name == "End":
                rows.extend([[field_name], []])
                continue

            rows.append([field_name])
            if field_name == "Process":
                rows.append([])
                continue
            if field_name == "Process name":
                dataset_link_name = self._format_technosphere(activity)
                rows.extend([[self._process_name(activity)], []])
            elif field_name == "Type":
                rows.extend(self._activity_metadata_rows(field_name, activity, default="Unit process"))
            elif field_name == "Comment":
                rows.extend([[self._comment(activity)], []])
            elif field_name == "Category type":
                production = find_production_exchange(activity)
                category_type, _subcategory = _split_simapro_category(production["simapro category"])
                rows.extend([[category_type], []])
            elif field_name == "Geography":
                rows.extend(
                    self._activity_metadata_rows(
                        field_name, activity, default=activity.get("location") or "Unspecified"
                    )
                )
            elif field_name == "Date":
                rows.extend(
                    self._activity_metadata_rows(
                        field_name,
                        activity,
                        default=self.generated_at.strftime("%d.%m.%Y"),
                    )
                )
            elif field_name == "Process identifier":
                rows.extend(self._process_identifier_rows(activity))
            elif field_name in _ACTIVITY_METADATA_FIELDS:
                rows.extend(self._activity_metadata_rows(field_name, activity))
            elif field_name == "Final waste flows":
                rows.extend(self._final_waste_rows(activity))
            elif field_name in _EMPTY_SECTIONS:
                rows.append([])
            elif field_name in {"Waste treatment", "Products"}:
                rows.extend(self._product_rows(dataset_link_name, activity, field_name))
            elif field_name in {"Materials/fuels", "Electricity/heat"}:
                rows.extend(self._technosphere_rows(field_name, activity))
            elif field_name == "Resources":
                rows.extend(self._biosphere_rows(activity, "natural resource"))
            elif field_name.startswith("Emissions to"):
                rows.extend(self._biosphere_rows(activity, field_name.split(" ")[-1].lower()))
            elif field_name == "Waste to treatment":
                rows.extend(self._waste_rows(activity))
            elif field_name == "Input parameters":
                parameters = [
                    parameter for parameter in (activity.get("parameters") or []) if not parameter.get("formula")
                ]
                rows.extend(self._input_parameter_row(parameter) for parameter in parameters)
                rows.append([])
            elif field_name == "Calculated parameters":
                parameters = [parameter for parameter in (activity.get("parameters") or []) if parameter.get("formula")]
                rows.extend(
                    [parameter["name"], _Formula(str(parameter["formula"])), _parameter_comment(parameter)]
                    for parameter in parameters
                )
                rows.append([])
        rows.append([])
        return rows

    def _parameter_rows(self, parameters, *, scope: str = ""):
        if not parameters:
            return []

        inputs = [parameter for parameter in parameters if not parameter.get("formula")]
        calculated = [parameter for parameter in parameters if parameter.get("formula")]
        rows = []
        if inputs:
            rows.append([f"{scope} Input parameters".strip()])
            rows.extend(self._input_parameter_row(parameter) for parameter in inputs)
            rows.append([])
        if calculated:
            rows.append([f"{scope} Calculated parameters".strip()])
            rows.extend(
                [parameter["name"], _Formula(str(parameter["formula"])), _parameter_comment(parameter)]
                for parameter in calculated
            )
            rows.append([])
        return rows

    def _input_parameter_row(self, parameter: dict):
        uncertainty = _simapro_uncertainty_type(parameter.get("uncertainty type"))
        amount = parameter.get("amount", parameter.get("loc"))
        return [
            parameter["name"],
            f"{amount:.17g}",
            uncertainty,
            f"{_simapro_dispersion(parameter.get('scale', 1), uncertainty):.12g}",
            f"{parameter.get('min', parameter.get('minimum', 0)):.12g}",
            f"{parameter.get('max', parameter.get('maximum', 0)):.12g}",
            "Yes" if parameter.get("hidden") else "No",
            _parameter_comment(parameter),
        ]

    @staticmethod
    def _parameter_issues(parameters, path: str) -> list[Issue]:
        if parameters is None:
            return []
        if not isinstance(parameters, list):
            return [
                Issue(
                    severity="error",
                    code="simapro_parameters_invalid",
                    message="SimaPro parameters must be a list of dictionaries.",
                    path=path,
                )
            ]

        issues = []
        for index, parameter in enumerate(parameters):
            parameter_path = f"{path}[{index}]"
            if not isinstance(parameter, dict):
                issues.append(
                    Issue(
                        severity="error",
                        code="simapro_parameters_invalid",
                        message="SimaPro parameter must be a dictionary.",
                        path=parameter_path,
                    )
                )
                continue
            if not str(parameter.get("name") or "").strip():
                issues.append(
                    Issue(
                        severity="error",
                        code="simapro_parameters_invalid",
                        message="SimaPro parameter must define a non-empty name.",
                        path=parameter_path,
                    )
                )
            if not parameter.get("formula") and not isinstance(parameter.get("amount", parameter.get("loc")), Real):
                issues.append(
                    Issue(
                        severity="error",
                        code="simapro_parameters_invalid",
                        message="SimaPro input parameter must define a numeric amount.",
                        path=parameter_path,
                    )
                )
        return issues

    def _format_technosphere(self, value: dict) -> str:
        alias = self._foreground_link_names.get(_supplier_identity(value))
        if alias is not None:
            return alias
        return format_simapro_technosphere_name(
            name=value["name"],
            reference_product=value["reference product"],
            location=value.get("location", "GLO"),
            unit=value["unit"],
            profile=self.profile,
        )

    def _bind_ecoinvent_case_foreground_labels(self):
        """Disambiguate exact case variants in an export copy; never consolidate recipes."""
        self._foreground_link_names = {}
        groups, reserved = {}, set()
        for activity in self.inventories:
            identity = _supplier_identity(activity)
            label = _latin1_safe_cell(self._format_technosphere(activity)).casefold()
            groups.setdefault(label, []).append(identity)
            reserved.add(label)
        # Reserve used external labels too. Inputs not matching an exact included
        # contract keep their native background label, even near a local collision.
        for activity in self.inventories:
            for exchange in activity.get("exchanges", []):
                if exchange.get("type") in {"technosphere", "substitution"}:
                    reserved.add(_latin1_safe_cell(self._format_technosphere(exchange)).casefold())
        aliases = {}
        for identities in groups.values():
            if len(set(identities)) == 1:
                # Exact duplicate identities retain the existing category and
                # process-identifier checks; only distinct case variants need aliases.
                continue
            folded = {
                (name.casefold(), product.casefold(), location, unit) for name, product, location, unit in identities
            }
            if len(set(identities)) != len(identities) or len(folded) != 1:
                raise SimaProSerializationError(
                    "Ambiguous ecoinvent foreground SimaPro label: only distinct exact case variants with matching geography/unit may receive export labels."
                )
            for identity in identities:
                label = _ecoinvent_case_foreground_link_name(
                    dict(zip(_ACTIVITY_IDENTITY_FIELDS, identity, strict=True)), self.profile
                )
                wire = _latin1_safe_cell(label).casefold()
                if wire in reserved:
                    raise SimaProSerializationError(
                        "Generated ecoinvent foreground label collides with another supplier."
                    )
                reserved.add(wire)
                aliases[identity] = label
        self._foreground_link_names = aliases

    def _validate_local_link_names(self):
        if self.profile.family == "ecoinvent":
            self._bind_ecoinvent_case_foreground_labels()
            return
        if self.profile.family != "uvek":
            return
        self._foreground_link_names = {}
        local = {}
        groups = {}
        reserved = set()
        for activity in self.inventories:
            key = (_latin1_safe_cell(self._format_technosphere(activity)), normalize_unit(activity["unit"]))
            identity = tuple(activity[field] for field in _ACTIVITY_IDENTITY_FIELDS)
            local.setdefault(key, set()).add(identity)
            groups.setdefault(key[0].casefold(), []).append(identity)
            reserved.add(key[0].casefold())
        for activity in self.inventories:
            for exchange in activity.get("exchanges", []):
                if exchange.get("type") not in {"technosphere", "substitution"}:
                    continue
                key = (_latin1_safe_cell(self._format_technosphere(exchange)), normalize_unit(exchange["unit"]))
                reserved.add(key[0].casefold())
                if key in local and tuple(exchange[field] for field in _ACTIVITY_IDENTITY_FIELDS) not in local[key]:
                    raise SimaProSerializationError(
                        "A supplier conflicts with a foreground SimaPro product name and unit."
                    )
        aliases = {}
        for identities in groups.values():
            if len(identities) == 1:
                continue
            # Distinct reference products may carry different units. Keep names
            # and locations exact; never infer a unit conversion or alias a
            # different background supplier, duplicate identity or case collision.
            if len({(name, location) for name, _product, location, _unit in identities}) != 1 or len(
                {product for _name, product, _location, _unit in identities}
            ) != len(identities):
                raise SimaProSerializationError("Ambiguous foreground SimaPro product name and unit.")
            for identity in identities:
                label = _uvek_foreground_link_name(dict(zip(_ACTIVITY_IDENTITY_FIELDS, identity, strict=True)))
                wire_label = _latin1_safe_cell(label).casefold()
                if wire_label in reserved:
                    raise SimaProSerializationError(
                        "Generated foreground SimaPro alias collides with another supplier."
                    )
                reserved.add(wire_label)
                aliases[identity] = label
        self._foreground_link_names = aliases

    def _comment(self, activity: dict) -> str:
        parts = []
        if activity.get("comment"):
            parts.append(str(activity["comment"]))
        if activity.get("source"):
            parts.append(f"Source: {activity['source']}")
        needs_identity = self.profile.family == "uvek"
        if not needs_identity:
            parsed = parse_simapro_technosphere_name(
                _latin1_safe_cell(self._format_technosphere(activity)),
                unit=activity["unit"],
                profile=self.profile,
            )
            needs_identity = parsed != tuple(activity.get(key) for key in _ACTIVITY_IDENTITY_FIELDS[:3])
        if needs_identity:
            identity = {key: activity.get(key) for key in _ACTIVITY_IDENTITY_FIELDS}
            _validate_activity_identity(identity)
            payload = json.dumps(identity, ensure_ascii=True, separators=(",", ":"))
            encoded = base64.b64encode(payload.encode("utf-8")).decode("ascii")
            if len(encoded) > _ACTIVITY_METADATA_LIMIT:
                raise SimaProSerializationError("Oversized BrightPath activity identity metadata.")
            parts.append(f"[BrightPath activity v1:{encoded}]")
        return " ".join(parts)

    def _process_name(self, activity: dict) -> str:
        metadata = activity.get("simapro metadata", {})
        if isinstance(metadata, dict) and metadata.get("Process name"):
            return str(metadata["Process name"])
        if activity.get("simapro process name"):
            return str(activity["simapro process name"])
        alias = self._foreground_link_names.get(_supplier_identity(activity))
        if alias is not None:
            return alias
        name = str(activity["name"])
        location = str(activity.get("location") or "GLO")
        if self.profile.family == "ecoinvent":
            # Match Premise's legacy display convention without changing the
            # supplier-link naming rules or overriding imported display names.
            product = activity["reference product"]
            suffix = {"cutoff": "Cut-off, U", "consequential": "Conseq, U"}[self.profile.system_model]
            return f"{product} {{{location}}}| {name} | {suffix}"
        return f"{name} {location}"

    def _process_identifier_rows(self, activity: dict):
        metadata = activity.get("simapro metadata", {})
        if isinstance(metadata, dict) and metadata.get("Process identifier") not in (None, ""):
            value = metadata["Process identifier"]
        else:
            value = activity.get("process identifier", activity.get("code", ""))
        return [[_simapro_process_identifier(value, activity)], []]

    def _activity_metadata_rows(self, field_name: str, activity: dict, *, default=None):
        metadata = activity.get("simapro metadata", {})
        if field_name == "Type":
            # ``activity["type"]`` is the canonical Brightway dataset kind
            # (normally ``process``), not SimaPro's process-type field.
            # Preserve an explicit SimaPro value on round trip; otherwise use
            # the importable foreground default.
            if isinstance(metadata, dict) and metadata.get(field_name) not in (None, "", "process"):
                return [[metadata[field_name]], []]
            return [[default or "Unit process"], []]
        if field_name.lower() in activity:
            return [[activity[field_name.lower()]], []]
        if isinstance(metadata, dict) and field_name in metadata:
            return [[metadata[field_name]], []]
        document_metadata = self.document.metadata
        if field_name == "System description" and "system description" in document_metadata:
            return [[document_metadata["system description"]["name"]], []]
        if field_name == "Literature references" and "literature reference" in document_metadata:
            return [[document_metadata["literature reference"]["name"]], []]
        if default is None:
            default = _ACTIVITY_METADATA_DEFAULTS.get(field_name, "")
        return [[default], []]

    def _product_rows(self, dataset_name: str, activity: dict, field_name: str):
        production = find_production_exchange(activity)
        amount = production["amount"]
        if field_name == "Waste treatment":
            amount = abs(amount)
        production["used"] = True
        _category_type, subcategory = _split_simapro_category(production["simapro category"])
        if field_name == "Waste treatment":
            return [
                [
                    dataset_name,
                    self.units[production["unit"]],
                    _exchange_amount(production, amount),
                    production.get("simapro waste type") or "All waste types",
                    subcategory,
                    production.get("comment"),
                ],
                [],
            ]
        return [
            [
                dataset_name,
                self.units[production["unit"]],
                _exchange_amount(production, amount),
                _format_simapro_number(production["allocation"] if production.get("allocation") is not None else 100),
                production.get("simapro waste type") or "not defined",
                subcategory,
                production.get("comment"),
            ],
            [],
        ]

    def _skip_blacklisted_exchange(self, exchange: dict) -> bool:
        """Keep verified UVEK inputs, or refuse; never leave a silent row loss."""
        if not is_blacklisted(exchange, self.profile.family):
            return False
        if self.profile.family != "uvek":
            return True  # Preserve unrelated legacy ecoinvent exclusion behavior.
        if exchange.get("type") == "technosphere" and _supplier_identity(exchange) in self._waste_suppliers:
            # Only a complete included foreground contract wins over a name-only
            # external-background blacklist. Label/category ambiguity was already checked.
            return False
        if exchange.get("type") == "biosphere":
            profile = self.document.context.background.biosphere
            profile_key = (profile.family, profile.version)
            key = (exchange["name"], tuple(exchange.get("categories") or ()), exchange["unit"])
            reviewed = _REVIEWED_UVEK_BLACKLIST_BIOSPHERE.get(profile_key, {})
            if key in reviewed:
                if getattr(self, "_blacklist_catalog_profile", None) != profile_key:
                    try:
                        catalog = PackageCatalogProvider().load_biosphere(profile)
                    except (CatalogNotFoundError, CatalogIntegrityError) as error:
                        raise SimaProSerializationError(
                            f"UVEK SimaPro exact biosphere catalog unavailable for {profile_key!r}; input not omitted."
                        ) from error
                    index = {}
                    for identity in catalog.identities:
                        wire = (identity[0], wire_categories(identity[1]), identity[2])
                        index.setdefault(wire, []).append(identity)
                    self._blacklist_catalog_profile = profile_key
                    self._blacklist_catalog = catalog
                    self._blacklist_wire_index = index
                matches = self._blacklist_wire_index.get(key, ())
                expected_id = reviewed[key]
                if len(matches) == 1 and (
                    expected_id is None or self._blacklist_catalog.references.get(matches[0]) == expected_id
                ):
                    return False
        raise SimaProSerializationError(
            f"UVEK SimaPro has no verified representation for active blacklisted input "
            f"{exchange.get('name')!r}, type={exchange.get('type')!r}, "
            f"unit={exchange.get('unit')!r}, categories={exchange.get('categories')!r}. "
            "Input was not omitted; keep an exact included foreground supplier or provide a verified native representation."
        )

    def _technosphere_rows(self, field_name: str, activity: dict):
        rows = []
        want_energy = field_name == "Electricity/heat"
        for exchange in _simapro_input_exchanges(activity, "technosphere"):
            if (exchange["unit"] in {"megajoule", "kilowatt hour"}) != want_energy:
                continue
            if self._skip_blacklisted_exchange(exchange):
                continue
            if self._supplier_is_waste(exchange):
                continue
            amount = exchange["amount"]
            rows.append(self._technosphere_exchange_row(exchange, amount))
            exchange["used"] = True
        rows.append([])
        return rows

    def _waste_rows(self, activity: dict):
        rows = []
        for exchange in _simapro_input_exchanges(activity, "technosphere"):
            if self._skip_blacklisted_exchange(exchange):
                continue
            if not self._supplier_is_waste(exchange):
                continue
            rendered = _reflect_simapro_exchange(exchange)
            rows.append(self._technosphere_exchange_row(rendered, rendered["amount"]))
            exchange["used"] = True
        rows.append([])
        return rows

    def _supplier_is_waste(self, exchange: dict) -> bool:
        key = _supplier_identity(exchange)
        if key in self._waste_suppliers:
            return self._waste_suppliers[key]
        category = exchange.get("simapro category")
        if category:
            return _split_simapro_category(category)[0] == "waste treatment"
        if self.category_mode is SimaProCategoryMode.INFER_CLASSIFICATIONS:
            raise SimaProSerializationError(
                f"External supplier {key!r} needs an explicit SimaPro category; waste status cannot be inferred from its name."
            )
        return is_a_waste_treatment(exchange["name"], self.profile.family)

    def _technosphere_exchange_row(self, exchange: dict, amount: float):
        uncertainty = _simapro_uncertainty_type(exchange.get("uncertainty type"))
        return [
            self._format_technosphere(exchange),
            self.units[exchange["unit"]],
            _exchange_amount(exchange, amount),
            uncertainty,
            _format_simapro_number(_simapro_dispersion(exchange.get("scale", 1), uncertainty)),
            _format_simapro_number(exchange.get("min", exchange.get("minimum", 0))),
            _format_simapro_number(exchange.get("max", exchange.get("maximum", 0))),
            exchange.get("comment"),
        ]

    def _final_waste_rows(self, activity: dict):
        rows = []
        for exchange in _simapro_input_exchanges(activity, "biosphere", "inventory indicator"):
            row = self._biosphere_exchange_row({**exchange, "categories": ("inventory indicator",)})
            row[1] = exchange.get("simapro subcompartment", "")
            rows.append(row)
            exchange["used"] = True
        rows.append([])
        return rows

    def _biosphere_rows(self, activity: dict, category: str):
        rows = []
        for exchange in _simapro_input_exchanges(activity, "biosphere", category):
            if self._skip_blacklisted_exchange(exchange):
                continue
            rendered = exchange
            if category != "natural resource" and exchange["name"].lower() == "water":
                rendered = _water_emission_in_kilograms(exchange)
            rows.append(self._biosphere_exchange_row(rendered))
            exchange["used"] = True
        rows.append([])
        return rows

    def _biosphere_exchange_row(self, exchange: dict):
        uncertainty = _simapro_uncertainty_type(exchange.get("uncertainty type"))
        categories = exchange["categories"]
        subcompartment = ""
        native_wire_name = None
        if exchange["name"] == "Water" and tuple(categories) == ("water", "fossil well"):
            profile = self.document.context.background.biosphere
            if getattr(self, "_fossil_water_catalog", None) is None:
                self._fossil_water_catalog = PackageCatalogProvider().load_biosphere(profile)
            _require_fossil_water_reference(profile, self._fossil_water_catalog)
            subcompartment = "fossilwater"
        elif len(categories) > 1 and categories[1] not in ("", "unspecified"):
            try:
                subcompartment = self.subcompartments[categories[1]]
            except KeyError as exc:
                native = None
                if is_native_uvek_biosphere(self.document.context.background.biosphere) and (
                    (categories[0] == "air" and categories[1] in {"high. pop.", "low. pop."})
                    or (categories[0] == "water" and categories[1] == "groundwater, long-term")
                ):
                    # These are already wire tokens, not ecoinvent compartment
                    # names. Accept only a unique exact native catalog identity.
                    native = {**exchange, "categories": tuple(categories)}
                    restore_native_categories([{"exchanges": [native]}], self.document.context.background.biosphere)
                expected_root = {"air": "emissions to air", "water": "emissions to water"}.get(categories[0])
                if native is not None and tuple(native["categories"]) == (expected_root, categories[1]):
                    subcompartment = categories[1]
                    native_wire_name = exchange["name"]
                else:
                    raise SimaProSerializationError(
                        f"No SimaPro subcompartment mapping for {categories[1]!r} on {exchange['name']!r}."
                    ) from exc
        # An exact native identity must not inherit a legacy ecoinvent name alias.
        name = (
            native_wire_name if native_wire_name is not None else self.biosphere.get(exchange["name"], exchange["name"])
        )
        name = resolve_ecoinvent_flow_name(exchange, name)
        biosphere = self.document.context.background.biosphere
        if biosphere.family == "ecoinvent" and biosphere.version in SUPPORTED_VERSIONS:
            if self._native_biosphere_names is None:
                provider = self.catalog_provider
                if provider is None:
                    provider = catalog_provider_from_environment()
                catalog = provider.load_biosphere(biosphere)
                if catalog.profile != biosphere:
                    raise SimaProSerializationError(
                        "Native SimaPro names require the exact selected biosphere catalog."
                    )
                self._native_biosphere_names = NativeBiosphereNames(catalog)
            try:
                name = self._native_biosphere_names.label_for_identity(exchange, name)
            except ValueError as exc:
                raise SimaProSerializationError(str(exc)) from exc
        name = self.sodium_identity.wire_name(exchange, name)
        name = self.water_ions.wire_name(exchange, name)
        return [
            name,
            subcompartment,
            self.units[exchange["unit"]],
            _exchange_amount(exchange, exchange["amount"]),
            uncertainty,
            _format_simapro_number(_simapro_dispersion(exchange.get("scale", 1), uncertainty)),
            _format_simapro_number(exchange.get("min", exchange.get("minimum", 0))),
            _format_simapro_number(exchange.get("max", exchange.get("maximum", 0))),
            exchange.get("comment"),
        ]


def _supplier_identity(record: dict) -> tuple:
    return (
        record.get("name"),
        record.get("reference product") or record.get("product"),
        record.get("location", "GLO"),
        record.get("unit"),
    )


def _simapro_activity_is_waste(activity: dict, family: str) -> bool:
    category = find_production_exchange(activity).get("simapro category")
    if category:
        return _split_simapro_category(category)[0] == "waste treatment"
    return is_activity_waste_treatment(activity, family)


def _reflect_simapro_exchange(exchange: dict) -> dict:
    """Reflect a signed quantity and its distribution without changing spread."""
    result = deepcopy(exchange)
    kind = result.get("uncertainty type", 0)
    if kind not in {0, 1, 2, 3, 4, 5}:
        raise SimaProSerializationError(f"Cannot reverse SimaPro exchange uncertainty type {kind!r}.")
    result["amount"] = -result["amount"]
    if kind != 2 and result.get("loc") is not None:
        result["loc"] = -result["loc"]
    if kind == 2 or "negative" in result:
        result["negative"] = result["amount"] < 0
    for lower, upper in (("minimum", "maximum"), ("min", "max")):
        low, high = result.pop(lower, None), result.pop(upper, None)
        if high is not None:
            result[lower] = -high
        if low is not None:
            result[upper] = -low
    if result.get("formula"):
        result["formula"] = f"-({result['formula']})"
    return result


def _water_emission_in_kilograms(exchange: dict) -> dict:
    """Convert an emission's quantity and distribution together on a detached copy.

    Preserve the existing SimaPro water convention (1000 kg/m3), but only
    apply it to volume inputs. No assumption is made for other physical units.
    """
    rendered = deepcopy(exchange)
    unit = rendered["unit"]
    if unit not in {"cubic meter", "kilogram"}:
        raise SimaProSerializationError(f"Cannot convert Water emission from {unit!r} to kilograms.")
    uncertainty = rendered.get("uncertainty type", 0)
    if uncertainty not in {0, 1, 2, 3, 4, 5}:
        raise SimaProSerializationError(f"Unsupported Water emission uncertainty type {uncertainty!r}.")
    if unit == "kilogram":
        return rendered
    factor = 1000.0
    rendered["unit"] = "kilogram"
    rendered["amount"] *= factor
    if rendered.get("formula"):
        rendered["formula"] = f"({rendered['formula']}) * 1000"
    if rendered.get("loc") is not None:
        rendered["loc"] = rendered["loc"] + math.log(factor) if uncertainty == 2 else rendered["loc"] * factor
    if uncertainty == 3 and rendered.get("scale") is not None:
        rendered["scale"] *= factor
    # A lognormal scale is dimensionless and must remain unchanged.
    for bound in ("minimum", "maximum", "min", "max"):
        if rendered.get(bound) is not None:
            rendered[bound] *= factor
    return rendered


_ACTIVITY_METADATA_FIELDS = {
    "Process identifier",
    "Type",
    "Status",
    "Time period",
    "Geography",
    "Record",
    "Generator",
    "Multiple output allocation",
    "Substitution allocation",
    "Waste treatment allocation",
    "Cut off rules",
    "Capital goods",
    "Technology",
    "Representativeness",
    "Boundary with nature",
    "Infrastructure",
    "Date",
    "External documents",
    "System description",
    "Allocation rules",
    "Literature references",
    "Collection method",
    "Data treatment",
    "Verification",
}
_ACTIVITY_METADATA_DEFAULTS = {
    "Time period": "Unspecified",
    "Technology": "Unspecified",
    "Representativeness": "Unspecified",
    "Multiple output allocation": "Unspecified",
    "Substitution allocation": "Unspecified",
    "Waste treatment allocation": "Unspecified",
    "Cut off rules": "Unspecified",
    "Capital goods": "Unspecified",
    "Boundary with nature": "Unspecified",
    "Infrastructure": "No",
}
_EMPTY_SECTIONS = {
    "Avoided products",
    "Final waste flows",
    "Non material emissions",
    "Social issues",
    "Economic issues",
}


def _split_simapro_category(category: str) -> tuple[str, str]:
    return split_simapro_category(category)


def _format_simapro_number(value: Real) -> str:
    number = float(value)
    if number == 0:
        return "0"
    rendered = format(number, _SIMAPRO_NUMBER_FORMAT)
    if "e" not in rendered:
        return rendered
    mantissa, exponent = rendered.split("e", 1)
    return f"{mantissa}E{int(exponent)}"


def _simapro_process_identifier(value, activity: dict) -> str:
    candidate = str(value or "").strip()
    if (
        _SIMAPRO_PROCESS_IDENTIFIER_PATTERN.fullmatch(candidate)
        and int(candidate[8:18]) <= _SIMAPRO_IDENTIFIER_INTEGER_MAX
    ):
        return candidate

    seed = candidate or "|".join(
        str(activity.get(field) or "") for field in ("name", "reference product", "location", "unit")
    )
    digest = hashlib.sha256(seed.encode("utf-8")).digest()
    # Keep the ten-digit numeric component below one billion, comfortably
    # inside the desktop importer's observed signed-32-bit range.
    numeric_suffix = int.from_bytes(digest[:8], "big") % 10**14
    return f"{_SIMAPRO_GENERATED_IDENTIFIER_PREFIX}{numeric_suffix:015d}"


def _restore_simapro_category(dataset: dict, production: dict) -> None:
    category_type = str(dataset.get("simapro metadata", {}).get("Category type") or "").strip()
    categories = production.get("categories") or ()
    if isinstance(categories, str):
        categories = tuple(part for part in re.split(r"[/\\]", categories) if part)
    category_parts = [category_type, *(str(part) for part in categories)]
    production["simapro category"] = "/".join(part for part in category_parts if part)


def _biosphere_key(exchange: dict) -> tuple:
    categories = exchange["categories"]
    return (exchange["name"], categories[0], "unspecified" if len(categories) == 1 else categories[1])


def _apply_biosphere_name_normalizers(exchange: dict, version: str, version_mapping: dict) -> None:
    if _version_tuple(version) < (3, 10):
        return
    category = exchange["categories"][0]
    mapping = {**version_mapping.get("global", {}), **version_mapping.get(category, {})}
    name = mapping.get(exchange["name"], exchange["name"])
    if re.search(r"/m3, .+$", name):
        name = name.split("/m3", 1)[0]
    if name.endswith("/kg"):
        name = name.removesuffix("/kg")
    name = re.sub(r"\s+\(([IVX]+)\)$", r" \1", name)
    if name.endswith(", ion"):
        name = name.removesuffix(", ion") + " ion"
    exchange["name"] = mapping.get(name, name)


def _version_tuple(version: str) -> tuple[int, ...]:
    try:
        return tuple(int(part) for part in version.split("."))
    except ValueError:
        return tuple()


def _simapro_dispersion(scale: float, uncertainty: str) -> float:
    """Use native 2*SD for normal; retain squared geometric SD for lognormal."""
    return 2 * scale if uncertainty == "Normal" else convert_sd_to_sd2(scale, uncertainty)


def _simapro_uncertainty_type(value) -> str:
    return {
        0: "Undefined",
        1: "Undefined",
        2: "Lognormal",
        3: "Normal",
        4: "Uniform",
        5: "Triangle",
    }.get(value, "Undefined")


def _attach_partial_data(exc: Exception, data: list[dict]) -> None:
    try:
        exc.partial_data = deepcopy(data)
    except (AttributeError, TypeError):
        pass


def _read_global_parameter_scopes(path: Path) -> dict[str, str]:
    scopes = {}
    current_scope = ""
    section_scopes = {
        "Database Input parameters": "database",
        "Database Calculated parameters": "database",
        "Project Input parameters": "project",
        "Project Calculated parameters": "project",
    }
    with path.open(encoding="latin-1", newline="") as handle:
        for row in csv.reader(handle, delimiter=";"):
            first = str(row[0] if row else "").strip()
            if first in section_scopes:
                current_scope = section_scopes[first]
            elif not first:
                current_scope = ""
            elif current_scope:
                scopes[first.lower()] = current_scope
    return scopes


def _split_global_parameters(parameters, scopes: dict[str, str]) -> tuple[list[dict] | None, list[dict] | None]:
    if not parameters:
        return None, None
    if isinstance(parameters, dict):
        database_parameters = []
        project_parameters = []
        for name, value in parameters.items():
            parameter = (
                {"name": name, **deepcopy(value)}
                if isinstance(value, dict)
                else {"name": name, "amount": deepcopy(value)}
            )
            target = project_parameters if scopes.get(str(name).lower()) == "project" else database_parameters
            target.append(parameter)
        return database_parameters or None, project_parameters or None
    if isinstance(parameters, list):
        return deepcopy(parameters), None
    return None, None


def _normalize_parameter_identifiers(parameters: list[dict]) -> dict[str, str]:
    for parameter in parameters:
        if isinstance(parameter, dict):
            _restore_parameter_metadata(parameter)
    mapping = {
        str(parameter["name"]): str(parameter["name"]).lower()
        for parameter in parameters
        if isinstance(parameter, dict) and parameter.get("name")
    }
    for parameter in parameters:
        if not isinstance(parameter, dict):
            continue
        name = str(parameter.get("name") or "")
        if name:
            parameter["name"] = mapping[name]
        if parameter.get("formula"):
            parameter["formula"] = _replace_parameter_identifiers(str(parameter["formula"]), mapping)
    return mapping


def _replace_parameter_identifiers(formula: str, mapping: dict[str, str]) -> str:
    result = formula
    for source, target in sorted(mapping.items(), key=lambda item: len(item[0]), reverse=True):
        result = re.sub(
            rf"(?<![A-Za-z0-9_]){re.escape(source)}(?![A-Za-z0-9_])",
            target,
            result,
            flags=re.IGNORECASE,
        )
    return result
