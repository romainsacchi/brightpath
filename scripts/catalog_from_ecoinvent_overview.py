"""Build a local catalog from an official ecoinvent overview or correspondence workbook."""

from __future__ import annotations

import argparse
import warnings
from collections import defaultdict
from contextlib import contextmanager
from pathlib import Path
from uuid import UUID

from openpyxl import load_workbook

from brightpath.background.catalogs import catalog_provider_from_environment
from brightpath.catalogs import write_background_catalog
from brightpath.core.context import BiosphereProfile
from brightpath.models import BackgroundProfile
from brightpath.units import normalize_unit

MODEL_SHEETS = {"cutoff": "cutoffao", "apos": "aposao", "consequential": "consequentialao", "en15804": "en15804ao"}
# Verified against the official 3.6 cut-off and consequential catalog identities.
LOCATION_ALIASES = {
    **{code: f"US-{code}" for code in ("ASCC", "FRCC", "HICC", "RFC", "SERC", "SPP", "TRE")},
    **{f"{code}, US only": f"US-{code}" for code in ("MRO", "NPCC", "WECC")},
    "CSG": "CN-CSG",
    "SGCC": "CN-SGCC",
}


def _normalized(label):
    return "".join(c for c in str(label or "").lower() if c.isalnum())


def _rows(sheet):
    rows = sheet.values
    keys = tuple(map(_normalized, next(rows, ())))
    for row in rows:
        if any(value not in ("", None) for value in row):
            yield dict(zip(keys, row, strict=True))


def _text(row, *names):
    for name in names:
        value = row.get(name)
        if isinstance(value, str) and value.strip():
            return value.strip()
    raise ValueError(f"Missing required value for {', '.join(names)}.")


def _uuid(value):
    return str(UUID(value)) if value else None


def _unique_ids(groups):
    return {key: next(iter(ids)) for key, ids in groups.items() if len(ids) == 1 and None not in ids}


def _supplier_rows(activity_rows, intermediate_sheet=None):
    products = defaultdict(set)
    if intermediate_sheet is not None:
        for row in _rows(intermediate_sheet):
            key = (_text(row, "name"), normalize_unit(_text(row, "unitname", "unit")))
            products[key].add(_uuid(row.get("id")))
    product_ids = _unique_ids(products)
    suppliers = defaultdict(set)
    for row in activity_rows:
        if row.get("group") not in (None, "ReferenceProduct"):
            continue
        name = _text(row, "activityname")
        product = _text(row, "referenceproductname", "productname")
        unit = normalize_unit(_text(row, "unit"))
        location = _text(row, "geography")
        key = name, product, LOCATION_ALIASES.get(location, location), unit
        activity_id = _uuid(row.get("activityuuid") or row.get("activityid"))
        product_id = _uuid(row.get("productuuid")) or product_ids.get((product, unit))
        suppliers[key].add((activity_id, product_id) if activity_id and product_id else None)
    return suppliers


def _correspondence_rows(sheet, version):
    """Read membership of one release without adopting cross-release matches."""
    rows = iter(sheet.values)
    releases = next(rows, ())
    headings = tuple(map(_normalized, next(rows, ())))
    starts = [i for i, heading in enumerate(headings) if heading == "activityuuid"]
    if len(starts) != 2:
        raise ValueError("Expected an activity identity block for each of the two releases.")
    matches = [i for i, start in enumerate(starts) if str(releases[start]).removeprefix("v") == version]
    if len(matches) != 1:
        raise ValueError(f"Correspondence workbook does not identify an exact {version} release block.")
    side = matches[0]
    start = starts[side]
    stop = starts[side + 1] if side + 1 < len(starts) else len(headings)
    required = ("activityuuid", "activityname", "productuuid", "productname", "geography", "unit")
    columns = {field: headings.index(field, start, stop) for field in required}
    missing_location = 0
    for row in rows:
        if row[start] in (None, ""):
            continue
        record = {field: row[column] for field, column in columns.items()}
        if record["geography"] in (None, ""):
            missing_location += 1
            continue
        yield record
    if missing_location:
        warnings.warn(
            f"Skipped {missing_location} correspondence row(s) with no geography for {version} in {sheet.title}.",
            stacklevel=2,
        )


def _flow_rows(sheet):
    flows = defaultdict(set)
    for row in _rows(sheet):
        name = _text(row, "name")
        compartment = _text(row, "compartment")
        subcompartment = row.get("subcompartment")
        categories = (
            (compartment, subcompartment.strip()) if subcompartment not in (None, "", "unspecified") else (compartment,)
        )
        identity = name, categories, normalize_unit(_text(row, "unitname", "unit"))
        flows[identity].add(_uuid(row.get("id")))
    return flows


def build_catalog(workbook, profile, output_dir, *, biosphere_provider=None):
    """Write only identities, preserving explicit profile and available UUIDs."""
    profile = profile.normalized()
    if profile.family != "ecoinvent":
        raise ValueError("Publisher overviews can identify only ecoinvent profiles.")
    with _opened_workbook(workbook) as source:
        sheets = {_normalized(sheet.title): sheet for sheet in source.worksheets}
        model = profile.system_model
        activity = sheets.get(MODEL_SHEETS[model])
        if activity is None and "activityoverview" in sheets:
            activity = sheets["activityoverview"]
            columns = set(next(_rows(activity), {}))
            signatures = {
                "cutoff": "cutoffclassification",
                "apos": "aposclassification",
                "consequential": "technologylevel",
            }
            if signatures.get(model) not in columns:
                raise ValueError(f"Activity Overview does not identify the requested {model} system model.")
        elementary = sheets.get("elementaryexchanges")
        if activity is not None and elementary is not None:
            suppliers = _supplier_rows(_rows(activity), sheets.get("intermediateexchanges"))
            flow_records = _flow_rows(elementary)
            flows, flow_ids = flow_records, _unique_ids(flow_records)
        elif model in sheets:
            suppliers = _supplier_rows(_correspondence_rows(sheets[model], profile.version))
            provider = biosphere_provider or catalog_provider_from_environment()
            requested = BiosphereProfile("ecoinvent", profile.version)
            exact = provider.load_biosphere(requested)
            if exact.profile != requested:
                raise ValueError(f"Provider did not return the exact {requested.label()} biosphere.")
            flows, flow_ids = exact.identities, exact.references
        else:
            raise ValueError("Expected a model-specific overview or correspondence sheet.")
    if not suppliers or not flows:
        raise ValueError("Refusing to write an empty catalog axis.")
    return write_background_catalog(
        profile,
        technosphere=suppliers,
        biosphere=flows,
        technosphere_references=_unique_ids(suppliers),
        biosphere_references=flow_ids,
        output_dir=output_dir,
    )


@contextmanager
def _opened_workbook(path):
    workbook = load_workbook(path, read_only=True, data_only=True)
    try:
        yield workbook
    finally:
        workbook.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workbook", type=Path)
    parser.add_argument("--version", required=True, help="Exact release identified in the publisher's workbook.")
    parser.add_argument("--system-model", required=True, choices=MODEL_SHEETS)
    parser.add_argument("--output-dir", required=True, type=Path)
    args = parser.parse_args()
    print(
        build_catalog(args.workbook, BackgroundProfile("ecoinvent", args.version, args.system_model), args.output_dir)
    )
