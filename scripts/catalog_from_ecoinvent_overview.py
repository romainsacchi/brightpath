"""Build a local BrightPath identity catalog from an official ecoinvent overview workbook."""

from __future__ import annotations

import argparse
from collections import defaultdict
from contextlib import contextmanager
from pathlib import Path
from uuid import UUID

from openpyxl import load_workbook

from brightpath.catalogs import write_background_catalog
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


def _supplier_rows(activity_sheet, intermediate_sheet):
    products = defaultdict(set)
    if intermediate_sheet is not None:
        for row in _rows(intermediate_sheet):
            key = (_text(row, "name"), normalize_unit(_text(row, "unitname", "unit")))
            products[key].add(_uuid(row.get("id")))
    product_ids = _unique_ids(products)
    suppliers = defaultdict(set)
    for row in _rows(activity_sheet):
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


def build_catalog(workbook, profile, output_dir):
    """Write only identities, preserving explicit profile and available UUIDs."""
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
        if activity is None or elementary is None:
            raise ValueError("Expected a model-specific activity overview and an elementary exchange sheet.")
        suppliers = _supplier_rows(activity, sheets.get("intermediateexchanges"))
        flows = _flow_rows(elementary)
    if not suppliers or not flows:
        raise ValueError("Refusing to write an empty catalog axis.")
    return write_background_catalog(
        profile,
        technosphere=suppliers,
        biosphere=flows,
        technosphere_references=_unique_ids(suppliers),
        biosphere_references=_unique_ids(flows),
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
