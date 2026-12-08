"""Build a local identity catalog directly from an extracted linked ecoinvent EcoSpold2 release."""

from __future__ import annotations

import argparse
import csv
import re
from pathlib import Path
from uuid import UUID
from warnings import warn

from lxml import etree

from brightpath.background.downgrade_candidates import ecoinvent_release_order
from brightpath.catalogs import catalog_filename, write_background_catalog
from brightpath.models import BackgroundProfile
from brightpath.profiles.ecoinvent import ECOSPOLD_SYSTEM_MODELS
from brightpath.units import normalize_unit

NS = {"es": "http://www.EcoInvent.org/EcoSpold02"}
LOOKUP_NAMES = ("FilenameToActivityLookup.csv", "FilenameToActivtiyLookup.csv")


def _master_file(master, name):
    path = master / f"{name}.xml"
    if not path.is_file():
        path = master / f"Valid{name}.xml"
    return path


def _elements(master, file_name, tag):
    path = _master_file(master, file_name)
    parser = etree.XMLParser(resolve_entities=False, no_network=True, load_dtd=False)
    records = etree.parse(path, parser).findall(f"es:{tag}", NS)
    if not records:
        raise ValueError(f"No {tag} records found in {path.name}.")
    return records


def _text(record, path):
    value = record.findtext(path, namespaces=NS)
    if value is None or not value.strip():
        raise ValueError(f"Missing {path} for master data record {record.get('id')!r}.")
    return value


def _uuid(value):
    if value is None:
        raise ValueError("Missing UUID in release metadata.")
    return str(UUID(value))


def _ids(filename):
    path = Path(filename)
    if path.name != filename or path.suffix.lower() != ".spold":
        raise ValueError("Expected a linked activity–product EcoSpold2 filename.")
    parts = path.stem.split("_")
    if len(parts) != 2:
        raise ValueError("The release must contain linked activity–product filename pairs.")
    return tuple(map(_uuid, parts))


def _unique(registry, identity, reference):
    previous = registry.setdefault(identity, reference)
    if previous != reference:
        raise ValueError(f"The release has an ambiguous reference for {identity!r}.")


def _elementary_flows(master):
    for element in _elements(master, "ElementaryExchanges", "elementaryExchange"):
        name = _text(element, "es:name")
        compartment = _text(element, "es:compartment/es:compartment")
        subcompartment = element.findtext("es:compartment/es:subcompartment", namespaces=NS)
        categories = (
            (compartment, subcompartment) if subcompartment and subcompartment != "unspecified" else (compartment,)
        )
        yield (name, categories, normalize_unit(_text(element, "es:unitName"))), _uuid(element.get("id"))


def _lookup_rows(lookup):
    with lookup.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream, delimiter=";", strict=True)
        if not {"Filename", "ActivityName", "Location", "ReferenceProduct"}.issubset(reader.fieldnames or ()):
            raise ValueError(f"Unexpected columns in {lookup.name}.")
        for row in reader:
            columns = tuple(row[key] for key in ("Filename", "ActivityName", "Location", "ReferenceProduct"))
            if not all(isinstance(value, str) and value.strip() for value in columns):
                raise ValueError(f"An incomplete activity lookup row was found in {lookup.name}.")
            yield columns


def _dataset_model(path, activity):
    # Some historical linked archives retain an undefined parent in ActivityIndex,
    # but the individual linked child dataset declares its actual model.
    parser = etree.XMLParser(resolve_entities=False, no_network=True, load_dtd=False)
    root = etree.parse(path, parser).getroot()
    records = [
        record for tag in ("activityDataset", "childActivityDataset") for record in root.findall(f"es:{tag}", NS)
    ]
    if len(records) != 1:
        raise ValueError(f"Expected one linked dataset in {path.name}.")
    description = records[0].find("es:activityDescription/es:activity", NS)
    model = records[0].find("es:modellingAndValidation/es:representativeness", NS)
    if description is None or _uuid(description.get("id")) != activity or model is None:
        raise ValueError(f"The activity or system model could not be verified in {path.name}.")
    return _uuid(model.get("systemModelId"))


def _technosphere(root, master, system_model, skip_index_only=()):
    products = {
        _uuid(element.get("id")): (_text(element, "es:name"), normalize_unit(_text(element, "es:unitName")))
        for element in _elements(master, "IntermediateExchanges", "intermediateExchange")
    }
    models = {
        _uuid(element.get("id"))
        for element in _elements(master, "SystemModels", "systemModel")
        if _text(element, "es:name").strip().casefold() in ECOSPOLD_SYSTEM_MODELS[system_model]
    }
    if not models:
        raise ValueError(f"The archive does not declare the {system_model} system model.")
    activities = {
        _uuid(element.get("id")): element for element in _elements(master, "ActivityIndex", "activityIndexEntry")
    }
    datasets_dir = root / "datasets"
    has_dataset_dir = datasets_dir.is_dir()
    datasets = (
        {path.name for path in datasets_dir.iterdir() if path.is_file() and path.suffix.lower() == ".spold"}
        if has_dataset_dir
        else set()
    )
    lookup = next((root / name for name in LOOKUP_NAMES if (root / name).is_file()), None)
    if lookup is None and not datasets:
        raise ValueError("Expected an archive activity lookup or its original linked datasets directory.")

    def fallback_rows():
        names = {
            _uuid(element.get("id")): _text(element, "es:name")
            for element in _elements(master, "ActivityNames", "activityName")
        }
        locations = {
            _uuid(element.get("id")): _text(element, "es:shortname")
            for element in _elements(master, "Geographies", "geography")
        }
        for filename in sorted(datasets):
            activity, product = _ids(filename)
            index = activities[activity]
            yield filename, names[_uuid(index.get("activityNameId"))], locations[
                _uuid(index.get("geographyId"))
            ], products[product][0]

    skipped = set(skip_index_only)
    if skipped and (lookup is None or not has_dataset_dir):
        raise ValueError("Skipping a stale index row requires the extracted datasets and release index.")
    for filename in skipped:
        _ids(filename)
    registry = {}
    observed = set()
    for filename, name, location, product_name in _lookup_rows(lookup) if lookup is not None else fallback_rows():
        if filename in observed:
            raise ValueError(f"Duplicate activity filename in the release index: {filename}.")
        observed.add(filename)
        if filename in skipped:
            continue
        activity, product = _ids(filename)
        index = activities.get(activity)
        model = index.get("systemModelId") if index is not None else None
        if model not in models and (
            filename not in datasets or _dataset_model(datasets_dir / filename, activity) not in models
        ):
            raise ValueError(f"Activity {activity} is not registered in the declared {system_model} model.")
        if product not in products:
            raise ValueError(f"Reference product {product} is missing from the archive master list.")
        unit = products[product][1]
        _unique(registry, (name, product_name, location, unit), (activity, product))
    if skipped - (observed - datasets):
        raise ValueError("Every skipped filename must exist only in the release index, not in the archive.")
    if not registry or (has_dataset_dir and datasets != observed - skipped):
        raise ValueError("The linked dataset filenames do not match the release index.")
    if skipped:
        warn(f"Excluded {len(skipped)} explicitly identified stale release index row(s).", stacklevel=2)
    return registry


def build_catalog(root, profile, output_dir, *, skip_index_only=()):
    """Write an exact-profile catalog from linked archive metadata without copying inventory amounts."""
    profile = profile.normalized()
    if profile.family != "ecoinvent" or ecoinvent_release_order(profile.version) is None:
        raise ValueError("Provide an exact numeric ecoinvent release.")
    if profile.system_model not in ECOSPOLD_SYSTEM_MODELS:
        raise ValueError("Provide a supported linked ecoinvent system model.")
    declared = re.match(r"^ecoinvent (\d+(?:\.\d+)*)_", root.name, re.IGNORECASE)
    if declared and declared[1] != profile.version:
        raise ValueError("The release in the directory name does not match the requested version.")
    if (output_dir / catalog_filename(profile)).exists():
        raise FileExistsError("The exact output catalog already exists.")
    master = root / "MasterData"
    biosphere = {}
    for identity, reference in _elementary_flows(master):
        _unique(biosphere, identity, reference)
    technosphere = _technosphere(root, master, profile.system_model, skip_index_only)
    return write_background_catalog(
        profile,
        technosphere=technosphere,
        biosphere=biosphere,
        technosphere_references=technosphere,
        biosphere_references=biosphere,
        output_dir=output_dir,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("release_dir", type=Path)
    parser.add_argument("--version", required=True)
    parser.add_argument("--system-model", choices=ECOSPOLD_SYSTEM_MODELS, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument(
        "--skip-index-only-filename",
        action="append",
        default=[],
        help="Exclude one independently confirmed stale lookup entry that has no file in the complete source archive.",
    )
    args = parser.parse_args()
    profile = BackgroundProfile("ecoinvent", args.version, args.system_model)
    print(build_catalog(args.release_dir, profile, args.output_dir, skip_index_only=args.skip_index_only_filename))


if __name__ == "__main__":
    main()
