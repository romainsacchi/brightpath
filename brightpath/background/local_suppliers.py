"""Attach selected, user-provided linked ecoinvent suppliers before downgrading."""

from collections import deque
from math import isfinite
from pathlib import Path
from uuid import UUID

from lxml import etree

from brightpath.background.downgrade_candidates import forced_downgrade_context_error
from brightpath.background.forced_downgrade import _identity, _read_catalog
from brightpath.formats.ecospold2 import _find, _findall, _first_text, _parse_dataset, _parse_xml
from brightpath.profiles.ecoinvent import ECOSPOLD_SYSTEM_MODELS


def _read_supplier(path, identity, reference, model, source_by_reference):
    try:
        root = _parse_xml(path.read_bytes())
    except etree.XMLSyntaxError as error:
        raise ValueError(f"Invalid native EcoSpold2 supplier file {path.name}.") from error
    records = _findall(root, "es:activityDataset") + _findall(root, "es:childActivityDataset")
    if len(records) != 1:
        raise ValueError(f"Expected one original linked supply dataset in {path.name}.")
    record = records[0]
    system_model = _find(record, "es:modellingAndValidation/es:representativeness")
    model_name = _first_text(system_model, "es:systemModelName").strip().casefold()
    if model_name not in ECOSPOLD_SYSTEM_MODELS.get(model, ()):
        raise ValueError(f"Local supplier {path.name} does not declare the {model} system model.")
    dataset = _parse_dataset(record, path.name)
    productions = [exchange for exchange in dataset["exchanges"] if exchange["type"] == "production"]
    if len(productions) != 1 or (dataset["activity"], productions[0]["flow"]) != reference:
        raise ValueError(f"Local supplier {path.name} does not have the expected single reference output.")
    if _identity(dataset, "technosphere") != identity:
        raise ValueError(f"Local supplier {path.name} does not match the exact source catalog identity.")
    # The UUID remains in code and ecospold2.activity_id. A top-level
    # 'activity' field is interpreted as a new block by Brightway readers.
    dataset.pop("activity")
    for exchange in dataset["exchanges"]:
        if not isfinite(exchange["amount"]):
            raise ValueError(f"Local supplier {path.name} contains a non-finite exchange amount.")
        if exchange["type"] not in {"technosphere", "substitution"}:
            continue
        key = source_by_reference.get((exchange["activity"], exchange["flow"]))
        if key is None or _identity({**exchange, "location": key[2]}, "technosphere")[1:] != key[1:]:
            raise ValueError(f"Local supplier {path.name} has an input that cannot be verified in the source catalog.")
        exchange.update(name=key[0], product=key[1], location=key[2], unit=key[3])
        exchange["reference product"] = key[1]
    return dataset


def attach_local_suppliers(document, directory, target, provider):
    """Return an inventory with reachable local suppliers and the input files used.

    Only exact, model-matched source suppliers absent from the target are
    eligible. This stage does not apply the migration or copy files elsewhere.
    """
    source = document.context.background
    scope_error = forced_downgrade_context_error(source, target)
    if scope_error or source.technosphere == target.technosphere:
        raise ValueError(scope_error or "Local suppliers require an older technosphere target.")
    root = Path(directory).expanduser()
    if not root.is_dir():
        raise ValueError("Local suppliers must be in a directory of original linked EcoSpold2 files.")
    if (root / "datasets").is_dir():
        root = root / "datasets"
    newer, older = (_read_catalog(provider, "technosphere", context.technosphere) for context in (source, target))
    model = source.technosphere.system_model
    source_by_reference = {reference: identity for identity, reference in newer.references.items()}
    data = document.data
    known = {_identity(dataset, "technosphere") for dataset in data}
    queue = deque(data)
    imported = {}
    files = []
    while queue:
        for exchange in queue.popleft().get("exchanges", ()):
            if exchange.get("type") not in {"technosphere", "substitution"}:
                continue
            key = _identity(exchange, "technosphere")
            if key in known or key in older.identities:
                continue
            if not (reference := newer.references.get(key)):
                continue
            activity, product = (UUID(value) for value in reference)
            path = root / f"{activity}_{product}.spold"
            if not path.is_file():
                continue
            dataset = _read_supplier(path, key, reference, model, source_by_reference)
            imported[key] = reference
            known.add(key)
            queue.append(dataset)
            data.append(dataset)
            files.append(path.resolve())

    if not imported:
        return document, ()
    for dataset in data:
        for exchange in dataset.get("exchanges", ()):
            if exchange.get("type") not in {"technosphere", "substitution"}:
                continue
            if reference := imported.get(_identity(exchange, "technosphere")):
                exchange.pop("input", None)
                exchange.update(activity=reference[0], flow=reference[1], database=document.database_name)
    return document.replace(data=data), tuple(files)
