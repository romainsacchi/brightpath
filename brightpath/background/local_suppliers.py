"""Attach selected, user-provided linked ecoinvent suppliers before downgrading."""

from collections import Counter, deque
from math import isfinite
from pathlib import Path
from uuid import UUID

from lxml import etree

from brightpath.background.catalogs import CatalogNotFoundError
from brightpath.background.downgrade_candidates import (
    DowngradeCandidates,
    _supplier_label_key,
    forced_downgrade_contexts,
)
from brightpath.background.forced_downgrade import _choose, _correspondence_maps, _identity, _read_catalog
from brightpath.background.supplier_snapshots import read_snapshot_index, snapshot_dataset
from brightpath.core.reports import Issue, Severity, StageKind, StageReport
from brightpath.profiles.ecoinvent import ECOSPOLD_SYSTEM_MODELS
from brightpath.units import normalize_unit


def _supplier_directory(directory):
    root = Path(directory).expanduser()
    if not root.is_dir():
        raise ValueError("Local suppliers require a linked EcoSpold2 directory or a local supplier snapshot file.")
    return root / "datasets" if (root / "datasets").is_dir() else root


def _supplier_file(root, reference):
    activity, product = (UUID(value) for value in reference)
    return root / f"{activity}_{product}.spold"


def _inert_zero_placeholder(exchange):
    return (
        exchange["amount"] == 0
        and not exchange.get("formula")
        and not exchange.get("variable name")
        and exchange.get("uncertainty type", 0) in {0, 1}
    )


def _read_supplier(path, identity, reference, model, source_by_reference, *, snapshot=False):
    from brightpath.formats.ecospold2 import _find, _findall, _first_text, _parse_dataset, _parse_xml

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
    primary = [exchange for exchange in productions if exchange["flow"] == reference[1] and exchange["amount"] != 0]

    def can_exclude(exchange):
        return exchange["amount"] == 0 and (snapshot or _inert_zero_placeholder(exchange))

    if (
        dataset["activity"] != reference[0]
        or len(primary) != 1
        or any(exchange is not primary[0] and not can_exclude(exchange) for exchange in productions)
    ):
        raise ValueError(f"Local supplier {path.name} does not have the expected single reference output.")
    # Some older linked files leave zero-valued rows for the other products.
    # The exact output is anchored by the reference product UUID in the filename.
    dataset.update(unit=primary[0]["unit"])
    dataset["reference product"] = primary[0]["name"]
    if _supplier_label_key(_identity(dataset, "technosphere")) != _supplier_label_key(identity):
        raise ValueError(f"Local supplier {path.name} does not match the exact source catalog identity.")
    name, product, location, unit = identity
    dataset.update(name=name, location=location, unit=unit)
    dataset["reference product"] = product
    primary[0].update(name=product, unit=unit)
    primary[0]["reference product"] = product
    # The UUID remains in code and ecospold2.activity_id. A top-level
    # 'activity' field is interpreted as a new block by Brightway readers.
    dataset.pop("activity")
    retained, excluded = [], []
    for exchange in dataset["exchanges"]:
        if not isfinite(exchange["amount"]):
            raise ValueError(f"Local supplier {path.name} contains a non-finite exchange amount.")
        if exchange["type"] == "production" and exchange is not primary[0]:
            excluded.append(exchange)
            continue
        if exchange["type"] not in {"technosphere", "substitution"}:
            retained.append(exchange)
            continue
        key = source_by_reference.get((exchange["activity"], exchange["flow"]))
        if key is None or (
            _supplier_label_key(_identity({**exchange, "location": key[2]}, "technosphere"))[1:]
            != _supplier_label_key(key)[1:]
        ):
            if can_exclude(exchange):
                excluded.append(exchange)
                continue
            raise ValueError(f"Local supplier {path.name} has an input that cannot be verified in the source catalog.")
        exchange.update(name=key[0], product=key[1], location=key[2], unit=key[3])
        exchange["reference product"] = key[1]
        retained.append(exchange)
    if excluded:
        dataset["ecospold2"]["ignored_zero_placeholders"] = len(excluded)
        dataset["exchanges"] = retained
    if snapshot:
        dynamic = sum(not _inert_zero_placeholder(exchange) for exchange in excluded)
        uncertain = sum(exchange.get("uncertainty type", 0) not in {0, 1} for exchange in excluded)
        formulas = sum(bool(exchange.pop("formula", None)) for exchange in retained)
        variables = sum(bool(exchange.pop("variable name", None)) for exchange in retained)
        parameters = len(dataset.pop("parameters", ()))
        dataset["ecospold2"]["fixed_amount_snapshot"] = {
            "retained_exchange_formulas_removed": formulas,
            "retained_exchange_variables_removed": variables,
            "parameters_removed": parameters,
            "dynamic_zero_placeholders_excluded": dynamic,
            "uncertain_zero_placeholders_excluded": uncertain,
        }
    return dataset


def attach_local_suppliers(document, directory, target, provider, *, snapshot=False, overrides=None):
    """Return an inventory with reachable local suppliers and the input files used.

    Only verified source suppliers with no forced or reviewed target match
    are eligible. This stage does not apply the migration or copy files elsewhere.
    The snapshot option uses the archived numerical amounts without formulas.
    """
    data = document.data
    files = _attach_local_supplier_data(
        data,
        document.database_name,
        document.context.background,
        directory,
        target,
        provider,
        snapshot=snapshot,
        overrides=overrides,
    )
    return (document.replace(data=data), files) if files else (document, ())


def _restore_archived_biosphere_labels(dataset, by_reference):
    """Restore release spelling for a UUID-verified whitespace-only difference."""

    def clean(identity):
        return (identity[0].strip(), tuple(part.strip() for part in identity[1]), identity[2])

    count = 0
    for exchange in dataset["exchanges"]:
        if exchange["type"] != "biosphere" or not (key := by_reference.get(exchange.get("flow"))):
            continue
        original = _identity(exchange, "biosphere")
        if original != key and clean(original) == clean(key):
            exchange.update(name=key[0], categories=key[1], unit=key[2])
            count += 1
    if count:
        dataset["ecospold2"]["verified_biosphere_label_restorations"] = count


def _attach_local_supplier_data(
    data, database_name, source, directory, target, provider, *, snapshot, overrides, foreground_targets=()
):
    from brightpath.formats.ecospold2 import _stable_uuid

    if len(forced_downgrade_contexts(source, target)) != 2 or source.technosphere == target.technosphere:
        raise ValueError("Local suppliers require one adjacent technosphere downgrade step.")
    path = Path(directory).expanduser()
    model_snapshot = read_snapshot_index(path, source.technosphere) if path.is_file() else None
    root = _supplier_directory(path) if model_snapshot is None else None
    newer, older = (_read_catalog(provider, "technosphere", context.technosphere) for context in (source, target))
    index = DowngradeCandidates(technosphere=older)
    correspondences = _correspondence_maps(source.technosphere, target.technosphere, "technosphere", adjacent_only=True)
    matched = set(older.identities)
    if overrides is not None and (overrides.source, overrides.target) == (source, target):
        matched.update(rule.source for rule in overrides.replacements if rule.axis == "technosphere")
    model = source.technosphere.system_model
    source_by_reference = {reference: identity for identity, reference in newer.references.items()}
    source_bio_by_reference = None
    known = {_identity(dataset, "technosphere") for dataset in data}
    known.update((*key[:-1], normalize_unit(key[-1])) for key in foreground_targets)
    queue = deque(data)
    imported = {}
    files = []
    while queue:
        for exchange in queue.popleft().get("exchanges", ()):
            if exchange.get("type") not in {"technosphere", "substitution"}:
                continue
            key = _identity(exchange, "technosphere")
            if key in known or key in matched:
                continue
            if not (reference := newer.references.get(key)):
                continue
            if _choose(index, key, "technosphere", correspondences, reference) is not None:
                matched.add(key)
                continue
            if model_snapshot is None:
                path = _supplier_file(root, reference)
                if not path.is_file():
                    continue
                dataset = _read_supplier(path, key, reference, model, source_by_reference, snapshot=snapshot)
            else:
                if reference not in model_snapshot:
                    continue
                if source_bio_by_reference is None:
                    biosphere = _read_catalog(provider, "biosphere", source.biosphere)
                    source_bio_by_reference = {ref: identity for identity, ref in biosphere.references.items()}
                dataset = snapshot_dataset(
                    model_snapshot[reference], reference, source_by_reference, source_bio_by_reference
                )
            if any(exchange["type"] == "biosphere" for exchange in dataset["exchanges"]):
                if source.biosphere.version != source.technosphere.version:
                    raise ValueError(
                        "A local supplier's elementary flows must enter at their original biosphere release."
                    )
                if model_snapshot is None:
                    if source_bio_by_reference is None:
                        try:
                            catalog = _read_catalog(provider, "biosphere", source.biosphere)
                            source_bio_by_reference = {ref: key for key, ref in catalog.references.items()}
                        except CatalogNotFoundError:
                            source_bio_by_reference = {}
                    _restore_archived_biosphere_labels(dataset, source_bio_by_reference)
            # A linked release can have several files with the same activity UUID
            # but different reference products. Foreground IDs must be unique.
            local_id = _stable_uuid("local-ecoinvent-supplier", source.technosphere.label(), *reference)
            dataset["code"] = local_id
            dataset["ecospold2"].update(source_activity_id=reference[0], activity_id=local_id)
            imported[key] = (local_id, reference[1])
            known.add(key)
            queue.append(dataset)
            data.append(dataset)
            files.append(path.resolve())

    if not imported:
        return ()
    for dataset in data:
        for exchange in dataset.get("exchanges", ()):
            if exchange.get("type") not in {"technosphere", "substitution"}:
                continue
            if reference := imported.get(_identity(exchange, "technosphere")):
                exchange.pop("input", None)
                exchange.update(activity=reference[0], flow=reference[1], database=database_name)
    return tuple(files)


def _local_supplier_stage(data, files, source, target):
    ignored, brightway_count, restored_labels, snapshot_counts = 0, 0, 0, Counter()
    for row in data[-len(files) :] if files else ():
        metadata = row["ecospold2"]
        brightway_count += bool(metadata.get("linked_brightway_snapshot"))
        ignored += metadata.get("ignored_zero_placeholders", 0)
        restored_labels += metadata.get("verified_biosphere_label_restorations", 0)
        snapshot_counts.update(metadata.get("fixed_amount_snapshot", {}))
    issues = ()
    metrics = {
        "source": source.technosphere.version,
        "target": target.technosphere.version,
        "suppliers_carried_forward_as_foreground": len(files),
        "zero_placeholders_excluded": ignored,
    }
    if restored_labels:
        metrics["verified_biosphere_label_restorations"] = restored_labels
    if snapshot_counts:
        metrics["fixed_amount_snapshot"] = dict(snapshot_counts)
        issues = (
            Issue(
                Severity.WARNING,
                "migration.local_supplier_fixed_snapshot",
                "Imported local suppliers use the archived numerical amounts. Formulas and unused zero rows "
                "with uncertainty are not carried across.",
                StageKind.RECONCILE,
                details=dict(snapshot_counts),
            ),
        )
    if brightway_count:
        metrics["brightway_snapshot_suppliers"] = brightway_count
        issues += (
            Issue(
                Severity.WARNING,
                "migration.local_supplier_brightway_snapshot",
                "Imported Brightway suppliers carry the stored amounts and uncertainty fields, not formulas or parameters.",
                StageKind.RECONCILE,
            ),
        )
    return StageReport(StageKind.RECONCILE, label="local ecoinvent suppliers", issues=issues, metrics=metrics)
