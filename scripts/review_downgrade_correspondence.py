"""Build local downgrade overrides from verified same-dataset rows in ecoinvent correspondences."""

from __future__ import annotations

import argparse
import json
from collections import defaultdict
from functools import lru_cache
from hashlib import file_digest
from pathlib import Path

from brightpath.background.catalogs import CatalogNotFoundError, catalog_provider_from_environment
from brightpath.background.downgrade_candidates import (
    DowngradeCandidates,
    ecoinvent_release_order,
    forced_downgrade_context_error,
)
from brightpath.background.forced_downgrade import _choose, _correspondence_maps, _read_catalog
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile
from brightpath.core.downgrade import DowngradeOverride, DowngradeOverrides
from brightpath.units import normalize_unit
from scripts.catalog_from_ecoinvent_overview import LOCATION_ALIASES, _normalized, _opened_workbook

_HEADER_ALIASES = {"activityid": "activityuuid", "productid": "productuuid"}
_RENAME_STATUS = {"activity name changed", "product name changed"}
_KEEP_AUTOMATIC = {"exact_identity", "reviewed_correspondence", "same_activity_and_product_uuid"}


def _version(value):
    return str(value).strip().lower().removeprefix("ei").removeprefix("v")


def _blocks(sheet):
    rows = iter(sheet.values)
    versions = next(rows, ())
    for _ in range(4):
        current = next(rows, ())
        headers = tuple(_HEADER_ALIASES.get(key, key) for key in map(_normalized, current))
        begins = tuple(i for i, name in enumerate(headers) if name == "activityuuid")
        if len(begins) == 2:
            break
        versions = current
    else:
        raise ValueError(f"Expected two activity blocks in {sheet.title}.")
    left, right = begins
    fields = ("activityuuid", "activityname", "productuuid", "productname", "geography", "unit", "specialactivitytype")

    def column(field, start, stop):
        if field == "productuuid" and field not in headers[start:stop]:
            return None
        return headers.index(field, start, stop)

    indexes = tuple(
        tuple(column(field, start, stop) for field in fields) for start, stop in ((left, right), (right, len(headers)))
    )
    right_version = versions[right]
    if right_version is None and "directmatch" in headers and str(versions[right - 1]).lower().startswith("eiv"):
        # Early tables place the newer release label over the replacement-share column.
        right_version = versions[right - 1]
    return (_version(versions[left]), _version(right_version)), indexes, headers, rows


def _evidence(columns):
    def one(value):
        return not isinstance(value, bool) and value == 1

    if "directmatch" in columns:
        direct, amount, deleted, count = (
            columns.index(label)
            for label in (
                "directmatch",
                "amountofthereplacement",
                "datasethasbeendeletednoreplacementsuggested",
                "replacedbyhowmanyactivities",
            )
        )
        return lambda r: (
            r[direct] in (1, True) and one(r[amount]) and not r[deleted] and (r[count] is None or one(r[count]))
        )

    status, same = (columns.index(value) for value in ("status", "themappeddatasetsrepresentthesamedataset"))
    amount = columns.index("replacementamount" if "replacementamount" in columns else "replacementshare")

    def valid(row):
        statuses = [item.strip().lower() for item in str(row[status]).split(",")]
        return (
            row[same] is True
            and one(row[amount])
            and statuses[0] == "same dataset available"
            and set(statuses[1:]) <= _RENAME_STATUS
        )

    return valid


def _catalog_identity(side):
    _act_id, name, _product_id, product, location, unit, _kind = side
    return name, product, LOCATION_ALIASES.get(location, location), normalize_unit(unit)


def _verified_pair(old_catalog, new_catalog, old_key, new_key, before, after):
    if old_key not in old_catalog.identities or new_key not in new_catalog.identities:
        return False
    old = old_catalog.references.get(old_key)
    new = new_catalog.references.get(new_key)
    if before[2] is not None and after[2] is not None:
        return old == before[:3:2] and new == after[:3:2]
    # Older workbooks omit product UUIDs. Never treat a product rename as an exact match there.
    return (
        old_key[1] == new_key[1]
        and (old is None or old[0] == before[0])
        and (new is None or new[0] == after[0])
        and (old is None or new is None or old[1] == new[1])
    )


def _rename_rows(sheet, catalogs):
    """Return only unique pairs with an unchanged product, unit, location and activity type."""
    (older, newer), indexes, columns, rows = _blocks(sheet)
    old_catalog, new_catalog = catalogs(older), catalogs(newer)
    approved = _evidence(columns)
    destinations, origins = defaultdict(set), defaultdict(set)
    older_identities, newer_identities = defaultdict(set), defaultdict(set)
    proposals, rejected = [], set()
    for row in rows:
        before, after = (tuple(row[i] if i is not None else None for i in side) for side in indexes)
        old_ref, new_ref = ((side[0], side[2] or side[3]) for side in (before, after))
        if not all(old_ref) or not all(new_ref):
            continue
        destinations[old_ref].add(new_ref)
        origins[new_ref].add(old_ref)
        old_key, new_key = map(_catalog_identity, (before, after))
        older_identities[old_key].add(old_ref)
        newer_identities[new_key].add(new_ref)
        if not approved(row) or old_ref[1] != new_ref[1] or old_key[-2:] != new_key[-2:] or before[-1] != after[-1]:
            rejected.add((old_ref, new_ref))
        elif _verified_pair(old_catalog, new_catalog, old_key, new_key, before, after):
            proposals.append((new_key, old_key, new_ref, old_ref))
    pairs = {
        new_key: old_key
        for new_key, old_key, new_ref, old_ref in proposals
        if len(destinations[old_ref]) == len(origins[new_ref]) == 1
        and len(older_identities[old_key]) == len(newer_identities[new_key]) == 1
        and (old_ref, new_ref) not in rejected
    }
    return older, newer, pairs


def build_overrides(workbooks, source, target, provider):
    """Generate an override bundle and counts, avoiding ambiguous cross-release chains."""
    error = forced_downgrade_context_error(source, target)
    if error or source.technosphere == target.technosphere:
        raise ValueError(error or "A correspondence bundle must downgrade the technosphere.")
    start, end = source.technosphere.version, target.technosphere.version
    model = source.technosphere.system_model

    @lru_cache(maxsize=None)
    def catalog(version):
        return _read_catalog(provider, "technosphere", TechnosphereProfile("ecoinvent", version, model))

    graph = defaultdict(dict)
    for path in sorted(set(workbooks)):
        with _opened_workbook(path) as workbook:
            matching = [sheet for sheet in workbook if _normalized(sheet.title) == model]
            if not matching:
                continue
            try:
                older, newer, pairs = _rename_rows(matching[0], catalog)
            except CatalogNotFoundError:
                continue
        earlier, later = ecoinvent_release_order(older), ecoinvent_release_order(newer)
        if earlier is not None and later is not None and earlier < later:
            with path.open("rb") as stream:
                fingerprint = file_digest(stream, "sha256").hexdigest()
            if older in graph[newer]:
                raise ValueError(f"More than one correspondence file for {newer} → {older} {model}.")
            graph[newer][older] = pairs, path.name, fingerprint

    @lru_cache(maxsize=None)
    def reaches_target(version):
        return version == end or any(reaches_target(previous) for previous in graph.get(version, {}))

    if not reaches_target(start):
        raise ValueError(f"No catalog-backed publisher correspondence chain for {model} {start} → {end}.")

    @lru_cache(maxsize=None)
    def trace(version, identity):
        if version == end:
            return {identity: ()}
        result = {}
        for previous, (pairs, filename, digest) in graph.get(version, {}).items():
            if not reaches_target(previous):
                continue
            older_identity = pairs.get(identity)
            if older_identity is None:
                continue
            for dest, steps in trace(previous, older_identity).items():
                record = ((version, previous, filename, digest),)
                result.setdefault(dest, record + steps)
        return result

    original, older = catalog(start), catalog(end)
    estimator = DowngradeCandidates(technosphere=older)
    catalogs_maps = _correspondence_maps(original.profile, older.profile, "technosphere")
    rules, filled, strengthened = [], 0, 0
    for key in sorted(original.identities):
        if key in older.identities:
            continue
        options = trace(start, key)
        if len(options) != 1:
            continue
        older_key, steps = next(iter(options.items()))
        if not steps or older_key == key:
            continue
        choice = _choose(estimator, key, "technosphere", catalogs_maps, original.references.get(key))
        if choice and (choice.identity == older_key or choice.basis in _KEEP_AUTOMATIC):
            continue
        evidence = "; ".join(f"{new} → {old}, {name}, SHA-256 {digest}" for new, old, name, digest in steps)
        reason = (
            f"Publisher lists one direct match with unchanged geography, unit, product and activity type. {evidence}."
        )
        rules.append(DowngradeOverride("technosphere", key, older_key, reason))
        if choice is None:
            filled += 1
        else:
            strengthened += 1
    counts = {"additional_links": filled, "stronger_evidence": strengthened}
    return (DowngradeOverrides(source, target, rules) if rules else None), counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workbooks", nargs="+", type=Path)
    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--system-model", required=True)
    parser.add_argument("--source-biosphere")
    parser.add_argument("--target-biosphere")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    contexts = [
        BackgroundContext(
            TechnosphereProfile("ecoinvent", version, args.system_model),
            BiosphereProfile("ecoinvent", biosphere or version),
        )
        for version, biosphere in ((args.source, args.source_biosphere), (args.target, args.target_biosphere))
    ]
    bundle, counts = build_overrides(args.workbooks, *contexts, catalog_provider_from_environment())
    if bundle is not None:
        with args.output.open("x", encoding="utf-8") as destination:
            json.dump(bundle.to_dict(), destination, indent=2)
            destination.write("\n")
    print(json.dumps(counts))


if __name__ == "__main__":
    main()
