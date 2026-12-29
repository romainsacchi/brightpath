"""Reconcile a private list of versioned CLIC suppliers with a full archive replay."""

from collections import Counter, defaultdict
from itertools import zip_longest

from brightpath.background.clic_preparation import inactive_zero_demand
from brightpath.background.migration import UVEK_IMPORT_SOURCE
from brightpath.background.uvek_quality import _identity

HUB = UVEK_IMPORT_SOURCE.version


def active_identity(exchange):
    """Return the identity of a nonzero technosphere demand or substitution."""
    if exchange and exchange["type"] in {"technosphere", "substitution"} and not inactive_zero_demand(exchange):
        return _identity(exchange)
    return None


def collect_profile(uses, originals, rows, profile, catalog, decisions, project, *, projected=None):
    """Assign outcomes to versioned inputs at the archive and crosswalk boundaries.

    The original list has one key per activity, product, location and version.
    It does not have units. Project the full, unit-bearing identities first.
    Raw-only branches that disappeared during preparation identify corrected
    proxies. Do not charge the replacement's unresolved demand to them too.
    """
    version = profile.technosphere.version
    pairs = {}
    identities = set()
    for row in rows:
        rid = row["dataset_id"]
        if rid not in originals:
            continue
        archived = originals[rid]["inventory_snapshot"]["exchanges"]
        prepared = row["inventory_snapshot"]["exchanges"]
        for pos, (before, after) in enumerate(zip_longest(archived, prepared)):
            old, current = active_identity(before), active_identity(after)
            if old is not None or current is not None:
                pairs[rid, pos] = old, current
                identities.update(identity for identity in (old, current) if identity in catalog)
    known = projected or {}
    lifted = {identity: known[identity] for identity in identities & known.keys()}
    missing = identities - lifted.keys()
    errors = ()
    if missing:
        additional, errors = project(profile, tuple(sorted(missing)))
        lifted.update(additional)
    if errors or identities - lifted.keys():
        raise ValueError(f"Incomplete priority projection for ecoinvent {version}: {errors}")

    def hub_keys(source):
        return {(*branch[:3], HUB) for branch in lifted.get(source, ())}

    for position, (old, current) in pairs.items():
        original, effective = hub_keys(old), hub_keys(current)
        if old is not None:
            original.add((*old[:3], version))
        # Published foreground suppliers have their own versions. An exact
        # CLIC link can satisfy a listed hub name without a background step.
        if old is not None and old == current and decisions.get(position) == [("foreground", None)]:
            effective.add((*current[:3], HUB))
        if version != HUB and old is not None:
            effective.add((*old[:3], version))
        for key in (original | effective) & uses.keys():
            if key not in effective or current is None:
                outcome = "corrected"
            else:
                results = decisions.get(position)
                if not results:
                    raise ValueError(f"No replay outcome at CLIC position {position}.")
                if version != HUB and key[-1] == version:
                    relevant = results
                else:
                    relevant = [(kind, hub) for kind, hub in results if hub is None or hub[:3] == key[:3]]
                if not relevant:
                    raise ValueError(f"Missing supplier branch at CLIC position {position}.")
                kinds = {kind for kind, _ in relevant}
                if "foreground_review" in kinds:
                    outcome = "foreground_review"
                elif kinds == {"foreground"}:
                    outcome = "foreground_link"
                elif kinds == {"keep"}:
                    outcome = "verified"
                else:
                    outcome = "supplier_review"
            uses[key][position] = outcome


def summarize_cohort(uses, *, converted=None):
    """Report distinct supplier identities, exchange positions and inventory IDs separately."""
    entries = []
    held = set()
    conversion = Counter()
    for identity, observed in sorted(uses.items()):
        counts = Counter(observed.values())
        status = "resolved" if observed else "unobserved"
        for kind in ("supplier_review", "foreground_review"):
            if counts[kind]:
                status = kind
                break
        pending = sorted(position for position, kind in observed.items() if kind.endswith("_review"))
        held.update(pending)
        entry = {
            "identity": identity,
            "status": status,
            "uses": dict(sorted(counts.items())),
            "open_positions": pending,
        }
        if converted is not None:
            # One supplier can occur more than once in an inventory. Keep
            # every position but count each consuming inventory just once.
            by_consumer = defaultdict(lambda: defaultdict(list))
            for (rid, position), outcome in sorted(observed.items()):
                by_consumer[rid][outcome].append(position)
            entry["consumers"] = [
                {
                    "dataset_id": rid,
                    "positions": dict(sorted(positions.items())),
                    "passed_with_dependencies": rid in converted,
                }
                for rid, positions in by_consumer.items()
            ]
            if status == "resolved":
                passed = by_consumer.keys() & converted
                group = "all" if passed == by_consumer.keys() else "some" if passed else "none"
                entry["consumer_conversion"] = group
                conversion[group] += 1
        entries.append(entry)
    summary = {
        "total": len(entries),
        "by_status": dict(sorted(Counter(entry["status"] for entry in entries).items())),
        "open_exchange_positions": len(held),
        "open_inventories": len({rid for rid, _ in held}),
        "identities": entries,
    }
    if converted is not None:
        summary["resolved_identities_by_consumer_conversion"] = dict(sorted(conversion.items()))
    return summary


def trace_publication_history(uses, latest, versions, context_for, is_background, project, *, converted=None):
    """Trace absent priorities to verified supplier positions in earlier publications.

    Count a link as retired only when an older release of the same
    inventory used it. Historical positions are evidence of earlier demand
    and never count towards present conversion coverage.
    """
    absent = {key for key, observed in uses.items() if not observed}
    grouped = defaultdict(lambda: defaultdict(list))
    for row in versions if absent else ():
        if row["status"] not in {"superseded", "published"}:
            continue
        if row["background_family"] != "ecoinvent" or row["background_system_model"] != "cutoff":
            continue
        rid = row["dataset_id"]
        current = latest[rid]["semantic_version"]
        earlier = row["semantic_version"]
        if tuple(map(int, earlier.split("."))) >= tuple(map(int, current.split("."))):
            continue
        profile = context_for(row)
        for index, exchange in enumerate(row["inventory_snapshot"]["exchanges"]):
            identity = active_identity(exchange)
            if identity is not None and is_background(profile, row, index, exchange):
                grouped[profile][identity].append((rid, earlier, row["id"], index, current))

    matches = defaultdict(list)
    for profile, positions in grouped.items():
        version = profile.technosphere.version
        projected, errors = project(profile, tuple(sorted(positions)))
        if errors or positions.keys() - projected.keys():
            raise ValueError(f"Incomplete historical projection for ecoinvent {version}: {errors}")
        for identity, entries in positions.items():
            direct = (*identity[:3], version)
            keys = {(*branch[:3], HUB) for branch in projected[identity]}
            for key in (keys | {direct}) & absent:
                for rid, earlier, publication, index, current in entries:
                    matches[key].append(
                        {
                            "dataset_id": rid,
                            "version": earlier,
                            "version_id": publication,
                            "exchange_index": index,
                            "source_version": version,
                            "match": "archived" if key == direct else "projected",
                            "current_version": current,
                        }
                    )

    pairs = {(key, use["dataset_id"]) for key, entries in matches.items() for use in entries}
    revised = {rid for _, rid in pairs}
    old_positions = {(use["version_id"], use["exchange_index"]) for entries in matches.values() for use in entries}
    result = {
        "retired_identities": len(matches),
        "untraced_identities": sorted(absent - matches.keys()),
        "supplier_inventory_pairs": len(pairs),
        "revised_inventories": len(revised),
        "earlier_publications": len({publication for publication, _ in old_positions}),
        "earlier_exchange_positions": len(old_positions),
        "identities": [
            {
                "identity": key,
                "earlier_uses": sorted(entries, key=lambda x: (x["dataset_id"], x["version_id"], x["exchange_index"])),
            }
            for key, entries in sorted(matches.items())
        ],
    }
    if converted is not None:
        result["revised_inventories_passing_with_dependencies"] = len(revised & converted)
    return result
