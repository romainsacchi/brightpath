"""Local fixed-amount supplier snapshots keyed by original ecoinvent UUIDs."""

import json
from math import isfinite

SNAPSHOT_KIND = "brightpath-linked-suppliers"
NUMERIC_FIELDS = ("amount", "uncertainty type", "loc", "scale", "shape", "minimum", "maximum", "negative")
TECH_FIELDS = ("name", "reference product", "location", "unit")
BIO_FIELDS = ("name", "categories", "unit")


def snapshot_header(profile):
    return {"kind": SNAPSHOT_KIND, "schema_version": 1, "source": profile.label()}


def read_snapshot_index(path, profile):
    """Index a local snapshot without reading any data from the source project."""
    payload = json.loads(path.read_text(encoding="utf-8"))
    if (
        not isinstance(payload, dict)
        or any(payload.get(key) != value for key, value in snapshot_header(profile).items())
        or not isinstance(payload.get("suppliers"), list)
    ):
        raise ValueError(f"Local supplier snapshot {path.name} does not match {profile.label()} (schema 1).")
    index = {}
    for row in payload["suppliers"]:
        if not isinstance(row, dict):
            raise ValueError(f"Invalid supplier record in {path.name}.")
        key = row.get("activity"), row.get("flow")
        if not all(isinstance(value, str) and value for value in key) or key in index:
            raise ValueError(f"Missing or duplicated supplier reference in {path.name}.")
        index[key] = row.get("exchanges")
    return index


def snapshot_amounts(exchange):
    """Keep only stored amounts and finite, scalar uncertainty fields."""
    amounts = {key: exchange[key] for key in NUMERIC_FIELDS if key in exchange and exchange[key] is not None}
    for key, value in amounts.items():
        if key == "negative" and isinstance(value, bool):
            continue
        if type(value) not in {int, float} or not isfinite(value):
            raise ValueError(f"Invalid numerical field {key!r} in a local supplier snapshot.")
    if "amount" not in amounts:
        raise ValueError("Local supplier snapshot exchange is missing its amount.")
    return amounts


def snapshot_dataset(rows, reference, tech_by_reference, bio_by_reference):
    """Rebuild names, locations and units only from verified source references."""
    if not isinstance(rows, list):
        raise ValueError("Local supplier snapshot is missing its exchange list.")
    production = 0
    exchanges = []
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError("Invalid local supplier snapshot exchange.")
        kind = row.get("type")
        values = snapshot_amounts(row)
        flow = row.get("flow")
        activity = row.get("activity")
        if not isinstance(flow, str) or (kind != "biosphere" and not isinstance(activity, str)):
            raise ValueError("Expected original exchange UUIDs in the local supplier snapshot.")
        if kind == "biosphere" and flow in bio_by_reference:
            fields = dict(zip(BIO_FIELDS, bio_by_reference[flow], strict=True))
            fields["uuid"] = flow
        elif kind in ("production", "technosphere", "substitution") and (activity, flow) in tech_by_reference:
            fields = dict(zip(TECH_FIELDS, tech_by_reference[activity, flow], strict=True))
            fields.update(activity=activity, flow=flow)
            if kind == "production":
                if (activity, flow) != reference:
                    raise ValueError("Local supplier snapshot has an unexpected production output.")
                production += values["amount"] != 0
        else:
            raise ValueError("Local supplier snapshot input could not be verified against the source catalog.")
        exchanges.append({**fields, **values, "type": kind})
    if production != 1:
        raise ValueError("Local supplier snapshot must have one nonzero reference output.")
    return {
        **dict(zip(TECH_FIELDS, tech_by_reference[reference], strict=True)),
        "exchanges": exchanges,
        "ecospold2": {"linked_brightway_snapshot": True, "reference_product_id": reference[1]},
    }
