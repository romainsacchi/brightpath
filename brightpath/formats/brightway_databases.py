"""Database labels shared by the Brightway syntax writers."""

from __future__ import annotations

from brightpath.core.biosphere_carry import SOURCE_BIOSPHERE, carried_biosphere_link
from brightpath.exceptions import ExcelSerializationError
from brightpath.models import InventoryDocument


def labelled_brightway_data(document: InventoryDocument) -> list[dict]:
    """Label exported exchanges without changing the canonical inventory."""

    data = document.data
    foreground = document.database_name or "brightpath-inventory"
    profile = document.context.background.technosphere
    background = "-".join(part for part in (profile.family, profile.version, profile.system_model) if part)
    identities = {_identity(activity) for activity in data if isinstance(activity, dict)}
    for activity in data:
        if not isinstance(activity, dict):
            raise ExcelSerializationError("Every inventory dataset must be a dictionary.")
        exchanges = activity.get("exchanges", [])
        if not isinstance(exchanges, list):
            raise ExcelSerializationError(f"Activity {activity.get('name')!r} exchanges must be a list.")
        for exchange in exchanges:
            if not isinstance(exchange, dict):
                raise ExcelSerializationError(f"Activity {activity.get('name')!r} contains a non-dictionary exchange.")
            kind = exchange.get("type")
            if kind == "production" or (kind in {"technosphere", "substitution"} and _identity(exchange) in identities):
                exchange["database"] = foreground
            elif not exchange.get("database"):
                source_key = exchange.get("input")
                if isinstance(source_key, (list, tuple)) and len(source_key) == 2 and source_key[0]:
                    exchange["database"] = source_key[0]
                elif kind == "biosphere":
                    exchange["database"] = "biosphere"
                elif kind in {"technosphere", "substitution"} and background:
                    exchange["database"] = background
            if kind == "biosphere" and SOURCE_BIOSPHERE in exchange:
                if carried_biosphere_link(exchange) is None:
                    raise ExcelSerializationError(
                        "Missing or invalid explicit binding on a carried source biosphere flow."
                    )
            elif (
                kind == "technosphere"
                and _identity(exchange) not in identities
                and isinstance(key := exchange.get("input"), (list, tuple))
                and len(key) == 2
                and all(isinstance(part, str) and part and "::" not in part for part in key)
                and key[0] == exchange.get("database")
                and key[0] in (foreground, activity.get("database"))
            ):
                # A partial export has no supplier row from which the importer
                # could recover this foreground code. Use BW2IO's tuple syntax.
                exchange["input"] = tuple(key)
            else:
                exchange.pop("input", None)
    return data


def _identity(value: dict) -> tuple[str, str, str, str]:
    return tuple(
        str(field or "")
        for field in (
            value.get("name"),
            value.get("reference product") or value.get("product"),
            value.get("location"),
            value.get("unit"),
        )
    )
