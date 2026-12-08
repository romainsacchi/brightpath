"""Metadata for explicit source-biosphere links retained alongside an older background."""

import re
from collections.abc import Mapping
from uuid import UUID

from brightpath.core.context import BiosphereProfile

SOURCE_BIOSPHERE = "brightpath source biosphere"
BRIGHTWAY_CARRY_FORMATS = frozenset({"brightway_excel", "brightway_csv", "brightway_tsv"})


def valid_source_biosphere_database(name):
    """Return whether a separate Brightway database name can be written losslessly."""
    return (
        isinstance(name, str)
        and bool(name.strip())
        and name == name.strip()
        and "::" not in name
        and name not in {"(Unknown)", "biosphere"}
    )


def carried_biosphere_link(exchange: Mapping):
    """Read the preserved profile and explicit database key without resolving either."""
    marker = exchange.get(SOURCE_BIOSPHERE)
    key = exchange.get("input")
    if not isinstance(marker, str) or not marker.startswith("ecoinvent:"):
        return None
    version = marker.removeprefix("ecoinvent:")
    if (
        not re.fullmatch(r"[0-9]+(?:\.[0-9]+)*", version)
        or not isinstance(key, (tuple, list))
        or len(key) != 2
        or not valid_source_biosphere_database(key[0])
        or key[0] != exchange.get("database")
    ):
        return None
    try:
        code = str(UUID(key[1]))
    except (AttributeError, ValueError, TypeError):
        return None
    return BiosphereProfile("ecoinvent", version), key[0], code
