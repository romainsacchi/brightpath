"""Identify purchases suitable for the direct fossil CO2 plausibility check."""

import re
from functools import lru_cache

_SUPPLY = re.compile(r"^(?:x{2,3}\s+)?(?:(?:market (?:group )?for|supply of|production of)\s+)?")
_COMBUSTION = re.compile(r"\b(?:burned|burnt|combusted|combustion)\b")
_EXCLUDED_CO2 = re.compile(r"\b(?:excluding|without)\s+(?:direct\s+)?(?:fossil\s+)?(?:co2|co₂|carbon dioxide)\b")
_OTHER_OUTPUT = re.compile(
    r"^(?:heat|electricity|cooling|steam|hydrogen|syngas|carbon dioxide|transport|treatment|disposal)\b"
    r"|\b(?:coke|ash|flue gas|desulfuri[sz]ation|engine|generator|vehicle|boiler|tank|pump)\b"
    r"|\bnatural gas from (?:wood|biomass)\b"
)


@lru_cache(maxsize=2048)
def _product_head(label: str) -> str:
    """Return the product description before process and location qualifiers."""
    label = _SUPPLY.sub("", " ".join(label.casefold().split()), count=1)
    if _COMBUSTION.search(label) and not _EXCLUDED_CO2.search(label):
        return ""
    head = label.partition(",")[0]
    if _OTHER_OUTPUT.search(head):
        return ""
    return head


@lru_cache(maxsize=64)
def _fuel_pattern(patterns: tuple[str, ...]) -> re.Pattern:
    # Word boundaries distinguish petrol from petroleum and diesel from biodiesel.
    return re.compile(r"\b(?:" + "|".join(map(re.escape, patterns)) + r")\b")


def matches_direct_fuel(exchange: dict, patterns: tuple[str, ...]) -> bool:
    """Check the supplied product before estimating combustion in the receiving activity.

    A supplier can burn gas to deliver heat or use gas to make hydrogen.
    Only a fuel purchase supports estimating direct combustion here.
    Fall back to the activity name for inputs without a product label.
    """
    product = str(exchange.get("reference product") or exchange.get("product") or "").strip()
    head = _product_head(product or str(exchange.get("name") or ""))
    return bool(head and _fuel_pattern(patterns).search(head))
