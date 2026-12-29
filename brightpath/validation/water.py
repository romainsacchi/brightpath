"""Identify water withdrawals and returns in the direct elementary flows."""

from typing import Literal


def water_flow_role(name: str, categories: tuple[str, ...]) -> Literal["intake", "release"] | None:
    """Identify water by flow name and the normalized root compartment.

    Water resources can have source qualifiers. For example, water in air
    under natural resources is an intake, while water emitted to air is
    evaporation. Other substances can share either compartment.
    """
    if not categories:
        return None
    substance = name.partition(",")[0].strip().casefold()
    if categories[0] == "natural resource" and substance == "water":
        return "intake"
    if categories[0] in {"water", "air", "soil"} and substance in {"water", "water vapour", "water vapor"}:
        return "release"
    return None
