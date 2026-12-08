"""Explicit, route-scoped exchange replacements for forced ecoinvent downgrades."""

from dataclasses import asdict, dataclass
from math import isfinite

from brightpath.units import normalize_unit

from .context import BackgroundContext, BiosphereProfile, TechnosphereProfile


def _text(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("Expected non-empty text in a downgrade override.")
    return value


def _identity(axis, value):
    size = 4 if axis == "technosphere" else 3
    if not isinstance(value, (tuple, list)) or len(value) != size:
        raise ValueError(f"A {axis} override identity must have {size} fields.")
    if axis == "technosphere":
        name, product, location, unit = map(_text, value)
        return name, product, location, normalize_unit(unit)
    name, categories, unit = value
    if not isinstance(categories, (tuple, list)) or not categories:
        raise ValueError("A biosphere override requires explicit compartment categories.")
    return _text(name), tuple(map(_text, categories)), normalize_unit(_text(unit))


@dataclass(frozen=True)
class DowngradeOverride:
    """Replace one exact exchange identity and record the rationale for the approximation."""

    axis: str
    source: tuple
    target: tuple
    rationale: str
    amount_factor: float | None = None

    def __post_init__(self):
        if self.axis not in ("technosphere", "biosphere"):
            raise ValueError("A downgrade override axis must be technosphere or biosphere.")
        origin, target = (_identity(self.axis, value) for value in (self.source, self.target))
        object.__setattr__(self, "source", origin)
        object.__setattr__(self, "target", target)
        object.__setattr__(self, "rationale", _text(self.rationale).strip())
        factor = self.amount_factor
        if factor is None and origin[-1] != target[-1]:
            raise ValueError("Changing a downgrade exchange unit requires an explicit amount_factor.")
        if factor is not None:
            if isinstance(factor, bool) or not isinstance(factor, (int, float)) or not isfinite(factor) or factor <= 0:
                raise ValueError("An explicit amount_factor must be finite and positive.")
            object.__setattr__(self, "amount_factor", float(factor))


def _context(value):
    if isinstance(value, BackgroundContext):
        return value
    if not isinstance(value, dict) or set(value) != {"technosphere", "biosphere"}:
        raise ValueError("A downgrade context must declare its exact technosphere and biosphere profiles.")
    return BackgroundContext(TechnosphereProfile(**value["technosphere"]), BiosphereProfile(**value["biosphere"]))


@dataclass(frozen=True)
class DowngradeOverrides:
    """A reusable set of explicit replacements for one exact source and target context."""

    source: BackgroundContext
    target: BackgroundContext
    replacements: tuple[DowngradeOverride, ...]

    def __post_init__(self):
        source, target = map(_context, (self.source, self.target))
        object.__setattr__(self, "source", source)
        object.__setattr__(self, "target", target)
        if not isinstance(self.replacements, (tuple, list)) or not self.replacements:
            raise ValueError("A downgrade override file must contain a non-empty replacements array.")
        rules = tuple(
            entry if isinstance(entry, DowngradeOverride) else DowngradeOverride(**entry) for entry in self.replacements
        )
        if any(getattr(source, rule.axis) == getattr(target, rule.axis) for rule in rules):
            raise ValueError("Downgrade override rules must target a changed background axis.")
        keys = [(r.axis, r.source) for r in rules]
        if len(keys) != len(set(keys)):
            raise ValueError("Multiple downgrade overrides use the same source exchange identity.")
        object.__setattr__(self, "replacements", rules)

    @classmethod
    def combine(cls, *bundles):
        """Combine same-route bundles, rejecting duplicate source exchange identities."""
        if not bundles:
            raise ValueError("Provide at least one downgrade override bundle.")
        original = bundles[0]
        if any((b.source, b.target) != (original.source, original.target) for b in bundles):
            raise ValueError("Downgrade override files must all describe the same exact route.")
        return cls(original.source, original.target, [rule for bundle in bundles for rule in bundle.replacements])

    def to_dict(self):
        """Return the route and its replacements as JSON-compatible values."""
        return asdict(self)
