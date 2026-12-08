"""Explicit policies for lossy or ambiguous BrightPath operations."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass, fields
from enum import Enum
from typing import Any, Dict, Mapping, Type, TypeVar

from .biosphere_carry import valid_source_biosphere_database
from .downgrade import DowngradeOverrides


class PolicyAction(str, Enum):
    """Action to take when a policy-controlled condition is encountered."""

    ERROR = "error"
    WARN = "warn"
    ALLOW = "allow"


P = TypeVar("P", bound="_SerializablePolicy")


class _SerializablePolicy:
    """Shared deterministic dictionary conversion for policy value objects."""

    def to_dict(self) -> Dict[str, Any]:
        """Return a JSON-compatible policy snapshot."""

        snapshot = {}
        for item in fields(self):
            value = getattr(self, item.name)
            if isinstance(value, Enum):
                value = value.value
            elif isinstance(value, tuple):
                value = list(value)
            snapshot[item.name] = value
        return snapshot

    def to_json(self) -> str:
        """Serialize this policy snapshot to deterministic JSON text."""

        return json.dumps(self.to_dict(), ensure_ascii=False, separators=(",", ":"), sort_keys=True)

    @classmethod
    def from_dict(cls: Type[P], data: Mapping[str, Any]) -> P:
        """Construct a policy from :meth:`to_dict` output."""

        names = {item.name for item in fields(cls)}
        unknown = sorted(set(data) - names)
        if unknown:
            raise ValueError(f"Unknown {cls.__name__} fields: {', '.join(unknown)}.")
        values = {
            item.name: PolicyAction(data[item.name]) if item.name.startswith("on_") else data[item.name]
            for item in fields(cls)
            if item.name in data
        }
        return cls(**values)

    @classmethod
    def from_json(cls: Type[P], payload: str) -> P:
        """Deserialize a policy produced by :meth:`to_json`."""

        data = json.loads(payload)
        if not isinstance(data, dict):
            raise TypeError(f"A {cls.__name__} JSON document must contain an object.")
        return cls.from_dict(data)


def _coerce_actions(policy: Any) -> None:
    for item in fields(policy):
        value = getattr(policy, item.name)
        if item.name.startswith("on_"):
            try:
                object.__setattr__(policy, item.name, PolicyAction(value))
            except (TypeError, ValueError) as error:
                allowed = ", ".join(action.value for action in PolicyAction)
                raise ValueError(f"{item.name} must be one of: {allowed}.") from error


def _validate_flags(policy: Any) -> None:
    for item in fields(policy):
        if item.name.startswith("validate_") and not isinstance(getattr(policy, item.name), bool):
            raise TypeError(f"{item.name} must be a boolean.")


@dataclass(frozen=True)
class ConversionPolicy(_SerializablePolicy):
    """Decisions applied while preflighting and converting file formats."""

    on_unsupported_feature: PolicyAction = PolicyAction.ERROR
    on_information_loss: PolicyAction = PolicyAction.ERROR
    on_ambiguous_mapping: PolicyAction = PolicyAction.ERROR
    on_invalid_target: PolicyAction = PolicyAction.ERROR
    validate_target: bool = True

    def __post_init__(self) -> None:
        _coerce_actions(self)
        _validate_flags(self)

    @classmethod
    def strict(cls) -> "ConversionPolicy":
        """Return a policy that reports every unsafe condition as an error."""

        return cls()

    @classmethod
    def permissive(cls) -> "ConversionPolicy":
        """Return a policy that warns, but does not fail, on unsafe conditions."""

        return cls(
            on_unsupported_feature=PolicyAction.WARN,
            on_information_loss=PolicyAction.WARN,
            on_ambiguous_mapping=PolicyAction.WARN,
            on_invalid_target=PolicyAction.WARN,
        )


@dataclass(frozen=True)
class MigrationPolicy(_SerializablePolicy):
    """Decisions applied while validating and migrating background links."""

    on_invalid_source: PolicyAction = PolicyAction.ERROR
    on_unresolved_link: PolicyAction = PolicyAction.ERROR
    on_ambiguous_rule: PolicyAction = PolicyAction.ERROR
    on_information_loss: PolicyAction = PolicyAction.ERROR
    on_deletion: PolicyAction = PolicyAction.ERROR
    on_inferred_reverse: PolicyAction = PolicyAction.ERROR
    on_unit_change_without_factor: PolicyAction = PolicyAction.ERROR
    on_invalid_target: PolicyAction = PolicyAction.ERROR
    validate_source: bool = True
    validate_target: bool = True
    minimum_coverage: float = 1.0
    on_heuristic_mapping: PolicyAction = PolicyAction.ERROR
    approved_compatibility_rules: tuple[str, ...] = ()
    force_ecoinvent_downgrade: bool = False
    downgrade_overrides: DowngradeOverrides | tuple[DowngradeOverrides, ...] | None = None
    require_complete_downgrade: bool = False
    retain_source_biosphere_in: str | None = None
    retain_source_biosphere_at: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        _coerce_actions(self)
        _validate_flags(self)
        if not isinstance(self.force_ecoinvent_downgrade, bool):
            raise TypeError("force_ecoinvent_downgrade must be a boolean.")
        if not isinstance(self.require_complete_downgrade, bool):
            raise TypeError("require_complete_downgrade must be a boolean.")
        overrides = self.downgrade_overrides
        if overrides is not None:
            items = overrides if isinstance(overrides, (tuple, list)) else (overrides,)
            groups = {}
            for item in items:
                bundle = DowngradeOverrides(**item) if isinstance(item, dict) else item
                if not isinstance(bundle, DowngradeOverrides):
                    raise TypeError("Expected downgrade override bundles.")
                groups.setdefault((bundle.source, bundle.target), []).append(bundle)
            bundles = tuple(DowngradeOverrides.combine(*group) for group in groups.values())
            overrides = bundles[0] if len(bundles) == 1 else bundles or None
            object.__setattr__(self, "downgrade_overrides", overrides)
        if (overrides is not None or self.require_complete_downgrade) and not self.force_ecoinvent_downgrade:
            raise ValueError("Downgrade overrides and completeness checks require force_ecoinvent_downgrade.")
        database = self.retain_source_biosphere_in
        inputs = self.retain_source_biosphere_at
        if isinstance(inputs, Mapping):
            inputs = tuple(inputs.items())
        if not isinstance(inputs, (tuple, list)):
            raise TypeError("Expected source biosphere (version, database) pairs.")
        bindings = {}
        for entry in inputs:
            if not isinstance(entry, (tuple, list)) or len(entry) != 2:
                raise ValueError("Expected a source biosphere version and database name.")
            version, name = entry
            if not isinstance(version, str) or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)*", version):
                raise ValueError("Provide an exact numeric source biosphere version.")
            if version in bindings:
                raise ValueError(f"Multiple databases were specified for source biosphere {version}.")
            if not valid_source_biosphere_database(name):
                raise ValueError("Provide a distinct Brightway source biosphere database name.")
            bindings[version] = name
        object.__setattr__(self, "retain_source_biosphere_at", tuple(sorted(bindings.items())))
        if database is not None or bindings:
            if not self.force_ecoinvent_downgrade:
                raise ValueError("Retaining source biosphere links requires force_ecoinvent_downgrade.")
            if database is not None and not valid_source_biosphere_database(database):
                raise ValueError("Provide a distinct Brightway source biosphere database name.")
        approvals = self.approved_compatibility_rules
        if not isinstance(approvals, (tuple, list)) or any(
            not isinstance(value, str) or len(value) != 64 or any(c not in "0123456789abcdef" for c in value)
            for value in approvals
        ):
            raise ValueError("approved_compatibility_rules must contain SHA256 rule-scope fingerprints.")
        object.__setattr__(self, "approved_compatibility_rules", tuple(sorted(set(approvals))))
        if isinstance(self.minimum_coverage, bool) or not isinstance(self.minimum_coverage, (int, float)):
            raise TypeError("minimum_coverage must be a number between 0 and 1.")
        if not 0 <= self.minimum_coverage <= 1:
            raise ValueError("minimum_coverage must be between 0 and 1.")
        object.__setattr__(self, "minimum_coverage", float(self.minimum_coverage))

    @property
    def downgrade_override_bundles(self) -> tuple[DowngradeOverrides, ...]:
        """Return the configured exact-step bundles, including a legacy single bundle."""
        bundles = self.downgrade_overrides
        if isinstance(bundles, DowngradeOverrides):
            return (bundles,)
        return bundles or ()

    def overrides_for_downgrade_step(self, source, target) -> DowngradeOverrides | None:
        """Return the rules for one exact step without applying rules from other steps."""
        return next(
            (
                bundle
                for bundle in self.downgrade_override_bundles
                if (bundle.source, bundle.target) == (source, target)
            ),
            None,
        )

    def to_dict(self) -> Dict[str, Any]:
        snapshot = super().to_dict()
        if not self.force_ecoinvent_downgrade:
            snapshot.pop("force_ecoinvent_downgrade")
        if not self.require_complete_downgrade:
            snapshot.pop("require_complete_downgrade")
        if self.retain_source_biosphere_in is None:
            snapshot.pop("retain_source_biosphere_in")
        if not self.retain_source_biosphere_at:
            snapshot.pop("retain_source_biosphere_at")
        else:
            snapshot["retain_source_biosphere_at"] = dict(self.retain_source_biosphere_at)
        if self.downgrade_overrides is None:
            snapshot.pop("downgrade_overrides")
        elif isinstance(self.downgrade_overrides, DowngradeOverrides):
            snapshot["downgrade_overrides"] = self.downgrade_overrides.to_dict()
        else:
            snapshot["downgrade_overrides"] = [bundle.to_dict() for bundle in self.downgrade_overrides]
        return snapshot

    @classmethod
    def strict(cls) -> "MigrationPolicy":
        """Return a policy requiring complete, unambiguous, lossless migration."""

        return cls()

    @classmethod
    def permissive(cls) -> "MigrationPolicy":
        """Return a warning policy that accepts incomplete or lossy migration."""

        return cls(
            on_invalid_source=PolicyAction.WARN,
            on_unresolved_link=PolicyAction.WARN,
            on_ambiguous_rule=PolicyAction.WARN,
            on_information_loss=PolicyAction.WARN,
            on_deletion=PolicyAction.WARN,
            on_heuristic_mapping=PolicyAction.WARN,
            on_inferred_reverse=PolicyAction.WARN,
            on_unit_change_without_factor=PolicyAction.WARN,
            on_invalid_target=PolicyAction.WARN,
            minimum_coverage=0.0,
        )
