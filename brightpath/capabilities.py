"""Serializable capability discovery from registered code and resources."""

from __future__ import annotations

from dataclasses import dataclass

from .adapters import AdapterRegistry, default_adapter_registry
from .background import PackageCatalogProvider
from .background.migration import UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET, plan_background_migration
from .background.patches import compatibility_resource
from .background.uvek_export import load_uvek_export_resource
from .core.context import BackgroundContext, BiosphereProfile
from .migrations.resources import (
    load_biosphere_resources,
    load_technosphere_resources,
    load_uvek_release_resources,
)


@dataclass(frozen=True)
class FormatCapability:
    """Operations advertised by one registered format adapter."""

    format_id: str
    version: str
    dialect: str
    read: tuple[str, ...]
    write: tuple[str, ...]
    detect: tuple[str, ...]

    def to_dict(self) -> dict:
        """Return a JSON-compatible snapshot."""

        return {
            "format_id": self.format_id,
            "version": self.version,
            "dialect": self.dialect,
            "read": list(self.read),
            "write": list(self.write),
            "detect": list(self.detect),
        }


@dataclass(frozen=True)
class MigrationCapability:
    """One packaged forward migration edge and its reverse status."""

    axis: str
    family: str
    system_model: str
    source_series: str
    target_series: str
    target_family: str = ""
    forward: str = "available"
    reverse: str = "inferred_policy_controlled"

    def to_dict(self) -> dict:
        """Return a JSON-compatible snapshot."""

        return {
            "axis": self.axis,
            "family": self.family,
            "target_family": self.target_family or self.family,
            "system_model": self.system_model,
            "source_series": self.source_series,
            "target_series": self.target_series,
            "forward": self.forward,
            "reverse": self.reverse,
        }


def format_capabilities(registry: AdapterRegistry | None = None) -> tuple[FormatCapability, ...]:
    """Discover formats from an injected registry or the built-in registry."""

    selected = registry or default_adapter_registry()
    if not isinstance(selected, AdapterRegistry):
        raise TypeError("registry must be an AdapterRegistry.")
    values = []
    for descriptor, adapter in zip(selected.descriptors, selected.adapters, strict=True):
        capabilities = adapter.capabilities
        values.append(
            FormatCapability(
                format_id=descriptor.format_id,
                version=descriptor.version,
                dialect=descriptor.dialect,
                read=tuple(sorted(kind.value for kind in capabilities.read_artifact_kinds)),
                write=tuple(sorted(kind.value for kind in capabilities.write_artifact_kinds)),
                detect=tuple(sorted(kind.value for kind in capabilities.detection_artifact_kinds)),
            )
        )
    return tuple(values)


def migration_capabilities() -> tuple[MigrationCapability, ...]:
    """Discover only migration edges backed by packaged non-placeholder data."""

    values = [
        MigrationCapability(
            axis="technosphere",
            family="ecoinvent",
            system_model="cutoff",
            source_series=source,
            target_series=target,
        )
        for source, target in sorted(load_technosphere_resources("cutoff"), key=_edge_key)
    ]
    values.extend(
        MigrationCapability(
            axis="biosphere",
            family="ecoinvent",
            system_model="",
            source_series=source,
            target_series=target,
        )
        for source, target in sorted(load_biosphere_resources(), key=_edge_key)
    )
    biosphere = BiosphereProfile("ecoinvent", "3.10")
    import_plan = plan_background_migration(
        BackgroundContext(UVEK_IMPORT_SOURCE, biosphere), BackgroundContext(UVEK_IMPORT_TARGET, biosphere)
    )
    if import_plan.technosphere_steps:
        values.append(
            MigrationCapability(
                axis="technosphere",
                family=UVEK_IMPORT_SOURCE.family,
                target_family=UVEK_IMPORT_TARGET.family,
                system_model=UVEK_IMPORT_SOURCE.system_model,
                source_series=UVEK_IMPORT_SOURCE.version,
                target_series=UVEK_IMPORT_TARGET.version,
                reverse="unavailable",
            )
        )
    export = load_uvek_export_resource()
    values.extend(
        MigrationCapability(
            axis=axis,
            family="ecoinvent",
            system_model="cutoff" if axis == "technosphere" else "",
            source_series=source,
            target_series=target,
            forward="identity_target_validated",
            reverse="identity_target_validated",
        )
        for source, target in compatibility_resource()["patches"].items()
        for axis in ("technosphere", "biosphere")
    )
    values.append(
        MigrationCapability(
            axis="technosphere",
            family=export["source_profiles"][0]["family"],
            target_family=export["target_profile"]["family"],
            system_model="cutoff",
            source_series=export["source_profiles"][0]["version"],
            target_series=export["target_profile"]["version"],
            reverse="unavailable",
        )
    )
    for axis in ("technosphere", "biosphere"):
        for resource in load_uvek_release_resources(axis):
            target = resource["target_profile"]
            values.extend(
                MigrationCapability(
                    axis=axis,
                    family=source["family"],
                    target_family=target["family"],
                    system_model=source.get("system_model", ""),
                    source_series=source["version"],
                    target_series=target["version"],
                    reverse="explicit_resource_available",
                )
                for source in resource["source_profiles"]
            )
    return tuple(values)


def capability_snapshot(registry: AdapterRegistry | None = None) -> dict:
    """Return the complete capability snapshot used by CLI and documentation."""

    catalogs = PackageCatalogProvider()
    return {
        "formats": [capability.to_dict() for capability in format_capabilities(registry)],
        "migrations": [capability.to_dict() for capability in migration_capabilities()],
        "catalogs": {
            "technosphere": [
                {
                    "family": profile.family,
                    "version": profile.version,
                    "system_model": profile.system_model,
                }
                for profile in catalogs.technosphere_profiles()
            ],
            "biosphere": [
                {"family": profile.family, "version": profile.version} for profile in catalogs.biosphere_profiles()
            ],
        },
    }


def _edge_key(edge: tuple[str, str]) -> tuple[tuple[int, ...], tuple[int, ...]]:
    return _version_key(edge[0]), _version_key(edge[1])


def _version_key(value: str) -> tuple[int, ...]:
    return tuple(int(part) for part in value.split("."))
