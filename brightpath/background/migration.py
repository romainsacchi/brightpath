"""Pure, policy-aware planning for background database migrations.

This module resolves packaged migration resources without reading reference
catalogs or transforming inventory data.  The resulting plan keeps the exact
source and target profiles while recording the coarser migration series used
to find resource edges.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from enum import Enum
from itertools import pairwise
from pathlib import Path
from typing import Iterable

from brightpath.background.downgrade_candidates import (
    ecoinvent_migration_range_error,
    ecoinvent_release_order,
    forced_downgrade_contexts,
    previous_ecoinvent_release,
)
from brightpath.background.patches import PATCH_VERSIONS, patch_pair, patch_resource
from brightpath.background.uvek_export import load_uvek_export_resource
from brightpath.core.context import BackgroundContext, BiosphereProfile, TechnosphereProfile, VersionResolution
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.core.reports import Issue, Loss, Severity, StageKind, StageReport
from brightpath.exceptions import MigrationUnavailableError
from brightpath.migrations import canonical_biosphere
from brightpath.migrations.engine import resolve_migration_route
from brightpath.migrations.resources import (
    load_biosphere_resources,
    load_technosphere_resources,
    load_uvek_biosphere_resource,
    load_uvek_release_resources,
    load_uvek_technosphere_resource,
)

_STRICT_MIGRATION_POLICY = MigrationPolicy.strict()
UVEK_IMPORT_SOURCE = TechnosphereProfile("ecoinvent", "3.12", "cutoff")
UVEK_IMPORT_TARGET = TechnosphereProfile("uvek", "2025", "cutoff")
_UVEK_NATIVE_TARGET = TechnosphereProfile("uvek", "2026", "cutoff")


class MigrationAxis(str, Enum):
    """Independent background component addressed by a route step."""

    TECHNOSPHERE = "technosphere"
    BIOSPHERE = "biosphere"


@dataclass(frozen=True)
class MigrationRouteStep:
    """One migration edge backed by packaged resources.

    :param axis: Background component affected by this step.
    :param source_version: Source migration series for this directed step.
    :param target_version: Target migration series for this directed step.
    :param direction: ``"forward"`` or ``"backward"`` relative to the
        packaged resource.
    :param resource_name: Stable name of the authored resource.
    :param replacement_rules: Number of replacement rules in the resource.
    :param disaggregation_rules: Number of one-to-many rules in the resource.
    :param deletion_rules: Number of deletion rules in the resource.
    """

    axis: MigrationAxis
    source_version: str
    target_version: str
    direction: str
    resource_name: str
    replacement_rules: int = 0
    disaggregation_rules: int = 0
    deletion_rules: int = 0

    def __post_init__(self) -> None:
        object.__setattr__(self, "axis", MigrationAxis(self.axis))
        if self.direction not in {"forward", "backward"}:
            raise ValueError("direction must be 'forward' or 'backward'.")
        for field_name in ("source_version", "target_version", "resource_name"):
            if not str(getattr(self, field_name)).strip():
                raise ValueError(f"{field_name} must not be empty.")
        for field_name in ("replacement_rules", "disaggregation_rules", "deletion_rules"):
            value = getattr(self, field_name)
            if isinstance(value, bool) or not isinstance(value, int) or value < 0:
                raise ValueError(f"{field_name} must be a non-negative integer.")

    @property
    def inferred_reverse(self) -> bool:
        """Whether this step reverses a forward-only packaged resource."""

        return self.direction == "backward"


@dataclass(frozen=True)
class MigrationPlan:
    """Immutable plan for independent technosphere and biosphere migration.

    Route or capability failures are represented in :attr:`report`, making
    every valid planning request inspectable for dry-run workflows.
    """

    source: BackgroundContext
    target: BackgroundContext
    source_technosphere_resolution: VersionResolution
    target_technosphere_resolution: VersionResolution
    source_biosphere_resolution: VersionResolution
    target_biosphere_resolution: VersionResolution
    technosphere_steps: tuple[MigrationRouteStep, ...] = ()
    biosphere_steps: tuple[MigrationRouteStep, ...] = ()
    report: StageReport = StageReport(StageKind.MIGRATION_PLANNING)

    def __post_init__(self) -> None:
        if not isinstance(self.source, BackgroundContext):
            raise TypeError("source must be a BackgroundContext.")
        if not isinstance(self.target, BackgroundContext):
            raise TypeError("target must be a BackgroundContext.")
        for field_name in (
            "source_technosphere_resolution",
            "target_technosphere_resolution",
            "source_biosphere_resolution",
            "target_biosphere_resolution",
        ):
            if not isinstance(getattr(self, field_name), VersionResolution):
                raise TypeError(f"{field_name} must be a VersionResolution.")
        object.__setattr__(self, "technosphere_steps", tuple(self.technosphere_steps))
        object.__setattr__(self, "biosphere_steps", tuple(self.biosphere_steps))
        if any(step.axis is not MigrationAxis.TECHNOSPHERE for step in self.technosphere_steps):
            raise ValueError("technosphere_steps must contain only technosphere route steps.")
        if any(step.axis is not MigrationAxis.BIOSPHERE for step in self.biosphere_steps):
            raise ValueError("biosphere_steps must contain only biosphere route steps.")
        if self.report.stage is not StageKind.MIGRATION_PLANNING:
            raise ValueError("Migration plan report must use the migration_planning stage.")

    @property
    def steps(self) -> tuple[MigrationRouteStep, ...]:
        """Return technosphere steps followed by biosphere steps."""

        return self.technosphere_steps + self.biosphere_steps

    @property
    def requires_migration(self) -> bool:
        """Whether at least one exact background component differs."""

        return self.source != self.target

    @property
    def changed(self) -> bool:
        """Whether the plan contains at least one executable resource step."""

        return bool(self.steps)

    @property
    def executable(self) -> bool:
        """Whether policy and route checks permit execution of this plan."""

        return not self.report.has_errors

    @property
    def succeeded(self) -> bool:
        """Alias for :attr:`executable` used by generic operation callers."""

        return self.executable


def plan_background_migration(
    source: BackgroundContext,
    target: BackgroundContext,
    policy: MigrationPolicy = _STRICT_MIGRATION_POLICY,
) -> MigrationPlan:
    """Plan a background migration without reading catalogs or changing data.

    Exact profile versions remain on ``source`` and ``target``.  Route lookup
    uses the recorded :class:`~brightpath.core.context.VersionResolution`
    values, so a patch version such as ecoinvent ``3.10.1`` can use the
    ``3.10`` migration-resource series without being rewritten in the plan.

    Unsupported routes and policy failures are returned as structured error
    issues.  Only invalid argument types raise immediately.

    :param source: Exact source background context.
    :param target: Exact target background context.
    :param policy: Explicit handling of reverse and lossy operations.
    :return: An immutable, inspectable migration plan.
    """

    return _plan_background_migration(source, target, policy, compose_uvek_import=True)


def _plan_background_migration(source, target, policy, *, compose_uvek_import=False, uvek_handoff=False):
    if not isinstance(source, BackgroundContext):
        raise TypeError("source must be a BackgroundContext.")
    if not isinstance(target, BackgroundContext):
        raise TypeError("target must be a BackgroundContext.")
    if not isinstance(policy, MigrationPolicy):
        raise TypeError("policy must be a MigrationPolicy.")

    source_technosphere_resolution = source.technosphere.resolve_migration_series()
    target_technosphere_resolution = target.technosphere.resolve_migration_series()
    source_biosphere_resolution = source.biosphere.resolve_migration_series()
    target_biosphere_resolution = target.biosphere.resolve_migration_series()

    issues: list[Issue] = []
    losses: list[Loss] = []
    scope_error = ecoinvent_migration_range_error(source, target)
    route = (
        forward_uvek_contexts(source, target)
        if compose_uvek_import and not policy.force_ecoinvent_downgrade and not scope_error
        else ()
    )
    if scope_error:
        issues.append(
            Issue(
                Severity.ERROR, "migration.ecoinvent_release_below_minimum", scope_error, StageKind.MIGRATION_PLANNING
            )
        )
        technosphere_steps, biosphere_steps = (), ()
    elif policy.force_ecoinvent_downgrade:
        forced_route = _forced_route(source, target, issues)
        technosphere_steps, biosphere_steps = _forced_downgrade_steps(forced_route, issues)
        steps = set(pairwise(forced_route))
        biosphere_sources = {
            origin.biosphere.version for origin, destination in steps if origin.biosphere != destination.biosphere
        }
        for version, _database in policy.retain_source_biosphere_at:
            if version not in biosphere_sources:
                issues.append(
                    Issue(
                        Severity.ERROR,
                        "migration.source_biosphere_route_mismatch",
                        f"Biosphere {version} is not the source of a biosphere step on this downgrade.",
                        StageKind.MIGRATION_PLANNING,
                    )
                )
        for bundle in policy.downgrade_override_bundles:
            if (bundle.source, bundle.target) not in steps:
                issues.append(
                    Issue(
                        Severity.ERROR,
                        "migration.downgrade_override_route_mismatch",
                        "The override must be scoped to one exact adjacent step of the route.",
                        StageKind.MIGRATION_PLANNING,
                        details={"source": asdict(bundle.source), "target": asdict(bundle.target)},
                    )
                )
    elif route:
        technosphere_steps, biosphere_steps = _plan_forward_uvek_contexts(route, policy, issues, losses)
    else:
        if (
            compose_uvek_import
            and source.technosphere.family == "ecoinvent"
            and target.technosphere.family == "uvek"
            and source.technosphere.system_model == target.technosphere.system_model == "cutoff"
        ):
            _unavailable_issue(
                issues,
                MigrationAxis.TECHNOSPHERE,
                "uvek_route",
                "The forward UVEK route requires a supported exact ecoinvent cut-off release and UVEK 2025 or 2026.",
            )
            technosphere_steps = ()
        else:
            technosphere_steps = _plan_technosphere(
                source,
                target,
                source_technosphere_resolution,
                target_technosphere_resolution,
                policy,
                issues,
                losses,
                uvek_handoff=uvek_handoff,
            )
        biosphere_steps = _plan_biosphere(
            source,
            target,
            source_biosphere_resolution,
            target_biosphere_resolution,
            policy,
            issues,
            losses,
            uvek_handoff=uvek_handoff or source.technosphere.family != target.technosphere.family,
        )
    report = StageReport(
        stage=StageKind.MIGRATION_PLANNING,
        label="background migration plan",
        issues=tuple(issues),
        losses=tuple(losses),
        metrics={
            "policy": policy.to_dict(),
            "technosphere": {
                "source": _resolution_metrics(source_technosphere_resolution),
                "target": _resolution_metrics(target_technosphere_resolution),
                "steps": len(technosphere_steps),
            },
            "biosphere": {
                "source": _resolution_metrics(source_biosphere_resolution),
                "target": _resolution_metrics(target_biosphere_resolution),
                "steps": len(biosphere_steps),
            },
        },
    )
    return MigrationPlan(
        source=source,
        target=target,
        source_technosphere_resolution=source_technosphere_resolution,
        target_technosphere_resolution=target_technosphere_resolution,
        source_biosphere_resolution=source_biosphere_resolution,
        target_biosphere_resolution=target_biosphere_resolution,
        technosphere_steps=technosphere_steps,
        biosphere_steps=biosphere_steps,
        report=report,
    )


def _forced_route(source, target, issues):
    try:
        return forced_downgrade_contexts(source, target)
    except ValueError as error:
        issues.append(
            Issue(Severity.ERROR, "migration.forced_downgrade_scope", str(error), StageKind.MIGRATION_PLANNING)
        )
        return ()


def _forced_downgrade_steps(route, issues):
    if len(route) > 1:
        issues.append(
            Issue(
                Severity.WARNING,
                "migration.forced_downgrade",
                "Each adjacent forced downgrade may use approximation or omit an exchange with no defensible target.",
                StageKind.MIGRATION_PLANNING,
            )
        )
    result = []
    for axis in MigrationAxis:
        steps = []
        for source, target in pairwise(route):
            origin, destination = getattr(source, axis.value), getattr(target, axis.value)
            if origin != destination:
                steps.append(
                    MigrationRouteStep(
                        axis, origin.version, destination.version, "forward", f"forced-ecoinvent-{axis.value}-downgrade"
                    )
                )
        result.append(tuple(steps))
    return tuple(result)


def forward_uvek_contexts(source, target):
    """Return the exact contexts for the forward UVEK operation, including its authored components."""
    if (
        source.technosphere.family != "ecoinvent"
        or source.technosphere.system_model != "cutoff"
        or target.technosphere not in (UVEK_IMPORT_TARGET, _UVEK_NATIVE_TARGET)
    ):
        return ()
    resource = load_uvek_technosphere_resource()
    if source.technosphere not in [TechnosphereProfile(**profile) for profile in resource["source_profiles"]]:
        return ()

    contexts = [source]
    if source.technosphere != UVEK_IMPORT_SOURCE:
        biosphere = source.biosphere
        if biosphere != target.biosphere and biosphere.family == "ecoinvent":
            biosphere = BiosphereProfile(UVEK_IMPORT_SOURCE.family, UVEK_IMPORT_SOURCE.version)

        # Start a patch release with the exact identity-validation edge.
        base_tech = source.technosphere.resolve_migration_series().migration_series
        base_bio = source.biosphere.resolve_migration_series().migration_series
        patch_parent = BackgroundContext(
            (
                replace(source.technosphere, version=base_tech)
                if PATCH_VERSIONS.get(base_tech) == source.technosphere.version
                else source.technosphere
            ),
            (
                replace(source.biosphere, version=base_bio)
                if source.biosphere != biosphere and PATCH_VERSIONS.get(base_bio) == source.biosphere.version
                else source.biosphere
            ),
        )
        if patch_parent != source:
            contexts.append(patch_parent)
        contexts.append(BackgroundContext(UVEK_IMPORT_SOURCE, biosphere))

    if target.technosphere == _UVEK_NATIVE_TARGET:
        contexts.append(BackgroundContext(UVEK_IMPORT_TARGET, target.biosphere))
    contexts.append(target)
    return tuple(contexts)


def _plan_forward_uvek_contexts(contexts, policy, issues, losses):
    technosphere_steps = []
    biosphere_steps = []
    for source, target in zip(contexts[:-1], contexts[1:], strict=True):
        plan = _plan_background_migration(source, target, policy, uvek_handoff=True)
        issues.extend(plan.report.issues)
        losses.extend(plan.report.losses)
        technosphere_steps.extend(plan.technosphere_steps)
        biosphere_steps.extend(plan.biosphere_steps)
    return tuple(technosphere_steps), tuple(biosphere_steps)


def _plan_technosphere(
    source: BackgroundContext,
    target: BackgroundContext,
    source_resolution: VersionResolution,
    target_resolution: VersionResolution,
    policy: MigrationPolicy,
    issues: list[Issue],
    losses: list[Loss],
    *,
    uvek_handoff: bool = False,
) -> tuple[MigrationRouteStep, ...]:
    source_profile = source.technosphere
    target_profile = target.technosphere
    axis = MigrationAxis.TECHNOSPHERE
    if not _families_supported(axis, source_profile.family, target_profile.family, issues):
        return ()
    if source_profile == target_profile:
        return ()
    if source_profile.system_model != target_profile.system_model:
        _unavailable_issue(
            issues,
            axis,
            "cross_system_model",
            "Technosphere migration between different system models is not supported, "
            "including cross-database and multi-step routes.",
        )
        return ()
    direct = _plan_uvek_release(axis, source_profile, target_profile, policy, issues, losses)
    if direct is not None:
        return direct
    if (source_profile == TechnosphereProfile("uvek", "2026", "cutoff") and target_profile.family == "ecoinvent") or (
        target_profile == TechnosphereProfile("uvek", "2026", "cutoff") and source_profile.family == "ecoinvent"
    ):
        hub = replace(source, technosphere=TechnosphereProfile("uvek", "2025", "cutoff"))
        resolution = hub.technosphere.resolve_migration_series()
        return _plan_technosphere(
            source, hub, source_resolution, resolution, policy, issues, losses
        ) + _plan_technosphere(hub, target, resolution, target_resolution, policy, issues, losses)
    if source_profile.family != target_profile.family:
        if source_profile.family == "uvek" and target_profile.family == "ecoinvent":
            resource = load_uvek_export_resource()
            if source_profile in [TechnosphereProfile(**profile) for profile in resource["source_profiles"]] and (
                target_profile.system_model == "cutoff"
                and target_profile.version in {"3.6", "3.7", "3.8", "3.9", "3.9.1", "3.10", "3.10.1", "3.11", "3.12"}
            ):
                initial = (
                    MigrationRouteStep(
                        axis,
                        source_profile.version,
                        resource["target_profile"]["version"],
                        "forward",
                        resource["name"],
                        replacement_rules=len(resource["replace"]),
                    ),
                )
                hub = BackgroundContext(TechnosphereProfile(**resource["target_profile"]), source.biosphere)
                return initial + _plan_technosphere(
                    hub,
                    target,
                    hub.technosphere.resolve_migration_series(),
                    target_resolution,
                    policy,
                    issues,
                    losses,
                    uvek_handoff=True,
                )
            _unavailable_issue(
                issues,
                axis,
                "uvek_route",
                "The reviewed UVEK export requires UVEK 2025 and a supported ecoinvent cut-off target.",
            )
            return ()
        if source_profile.family == "ecoinvent" and target_profile.family == "uvek":
            return _plan_uvek_technosphere(
                source_profile,
                target_profile,
                source_resolution,
                target_resolution,
                policy,
                issues,
                losses,
            )
        _unavailable_issue(
            issues,
            axis,
            "cross_family",
            f"Technosphere migration from {source_profile.family} to {target_profile.family} is not available.",
        )
        return ()
    if source_profile.family == "uvek":
        _unavailable_issue(
            issues,
            axis,
            "uvek_route",
            f"No UVEK technosphere migration route is available from {source_profile.version} "
            f"to {target_profile.version}.",
        )
        return ()
    if source_profile.system_model != "cutoff":
        _unavailable_issue(
            issues,
            axis,
            "system_model",
            f"No ecoinvent {source_profile.system_model} technosphere migration resources are packaged.",
        )
        return ()
    if not uvek_handoff and _is_ecoinvent_downgrade(source_profile, target_profile):
        return _exact_reverse_steps(
            axis,
            source_profile,
            target_profile,
            load_technosphere_resources(source_profile.system_model),
            policy,
            issues,
            losses,
        )
    if source_resolution.migration_series == target_resolution.migration_series:
        if patch_pair(source_profile.version, target_profile.version):
            return _patch_steps(axis, source_profile.version, target_profile.version, issues)
        _same_series_issue(issues, axis, source_resolution, target_resolution)
        return ()

    resources = load_technosphere_resources(source_profile.system_model)
    if uvek_handoff:
        resources = _uvek_handoff_resources(resources)
    steps = _resolve_steps(
        axis,
        source_resolution.migration_series,
        target_resolution.migration_series,
        resources,
        policy,
        issues,
        losses,
    )
    return steps + _target_patch_steps(axis, target_resolution, issues)


def _plan_biosphere(
    source: BackgroundContext,
    target: BackgroundContext,
    source_resolution: VersionResolution,
    target_resolution: VersionResolution,
    policy: MigrationPolicy,
    issues: list[Issue],
    losses: list[Loss],
    *,
    uvek_handoff: bool = False,
) -> tuple[MigrationRouteStep, ...]:
    source_profile = source.biosphere
    target_profile = target.biosphere
    axis = MigrationAxis.BIOSPHERE
    if not _families_supported(axis, source_profile.family, target_profile.family, issues):
        return ()
    if source_profile == target_profile:
        return ()
    direct = _plan_uvek_release(axis, source_profile, target_profile, policy, issues, losses)
    if direct is not None:
        return direct
    if (source_profile == BiosphereProfile("uvek", "2026") and target_profile.family == "ecoinvent") or (
        target_profile == BiosphereProfile("uvek", "2026") and source_profile.family == "ecoinvent"
    ):
        hub = replace(
            target if target_profile.family == "uvek" else source,
            biosphere=BiosphereProfile("ecoinvent", "3.10"),
        )
        resolution = hub.biosphere.resolve_migration_series()
        return _plan_biosphere(
            source, hub, source_resolution, resolution, policy, issues, losses, uvek_handoff=True
        ) + _plan_biosphere(hub, target, resolution, target_resolution, policy, issues, losses, uvek_handoff=True)
    if (
        source.technosphere.family == "ecoinvent"
        and target.technosphere.family == "uvek"
        and source_profile.family == "ecoinvent"
        and target_profile == BiosphereProfile("ecoinvent", "3.10")
    ):
        direct = _plan_uvek_biosphere(
            source_resolution,
            target_resolution,
            policy,
            issues,
            losses,
        )
        if direct is not None:
            return direct
    if source_profile.family != target_profile.family:
        _unavailable_issue(
            issues,
            axis,
            "cross_family",
            f"Biosphere migration from {source_profile.family} to {target_profile.family} is not available.",
        )
        return ()
    if source_profile.family == "uvek":
        _unavailable_issue(
            issues,
            axis,
            "uvek_route",
            f"No UVEK biosphere migration route is available from {source_profile.version} "
            f"to {target_profile.version}.",
        )
        return ()
    if not uvek_handoff and _is_ecoinvent_downgrade(source_profile, target_profile):
        return _exact_reverse_steps(
            axis,
            source_profile,
            target_profile,
            load_biosphere_resources(),
            policy,
            issues,
            losses,
        )
    if source_resolution.migration_series == target_resolution.migration_series:
        if patch_pair(source_profile.version, target_profile.version):
            return _patch_steps(axis, source_profile.version, target_profile.version, issues)
        _same_series_issue(issues, axis, source_resolution, target_resolution)
        return ()

    resources = load_biosphere_resources()
    if uvek_handoff:
        resources = _uvek_handoff_resources(resources)
    try:
        steps = _resolve_steps(
            axis,
            source_resolution.migration_series,
            target_resolution.migration_series,
            resources,
            policy,
            issues,
            losses,
        )
        return steps + _target_patch_steps(axis, target_resolution, issues)
    except _BiosphereRouteGap:
        return _resolve_biosphere_gap(
            source_resolution.migration_series,
            target_resolution.migration_series,
            resources,
            policy,
            issues,
            losses,
        )


def _plan_uvek_release(axis, source_profile, target_profile, policy, issues, losses):
    if not any(profile.family == "uvek" and profile.version == "2026" for profile in (source_profile, target_profile)):
        return None
    profile_type = TechnosphereProfile if axis is MigrationAxis.TECHNOSPHERE else BiosphereProfile
    for resource in load_uvek_release_resources(axis.value):
        if target_profile != profile_type(**resource["target_profile"]):
            continue
        if source_profile not in [profile_type(**profile) for profile in resource["source_profiles"]]:
            continue
        coverage = resource["coverage"]
        issues.append(
            Issue(
                Severity.INFO,
                "migration.catalog_correspondence",
                "Use explicit UVEK release correspondences; shared identities do not imply unchanged background coefficients.",
                StageKind.MIGRATION_PLANNING,
                path=f"background.{axis.value}",
                details={"resource": resource["name"], "coverage": coverage},
            )
        )
        for count_key, code, message in (
            (
                "unresolved_identities",
                "migration.incomplete_resource_coverage",
                "Some catalog identities have no unambiguous correspondence; every used target link is validated.",
            ),
            (
                "unit_changes_without_factor",
                "migration.unit_changes_require_factors",
                "Some process correspondences change units without a documented factor; strict execution rejects their use.",
            ),
        ):
            if coverage.get(count_key):
                issues.append(
                    Issue(
                        Severity.WARNING,
                        code,
                        message,
                        StageKind.MIGRATION_PLANNING,
                        path=f"background.{axis.value}",
                        details={"resource": resource["name"], "count": coverage[count_key]},
                    )
                )
        pair = (source_profile.version, target_profile.version)
        return _materialize_steps(axis, ((*pair, "forward"),), {pair: resource}, policy, issues, losses)
    return None


def _is_ecoinvent_downgrade(source, target):
    a, b = ecoinvent_release_order(source.version), ecoinvent_release_order(target.version)
    return source.family == target.family == "ecoinvent" and a is not None and b is not None and a > b


def _exact_ecoinvent_resources(resources):
    """Use the declared version in each resource, not its migration-series lookup key."""
    exact = {}
    for resource in resources.values():
        target = resource.get("target_profile", {})
        if target.get("family") != "ecoinvent":
            continue
        for source in resource.get("source_profiles", ()):
            if source.get("family") == "ecoinvent":
                exact[source["version"], target["version"]] = resource
    # The reviewed 3.11 rules were written against the 3.10 series and
    # independently checked on 3.10.1. Validate against the patch before
    # taking another step, rather than visiting 3.10 and moving forward.
    reviewed = exact.get(("3.11", "3.10"))
    if reviewed and reviewed.get("require_exact_links") and reviewed.get("reverse_policy") == "explicit_only":
        exact.setdefault(
            ("3.11", "3.10.1"), {**reviewed, "target_profile": {**reviewed["target_profile"], "version": "3.10.1"}}
        )
    return exact


def _exact_reverse_steps(axis, source, target, resources, policy, issues, losses):
    resources = _exact_ecoinvent_resources(resources)
    model = source.system_model if axis is MigrationAxis.TECHNOSPHERE else None
    current = source.version
    steps = []
    while current != target.version:
        neighbor = previous_ecoinvent_release(current, model)
        if neighbor is None or ecoinvent_release_order(neighbor) < ecoinvent_release_order(target.version):
            _unavailable_issue(issues, axis, "route", f"No exact downgrade route from {current} to {target.version}.")
            break
        pair = current, neighbor
        if patch_pair(*pair):
            steps.extend(_patch_steps(axis, *pair, issues))
        elif pair in resources or pair[::-1] in resources:
            direction = "forward" if pair in resources else "backward"
            steps.extend(_materialize_steps(axis, [(current, neighbor, direction)], resources, policy, issues, losses))
        else:
            _unavailable_issue(
                issues,
                axis,
                "route",
                f"No ordinary migration resource for adjacent ecoinvent releases {current} to {neighbor}. "
                "Use the explicit forced downgrade option with exact catalogs if appropriate.",
            )
            break
        current = neighbor
    return tuple(steps)


def _target_patch_steps(axis, resolution, issues):
    if PATCH_VERSIONS.get(resolution.migration_series) == resolution.exact_version:
        return _patch_steps(axis, resolution.migration_series, resolution.exact_version, issues)
    return ()


def _patch_steps(axis, source, target, issues):
    resource = patch_resource(source, target, axis.value)
    issues.append(
        Issue(
            severity=Severity.INFO,
            code="migration.patch_identity_validation",
            message=f"Preserve shared {axis.value} identities from {source} to {target}; validate every target link. Background coefficients and LCIA results are not equivalent.",
            stage=StageKind.MIGRATION_PLANNING,
            path=f"background.{axis.value}",
            details={"source": source, "target": target, "resource": resource["name"]},
        )
    )
    return (MigrationRouteStep(axis, source, target, "forward", resource["name"]),)


def _uvek_handoff_resources(resources):
    """Retain previously reviewed UVEK handoffs where a legacy inverse existed."""
    return {
        pair: resource
        for pair, resource in resources.items()
        if not (
            resource.get("require_exact_links")
            and resources.get(pair[::-1], {}).get("reverse_policy") == "infer_with_policy"
        )
    }


class _BiosphereRouteGap(Exception):
    """Internal signal allowing the planner to identify missing bio edges."""


def _resolve_steps(
    axis: MigrationAxis,
    source_series: str,
    target_series: str,
    resources: dict[tuple[str, str], dict],
    policy: MigrationPolicy,
    issues: list[Issue],
    losses: list[Loss],
) -> tuple[MigrationRouteStep, ...]:
    try:
        route = resolve_migration_route(source_series, target_series, resources)
    except MigrationUnavailableError as error:
        if axis is MigrationAxis.BIOSPHERE:
            raise _BiosphereRouteGap from error
        _unavailable_issue(issues, axis, "route", str(error))
        return ()
    return _materialize_steps(axis, route, resources, policy, issues, losses)


def _resolve_biosphere_gap(
    source_series: str,
    target_series: str,
    resources: dict[tuple[str, str], dict],
    policy: MigrationPolicy,
    issues: list[Issue],
    losses: list[Loss],
) -> tuple[MigrationRouteStep, ...]:
    """Use the ecoinvent release backbone to identify absent bio resources."""

    try:
        expected_route = resolve_migration_route(
            source_series,
            target_series,
            load_technosphere_resources("cutoff"),
        )
    except MigrationUnavailableError as error:
        _unavailable_issue(issues, MigrationAxis.BIOSPHERE, "route", str(error))
        return ()

    available_route = []
    for current, neighbor, direction in expected_route:
        forward_pair = (current, neighbor) if direction == "forward" else (neighbor, current)
        if forward_pair not in resources:
            _unavailable_issue(
                issues,
                MigrationAxis.BIOSPHERE,
                "resource_missing",
                "No biosphere migration resource is packaged for ecoinvent "
                f"{forward_pair[0]} to {forward_pair[1]} ({direction} plan step).",
                details={
                    "source_series": forward_pair[0],
                    "target_series": forward_pair[1],
                    "direction": direction,
                },
            )
            continue
        available_route.append((current, neighbor, direction))
    return _materialize_steps(
        MigrationAxis.BIOSPHERE,
        available_route,
        resources,
        policy,
        issues,
        losses,
    )


def _plan_uvek_technosphere(
    source_profile: TechnosphereProfile,
    target_profile: TechnosphereProfile,
    source_resolution: VersionResolution,
    target_resolution: VersionResolution,
    policy: MigrationPolicy,
    issues: list[Issue],
    losses: list[Loss],
) -> tuple[MigrationRouteStep, ...]:
    resource = load_uvek_technosphere_resource()
    target_specification = resource["target_profile"]
    supported = (
        any(
            source_profile.family == profile["family"]
            and source_profile.system_model == profile["system_model"]
            and source_resolution.migration_series == profile["version"]
            for profile in resource["source_profiles"]
        )
        and target_profile.family == target_specification["family"]
        and target_profile.version == target_specification["version"]
        and target_profile.system_model == target_specification["system_model"]
    )
    if not supported:
        _unavailable_issue(
            issues,
            MigrationAxis.TECHNOSPHERE,
            "uvek_route",
            f"No heuristic ecoinvent-to-UVEK route is available from {source_profile.label()} "
            f"to {target_profile.label()}.",
        )
        return ()
    _heuristic_mapping_finding(MigrationAxis.TECHNOSPHERE, resource, policy, issues, losses)
    return _materialize_steps(
        MigrationAxis.TECHNOSPHERE,
        ((source_resolution.migration_series, target_resolution.migration_series, "forward"),),
        {(source_resolution.migration_series, target_resolution.migration_series): resource},
        policy,
        issues,
        losses,
    )


def _plan_uvek_biosphere(
    source_resolution: VersionResolution,
    target_resolution: VersionResolution,
    policy: MigrationPolicy,
    issues: list[Issue],
    losses: list[Loss],
) -> tuple[MigrationRouteStep, ...] | None:
    resource = load_uvek_biosphere_resource()
    if source_resolution.migration_series not in {profile["version"] for profile in resource["source_profiles"]}:
        return None
    if canonical_biosphere.MARKER in resource:
        # The packaged bridge now proves exact publisher identity per source
        # release, unit and receiving context. Its historical quality label
        # must not turn these verified correspondences into heuristic consent.
        # Unresolved physical flows remain explicit runtime errors.
        scoped = canonical_biosphere.select_canonical_biosphere_rules(
            resource, source_resolution.migration_series, copy_rules=False
        )
        issues.append(
            Issue(
                severity=Severity.INFO,
                code="migration.canonical_biosphere_identity",
                message="Use independently verified publisher biosphere identities; unresolved source flows remain errors.",
                stage=StageKind.MIGRATION_PLANNING,
                path="background.biosphere",
                details={
                    "resource": _resource_name(resource),
                    "source_version": source_resolution.migration_series,
                    "target_version": target_resolution.migration_series,
                    "coverage": scoped["coverage"],
                },
            )
        )
    else:
        _heuristic_mapping_finding(MigrationAxis.BIOSPHERE, resource, policy, issues, losses)
    return _materialize_steps(
        MigrationAxis.BIOSPHERE,
        ((source_resolution.migration_series, target_resolution.migration_series, "forward"),),
        {(source_resolution.migration_series, target_resolution.migration_series): resource},
        policy,
        issues,
        losses,
    )


def _heuristic_mapping_finding(
    axis: MigrationAxis,
    resource: dict,
    policy: MigrationPolicy,
    issues: list[Issue],
    losses: list[Loss],
) -> None:
    path = f"background.{axis.value}"
    if axis is MigrationAxis.TECHNOSPHERE and policy.approved_compatibility_rules:
        issues.append(
            Issue(
                severity="info",
                code="migration.scoped_compatibility_review",
                message="Compatibility execution requires exact approvals for every matching external rule; planning alone does not establish input-specific approval.",
                stage=StageKind.MIGRATION_PLANNING,
                path=path,
                details={
                    "resource": _resource_name(resource),
                    "approved_rule_scopes": len(policy.approved_compatibility_rules),
                },
            )
        )
        return
    message = (
        f"{axis.value.capitalize()} migration uses heuristic compatibility resource "
        f"{_resource_name(resource)!r}; mapped targets are not scientific equivalence claims."
    )
    details = {
        "axis": axis.value,
        "resource": _resource_name(resource),
        "quality": resource.get("quality"),
        "policy_action": policy.on_heuristic_mapping.value,
        "coverage": resource.get("coverage", {}),
    }
    issues.append(
        Issue(
            severity=_severity_for_action(policy.on_heuristic_mapping),
            code="migration.heuristic_mapping",
            message=message,
            stage=StageKind.MIGRATION_PLANNING,
            path=path,
            details=details,
            suggested_fix=(
                "Review the correspondence evidence, then explicitly set on_heuristic_mapping='warn' "
                "to accept heuristic compatibility with reported limitations."
            ),
        )
    )
    losses.append(
        Loss(
            code="migration.heuristic_mapping",
            message=message,
            stage=StageKind.MIGRATION_PLANNING,
            path=path,
            recoverable=True,
            details=details,
        )
    )


def _materialize_steps(
    axis: MigrationAxis,
    route: Iterable[tuple[str, str, str]],
    resources: dict[tuple[str, str], dict],
    policy: MigrationPolicy,
    issues: list[Issue],
    losses: list[Loss],
) -> tuple[MigrationRouteStep, ...]:
    steps = []
    for step_index, (current, neighbor, direction) in enumerate(route):
        forward_pair = (current, neighbor) if direction == "forward" else (neighbor, current)
        resource = resources[forward_pair]
        if direction == "backward" and resource.get("reverse_policy") == "explicit_only":
            _unavailable_issue(
                issues,
                axis,
                "explicit_reverse_required",
                "This resource requires an independently authored reverse migration.",
            )
            continue
        step = MigrationRouteStep(
            axis=axis,
            source_version=current,
            target_version=neighbor,
            direction=direction,
            resource_name=_resource_name(resource),
            replacement_rules=len(resource.get("replace", ())),
            disaggregation_rules=len(resource.get("disaggregate", ())),
            deletion_rules=len(resource.get("delete", ())),
        )
        steps.append(step)
        path = f"background.{axis.value}.steps[{step_index}]"
        if step.inferred_reverse:
            _policy_issue(
                issues,
                policy.on_inferred_reverse,
                "migration.inferred_reverse",
                f"{axis.value.capitalize()} step {step.resource_name!r} uses an inferred reverse route.",
                path=path,
                details={"axis": axis.value, "resource": step.resource_name},
            )
        if step.inferred_reverse and step.disaggregation_rules:
            loss = Loss(
                code="migration.reverse_disaggregation",
                message=(
                    f"Reversing {step.disaggregation_rules} disaggregation rules can require lossy "
                    "aggregation and cannot reconstruct exchange metadata exactly."
                ),
                stage=StageKind.MIGRATION_PLANNING,
                path=path,
                details={
                    "axis": axis.value,
                    "resource": step.resource_name,
                    "rule_count": step.disaggregation_rules,
                    "policy_action": policy.on_information_loss.value,
                },
            )
            losses.append(loss)
            _policy_issue(
                issues,
                policy.on_information_loss,
                "migration.reverse_disaggregation_loss",
                loss.message,
                path=path,
                details=loss.details,
            )
    return tuple(steps)


def _families_supported(
    axis: MigrationAxis,
    source_family: str,
    target_family: str,
    issues: list[Issue],
) -> bool:
    supported = {"ecoinvent", "uvek"}
    valid = True
    for role, family in (("source", source_family), ("target", target_family)):
        if family not in supported:
            _unavailable_issue(
                issues,
                axis,
                "family_unsupported",
                f"Unsupported {role} {axis.value} background family: {family!r}.",
                details={"role": role, "family": family},
            )
            valid = False
    return valid


def _same_series_issue(
    issues: list[Issue],
    axis: MigrationAxis,
    source: VersionResolution,
    target: VersionResolution,
) -> None:
    _unavailable_issue(
        issues,
        axis,
        "exact_version_route",
        f"{axis.value.capitalize()} versions {source.exact_version} and {target.exact_version} resolve "
        f"to the same migration series {source.migration_series}; no resource establishes their equivalence.",
        details={
            "source_exact_version": source.exact_version,
            "target_exact_version": target.exact_version,
            "migration_series": source.migration_series,
        },
    )


def _unavailable_issue(
    issues: list[Issue],
    axis: MigrationAxis,
    suffix: str,
    message: str,
    *,
    details: dict | None = None,
) -> None:
    issues.append(
        Issue(
            severity=Severity.ERROR,
            code=f"migration.{axis.value}_{suffix}_unavailable",
            message=message,
            stage=StageKind.MIGRATION_PLANNING,
            path=f"background.{axis.value}",
            details=details or {"axis": axis.value},
        )
    )


def _policy_issue(
    issues: list[Issue],
    action: PolicyAction,
    code: str,
    message: str,
    *,
    path: str,
    details: dict,
) -> None:
    issues.append(
        Issue(
            severity=_severity_for_action(action),
            code=code,
            message=message,
            stage=StageKind.MIGRATION_PLANNING,
            path=path,
            details=details,
        )
    )


def _severity_for_action(action: PolicyAction) -> Severity:
    return {
        PolicyAction.ERROR: Severity.ERROR,
        PolicyAction.WARN: Severity.WARNING,
        PolicyAction.ALLOW: Severity.INFO,
    }[action]


def _resource_name(resource: dict) -> str:
    name = str(resource.get("name") or "").strip()
    if name:
        return name
    path = str(resource.get("_path") or "").strip()
    return Path(path).name or "unnamed-migration-resource"


def _resolution_metrics(resolution: VersionResolution) -> dict[str, str | bool]:
    return {
        "family": resolution.family,
        "exact_version": resolution.exact_version,
        "migration_series": resolution.migration_series,
        "strategy": resolution.strategy,
        "changed": resolution.changed,
    }
