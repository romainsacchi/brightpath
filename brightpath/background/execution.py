"""Transactional execution of policy-aware background migrations."""

from __future__ import annotations

import math
from collections.abc import Iterable, Mapping, Sequence
from copy import deepcopy
from dataclasses import replace
from itertools import pairwise
from pathlib import Path
from typing import Any

from brightpath.background.catalogs import (
    CatalogIntegrityError,
    CatalogNotFoundError,
    CatalogProvider,
    TechnosphereIdentity,
)
from brightpath.background.clic_preparation import prepare_clic_foregrounds, reviewed_clic_exchange_blockers
from brightpath.background.downgrade_candidates import ecoinvent_migration_range_error, forced_downgrade_contexts
from brightpath.background.forced_downgrade import apply_forced_downgrade
from brightpath.background.local_suppliers import _attach_local_supplier_data, _local_supplier_stage
from brightpath.background.migration import (
    UVEK_IMPORT_SOURCE,
    UVEK_IMPORT_TARGET,
    MigrationAxis,
    MigrationPlan,
    MigrationRouteStep,
    _plan_background_migration,
    forward_uvek_contexts,
)
from brightpath.background.omissions import _apply_technosphere_deletions
from brightpath.background.patches import compatibility_resource, exact_ecoinvent_resources, patch_pair, patch_resource
from brightpath.background.reference_signs import select_profile_sign_rules
from brightpath.background.rule_approvals import compatibility_rule_fingerprint
from brightpath.background.uvek_export import apply_uvek_export
from brightpath.background.uvek_import import apply_reviewed_recipe_biosphere_bindings, apply_uvek_import_recipes
from brightpath.background.uvek_quality import audit_uvek_supplier_quality
from brightpath.background.validation import validate_background_links, validate_migration_step_links
from brightpath.core.biosphere_carry import BRIGHTWAY_CARRY_FORMATS
from brightpath.core.context import BackgroundContext, BiosphereProfile, InventoryContext, TechnosphereProfile
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.core.reports import (
    Change,
    Issue,
    Loss,
    OperationKind,
    OperationReport,
    OperationResult,
    Severity,
    StageKind,
    StageReport,
)
from brightpath.migrations.canonical_biosphere import MARKER as CANONICAL_BIOSPHERE_MARKER
from brightpath.migrations.canonical_biosphere import (
    select_canonical_biosphere_rules,
    unresolved_canonical_biosphere_issues,
)
from brightpath.migrations.engine import (
    _apply_aggregation,
    _apply_biosphere_rules,
    _apply_disaggregation,
    _apply_replacements,
    _biosphere_match_specification,
    _biosphere_matches,
    _canonical_unit,
    _delete_biosphere_exchanges,
    _technosphere_matches,
)
from brightpath.migrations.models import MigrationStepReport
from brightpath.migrations.resources import (
    load_biosphere_resources,
    load_technosphere_resources,
    load_uvek_biosphere_resource,
    load_uvek_release_resources,
    load_uvek_technosphere_resource,
)
from brightpath.migrations.scaling import scale_exchange
from brightpath.models import InventoryDocument

_STRICT_POLICY = MigrationPolicy.strict()
_TECHNOSPHERE_TYPES = {"production", "technosphere", "substitution"}
_FACTOR_KEYS = (
    "conversion_factor",
    "conversion factor",
    "amount_factor",
    "amount factor",
)


def execute_background_migration(
    document: InventoryDocument,
    target: BackgroundContext,
    provider: CatalogProvider,
    policy: MigrationPolicy = _STRICT_POLICY,
    foreground_technosphere_targets: Iterable[TechnosphereIdentity] = (),
    *,
    local_supplier_archives: Mapping[str, Path] | None = None,
    local_supplier_snapshot: bool = False,
) -> OperationResult[InventoryDocument]:
    """Validate, plan, execute, and verify one background migration.

    Execution is transactional. All rule application happens on copied legacy
    dictionaries and the source document is returned unchanged when an
    error-policy condition is encountered. The document's software-format
    profile is never changed by this operation.

    :param document: Source canonical inventory document.
    :param target: Exact target technosphere and biosphere context.
    :param provider: Injected source of exact validation catalogs.
    :param policy: Explicit migration and validation decisions.
    :param foreground_technosphere_targets: Additional foreground identities
        that should not be resolved against a background catalog.
    :param local_supplier_archives: Linked EcoSpold2 directories or private Brightway
        snapshots keyed by exact technosphere source version on a forced downgrade route.
    :param local_supplier_snapshot: Use fixed archived amounts when carrying
        local suppliers, dropping their editable formulas and parameters.
    :return: The committed document, or the original document on failure,
        paired with an immutable operation report.
    """

    return _execute_background_migration(
        document,
        target,
        provider,
        policy,
        foreground_technosphere_targets,
        local_supplier_archives=local_supplier_archives,
        local_supplier_snapshot=local_supplier_snapshot,
    )


def _execute_background_migration(
    document,
    target,
    provider,
    policy,
    foreground_technosphere_targets=(),
    *,
    authored_resources=False,
    exact_uvek_source=False,
    uvek_handoff=False,
    local_supplier_archives=None,
    local_supplier_snapshot=False,
):
    _validate_arguments(document, target, provider, policy)
    foreground_targets = _foreground_targets(foreground_technosphere_targets)
    source = document.context.background
    stages: list[StageReport] = []

    def planner(source, target, policy):
        return _plan_background_migration(
            source, target, policy, compose_uvek_import=not authored_resources, uvek_handoff=uvek_handoff
        )

    if ecoinvent_migration_range_error(source, target):
        stages.append(planner(source, target, policy).report)
        return _result(document, source, target, policy, stages, committed=False)

    archives = dict(local_supplier_archives or {})
    if archives and not policy.force_ecoinvent_downgrade:
        raise ValueError("Local supplier archives require a forced ecoinvent downgrade.")
    if local_supplier_snapshot and not archives:
        raise ValueError("A local supplier snapshot requires a source archive.")

    if policy.force_ecoinvent_downgrade:
        source_biosphere_databases = {name for _, name in policy.retain_source_biosphere_at}
        if policy.retain_source_biosphere_in is not None:
            source_biosphere_databases.add(policy.retain_source_biosphere_in)
        if source_biosphere_databases and (
            document.context.format.format_id not in BRIGHTWAY_CARRY_FORMATS
            or document.database_name in source_biosphere_databases
        ):
            issue = Issue(
                Severity.ERROR,
                "migration.source_biosphere_export_unavailable",
                "Retaining source flows requires a Brightway format and a separate source biosphere database.",
                StageKind.MIGRATION_PLANNING,
            )
            stages.append(StageReport(StageKind.MIGRATION_PLANNING, issues=(issue,)))
            return _result(document, source, target, policy, stages, committed=False)
        plan = planner(source, target, policy)
        stages.append(plan.report)
        if not plan.executable:
            return _result(document, source, target, policy, stages, committed=False)
        route = forced_downgrade_contexts(source, target)
        if archives:
            available_sources = {
                origin.technosphere.version
                for origin, destination in pairwise(route)
                if origin.technosphere != destination.technosphere
            }
            if unused := sorted(set(archives) - available_sources):
                issue = Issue(
                    Severity.ERROR,
                    "migration.local_supplier_route_mismatch",
                    "Local supplier archives must use exact technosphere source versions on the route.",
                    StageKind.MIGRATION_PLANNING,
                    details={"version_not_on_route": unused},
                )
                stages.append(StageReport(StageKind.MIGRATION_PLANNING, issues=(issue,)))
                return _result(document, source, target, policy, stages, committed=False)
        if not plan.requires_migration:
            return _result(document, source, target, policy, stages, committed=True)
        data = document.data
        supplier_files = []
        biosphere_proofs = {} if source_biosphere_databases else None
        for origin, destination in pairwise(route):
            if origin.technosphere != destination.technosphere and origin.technosphere.version in archives:
                try:
                    files = _attach_local_supplier_data(
                        data,
                        document.database_name,
                        origin,
                        archives[origin.technosphere.version],
                        destination,
                        provider,
                        snapshot=local_supplier_snapshot,
                        overrides=policy.overrides_for_downgrade_step(origin, destination),
                        foreground_targets=foreground_targets,
                    )
                except (OSError, ValueError, CatalogIntegrityError, CatalogNotFoundError) as error:
                    issue = Issue(
                        Severity.ERROR,
                        "migration.local_supplier_invalid",
                        str(error),
                        StageKind.RECONCILE,
                        details={"source": origin.technosphere.version, "target": destination.technosphere.version},
                    )
                    stages.append(StageReport(StageKind.RECONCILE, label="local ecoinvent suppliers", issues=(issue,)))
                    return _result(
                        document, source, target, policy, stages, committed=False, supplier_files=supplier_files
                    )
                supplier_files.extend(files)
                stages.append(_local_supplier_stage(data, files, origin, destination))
            stage = apply_forced_downgrade(
                data,
                origin,
                destination,
                provider,
                foreground_targets,
                policy=policy,
                retained_biosphere_profile=source.biosphere,
                biosphere_proofs=biosphere_proofs,
            )
            stages.append(stage)
            if stage.has_errors:
                return _result(document, source, target, policy, stages, committed=False, supplier_files=supplier_files)
        candidate = document.replace(data=data, context=replace(document.context, background=target))
        return _result(candidate, source, target, policy, stages, committed=True, supplier_files=supplier_files)

    # A model mismatch is a route constraint, independent of link validation.
    # Refuse it before loading catalogs or materializing foreground helpers.
    if source.technosphere.system_model != target.technosphere.system_model:
        stages.append(planner(source, target, policy).report)
        return _result(document, source, target, policy, stages, committed=False)

    route = () if authored_resources else forward_uvek_contexts(source, target)
    source_data = document.data if route or policy.validate_source or exact_uvek_source else None
    if route and (issues := reviewed_clic_exchange_blockers(source_data, source.technosphere)):
        stages.append(StageReport(StageKind.BACKGROUND_MIGRATION, label="CLIC supplier intent", issues=issues))
        return _result(document, source, target, policy, stages, committed=False)
    reviewed_changes = ()
    if route:
        reviewed_changes = prepare_clic_foregrounds(
            source_data,
            source.technosphere,
            foreground_targets=foreground_targets,
            source_biosphere=source.biosphere,
            target=target,
        )
    if reviewed_changes:
        stages.append(
            StageReport(
                StageKind.BACKGROUND_MIGRATION,
                label="Reviewed CLIC exchange preparation",
                changes=reviewed_changes,
                issues=tuple(
                    Issue(
                        Severity.WARNING,
                        change.code,
                        change.message,
                        change.stage,
                        path=change.path,
                        details=change.details,
                    )
                    for change in reviewed_changes
                    if change.code == "migration.clic_published_quantities"
                ),
            )
        )

    if policy.validate_source or exact_uvek_source:
        if exact_uvek_source:
            # Substitution exchanges can select the same supplier rules as technosphere exchanges.
            for dataset in source_data:
                for exchange in dataset.get("exchanges", ()):
                    if exchange.get("type") == "substitution":
                        exchange["type"] = "technosphere"
        source_validation = _validation_with_policy(
            validate_background_links(
                source_data,
                source,
                provider,
                foreground_technosphere_targets=foreground_targets,
            ),
            role="source",
            policy=policy,
        )
        if exact_uvek_source:
            # Old-only supplier names must never activate archived mapping rules at the hub.
            issues = tuple(
                (
                    _replace_issue_severity(issue, PolicyAction.ERROR)
                    if issue.code.startswith("background.technosphere_")
                    else issue
                )
                for issue in source_validation.issues
                if policy.validate_source or issue.code.startswith("background.technosphere_")
            )
            source_validation = replace(source_validation, issues=issues)
        stages.append(source_validation)
        if source_validation.has_errors:
            return _result(document, source, target, policy, stages, committed=False)

    plan = planner(source, target, policy)
    stages.append(plan.report)
    if not plan.executable:
        return _result(document, source, target, policy, stages, committed=False)

    if route:
        candidate = document.replace(data=source_data) if reviewed_changes else document
        for destination in route[1:]:
            segment = _execute_background_migration(
                candidate,
                destination,
                provider,
                policy,
                foreground_targets,
                authored_resources=True,
                exact_uvek_source=candidate.context.background.technosphere == UVEK_IMPORT_SOURCE,
                uvek_handoff=True,
            )
            stages.extend(segment.report.stages)
            if segment.report.has_errors:
                return _result(document, source, target, policy, stages, committed=False)
            candidate = segment.value
        return _result(candidate, source, target, policy, stages, committed=True)

    # Outward migration uses the independently authored UVEK 2025 export rules.
    # For an authored-resource replay, preserve the original forward composition.
    if (
        source.technosphere == TechnosphereProfile("uvek", "2026", "cutoff")
        and target.technosphere.family == "ecoinvent"
    ) or (
        target.technosphere == TechnosphereProfile("uvek", "2026", "cutoff")
        and source.technosphere.family == "ecoinvent"
    ):
        bridge_biosphere = target.biosphere if source.technosphere.family == "ecoinvent" else source.biosphere
        bridge = BackgroundContext(TechnosphereProfile("uvek", "2025", "cutoff"), bridge_biosphere)
        first = _execute_background_migration(
            document, bridge, provider, policy, foreground_targets, authored_resources=authored_resources
        )
        stages.extend(first.report.stages)
        if first.report.has_errors:
            return _result(document, source, target, policy, stages, committed=False)
        second = _execute_background_migration(
            first.value, target, provider, policy, foreground_targets, authored_resources=authored_resources
        )
        stages.extend(second.report.stages)
        return _result(
            document if second.report.has_errors else second.value,
            source,
            target,
            policy,
            stages,
            committed=not second.report.has_errors,
        )

    hub_biosphere = source.biosphere if source.biosphere == target.biosphere else BiosphereProfile("ecoinvent", "3.12")
    hub = BackgroundContext(TechnosphereProfile("ecoinvent", "3.12", "cutoff"), hub_biosphere)
    if source.technosphere.family == "uvek" and target.technosphere.family == "ecoinvent" and target != hub:
        first = execute_background_migration(document, hub, provider, policy, foreground_targets)
        stages.extend(first.report.stages)
        if first.report.has_errors:
            return _result(document, source, target, policy, stages, committed=False)
        second = _execute_background_migration(
            first.value, target, provider, policy, foreground_targets, uvek_handoff=True
        )
        stages.extend(second.report.stages)
        return _result(
            document if second.report.has_errors else second.value,
            source,
            target,
            policy,
            stages,
            committed=not second.report.has_errors,
        )

    native_alternatives, approved_recipes = {}, {}
    if exact_uvek_source:
        review, native_alternatives, approved_recipes = audit_uvek_supplier_quality(
            document.data,
            load_uvek_technosphere_resource(),
            source.technosphere,
            target.technosphere,
            foreground_targets,
        )
        stages.append(review)
        if review.has_errors:
            return _result(document, source, target, policy, stages, committed=False)

    if (
        policy.approved_compatibility_rules
        and source.technosphere.family == "ecoinvent"
        and target.technosphere.family == "uvek"
    ):
        scoped = _audit_compatibility_rule_scope(
            document.data,
            load_uvek_technosphere_resource(),
            source.technosphere,
            target.technosphere,
            foreground_targets,
            policy,
        )
        stages.append(scoped)
        if scoped.has_errors:
            return _result(document, source, target, policy, stages, committed=False)
    working_data = document.data
    helpers = []
    helper_biosphere = BiosphereProfile("ecoinvent", "3.12")
    if source.technosphere.family == "uvek" and target.technosphere.family == "ecoinvent":
        directional_stage, helpers = apply_uvek_export(
            working_data,
            policy,
            foreground_targets,
            database_name=document.database_name,
        )
        stages.append(directional_stage)
        if directional_stage.has_errors:
            stages[-1] = _rolled_back_stage(directional_stage, "UVEK export failed")
            return _result(document, source, target, policy, stages, committed=False)
        execution_plan = replace(plan, technosphere_steps=())
    else:
        execution_plan = plan
        if source.technosphere.family == "ecoinvent" and target.technosphere.family == "uvek":
            recipe_stage, helpers = apply_uvek_import_recipes(
                working_data,
                source.technosphere,
                target.biosphere,
                provider,
                foreground_targets,
                database_name=document.database_name,
                policy=policy,
                native_alternatives=native_alternatives,
                approved_recipes=approved_recipes,
            )
            if recipe_stage.issues or recipe_stage.changes or helpers:
                stages.append(recipe_stage)
            if recipe_stage.has_errors:
                stages[-1] = _rolled_back_stage(recipe_stage, "UVEK import recipe failed")
                return _result(document, source, target, policy, stages, committed=False)
            helper_biosphere = BiosphereProfile("ecoinvent", "3.10")
    generated_targets = tuple(
        tuple(helper.get(field, "") for field in ("name", "reference product", "location", "unit"))
        for helper in helpers
    )
    migration_stage = _execute_external_links(
        working_data, execution_plan, policy, provider, (*foreground_targets, *generated_targets), native_alternatives
    )
    migration_stage_index = len(stages)
    stages.append(migration_stage)
    if migration_stage.has_errors:
        stages[-1] = _rolled_back_stage(migration_stage, "migration application failed")
        return _result(document, source, target, policy, stages, committed=False)

    migrating_helpers = [h for h in helpers if not _helper_biosphere_matches([h], target.biosphere, provider)]
    if migrating_helpers:
        helper_source = BackgroundContext(target.technosphere, helper_biosphere)
        helper_target = BackgroundContext(helper_source.technosphere, target.biosphere)
        helper_document = document.replace(
            data=migrating_helpers,
            context=InventoryContext(format=document.context.format, background=helper_source),
        )
        helper_foreground = (
            *foreground_targets,
            *(
                tuple(dataset.get(field, "") for field in ("name", "reference product", "location", "unit"))
                for dataset in (*working_data, *helpers)
            ),
        )
        helper_result = execute_background_migration(
            helper_document, helper_target, provider, policy, helper_foreground
        )
        stages.extend(_helper_stage(stage, migrating_helpers) for stage in helper_result.report.stages)
        if helper_result.report.has_errors:
            return _result(document, source, target, policy, stages, committed=False)
        migrated = {h["code"]: h for h in helper_result.value.data}
        helpers = [migrated.get(h["code"], h) for h in helpers]
    working_data.extend(helpers)
    candidate = document
    if source != target or working_data != document.data:
        candidate = document.replace(
            data=working_data,
            context=InventoryContext(format=document.context.format, background=target),
        )

    if policy.validate_target or any(patch_pair(step.source_version, step.target_version) for step in plan.steps):
        target_validation = _validation_with_policy(
            validate_background_links(
                candidate.data,
                target,
                provider,
                foreground_technosphere_targets=foreground_targets,
            ),
            role="target",
            policy=(
                replace(policy, on_unresolved_link=PolicyAction.ERROR, on_invalid_target=PolicyAction.ERROR)
                if any(patch_pair(step.source_version, step.target_version) for step in plan.steps)
                else policy
            ),
        )
        target_validation = _enforce_minimum_coverage(target_validation, policy)
        stages.append(target_validation)
        if target_validation.has_errors:
            stages[migration_stage_index] = _rolled_back_stage(migration_stage, "target validation failed")
            return _result(document, source, target, policy, stages, committed=False)

    return _result(candidate, source, target, policy, stages, committed=True)


def _helper_biosphere_matches(helpers, profile, provider):
    """Avoid a migration when recipe flows already match the exact target catalog."""

    flows = {
        (exchange.get("name", ""), tuple(exchange.get("categories", ())), exchange.get("unit", ""))
        for helper in helpers
        for exchange in helper.get("exchanges", ())
        if exchange.get("type") == "biosphere"
    }
    if not flows:
        return True
    try:
        return flows <= provider.load_biosphere(profile).identities
    except (CatalogNotFoundError, CatalogIntegrityError):
        # The normal execution path emits structured catalog findings.
        return False


def _helper_stage(stage, helpers):
    """Identify generated-data findings independently of caller dataset indices."""

    def scoped(finding):
        path = finding.path
        if path.startswith("datasets["):
            path = "generated_helpers[" + path[len("datasets[") :]
        return replace(finding, path=path, details={**_thaw(finding.details), "scope": "generated_helpers"})

    return replace(
        stage,
        label=f"generated helper {stage.label}",
        issues=tuple(scoped(finding) for finding in stage.issues),
        changes=tuple(scoped(finding) for finding in stage.changes),
        losses=tuple(scoped(finding) for finding in stage.losses),
        metrics={
            **_thaw(stage.metrics),
            "scope": "generated_helpers",
            "helper_codes": [helper.get("code", "") for helper in helpers],
        },
    )


def _audit_compatibility_rule_scope(data, resource, source, target, foreground_targets, policy):
    """Check all matching external candidates before helpers or migration mutate data.

    Overlapping candidates each require approval; a broad or factored rule cannot
    borrow consent from a reviewed exact match. Ordinary ambiguity, sign, unit,
    deletion, information-loss and link-validation gates still apply afterwards.
    """
    fields = ("name", "reference product", "location", "unit")
    foreground = set(foreground_targets) | {tuple(d.get(f, "") for f in fields) for d in data}
    projected = [
        {
            "exchanges": [
                (
                    {**e, "type": "foreground-preserved"}
                    if e.get("type") == "production" or tuple(e.get(f, "") for f in fields) in foreground
                    else e
                )
                for e in d.get("exchanges", ())
            ]
        }
        for d in data
    ]
    index = _technosphere_entity_index(projected)
    approved = set(policy.approved_compatibility_rules)
    issues = []
    for operation in ("delete", "replace", "disaggregate"):
        for rule in resource.get(operation, ()):
            matches = (
                _matching_disaggregation_entities(projected, rule, "forward")
                if operation == "disaggregate"
                else _matching_technosphere_entities(index, rule["source"])
            )
            if not matches:
                continue
            fingerprint = compatibility_rule_fingerprint(resource, operation, rule, source, target)
            accepted = fingerprint in approved
            issues.append(
                Issue(
                    severity="info" if accepted else "error",
                    code="migration.approved_correspondence" if accepted else "migration.unapproved_correspondence",
                    message=f"Compatibility rule {rule['id']} {'has an exact approval' if accepted else 'requires independent review'} for {source.label()} -> {target.label()}.",
                    path=matches[0],
                    stage=StageKind.BACKGROUND_MIGRATION,
                    details={
                        "resource": resource["name"],
                        "operation": operation,
                        "rule_id": rule["id"],
                        "fingerprint": fingerprint,
                        "source": rule["source"],
                        "target": rule.get("target", rule.get("targets")),
                        "matching_paths": matches,
                        "mapping_method": rule.get("mapping_method", "authored_correspondence"),
                    },
                )
            )
    return StageReport(
        stage=StageKind.BACKGROUND_MIGRATION,
        label="scoped compatibility approval",
        issues=tuple(issues),
        metrics={"matched_rules": len(issues), "approved_rules": sum(i.severity is Severity.INFO for i in issues)},
    )


def _execute_external_links(data, plan, policy, provider, foreground_targets, protected_positions=()):
    identities = set(foreground_targets) | {
        tuple(dataset.get(field, "") for field in ("name", "reference product", "location", "unit")) for dataset in data
    }
    protected = []
    for di, dataset in enumerate(data):
        for ei, exchange in enumerate(dataset.get("exchanges", [])):
            identity = tuple(exchange.get(field, "") for field in ("name", "reference product", "location", "unit"))
            if (
                (di, ei) in protected_positions
                or exchange.get("type") == "production"
                or (exchange.get("type") in {"technosphere", "substitution"} and identity in identities)
            ):
                protected.append((exchange, exchange["type"]))
                exchange["type"] = "foreground-preserved"
    try:
        projected = [{"exchanges": dataset.get("exchanges", [])} for dataset in data]
        report = _execute_plan(projected, plan, policy, provider, recipe_owners=data)
        if (
            not report.has_errors
            and plan.source.technosphere == UVEK_IMPORT_SOURCE
            and plan.target.technosphere == UVEK_IMPORT_TARGET
        ):
            # Internal suppliers and generated helpers are still protected here.
            # Let writers bind the migrated links to the target database.
            _clear_external_pointers(projected, MigrationAxis.TECHNOSPHERE)
        for dataset, converted in zip(data, projected, strict=True):
            if "exchanges" in dataset:
                dataset["exchanges"] = converted["exchanges"]
        return report
    finally:
        for exchange, kind in protected:
            exchange["type"] = kind


def _validate_arguments(
    document: object,
    target: object,
    provider: object,
    policy: object,
) -> None:
    if not isinstance(document, InventoryDocument):
        raise TypeError("document must be an InventoryDocument.")
    if not isinstance(target, BackgroundContext):
        raise TypeError("target must be a BackgroundContext.")
    if not isinstance(provider, CatalogProvider):
        raise TypeError("provider must implement CatalogProvider.")
    if not isinstance(policy, MigrationPolicy):
        raise TypeError("policy must be a MigrationPolicy.")


def _foreground_targets(targets: Iterable[TechnosphereIdentity]) -> tuple[TechnosphereIdentity, ...]:
    if isinstance(targets, (str, bytes)):
        raise TypeError("foreground_technosphere_targets must contain four-field identities.")
    try:
        iterator = iter(targets)
    except TypeError as error:
        raise TypeError("foreground_technosphere_targets must be an iterable of four-field identities.") from error
    normalized = []
    for target in iterator:
        if isinstance(target, (str, bytes)) or not isinstance(target, Sequence) or len(target) != 4:
            raise TypeError("foreground_technosphere_targets must contain four-field identities.")
        normalized.append(tuple(str(part or "") for part in target))
    return tuple(normalized)


def _validation_with_policy(report: StageReport, *, role: str, policy: MigrationPolicy) -> StageReport:
    remapped = []
    for issue in report.issues:
        if issue.code.endswith("_link_unresolved"):
            action = policy.on_unresolved_link
        elif role == "target":
            action = policy.on_invalid_target
        else:
            action = policy.on_invalid_source
        remapped.append(_replace_issue_severity(issue, action))
    metrics = _thaw(report.metrics)
    metrics["role"] = role
    metrics["policy_action"] = policy.on_invalid_target.value if role == "target" else policy.on_invalid_source.value
    return StageReport(
        stage=report.stage,
        label=f"{role} {report.label}".strip(),
        issues=tuple(remapped),
        changes=report.changes,
        losses=report.losses,
        metrics=metrics,
    )


def _enforce_minimum_coverage(report: StageReport, policy: MigrationPolicy) -> StageReport:
    below = {}
    for axis in ("technosphere", "biosphere"):
        axis_metrics = report.metrics.get(axis, {})
        coverage = float(axis_metrics.get("coverage", 1.0))
        if coverage < policy.minimum_coverage:
            below[axis] = coverage
    if not below:
        return report

    issue = Issue(
        severity=_severity(policy.on_invalid_target),
        code="migration.target_coverage_below_minimum",
        message=("Target background-link coverage is below the configured minimum " f"of {policy.minimum_coverage:g}."),
        stage=StageKind.BACKGROUND_VALIDATION,
        path="background",
        details={"coverage": below, "minimum_coverage": policy.minimum_coverage},
        suggested_fix="Install the exact target catalogs or correct unresolved target links.",
    )
    metrics = _thaw(report.metrics)
    metrics["minimum_coverage"] = policy.minimum_coverage
    metrics["coverage_satisfied"] = False
    return StageReport(
        stage=report.stage,
        label=report.label,
        issues=(*report.issues, issue),
        changes=report.changes,
        losses=report.losses,
        metrics=metrics,
    )


def _execute_plan(
    data: list[dict],
    plan: MigrationPlan,
    policy: MigrationPolicy,
    provider: CatalogProvider,
    *,
    recipe_owners=(),
) -> StageReport:
    issues: list[Issue] = []
    changes: list[Change] = []
    losses: list[Loss] = []
    step_metrics = []
    technosphere_resources = _execution_resources(
        plan.technosphere_steps,
        load_technosphere_resources(plan.source.technosphere.system_model),
        (
            load_uvek_technosphere_resource()
            if plan.source.technosphere.family == "ecoinvent" and plan.target.technosphere.family == "uvek"
            else None
        ),
    )
    biosphere_resources = _execution_resources(
        plan.biosphere_steps,
        load_biosphere_resources(),
        (
            load_uvek_biosphere_resource()
            if plan.source.technosphere.family == "ecoinvent" and plan.target.technosphere.family == "uvek"
            else None
        ),
    )
    for steps, resources, axis in (
        (plan.technosphere_steps, technosphere_resources, "technosphere"),
        (plan.biosphere_steps, biosphere_resources, "biosphere"),
    ):
        if any("uvek-2026" in step.resource_name for step in steps):
            for resource in load_uvek_release_resources(axis):
                resources.update(_execution_resources(steps, {}, resource))
    for step_index, step in enumerate(plan.technosphere_steps):
        previous = plan.technosphere_steps[step_index - 1] if step_index else None
        resource = _resource_for_step(step, technosphere_resources, previous=previous)
        if _exact_step_link_errors(data, resource, step, provider, issues, source=True):
            return _migration_stage(issues, (), losses, step_metrics, rolled_back=True)
        resource = select_profile_sign_rules(resource, plan.source.technosphere)
        # Reviewed forward recipes were materialized before ordinary supplier
        # migration. Recipe references are never background supplier identities.
        resource = {**resource, "replace": [r for r in resource.get("replace", []) if "recipe_ref" not in r["target"]]}
        try:
            step_report, step_losses = _apply_technosphere_step(data, resource, step, policy, step_index)
        except (ValueError, TypeError, OverflowError) as error:
            return _invalid_scaling_stage(issues, losses, step_metrics, step, step_index, error)
        translated = _translate_legacy_issues(step_report, policy, step.axis, step_index)
        issues.extend(translated)
        losses.extend(step_losses)
        losses.extend(_runtime_losses(step_report, step.axis, step_index))
        counts = _step_counts(step_report)
        step_metrics.append(_step_metrics(step, counts))
        changes.append(_step_change(step, counts, step_index))
        if any(issue.severity is Severity.ERROR for issue in translated):
            return _migration_stage(issues, (), losses, step_metrics, rolled_back=True)
        if _exact_step_link_errors(data, resource, step, provider, issues, source=False):
            return _migration_stage(issues, (), losses, step_metrics, rolled_back=True)

    offset = len(plan.technosphere_steps)
    for axis_index, step in enumerate(plan.biosphere_steps):
        step_index = offset + axis_index
        previous = plan.biosphere_steps[axis_index - 1] if axis_index else None
        resource = _resource_for_step(step, biosphere_resources, previous=previous)
        if _exact_step_link_errors(data, resource, step, provider, issues, source=True):
            return _migration_stage(issues, (), losses, step_metrics, rolled_back=True)
        step_profile = (
            resource.get("target_profile", {"family": plan.target.biosphere.family})
            if step.direction == "forward"
            else resource.get("source_profiles", [{"family": plan.target.biosphere.family}])[0]
        )
        target_biosphere_identities = _step_target_biosphere_identities(provider, step_profile["family"], step)
        if step.direction == "forward" and step_profile["family"] == "uvek":
            binding_report = apply_reviewed_recipe_biosphere_bindings(
                data,
                recipe_owners,
                {"family": "uvek", "version": step.target_version},
                target_biosphere_identities,
                policy,
            )
            issues.extend(binding_report.issues)
            changes.extend(binding_report.changes)
            losses.extend(binding_report.losses)
            if binding_report.has_errors:
                return _migration_stage(issues, (), losses, step_metrics, rolled_back=True)
        source_biosphere_references, target_biosphere_references = {}, {}
        if step.direction == "backward":
            source_family = resource.get("target_profile", {"family": plan.source.biosphere.family})["family"]
            source_biosphere_references = _step_biosphere_references(provider, source_family, step.source_version)
            target_biosphere_references = _step_biosphere_references(
                provider, step_profile["family"], step.target_version
            )
        try:
            step_report, step_losses = _apply_biosphere_step(
                data,
                resource,
                step,
                policy,
                step_index,
                target_biosphere_identities=target_biosphere_identities,
                source_biosphere_references=source_biosphere_references,
                target_biosphere_references=target_biosphere_references,
            )
        except (ValueError, TypeError, OverflowError) as error:
            return _invalid_scaling_stage(issues, losses, step_metrics, step, step_index, error)
        translated = _translate_legacy_issues(step_report, policy, step.axis, step_index)
        issues.extend(translated)
        losses.extend(step_losses)
        losses.extend(_runtime_losses(step_report, step.axis, step_index))
        counts = _step_counts(step_report)
        step_metrics.append(_step_metrics(step, counts))
        changes.append(_step_change(step, counts, step_index))
        if any(issue.severity is Severity.ERROR for issue in translated):
            return _migration_stage(issues, (), losses, step_metrics, rolled_back=True)
        if _exact_step_link_errors(data, resource, step, provider, issues, source=False):
            return _migration_stage(issues, (), losses, step_metrics, rolled_back=True)

    return _migration_stage(issues, changes, losses, step_metrics, rolled_back=False)


def _exact_step_link_errors(data, resource, step, provider, issues, *, source):
    """Keep authored identity-only routes exact even under a permissive policy."""
    if not resource.get("require_exact_links"):
        return False
    profile_type = TechnosphereProfile if step.axis is MigrationAxis.TECHNOSPHERE else BiosphereProfile
    profile_data = resource["source_profiles"][0] if source else resource["target_profile"]
    findings = validate_migration_step_links(data, profile_type(**profile_data), provider)
    issues.extend(replace(issue, stage=StageKind.BACKGROUND_MIGRATION) for issue in findings)
    if findings:
        return True
    if not source:
        _clear_external_pointers(data, step.axis)
    return False


def _clear_external_pointers(data, axis):
    """Drop previous database bindings even if a supplier kept its identity."""
    kinds = {"technosphere", "substitution"} if axis is MigrationAxis.TECHNOSPHERE else {"biosphere"}
    for dataset in data:
        for exchange in dataset.get("exchanges", ()):
            if exchange.get("type") in kinds:
                exchange.pop("input", None)
                exchange.pop("database", None)


def _invalid_scaling_stage(issues, losses, step_metrics, step, step_index, error):
    issues.append(
        Issue(
            Severity.ERROR,
            "migration.amount_scaling_invalid",
            str(error),
            StageKind.BACKGROUND_MIGRATION,
            path=f"background.{step.axis.value}.steps[{step_index}]",
            details={"resource": step.resource_name},
        )
    )
    return _migration_stage(issues, (), losses, step_metrics, rolled_back=True)


def _step_biosphere_references(provider, family, version):
    """Return exact step references, or leave legacy behavior when unavailable."""
    profile = BiosphereProfile(family, version)
    try:
        catalog = provider.load_biosphere(profile)
    except (CatalogNotFoundError, CatalogIntegrityError):
        return {}
    return catalog.references if catalog.profile == profile else {}


def _step_target_biosphere_identities(
    provider: CatalogProvider,
    family: str,
    step: MigrationRouteStep,
):
    """Return the exact catalog identities at this route step's destination."""

    # MigrationRouteStep keeps its source and destination in this order even
    # when the resource is traversed backwards. The destination is therefore
    # always ``target_version``; using ``source_version`` for reverse routes
    # incorrectly validated/matched against the input catalog.
    version = step.target_version
    try:
        return provider.load_biosphere(BiosphereProfile(family, version)).identities
    except (CatalogNotFoundError, CatalogIntegrityError):
        # Final-target validation reports an unavailable final catalog. For an
        # intermediate step, an empty set keeps UUID-less multi-rule matches
        # ambiguous so the selected ambiguity policy can fail safely.
        return frozenset()


def _execution_resources(
    steps: Sequence[MigrationRouteStep],
    standard: Mapping[tuple[str, str], dict],
    uvek_resource: dict | None,
) -> dict[tuple[str, str], dict]:
    resources = dict(standard)
    exact = exact_ecoinvent_resources(standard)
    for step in steps:
        pair = (step.source_version, step.target_version)
        if step.direction == "backward":
            pair = pair[::-1]
        if pair not in resources and pair in exact and exact[pair].get("name") == step.resource_name:
            resources[pair] = exact[pair]
    if uvek_resource is None:
        return resources
    for step in steps:
        if step.resource_name != uvek_resource.get("name"):
            continue
        pair = (
            (step.source_version, step.target_version)
            if step.direction == "forward"
            else (step.target_version, step.source_version)
        )
        resources[pair] = uvek_resource
    return resources


def _resource_for_step(step: MigrationRouteStep, resources: Mapping[tuple[str, str], dict], *, previous=None) -> dict:
    if patch_pair(step.source_version, step.target_version):
        resource = patch_resource(step.source_version, step.target_version, step.axis.value)
        if previous is not None and previous.direction == "forward" and previous.target_version == step.source_version:
            predecessor = resources.get((previous.source_version, previous.target_version), {})
            if predecessor.get("require_exact_links"):
                profile = predecessor["target_profile"]
                resource.update(
                    require_exact_links=True,
                    source_profiles=[profile],
                    target_profile={**profile, "version": step.target_version},
                )
        return resource
    pair = (
        (step.source_version, step.target_version)
        if step.direction == "forward"
        else (step.target_version, step.source_version)
    )
    # Rule application treats nested resource metadata as read-only and copies
    # target values into exchanges. Only the operation-local header is mutable.
    return dict(resources[pair])


def _apply_technosphere_step(
    data: list[dict],
    resource: dict,
    step: MigrationRouteStep,
    policy: MigrationPolicy,
    step_index: int,
) -> tuple[MigrationStepReport, list[Loss]]:
    report = _legacy_step_report(step)
    losses: list[Loss] = []

    if step.direction == "forward":
        losses.extend(_apply_technosphere_deletions(data, resource, policy, report, step_index))
        if any(issue.severity == "error" for issue in report.issues):
            return report, losses
        replacements, factored_replacements, findings = _prepare_technosphere_replacements(
            data, resource.get("replace", []), step, policy, report, step_index
        )
        losses.extend(findings)
        if any(issue.severity == "error" for issue in report.issues):
            return report, losses
        _apply_replacements(data, replacements, "forward", report)
        _apply_factored_replacements(data, factored_replacements, "forward", report)

        disaggregations, factored_disaggregations, findings = _prepare_technosphere_disaggregations(
            data, resource.get("disaggregate", []), step, policy, report, step_index
        )
        losses.extend(findings)
        if any(issue.severity == "error" for issue in report.issues):
            return report, losses
        _apply_disaggregation(data, disaggregations, report)
        _apply_factored_disaggregation(data, factored_disaggregations, report)
    else:
        for rule in compatibility_resource()["reverse_proxies"]:
            if (step.source_version, step.target_version) != (rule["source_version"], rule["target_version"]):
                continue
            for dataset in data:
                for exchange in dataset.get("exchanges", []):
                    if exchange.get("type") not in {"technosphere", "substitution"}:
                        continue
                    if not all(exchange.get(key) == value for key, value in rule["source"].items()):
                        continue
                    report.issues.append(
                        _legacy_issue(
                            _severity(policy.on_information_loss).value,
                            "migration_reverse_proxy",
                            rule["rationale"] + " Evidence: " + rule["evidence"],
                        )
                    )
                    losses.append(
                        Loss(
                            code="migration.reverse_proxy",
                            message=rule["rationale"],
                            stage=StageKind.BACKGROUND_MIGRATION,
                            details={"source": rule["source"], "target": rule["target"], "evidence": rule["evidence"]},
                        )
                    )
                    if policy.on_information_loss is PolicyAction.ERROR:
                        return report, losses
                    exchange.update(rule["target"])
                    exchange.pop("input", None)
                    exchange.pop("database", None)
                    report.technosphere_replacements += 1
        disaggregations, factored_disaggregations, findings = _prepare_technosphere_disaggregations(
            data, resource.get("disaggregate", []), step, policy, report, step_index
        )
        losses.extend(findings)
        if any(issue.severity == "error" for issue in report.issues):
            return report, losses
        _apply_aggregation(data, disaggregations, report)
        _apply_factored_aggregation(data, factored_disaggregations, report)

        replacements, factored_replacements, findings = _prepare_technosphere_replacements(
            data, resource.get("replace", []), step, policy, report, step_index
        )
        losses.extend(findings)
        if any(issue.severity == "error" for issue in report.issues):
            return report, losses
        _apply_replacements(data, replacements, "backward", report)
        _apply_factored_replacements(data, factored_replacements, "backward", report)
    return report, losses


def _apply_biosphere_step(
    data: list[dict],
    resource: dict,
    step: MigrationRouteStep,
    policy: MigrationPolicy,
    step_index: int,
    *,
    target_biosphere_identities=frozenset(),
    source_biosphere_references=None,
    target_biosphere_references=None,
) -> tuple[MigrationStepReport, list[Loss]]:
    report = _legacy_step_report(step)
    if CANONICAL_BIOSPHERE_MARKER in resource:
        resource = select_canonical_biosphere_rules(resource, step.source_version, copy_rules=False)
        report.issues.extend(unresolved_canonical_biosphere_issues(data, resource))
        if report.issues:
            return report, []
    if step.direction == "forward":
        _delete_biosphere_exchanges(data, resource.get("delete", []), report)
        if report.biosphere_deletions:
            report.issues.append(
                _legacy_issue(
                    severity=_severity(policy.on_deletion).value,
                    code="migration_biosphere_deletion",
                    message=(
                        f"Migration removed {report.biosphere_deletions} biosphere exchange(s) "
                        "that have no target replacement."
                    ),
                )
            )
            return report, [
                Loss(
                    code="migration.biosphere_deletion",
                    message="Matched biosphere exchanges were deleted by the migration resource.",
                    stage=StageKind.BACKGROUND_MIGRATION,
                    details={"axis": step.axis.value, "step_index": step_index, "count": report.biosphere_deletions},
                )
            ]
    prepared = dict(resource)
    if step.direction == "forward":
        prepared["delete"] = []
    replacements, factored_replacements, losses = _prepare_biosphere_replacements(
        data, resource.get("replace", []), step, policy, report, step_index
    )
    if any(issue.severity == "error" for issue in report.issues):
        return report, losses
    prepared["replace"] = replacements
    _apply_biosphere_rules(
        data,
        prepared,
        step.direction,
        report,
        target_biosphere_identities=target_biosphere_identities,
        source_biosphere_references=source_biosphere_references,
        target_biosphere_references=target_biosphere_references,
    )
    _apply_factored_biosphere_replacements(data, factored_replacements, step.direction, report)
    if CANONICAL_BIOSPHERE_MARKER not in resource and not resource.get("require_exact_links"):
        _apply_unambiguous_biosphere_compartment_fallback(data, target_biosphere_identities, report)
    return report, losses


def _prepare_technosphere_replacements(
    data: list[dict],
    rules: Sequence[dict],
    step: MigrationRouteStep,
    policy: MigrationPolicy,
    report: MigrationStepReport,
    step_index: int,
) -> tuple[list[dict], list[dict], list[Loss]]:
    match_side = "source" if step.direction == "forward" else "target"
    replacement_side = "target" if step.direction == "forward" else "source"
    safe_replacements = []
    factored_replacements = []
    losses: list[Loss] = []
    entity_index = _technosphere_entity_index(data)

    for rule in rules:
        matches = _matching_technosphere_entities(entity_index, rule[match_side])
        if _reviewed_correspondence_findings(rule, matches, step, policy, report, losses, step_index):
            continue
        if not matches:
            safe_replacements.append(rule)
            continue
        factor = _conversion_factor(rule, rule[replacement_side], reverse=step.direction == "backward")
        if factor is not None:
            factored_replacements.append(rule)
            continue
        if not _unit_changes(rule[match_side], rule[replacement_side]):
            safe_replacements.append(rule)
            continue
        _unsafe_unit_findings(matches, rule, step, policy, report, losses, step_index)
    return safe_replacements, factored_replacements, losses


def _prepare_technosphere_disaggregations(
    data: list[dict],
    rules: Sequence[dict],
    step: MigrationRouteStep,
    policy: MigrationPolicy,
    report: MigrationStepReport,
    step_index: int,
) -> tuple[list[dict], list[dict], list[Loss]]:
    safe_disaggregations = []
    factored_disaggregations = []
    losses: list[Loss] = []
    for rule in rules:
        matches = _matching_disaggregation_entities(data, rule, step.direction)
        targets = rule.get("targets", [])
        changed_targets = [target for target in targets if _unit_changes(rule["source"], target)]
        if not matches or not changed_targets:
            safe_disaggregations.append(rule)
            continue
        factors = [_conversion_factor(rule, target, reverse=step.direction == "backward") for target in changed_targets]
        if all(factor is not None for factor in factors):
            factored_disaggregations.append(rule)
            continue
        _unsafe_unit_findings(matches, rule, step, policy, report, losses, step_index)
    return safe_disaggregations, factored_disaggregations, losses


def _prepare_biosphere_replacements(
    data: list[dict],
    rules: Sequence[dict],
    step: MigrationRouteStep,
    policy: MigrationPolicy,
    report: MigrationStepReport,
    step_index: int,
) -> tuple[list[dict], list[dict], list[Loss]]:
    match_side = "source" if step.direction == "forward" else "target"
    replacement_side = "target" if step.direction == "forward" else "source"
    safe = []
    factored = []
    losses: list[Loss] = []
    entity_index = _biosphere_entity_index(data)
    for rule in rules:
        specification = _biosphere_match_specification(rule, match_side)
        matches = _matching_biosphere_entities(entity_index, specification)
        if _reviewed_correspondence_findings(rule, matches, step, policy, report, losses, step_index):
            continue
        if not matches or not _unit_changes(rule[match_side], rule[replacement_side]):
            safe.append(rule)
            continue
        factor = _conversion_factor(rule, rule[replacement_side], reverse=step.direction == "backward")
        if factor is not None:
            factored.append(rule)
            continue
        _remove_unrepresentable_biosphere_exchanges(
            data,
            rule,
            step,
            report,
            losses,
            step_index,
            specification,
            policy,
        )
    return safe, factored, losses


def _reviewed_correspondence_findings(rule, matches, step, policy, report, losses, step_index):
    """Record an authored correspondence and enforce its axis-specific losses."""

    axis = step.axis.value
    sign_review = rule.get("reference_flow_sign_review", {})
    if matches and sign_review.get("status") == "unresolved":
        for path in matches:
            report.issues.append(
                _legacy_issue(
                    "error",
                    "migration_reference_flow_sign_unresolved",
                    f"Rule {rule['id']}: {sign_review['reason']}",
                    path,
                )
            )
        return True
    information_loss = rule.get(f"{axis}_information_loss")
    match_side, replacement_side = ("source", "target") if step.direction == "forward" else ("target", "source")
    if matches and information_loss:
        action = policy.on_information_loss
        for path in matches:
            message = f"Reviewed {axis} rule {rule['id']}: {information_loss}"
            report.issues.append(
                _legacy_issue(_severity(action).value, f"migration_{axis}_information_loss", message, path)
            )
            losses.append(
                Loss(
                    code=f"migration.{axis}_information_loss",
                    message=message,
                    stage=StageKind.BACKGROUND_MIGRATION,
                    path=path,
                    details={
                        "rule_id": rule["id"],
                        "resource": step.resource_name,
                        "source": rule[match_side],
                        "target": rule[replacement_side],
                        "policy_action": action.value,
                        "step_index": step_index,
                    },
                )
            )
        if action is PolicyAction.ERROR:
            return True
    if matches and rule.get("report_correspondence"):
        for path in matches:
            report.issues.append(
                _legacy_issue(
                    "info",
                    f"migration_reviewed_{axis}_correspondence",
                    f"Apply reviewed {axis} rule {rule['id']} ({rule.get('mapping_method', 'authored_correspondence')}); see the pinned resource review for evidence and limitations.",
                    path,
                )
            )
    return False


def _remove_unrepresentable_biosphere_exchanges(
    data: list[dict],
    rule: dict,
    step: MigrationRouteStep,
    report: MigrationStepReport,
    losses: list[Loss],
    step_index: int,
    specification: Mapping,
    policy: MigrationPolicy,
) -> None:
    """Remove elementary flows whose migration changes units without a factor.

    A target inventory cannot retain an elementary flow with the wrong unit.
    Omissions require the information-loss policy's explicit acceptance.
    Strict execution returns an error and rolls back the complete migration.
    """

    source_unit, target_unit = _rule_units(rule, step.direction)
    for dataset_index, dataset in enumerate(data):
        retained = []
        for exchange_index, exchange in enumerate(dataset.get("exchanges", [])):
            if exchange.get("type") != "biosphere" or not _biosphere_matches(exchange, dict(specification)):
                retained.append(exchange)
                continue
            path = f"datasets[{dataset_index}].exchanges[{exchange_index}]"
            message = (
                f"Removed biosphere exchange at {path}: migration changes unit from "
                f"{source_unit!r} to {target_unit!r} without an explicit numeric conversion factor."
            )
            report.biosphere_deletions += 1
            report.issues.append(
                _legacy_issue(
                    severity=_severity(policy.on_information_loss).value,
                    code="migration_biosphere_exchange_removed_unsafe_unit",
                    message=message,
                    path=path,
                )
            )
            losses.append(
                Loss(
                    code="migration.biosphere_exchange_removed_unsafe_unit",
                    message=message,
                    stage=StageKind.BACKGROUND_MIGRATION,
                    path=path,
                    recoverable=True,
                    details={
                        "axis": step.axis.value,
                        "resource": step.resource_name,
                        "step_index": step_index,
                        "source_unit": source_unit,
                        "target_unit": target_unit,
                    },
                )
            )
        dataset["exchanges"] = retained


def _unsafe_unit_findings(
    paths: Sequence[str],
    rule: dict,
    step: MigrationRouteStep,
    policy: MigrationPolicy,
    report: MigrationStepReport,
    losses: list[Loss],
    step_index: int,
) -> None:
    action = policy.on_unit_change_without_factor
    source_unit, target_unit = _rule_units(rule, step.direction)
    for path in paths:
        message = (
            f"Migration rule at {path} changes unit from {source_unit!r} to {target_unit!r} "
            "without an explicit numeric conversion factor; the unsafe rule was not applied."
        )
        report.issues.append(
            _legacy_issue(
                severity=_severity(action).value,
                code="migration_unit_change_without_factor",
                message=message,
                path=path,
            )
        )
        losses.append(
            Loss(
                code="migration.rule_skipped_unsafe_unit_change",
                message=message,
                stage=StageKind.BACKGROUND_MIGRATION,
                path=path,
                recoverable=True,
                details={
                    "axis": step.axis.value,
                    "resource": step.resource_name,
                    "step_index": step_index,
                    "source_unit": source_unit,
                    "target_unit": target_unit,
                    "policy_action": action.value,
                },
            )
        )


def _technosphere_entity_index(data: list[dict]) -> dict[tuple[str, str, str], list[tuple[dict, str]]]:
    index: dict[tuple[str, str, str], list[tuple[dict, str]]] = {}
    for dataset_index, dataset in enumerate(data):
        key = _technosphere_identity(dataset)
        index.setdefault(key, []).append((dataset, f"datasets[{dataset_index}]"))
        for exchange_index, exchange in enumerate(dataset.get("exchanges", [])):
            if exchange.get("type") in _TECHNOSPHERE_TYPES:
                key = _technosphere_identity(exchange)
                index.setdefault(key, []).append((exchange, f"datasets[{dataset_index}].exchanges[{exchange_index}]"))
    return index


def _matching_technosphere_entities(
    index: Mapping[tuple[str, str, str], Sequence[tuple[dict, str]]],
    specification: dict,
) -> list[str]:
    key = (
        str(specification.get("name") or ""),
        str(specification.get("reference product") or ""),
        str(specification.get("location") or ""),
    )
    return [path for entity, path in index.get(key, ()) if _technosphere_matches(entity, specification)]


def _technosphere_identity(entity: Mapping) -> tuple[str, str, str]:
    return (
        str(entity.get("name") or ""),
        str(entity.get("reference product") or entity.get("product") or ""),
        str(entity.get("location") or ""),
    )


def _matching_disaggregation_entities(data: list[dict], rule: dict, direction: str) -> list[str]:
    matches = []
    specifications = [rule["source"]] if direction == "forward" else rule.get("targets", [])
    for dataset_index, dataset in enumerate(data):
        for exchange_index, exchange in enumerate(dataset.get("exchanges", [])):
            if exchange.get("type") != "technosphere":
                continue
            if any(_technosphere_matches(exchange, specification) for specification in specifications):
                matches.append(f"datasets[{dataset_index}].exchanges[{exchange_index}]")
    return matches


def _biosphere_entity_index(data: list[dict]) -> dict[str, list[tuple[dict, str]]]:
    index: dict[str, list[tuple[dict, str]]] = {"": []}
    for dataset_index, dataset in enumerate(data):
        for exchange_index, exchange in enumerate(dataset.get("exchanges", [])):
            if exchange.get("type") != "biosphere":
                continue
            record = (exchange, f"datasets[{dataset_index}].exchanges[{exchange_index}]")
            index[""].append(record)
            index.setdefault(str(exchange.get("name") or ""), []).append(record)
    return index


def _matching_biosphere_entities(
    index: Mapping[str, Sequence[tuple[dict, str]]],
    specification: dict,
) -> list[str]:
    candidates = index.get(str(specification.get("name") or ""), ())
    return [path for exchange, path in candidates if _biosphere_matches(exchange, specification)]


def _apply_factored_replacements(
    data: list[dict], rules: list[dict], direction: str, report: MigrationStepReport
) -> None:
    match_side = "source" if direction == "forward" else "target"
    replacement_side = "target" if direction == "forward" else "source"
    reverse = direction == "backward"
    for dataset in data:
        for entity, is_dataset in [(dataset, True), *[(exchange, False) for exchange in dataset.get("exchanges", [])]]:
            if not is_dataset and entity.get("type") not in _TECHNOSPHERE_TYPES:
                continue
            matches = [rule for rule in rules if _technosphere_matches(entity, rule[match_side])]
            if not matches:
                continue
            rule = matches[-1]
            factor = _conversion_factor(rule, rule[replacement_side], reverse=reverse)
            _apply_amount_factor(entity, factor)
            _apply_technosphere_target_with_unit(entity, rule[replacement_side])
            if is_dataset:
                report.dataset_replacements += 1
            else:
                report.technosphere_replacements += 1


def _apply_factored_disaggregation(data: list[dict], rules: list[dict], report: MigrationStepReport) -> None:
    for dataset in data:
        converted = []
        for exchange in dataset.get("exchanges", []):
            if exchange.get("type") != "technosphere":
                converted.append(exchange)
                continue
            matching = next((rule for rule in reversed(rules) if _technosphere_matches(exchange, rule["source"])), None)
            if matching is None:
                converted.append(exchange)
                continue
            try:
                float(exchange["amount"])
                allocations = [float(target.get("allocation", 1.0)) for target in matching["targets"]]
            except (KeyError, TypeError, ValueError):
                converted.append(exchange)
                report.issues.append(
                    _legacy_issue(
                        "error", "migration_disaggregation_invalid", "Invalid factored disaggregation amount."
                    )
                )
                continue
            children = []
            try:
                for target, allocation in zip(matching["targets"], allocations, strict=True):
                    migrated = deepcopy(exchange)
                    factor = _conversion_factor(matching, target, reverse=False) or 1.0
                    scale_exchange(migrated, allocation * factor)
                    _apply_technosphere_target_with_unit(migrated, target)
                    children.append(migrated)
            except (TypeError, ValueError, OverflowError) as exc:
                report.issues.append(
                    _legacy_issue(
                        "error",
                        "migration_disaggregation_scaling_invalid",
                        f"Could not scale factored disaggregation uncertainty/formula: {exc}.",
                    )
                )
                converted.append(exchange)
                continue
            converted.extend(children)
            report.technosphere_disaggregations += 1
        dataset["exchanges"] = converted


def _apply_factored_aggregation(data: list[dict], rules: list[dict], report: MigrationStepReport) -> None:
    for dataset in data:
        exchanges = dataset.get("exchanges", [])
        consumed: set[int] = set()
        replacements: dict[int, dict] = {}
        for rule in rules:
            matching = [
                index
                for index, exchange in enumerate(exchanges)
                if index not in consumed
                and exchange.get("type") == "technosphere"
                and any(_technosphere_matches(exchange, target) for target in rule.get("targets", []))
            ]
            if not matching:
                continue
            amount = 0.0
            valid = True
            for index in matching:
                exchange = exchanges[index]
                target = next(target for target in rule["targets"] if _technosphere_matches(exchange, target))
                factor = _conversion_factor(rule, target, reverse=False) or 1.0
                try:
                    amount += float(exchange["amount"]) / factor
                except (KeyError, TypeError, ValueError, ZeroDivisionError):
                    valid = False
                    break
            if not valid:
                report.issues.append(
                    _legacy_issue("error", "migration_aggregation_invalid", "Invalid factored aggregation amount.")
                )
                continue
            migrated = deepcopy(exchanges[matching[0]])
            migrated["amount"] = amount
            _apply_technosphere_target_with_unit(migrated, rule["source"])
            replacements[matching[0]] = migrated
            consumed.update(matching)
            report.technosphere_aggregations += 1
            report.issues.append(
                _legacy_issue(
                    "warning",
                    "migration_reverse_aggregation_lossy",
                    "Reverse migration aggregated exchanges whose individual metadata cannot be reconstructed exactly.",
                )
            )
        dataset["exchanges"] = [
            replacements[index] if index in replacements else exchange
            for index, exchange in enumerate(exchanges)
            if index not in consumed or index in replacements
        ]


def _apply_factored_biosphere_replacements(
    data: list[dict], rules: list[dict], direction: str, report: MigrationStepReport
) -> None:
    match_side = "source" if direction == "forward" else "target"
    replacement_side = "target" if direction == "forward" else "source"
    reverse = direction == "backward"
    for dataset in data:
        for exchange in dataset.get("exchanges", []):
            if exchange.get("type") != "biosphere":
                continue
            matches = [
                rule
                for rule in rules
                if _biosphere_matches(
                    exchange,
                    _biosphere_match_specification(rule, match_side),
                )
            ]
            if not matches:
                continue
            rule = matches[0]
            factor = _conversion_factor(rule, rule[replacement_side], reverse=reverse)
            _apply_amount_factor(exchange, factor)
            _apply_biosphere_target_with_unit(exchange, rule[replacement_side])
            report.biosphere_replacements += 1


def _apply_technosphere_target_with_unit(entity: dict, target: dict) -> None:
    for field, value in target.items():
        if field in {"allocation", "comment", *_FACTOR_KEYS}:
            continue
        entity[field] = deepcopy(value)
    if "reference product" in target:
        entity["product"] = target["reference product"]
    if "unit" in target:
        entity["unit"] = _canonical_unit(target["unit"])
    entity.pop("input", None)


def _apply_biosphere_target_with_unit(exchange: dict, target: dict) -> None:
    for field, value in target.items():
        if field in {"allocation", "comment", *_FACTOR_KEYS}:
            continue
        exchange[field] = _canonical_unit(value) if field == "unit" else deepcopy(value)
    exchange.pop("input", None)


def _apply_unambiguous_biosphere_compartment_fallback(
    data: list[dict],
    target_identities: frozenset[tuple[str, tuple[str, ...], str]],
    report: MigrationStepReport,
) -> None:
    """Resolve a lone parent/child compartment difference against the target.

    Some ecoinvent biosphere releases add or remove a generic parent flow while
    retaining one matching sub-compartment. A UUID is not a stable identity
    across these releases. When the name and unit are identical and precisely
    one target flow extends or shortens the compartment path, using that target
    is safer than leaving an otherwise valid export unlinked.
    """
    if not target_identities:
        return
    candidates_by_name_unit: dict[tuple[str, str], list[tuple[str, tuple[str, ...], str]]] = {}
    for identity in target_identities:
        candidates_by_name_unit.setdefault((identity[0], identity[2]), []).append(identity)

    for dataset_index, dataset in enumerate(data):
        for exchange_index, exchange in enumerate(dataset.get("exchanges", ())):
            if exchange.get("type") != "biosphere":
                continue
            name = str(exchange.get("name") or "")
            unit = str(exchange.get("unit") or "")
            categories = tuple(str(value) for value in exchange.get("categories") or ())
            identity = (name, categories, unit)
            if identity in target_identities:
                continue
            candidates = [
                candidate
                for candidate in candidates_by_name_unit.get((name, unit), ())
                if _biosphere_compartments_are_related(categories, candidate[1])
            ]
            if len(candidates) != 1:
                continue
            target = candidates[0]
            exchange["categories"] = list(target[1])
            exchange.pop("uuid", None)
            report.biosphere_replacements += 1
            report.issues.append(
                _legacy_issue(
                    "warning",
                    "migration_biosphere_parent_compartment_fallback",
                    "Mapped biosphere exchange to the only target flow with the same "
                    "name and unit in a parent or child compartment.",
                    path=f"datasets[{dataset_index}].exchanges[{exchange_index}]",
                )
            )


def _biosphere_compartments_are_related(source: tuple[str, ...], target: tuple[str, ...]) -> bool:
    """Return whether two category paths differ only by parent/child depth."""
    return source == target[: len(source)] or target == source[: len(target)]


def _apply_amount_factor(entity: dict, factor: float | None) -> None:
    if factor is not None and "amount" in entity:
        scale_exchange(entity, factor)


def _conversion_factor(rule: Mapping, target: Mapping, *, reverse: bool) -> float | None:
    raw: Any = None
    nested = tuple(candidate for key in ("target", "source") if isinstance((candidate := rule.get(key)), Mapping))
    for container in (target, rule, *nested):
        for key in _FACTOR_KEYS:
            if key in container:
                raw = container[key]
                break
        if raw is not None:
            break
    if isinstance(raw, bool) or not isinstance(raw, (int, float)):
        return None
    factor = float(raw)
    if not math.isfinite(factor) or factor == 0:
        return None
    return 1.0 / factor if reverse else factor


def _unit_changes(source: Mapping, target: Mapping) -> bool:
    source_unit = source.get("unit")
    target_unit = target.get("unit")
    return bool(source_unit and target_unit and _canonical_unit(source_unit) != _canonical_unit(target_unit))


def _rule_units(rule: Mapping, direction: str) -> tuple[str, str]:
    if "target" in rule:
        source = rule["source"] if direction == "forward" else rule["target"]
        target = rule["target"] if direction == "forward" else rule["source"]
        return str(source.get("unit") or ""), str(target.get("unit") or "")
    targets = rule.get("targets", [])
    if direction == "forward":
        return str(rule["source"].get("unit") or ""), ", ".join(
            sorted({str(target.get("unit") or "") for target in targets})
        )
    return ", ".join(sorted({str(target.get("unit") or "") for target in targets})), str(
        rule["source"].get("unit") or ""
    )


def _legacy_step_report(step: MigrationRouteStep) -> MigrationStepReport:
    return MigrationStepReport(
        source_version=step.source_version,
        target_version=step.target_version,
        direction=step.direction,
        resource_name=step.resource_name,
    )


def _legacy_issue(severity: str, code: str, message: str, path: str = ""):
    from brightpath.models import Issue as LegacyIssue

    return LegacyIssue(severity=severity, code=code, message=message, path=path)


def _translate_legacy_issues(
    report: MigrationStepReport,
    policy: MigrationPolicy,
    axis: MigrationAxis,
    step_index: int,
) -> list[Issue]:
    translated = []
    for legacy in report.issues:
        action = _action_for_legacy_issue(legacy.code, policy)
        severity = _severity(action) if action is not None else Severity(legacy.severity)
        translated.append(
            Issue(
                severity=severity,
                code=_canonical_legacy_code(legacy.code),
                message=legacy.message,
                stage=StageKind.BACKGROUND_MIGRATION,
                path=legacy.path,
                details={"axis": axis.value, "step_index": step_index, "resource": report.resource_name},
                suggested_fix=legacy.suggested_fix,
            )
        )
    return translated


def _action_for_legacy_issue(code: str, policy: MigrationPolicy) -> PolicyAction | None:
    # Invalid arithmetic is an error, including when "disaggregation" also
    # matches the general information-loss policy below.
    if code.endswith("_scaling_invalid"):
        return None
    if "_information_loss" in code:
        return policy.on_information_loss
    if "unit_change" in code:
        return policy.on_unit_change_without_factor
    if "ambiguous" in code:
        return policy.on_ambiguous_rule
    if "deletion" in code:
        return policy.on_deletion
    if "aggregation" in code or "allocation_not_unity" in code:
        return policy.on_information_loss
    return None


def _canonical_legacy_code(code: str) -> str:
    return code if code.startswith("migration.") else code.replace("migration_", "migration.", 1)


def _runtime_losses(report: MigrationStepReport, axis: MigrationAxis, step_index: int) -> list[Loss]:
    losses = []
    if report.technosphere_aggregations:
        losses.append(
            Loss(
                code="migration.reverse_aggregation",
                message="Reverse aggregation cannot reconstruct individual exchange metadata exactly.",
                stage=StageKind.BACKGROUND_MIGRATION,
                details={
                    "axis": axis.value,
                    "step_index": step_index,
                    "count": report.technosphere_aggregations,
                },
            )
        )
    if report.biosphere_deletions:
        losses.append(
            Loss(
                code="migration.biosphere_deletion",
                message="Matched biosphere exchanges were deleted by the migration resource.",
                stage=StageKind.BACKGROUND_MIGRATION,
                details={"axis": axis.value, "step_index": step_index, "count": report.biosphere_deletions},
            )
        )
    return losses


def _step_counts(report: MigrationStepReport) -> dict[str, int]:
    return {
        "dataset_replacements": report.dataset_replacements,
        "technosphere_replacements": report.technosphere_replacements,
        "technosphere_disaggregations": report.technosphere_disaggregations,
        "technosphere_aggregations": report.technosphere_aggregations,
        "technosphere_deletions": report.technosphere_deletions,
        "biosphere_replacements": report.biosphere_replacements,
        "biosphere_deletions": report.biosphere_deletions,
    }


def _step_metrics(step: MigrationRouteStep, counts: dict[str, int]) -> dict[str, Any]:
    return {
        "axis": step.axis.value,
        "source_version": step.source_version,
        "target_version": step.target_version,
        "direction": step.direction,
        "resource": step.resource_name,
        "counts": counts,
    }


def _step_change(step: MigrationRouteStep, counts: dict[str, int], step_index: int) -> Change:
    transformed = sum(counts.values())
    return Change(
        code=f"migration.{step.axis.value}_step_applied",
        message=(
            f"Applied {step.axis.value} migration resource {step.resource_name!r} from "
            f"{step.source_version} to {step.target_version}; transformed {transformed} inventory item(s)."
        ),
        stage=StageKind.BACKGROUND_MIGRATION,
        path=f"background.{step.axis.value}.steps[{step_index}]",
        before=step.source_version,
        after=step.target_version,
        details={"direction": step.direction, "resource": step.resource_name, "counts": counts},
    )


def _migration_stage(
    issues: Sequence[Issue],
    changes: Sequence[Change],
    losses: Sequence[Loss],
    steps: Sequence[dict[str, Any]],
    *,
    rolled_back: bool,
) -> StageReport:
    return StageReport(
        stage=StageKind.BACKGROUND_MIGRATION,
        label="background migration application",
        issues=tuple(issues),
        changes=tuple(changes),
        losses=tuple(losses),
        metrics={"steps": list(steps), "rolled_back": rolled_back},
    )


def _rolled_back_stage(report: StageReport, reason: str) -> StageReport:
    metrics = _thaw(report.metrics)
    metrics["rolled_back"] = True
    metrics["rollback_reason"] = reason
    return StageReport(
        stage=report.stage,
        label=report.label,
        issues=report.issues,
        changes=(),
        losses=report.losses,
        metrics=metrics,
    )


def _replace_issue_severity(issue: Issue, action: PolicyAction) -> Issue:
    return Issue(
        severity=_severity(action),
        code=issue.code,
        message=issue.message,
        stage=issue.stage,
        path=issue.path,
        details=issue.details,
        suggested_fix=issue.suggested_fix,
    )


def _severity(action: PolicyAction) -> Severity:
    return {
        PolicyAction.ERROR: Severity.ERROR,
        PolicyAction.WARN: Severity.WARNING,
        PolicyAction.ALLOW: Severity.INFO,
    }[action]


def _result(
    value: InventoryDocument,
    source: BackgroundContext,
    target: BackgroundContext,
    policy: MigrationPolicy,
    stages: Sequence[StageReport],
    *,
    committed: bool,
    supplier_files: Iterable[Path] = (),
) -> OperationResult[InventoryDocument]:
    if not committed:
        stages = tuple(
            (
                _rolled_back_stage(stage, "transaction rolled back")
                if stage.stage == StageKind.BACKGROUND_MIGRATION and stage.changes
                else stage
            )
            for stage in stages
        )
    return OperationResult(
        value=value,
        report=OperationReport(
            operation=OperationKind.MIGRATE,
            stages=tuple(stages),
            metadata={
                "source": _context_details(source),
                "target": _context_details(target),
                "policy": policy.to_dict(),
                "committed": committed,
                **(
                    {"local_supplier_files": tuple(dict.fromkeys(str(path) for path in supplier_files))}
                    if supplier_files
                    else {}
                ),
            },
        ),
    )


def _context_details(context: BackgroundContext) -> dict[str, dict[str, str]]:
    return {
        "technosphere": {
            "family": context.technosphere.family,
            "version": context.technosphere.version,
            "system_model": context.technosphere.system_model,
        },
        "biosphere": {"family": context.biosphere.family, "version": context.biosphere.version},
    }


def _thaw(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {key: _thaw(item) for key, item in value.items()}
    if isinstance(value, tuple):
        return [_thaw(item) for item in value]
    return value
