"""Command-line interface for explicit BrightPath inventory operations."""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter
from contextlib import redirect_stdout
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterable, Sequence

from brightpath.adapters import ArtifactKind, default_adapter_registry
from brightpath.background.catalogs import (
    CatalogIntegrityError,
    CatalogNotFoundError,
    CatalogProvider,
    catalog_provider_from_environment,
)
from brightpath.background.downgrade_candidates import forced_downgrade_contexts
from brightpath.background.execution import execute_background_migration
from brightpath.background.local_suppliers import attach_local_suppliers
from brightpath.capabilities import capability_snapshot
from brightpath.core.audit import ArtifactDigest, digest_artifact, write_report_sidecar
from brightpath.core.context import (
    BackgroundContext,
    BiosphereProfile,
    ContextHint,
    FormatProfile,
    TechnosphereProfile,
)
from brightpath.core.downgrade import DowngradeOverrides
from brightpath.core.pipeline import InventoryPipeline
from brightpath.core.policies import ConversionPolicy, MigrationPolicy, PolicyAction
from brightpath.core.reports import (
    Issue,
    OperationKind,
    OperationReport,
    Severity,
    StageKind,
    StageReport,
)
from brightpath.formats.ecospold1_metadata import EcoSpold1ExportProfile
from brightpath.formats.ecospold2_metadata import EcoSpold2ExportProfile, EcoSpold2ReferenceCatalog
from brightpath.formats.ilcd_metadata import ILCDExportProfile
from brightpath.formats.ilcd_references import ILCDReferenceCatalog
from brightpath.formats.simapro_csv import render_simapro_rows
from brightpath.formats.simapro_stock import SimaProStockCatalog, validate_simapro_stock_rows

EXIT_SUCCESS = 0
EXIT_USAGE = 2
EXIT_READ = 3
EXIT_VALIDATION = 4
EXIT_MIGRATION = 5
EXIT_CONVERSION = 6


class _UsageError(ValueError):
    """Invalid combination of otherwise syntactically valid CLI options."""


def build_parser() -> argparse.ArgumentParser:
    """Build the BrightPath argument parser."""

    parser = argparse.ArgumentParser(
        prog="brightpath",
        description="Inspect, validate, migrate, and convert foreground LCA inventories.",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)

    formats = subparsers.add_parser("formats", help="List supported formats, migrations, and catalogs.")
    _add_common_options(formats)

    inspect = subparsers.add_parser("inspect", help="Read an inventory and show its resolved context.")
    inspect.add_argument("source", type=Path)
    _add_source_context_options(inspect)
    _add_common_options(inspect)

    validate = subparsers.add_parser("validate", help="Validate inventory structure and background links.")
    validate.add_argument("source", type=Path)
    _add_source_context_options(validate)
    _add_common_options(validate)

    convert = subparsers.add_parser("convert-format", help="Convert an inventory to an explicit software format.")
    convert.add_argument("source", type=Path)
    convert.add_argument("destination", type=Path)
    convert.add_argument("--target-format", required=True, help="Registered target format identifier.")
    convert.add_argument(
        "--simapro-version",
        help="Optional target SimaPro version; enables substance-list validation independently of the background database.",
    )
    convert.add_argument(
        "--simapro-substance-list",
        type=Path,
        help="GLAD substance-list workbook containing the exact requested SimaPro Professional version.",
    )
    convert.add_argument(
        "--ecospold1-metadata",
        type=Path,
        help="Structured YAML or JSON metadata profile used when exporting ecoSpold1.",
    )
    convert.add_argument(
        "--ecospold2-metadata",
        type=Path,
        help="Structured YAML or JSON metadata profile used when exporting ecoSpold2.",
    )
    convert.add_argument(
        "--ecospold2-references",
        type=Path,
        help="UUID reference catalog for external ecoSpold2 technosphere and elementary flows.",
    )
    convert.add_argument(
        "--ecospold2-package-mode",
        choices=("single", "zip", "directory"),
        help="ecoSpold2 output shape; inferred from the destination when omitted.",
    )
    convert.add_argument("--dry-run", action="store_true", help="Run conversion preflight without writing.")
    convert.add_argument("--ilcd-metadata", type=Path, help="Structured ILCD process metadata defaults and overrides.")
    convert.add_argument(
        "--ilcd-references", type=Path, help="Exact ILCD reference mapping and supporting XML resources."
    )
    convert.add_argument(
        "--ilcd-dialect", choices=("core", "openlca"), help="ILCD dialect; openlca preserves selected suppliers."
    )
    convert.add_argument("--ilcd-package-mode", choices=("zip", "directory"), help="ILCD output package shape.")
    _add_source_context_options(convert)
    _add_common_options(convert)

    migrate = subparsers.add_parser(
        "migrate-background",
        help="Migrate background links while preserving the software format.",
    )
    migrate.add_argument("source", type=Path)
    migrate.add_argument("destination", type=Path)
    migrate.add_argument("--target-technosphere-family", required=True)
    migrate.add_argument("--target-technosphere-version", required=True)
    migrate.add_argument("--target-technosphere-system-model", required=True)
    migrate.add_argument("--target-biosphere-family", required=True)
    migrate.add_argument("--target-biosphere-version", required=True)
    migrate.add_argument(
        "--simapro-version", help="Receiving SimaPro version when the preserved output is SimaPro CSV."
    )
    migrate.add_argument(
        "--simapro-substance-list", type=Path, help="Substance-list workbook for that exact SimaPro version."
    )
    migrate.add_argument("--dry-run", action="store_true", help="Run migration in memory without writing.")
    migrate.add_argument(
        "--allow-heuristic-mapping",
        action="store_true",
        help="Accept heuristic background compatibility with warnings while retaining other policy checks.",
    )
    migrate.add_argument(
        "--force-ecoinvent-downgrade",
        action="store_true",
        help="Force an older ecoinvent release within the same system model. Report approximations and omissions.",
    )
    migrate.add_argument(
        "--downgrade-overrides",
        type=Path,
        action="append",
        help="Apply reviewed JSON replacements for one exact adjacent step. Repeat for multiple files or steps.",
    )
    migrate.add_argument(
        "--require-complete-downgrade",
        action="store_true",
        help="Fail the forced downgrade if any external exchange would be omitted.",
    )
    migrate.add_argument(
        "--local-suppliers",
        type=Path,
        help="Carry reachable suppliers with no downgrade match from local linked EcoSpold2 files.",
    )
    migrate.add_argument(
        "--local-supplier-snapshot",
        action="store_true",
        help="Use fixed archived amounts for local suppliers, without formulas or unresolved zero rows.",
    )
    migrate.add_argument(
        "--retain-source-biosphere-in",
        metavar="DATABASE",
        help="Keep verified unmatched elementary flows linked to a separate, existing Brightway source biosphere database.",
    )
    migrate.add_argument(
        "--retain-source-biosphere-at",
        nargs=2,
        metavar=("VERSION", "DATABASE"),
        action="append",
        help="Keep unmatched flows from that exact source biosphere in the named database. Repeat per step.",
    )
    _add_source_context_options(migrate)
    _add_common_options(migrate)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    """Run the BrightPath CLI and return a stable process exit code."""

    parser = build_parser()
    try:
        arguments = parser.parse_args(argv)
    except SystemExit as error:
        return int(error.code or 0)

    try:
        if arguments.command == "formats":
            return _run_formats(arguments)
        if arguments.command == "inspect":
            return _run_inspect(arguments)
        if arguments.command == "validate":
            return _run_validate(arguments)
        if arguments.command == "convert-format":
            return _run_convert(arguments)
        if arguments.command == "migrate-background":
            return _run_migrate(arguments)
    except _UsageError as error:
        _emit_runtime_error(arguments, str(error), EXIT_USAGE)
        return EXIT_USAGE
    except Exception as error:  # pragma: no cover - defensive application boundary
        _emit_runtime_error(arguments, str(error) or type(error).__name__, EXIT_CONVERSION)
        return EXIT_CONVERSION
    raise AssertionError(f"Unhandled command: {arguments.command}")


def _add_common_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--json", action="store_true", dest="json_output", help="Write machine-readable JSON.")
    parser.add_argument("--report", type=Path, help="Write an atomic JSON audit sidecar.")
    parser.add_argument(
        "--policy",
        choices=("strict", "permissive"),
        default="strict",
        help="Policy for unsafe conversion or migration conditions.",
    )


def _add_source_context_options(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--source-ilcd-dialect",
        choices=("core", "openlca"),
        help="Explicit ILCD uncertainty convention for source XML.",
    )
    parser.add_argument(
        "--source-ilcd-references", type=Path, help="Exact ILCD identities and reference XML used for import."
    )
    parser.add_argument(
        "--source-ilcd-reference-directory", type=Path, help="Local ILCD dependencies for standalone process XML."
    )
    parser.add_argument("--source-format", help="Explicit registered source format identifier.")
    parser.add_argument("--source-technosphere-family")
    parser.add_argument("--source-technosphere-version")
    parser.add_argument("--source-technosphere-system-model")
    parser.add_argument("--source-biosphere-family")
    parser.add_argument("--source-biosphere-version")


def _run_formats(arguments: argparse.Namespace) -> int:
    snapshot = capability_snapshot()
    report = OperationReport(
        OperationKind.ANALYZE,
        stages=(
            StageReport(
                StageKind.FORMAT_DETECTION,
                label="capability discovery",
                metrics={
                    "formats": len(snapshot["formats"]),
                    "migrations": len(snapshot["migrations"]),
                    "technosphere_catalogs": len(snapshot["catalogs"]["technosphere"]),
                    "biosphere_catalogs": len(snapshot["catalogs"]["biosphere"]),
                },
            ),
        ),
        metadata={"command": "formats"},
    )
    payload = {"command": "formats", "success": True, "capabilities": snapshot, "report": report.to_dict()}
    return _finish(arguments, payload, report, EXIT_SUCCESS, human_renderer=lambda: _render_capabilities(snapshot))


def _run_inspect(arguments: argparse.Namespace) -> int:
    hint = _source_hint(arguments)
    pipeline, _provider = _application_services()
    read_result = _read_source(pipeline, arguments, hint)
    reports = (("read", read_result.report),)
    report = _combine_reports(OperationKind.READ, reports, arguments)
    document = read_result.value
    payload = _operation_payload("inspect", reports, _document_summary(document) if document is not None else None)
    exit_code = EXIT_SUCCESS if document is not None and read_result.succeeded else EXIT_READ
    return _finish(arguments, payload, report, exit_code, artifact_paths=(("source", arguments.source),))


def _run_validate(arguments: argparse.Namespace) -> int:
    hint = _source_hint(arguments)
    pipeline, _provider = _application_services()
    read_result = _read_source(pipeline, arguments, hint)
    if read_result.value is None or not read_result.succeeded:
        reports = (("read", read_result.report),)
        report = _combine_reports(OperationKind.VALIDATE, reports, arguments)
        payload = _operation_payload("validate", reports, None)
        return _finish(arguments, payload, report, EXIT_READ, artifact_paths=(("source", arguments.source),))

    validation_result = pipeline.validate(read_result.value)
    reports = (("read", read_result.report), ("validation", validation_result.report))
    report = _combine_reports(OperationKind.VALIDATE, reports, arguments)
    payload = _operation_payload("validate", reports, _document_summary(validation_result.value))
    exit_code = EXIT_VALIDATION if validation_result.error else EXIT_SUCCESS
    return _finish(arguments, payload, report, exit_code, artifact_paths=(("source", arguments.source),))


def _run_convert(arguments: argparse.Namespace) -> int:
    hint = _source_hint(arguments)
    conversion_policy = _conversion_policy(arguments.policy)
    adapter_options = _conversion_adapter_options(arguments)
    stock_catalog = _simapro_stock_configuration(arguments)
    pipeline, _provider = _application_services()
    read_result = _read_source(pipeline, arguments, hint)
    if read_result.value is None or not read_result.succeeded:
        reports = (("read", read_result.report),)
        report = _combine_reports(OperationKind.CONVERT, reports, arguments)
        payload = _operation_payload("convert-format", reports, None, dry_run=arguments.dry_run)
        return _finish(arguments, payload, report, EXIT_READ, artifact_paths=(("source", arguments.source),))

    conversion_result = pipeline.convert(
        read_result.value,
        arguments.target_format,
        policy=conversion_policy,
        adapter_options=adapter_options,
    )
    reports: tuple[tuple[str, OperationReport], ...] = (
        ("read", read_result.report),
        ("conversion", conversion_result.report),
    )
    if conversion_result.value is None or not conversion_result.succeeded:
        report = _combine_reports(OperationKind.CONVERT, reports, arguments)
        payload = _operation_payload("convert-format", reports, None, dry_run=arguments.dry_run)
        return _finish(arguments, payload, report, EXIT_CONVERSION, artifact_paths=(("source", arguments.source),))

    if stock_catalog is not None:
        stock_report = _simapro_stock_report(conversion_result.value, stock_catalog, _provider)
        reports += (("simapro_substances", OperationReport(OperationKind.VALIDATE, stages=(stock_report,))),)
        if stock_report.has_errors:
            report = _combine_reports(OperationKind.CONVERT, reports, arguments)
            payload = _operation_payload("convert-format", reports, None, dry_run=arguments.dry_run)
            return _finish(arguments, payload, report, EXIT_CONVERSION, artifact_paths=(("source", arguments.source),))

    if arguments.dry_run:
        report = _combine_reports(OperationKind.CONVERT, reports, arguments)
        payload = _operation_payload(
            "convert-format",
            reports,
            _document_summary(conversion_result.value),
            dry_run=True,
        )
        return _finish(arguments, payload, report, EXIT_SUCCESS, artifact_paths=(("source", arguments.source),))

    write_result = pipeline.write(
        conversion_result.value,
        arguments.destination,
        target_format=arguments.target_format,
        policy=conversion_policy,
        adapter_options=adapter_options,
        adapter_kwargs=(
            {"stock_catalog": stock_catalog, "stock_version": stock_catalog.stock_version}
            if stock_catalog is not None
            else None
        ),
    )
    reports += (("write", write_result.report),)
    report = _combine_reports(OperationKind.CONVERT, reports, arguments)
    payload = _operation_payload(
        "convert-format",
        reports,
        _document_summary(conversion_result.value),
        output=str(write_result.value) if write_result.value is not None else None,
        dry_run=False,
    )
    exit_code = EXIT_SUCCESS if write_result.value is not None and write_result.succeeded else EXIT_CONVERSION
    output_artifact = Path(write_result.value) if write_result.value is not None else arguments.destination
    artifacts = (("source", arguments.source), ("output", output_artifact))
    return _finish(arguments, payload, report, exit_code, artifact_paths=artifacts)


def _simapro_stock_configuration(
    arguments: argparse.Namespace, *, target_format: str | None = None
) -> SimaProStockCatalog | None:
    """Enable stock validation only when a receiving software version is supplied."""

    version = getattr(arguments, "simapro_version", None)
    path = getattr(arguments, "simapro_substance_list", None)
    target = str(target_format or arguments.target_format).strip().lower().replace("-", "_")
    if target != "simapro_csv":
        if version is not None or path is not None:
            raise _UsageError("SimaPro substance-list options can only be used with --target-format simapro_csv.")
        return None
    if version is None:
        return None
    if path is None:
        raise _UsageError(
            "--simapro-version enables substance-list validation. Supply --simapro-substance-list "
            "with a reference containing that exact version."
        )
    try:
        return SimaProStockCatalog.load_glad_xlsx(path, stock_version=version)
    except (OSError, TypeError, ValueError) as error:
        raise _UsageError(f"Cannot load the requested SimaPro {version} substance list: {error}") from error


def _simapro_stock_report(document, stock_catalog, provider) -> StageReport:
    """Inspect final wire cells without changing the inventory or its background."""

    rendered = render_simapro_rows(document, catalog_provider=provider)
    if rendered.has_errors:
        return StageReport(
            StageKind.FORMAT_VALIDATION,
            label="SimaPro stock membership",
            issues=(
                Issue(
                    Severity.ERROR,
                    "simapro_stock_render_failed",
                    "Substance-list validation requires a successfully rendered SimaPro export.",
                    StageKind.FORMAT_VALIDATION,
                ),
            ),
            metrics={"stock_membership_validated": False, "stock_version": stock_catalog.stock_version},
        )
    return validate_simapro_stock_rows(
        rendered.rows, stock_catalog=stock_catalog, stock_version=stock_catalog.stock_version
    )


def _run_migrate(arguments: argparse.Namespace) -> int:
    hint = _source_hint(arguments)
    target = _target_background(arguments)
    migration_policy = _migration_policy(
        arguments.policy,
        allow_heuristic_mapping=arguments.allow_heuristic_mapping,
        force_ecoinvent_downgrade=arguments.force_ecoinvent_downgrade,
    )
    if arguments.local_suppliers is not None and not migration_policy.force_ecoinvent_downgrade:
        raise _UsageError("--local-suppliers requires --force-ecoinvent-downgrade.")
    if arguments.local_supplier_snapshot and arguments.local_suppliers is None:
        raise _UsageError("--local-supplier-snapshot requires --local-suppliers.")
    override_paths = tuple(path.expanduser().resolve() for path in (arguments.downgrade_overrides or ()))
    if (
        override_paths
        or arguments.require_complete_downgrade
        or arguments.retain_source_biosphere_in is not None
        or arguments.retain_source_biosphere_at
    ):
        try:
            bundles = []
            for path in override_paths:
                data = json.loads(path.read_text(encoding="utf-8"))
                if not isinstance(data, dict):
                    raise ValueError("A downgrade override file must contain a JSON object.")
                bundles.append(DowngradeOverrides(**data))
            migration_policy = replace(
                migration_policy,
                downgrade_overrides=tuple(bundles),
                require_complete_downgrade=arguments.require_complete_downgrade,
                retain_source_biosphere_in=arguments.retain_source_biosphere_in,
                retain_source_biosphere_at=arguments.retain_source_biosphere_at or (),
            )
        except (OSError, TypeError, ValueError) as error:
            raise _UsageError(str(error)) from error
    if migration_policy.force_ecoinvent_downgrade and arguments.report is None and not arguments.dry_run:
        arguments.report = arguments.destination.with_name(f"{arguments.destination.name}.downgrade-report.json")
    for output in (arguments.destination if not arguments.dry_run else None, arguments.report):
        if output is not None and output.expanduser().resolve() in override_paths:
            raise _UsageError("The output and report must not overwrite a downgrade override file.")
    input_artifacts = (("source", arguments.source), *(("downgrade_overrides", path) for path in override_paths))
    pipeline, provider = _application_services()
    read_result = _read_source(pipeline, arguments, hint)
    if read_result.value is None or not read_result.succeeded:
        reports = (("read", read_result.report),)
        report = _combine_reports(OperationKind.MIGRATE, reports, arguments)
        payload = _operation_payload("migrate-background", reports, None, dry_run=arguments.dry_run)
        return _finish(arguments, payload, report, EXIT_READ, artifact_paths=input_artifacts)

    document = read_result.value
    reports: tuple[tuple[str, OperationReport], ...] = (("read", read_result.report),)
    if arguments.local_suppliers is not None:
        try:
            route = forced_downgrade_contexts(document.context.background, target)
            if len(route) < 2:
                raise ValueError("Local suppliers require an older technosphere target.")
            document, local_files = attach_local_suppliers(
                document,
                arguments.local_suppliers,
                route[1],
                provider,
                snapshot=arguments.local_supplier_snapshot,
                overrides=migration_policy.overrides_for_downgrade_step(route[0], route[1]),
            )
        except (OSError, ValueError, CatalogIntegrityError, CatalogNotFoundError) as error:
            stage = StageReport(
                StageKind.RECONCILE,
                label="local ecoinvent suppliers",
                issues=(Issue(Severity.ERROR, "migration.local_supplier_invalid", str(error), StageKind.RECONCILE),),
            )
            reports += (("local_suppliers", OperationReport(OperationKind.MIGRATE, stages=(stage,))),)
            report = _combine_reports(OperationKind.MIGRATE, reports, arguments)
            payload = _operation_payload("migrate-background", reports, None, dry_run=arguments.dry_run)
            return _finish(arguments, payload, report, EXIT_MIGRATION, artifact_paths=input_artifacts)
        for output in (arguments.destination if not arguments.dry_run else None, arguments.report):
            if output is not None and output.expanduser().resolve() in local_files:
                raise _UsageError("The output and report must not overwrite a local supplier file.")
        input_artifacts += tuple(("local_supplier", path) for path in local_files)
        ignored, snapshot_counts = 0, Counter()
        for row in document.data[-len(local_files) :] if local_files else ():
            metadata = row["ecospold2"]
            ignored += metadata.get("ignored_zero_placeholders", 0)
            snapshot_counts.update(metadata.get("fixed_amount_snapshot", {}))
        findings = ()
        metrics = {
            "suppliers_carried_forward_as_foreground": len(local_files),
            "zero_placeholders_excluded": ignored,
        }
        if snapshot_counts:
            metrics["fixed_amount_snapshot"] = dict(snapshot_counts)
            findings = (
                Issue(
                    Severity.WARNING,
                    "migration.local_supplier_fixed_snapshot",
                    "Imported local suppliers use the archived numerical amounts. Formulas and unused zero rows "
                    "with uncertainty are not carried across.",
                    StageKind.RECONCILE,
                    details=dict(snapshot_counts),
                ),
            )
        stage = StageReport(
            StageKind.RECONCILE,
            label="local ecoinvent suppliers",
            issues=findings,
            metrics=metrics,
        )
        reports += (("local_suppliers", OperationReport(OperationKind.MIGRATE, stages=(stage,))),)

    stock_catalog = _simapro_stock_configuration(arguments, target_format=document.context.format.format_id)
    migration_result = execute_background_migration(
        document,
        target,
        provider,
        policy=migration_policy,
    )
    reports += (("migration", migration_result.report),)
    if not migration_result.succeeded:
        report = _combine_reports(OperationKind.MIGRATE, reports, arguments)
        payload = _operation_payload(
            "migrate-background",
            reports,
            _document_summary(migration_result.value),
            dry_run=arguments.dry_run,
        )
        return _finish(arguments, payload, report, EXIT_MIGRATION, artifact_paths=input_artifacts)

    if stock_catalog is not None:
        stock_report = _simapro_stock_report(migration_result.value, stock_catalog, provider)
        reports += (("simapro_substances", OperationReport(OperationKind.VALIDATE, stages=(stock_report,))),)
        if stock_report.has_errors:
            report = _combine_reports(OperationKind.MIGRATE, reports, arguments)
            payload = _operation_payload("migrate-background", reports, None, dry_run=arguments.dry_run)
            return _finish(arguments, payload, report, EXIT_CONVERSION, artifact_paths=input_artifacts)

    if arguments.dry_run:
        report = _combine_reports(OperationKind.MIGRATE, reports, arguments)
        payload = _operation_payload(
            "migrate-background",
            reports,
            _document_summary(migration_result.value),
            dry_run=True,
        )
        return _finish(arguments, payload, report, EXIT_SUCCESS, artifact_paths=input_artifacts)

    write_result = pipeline.write(
        migration_result.value,
        arguments.destination,
        policy=_conversion_policy(arguments.policy),
        adapter_kwargs=(
            {"stock_catalog": stock_catalog, "stock_version": stock_catalog.stock_version}
            if stock_catalog is not None
            else None
        ),
    )
    reports += (("write", write_result.report),)
    report = _combine_reports(OperationKind.MIGRATE, reports, arguments)
    payload = _operation_payload(
        "migrate-background",
        reports,
        _document_summary(migration_result.value),
        output=str(write_result.value) if write_result.value is not None else None,
        dry_run=False,
    )
    exit_code = EXIT_SUCCESS if write_result.value is not None and write_result.succeeded else EXIT_CONVERSION
    output_artifact = Path(write_result.value) if write_result.value is not None else arguments.destination
    artifacts = (*input_artifacts, ("output", output_artifact))
    return _finish(arguments, payload, report, exit_code, artifact_paths=artifacts)


def _application_services() -> tuple[InventoryPipeline, CatalogProvider]:
    provider = catalog_provider_from_environment()
    return InventoryPipeline(default_adapter_registry(), provider), provider


def _source_hint(arguments: argparse.Namespace) -> ContextHint:
    values = {
        "--source-technosphere-family": arguments.source_technosphere_family,
        "--source-technosphere-version": arguments.source_technosphere_version,
        "--source-technosphere-system-model": arguments.source_technosphere_system_model,
        "--source-biosphere-family": arguments.source_biosphere_family,
        "--source-biosphere-version": arguments.source_biosphere_version,
    }
    supplied = [name for name, value in values.items() if value]
    missing = [name for name, value in values.items() if not value]
    if supplied and missing:
        raise _UsageError(
            "An explicit source background requires every technosphere and biosphere axis; missing {}.".format(
                ", ".join(missing)
            )
        )
    if not supplied:
        try:
            return ContextHint(format=FormatProfile(arguments.source_format) if arguments.source_format else None)
        except (TypeError, ValueError) as error:
            raise _UsageError(str(error)) from error
    try:
        return ContextHint(
            format=FormatProfile(arguments.source_format) if arguments.source_format else None,
            background=BackgroundContext(
                technosphere=TechnosphereProfile(
                    family=values["--source-technosphere-family"],
                    version=values["--source-technosphere-version"],
                    system_model=values["--source-technosphere-system-model"],
                ),
                biosphere=BiosphereProfile(
                    family=values["--source-biosphere-family"],
                    version=values["--source-biosphere-version"],
                ),
            ),
        )
    except (TypeError, ValueError) as error:
        raise _UsageError(str(error)) from error


def _target_background(arguments: argparse.Namespace) -> BackgroundContext:
    try:
        return BackgroundContext(
            technosphere=TechnosphereProfile(
                family=arguments.target_technosphere_family,
                version=arguments.target_technosphere_version,
                system_model=arguments.target_technosphere_system_model,
            ),
            biosphere=BiosphereProfile(
                family=arguments.target_biosphere_family,
                version=arguments.target_biosphere_version,
            ),
        )
    except (TypeError, ValueError) as error:
        raise _UsageError(str(error)) from error


def _conversion_policy(name: str) -> ConversionPolicy:
    return ConversionPolicy.strict() if name == "strict" else ConversionPolicy.permissive()


def _read_source(pipeline, arguments: argparse.Namespace, hint):
    # Third-party inventory readers print progress. Keep machine-readable JSON
    # on stdout while retaining those diagnostics on stderr.
    with redirect_stdout(sys.stderr if arguments.json_output else sys.stdout):
        return pipeline.read(
            arguments.source,
            hint=hint,
            artifact_kind=_source_artifact_kind(arguments.source),
            **_source_reader_options(arguments),
        )


def _source_reader_options(arguments: argparse.Namespace) -> dict:
    references = getattr(arguments, "source_ilcd_references", None)
    directory = getattr(arguments, "source_ilcd_reference_directory", None)
    dialect = getattr(arguments, "source_ilcd_dialect", None)
    if references is None and directory is None and dialect is None:
        return {}
    selected = getattr(arguments, "source_format", None)
    if selected is not None and selected != "ilcd":
        raise _UsageError("ILCD source options require source format ilcd.")
    try:
        kwargs = {}
        if references is not None:
            kwargs["reference_catalog"] = ILCDReferenceCatalog.from_file(references)
        if directory is not None:
            kwargs["reference_directory"] = directory
        if dialect is not None:
            kwargs["dialect"] = dialect
        return {"adapter_kwargs": kwargs}
    except (OSError, ValueError, TypeError) as error:
        raise _UsageError(f"Invalid ILCD import configuration: {error}") from error


def _conversion_adapter_options(arguments: argparse.Namespace) -> dict:
    ecospold1_metadata = getattr(arguments, "ecospold1_metadata", None)
    ecospold2_metadata = getattr(arguments, "ecospold2_metadata", None)
    ecospold2_references = getattr(arguments, "ecospold2_references", None)
    ecospold2_package_mode = getattr(arguments, "ecospold2_package_mode", None)
    target_format = str(getattr(arguments, "target_format", "")).strip().lower().replace("-", "_")
    ilcd_options = {
        name: getattr(arguments, f"ilcd_{name}", None) for name in ("metadata", "references", "dialect", "package_mode")
    }
    if any(value is not None for value in ilcd_options.values()) and target_format != "ilcd":
        raise _UsageError("ILCD export options can only be used with --target-format ilcd.")
    if ecospold1_metadata is not None and target_format != "ecospold1":
        raise _UsageError("--ecospold1-metadata can only be used with --target-format ecospold1.")
    if any(value is not None for value in (ecospold2_metadata, ecospold2_references, ecospold2_package_mode)):
        if target_format != "ecospold2":
            raise _UsageError("ecoSpold2 export options can only be used with --target-format ecospold2.")
    if target_format == "ilcd":
        try:
            return {
                "metadata_profile": (
                    ILCDExportProfile.from_file(ilcd_options["metadata"]) if ilcd_options["metadata"] else None
                ),
                "reference_catalog": (
                    ILCDReferenceCatalog.from_file(ilcd_options["references"]) if ilcd_options["references"] else None
                ),
                "dialect": ilcd_options["dialect"],
                "package_mode": ilcd_options["package_mode"],
            }
        except (OSError, TypeError, ValueError) as error:
            raise _UsageError(f"Invalid ILCD export configuration: {error}") from error
    generated_at = datetime.now(timezone.utc).replace(microsecond=0)
    if target_format == "ecospold1":
        try:
            profile = EcoSpold1ExportProfile.from_file(ecospold1_metadata) if ecospold1_metadata is not None else None
        except (OSError, TypeError, ValueError) as error:
            raise _UsageError(f"Invalid ecoSpold1 metadata profile: {error}") from error
        return {"metadata_profile": profile, "generated_at": generated_at}
    if target_format == "ecospold2":
        try:
            profile = EcoSpold2ExportProfile.from_file(ecospold2_metadata) if ecospold2_metadata is not None else None
            references = (
                EcoSpold2ReferenceCatalog.from_file(ecospold2_references) if ecospold2_references is not None else None
            )
        except (OSError, TypeError, ValueError) as error:
            raise _UsageError(f"Invalid ecoSpold2 export configuration: {error}") from error
        return {
            "metadata_profile": profile,
            "reference_catalog": references,
            "generated_at": generated_at,
            "package_mode": ecospold2_package_mode,
        }
    return {}


def _source_artifact_kind(path: Path) -> ArtifactKind:
    """Return the physical artifact kind used for content detection."""

    return ArtifactKind.DIRECTORY if path.is_dir() else ArtifactKind.FILE


def _migration_policy(name: str, *, allow_heuristic_mapping=False, force_ecoinvent_downgrade=False) -> MigrationPolicy:
    policy = MigrationPolicy.strict() if name == "strict" else MigrationPolicy.permissive()
    return replace(
        policy,
        force_ecoinvent_downgrade=force_ecoinvent_downgrade,
        on_heuristic_mapping=PolicyAction.WARN if allow_heuristic_mapping else policy.on_heuristic_mapping,
    )


def _combine_reports(
    operation: OperationKind,
    reports: Iterable[tuple[str, OperationReport]],
    arguments: argparse.Namespace,
) -> OperationReport:
    values = tuple(reports)
    return OperationReport(
        operation,
        stages=tuple(stage for _name, report in values for stage in report.stages),
        metadata={
            "command": arguments.command,
            "policy": arguments.policy,
            "dry_run": bool(getattr(arguments, "dry_run", False)),
        },
    )


def _operation_payload(
    command: str,
    reports: Iterable[tuple[str, OperationReport]],
    inventory: dict | None,
    *,
    output: str | None = None,
    dry_run: bool = False,
) -> dict:
    values = tuple(reports)
    payload = {
        "command": command,
        "success": all(report.succeeded for _name, report in values),
        "dry_run": dry_run,
        "inventory": inventory,
        "reports": {name: report.to_dict() for name, report in values},
    }
    if output is not None:
        payload["output"] = output
    return payload


def _document_summary(document: object) -> dict:
    data = document.data
    context = document.context
    return {
        "database_name": document.database_name,
        "datasets": len(data),
        "exchanges": sum(len(dataset.get("exchanges", ())) for dataset in data),
        "context": {
            "format": {
                "format_id": context.format.format_id,
                "format_version": context.format.format_version,
                "dialect": context.format.dialect,
                "encoding": context.format.encoding,
            },
            "technosphere": {
                "family": context.background.technosphere.family,
                "version": context.background.technosphere.version,
                "system_model": context.background.technosphere.system_model,
            },
            "biosphere": {
                "family": context.background.biosphere.family,
                "version": context.background.biosphere.version,
            },
        },
    }


def _finish(
    arguments: argparse.Namespace,
    payload: dict,
    report: OperationReport,
    exit_code: int,
    *,
    artifact_paths: Iterable[tuple[str, Path]] = (),
    human_renderer: Callable[[], None] | None = None,
) -> int:
    if exit_code != EXIT_SUCCESS:
        payload["success"] = False
    if arguments.report is not None:
        try:
            artifacts = _artifact_digests(artifact_paths)
            write_report_sidecar(report, arguments.report, artifacts=artifacts)
            payload["report_path"] = str(arguments.report.expanduser().resolve())
        except Exception as error:
            payload["success"] = False
            payload["report_error"] = str(error) or type(error).__name__
            exit_code = EXIT_CONVERSION

    if arguments.json_output:
        print(json.dumps(payload, ensure_ascii=False, allow_nan=False, indent=2, sort_keys=True))
    elif human_renderer is not None:
        human_renderer()
        if payload.get("report_path"):
            print(f"Report: {payload['report_path']}")
        if payload.get("report_error"):
            print(f"Report error: {payload['report_error']}", file=sys.stderr)
    else:
        _render_operation(payload)
    return exit_code


def _artifact_digests(paths: Iterable[tuple[str, Path]]) -> tuple[ArtifactDigest, ...]:
    digests = []
    for role, path in paths:
        candidate = path.expanduser()
        if candidate.is_file():
            digests.append(digest_artifact(candidate, role=role))
    return tuple(digests)


def _render_operation(payload: dict) -> None:
    status = "success" if payload["success"] else "failed"
    print(f"{payload['command']}: {status}")
    if payload.get("dry_run"):
        print("Mode: dry-run")
    inventory = payload.get("inventory")
    if inventory:
        context = inventory["context"]
        print(f"Datasets: {inventory['datasets']} ({inventory['exchanges']} exchanges)")
        print(f"Format: {context['format']['format_id']}")
        technosphere = context["technosphere"]
        print(
            "Technosphere: {family} {version} {system_model}".format(
                family=technosphere["family"],
                version=technosphere["version"],
                system_model=technosphere["system_model"],
            )
        )
        biosphere = context["biosphere"]
        print(f"Biosphere: {biosphere['family']} {biosphere['version']}")
    if payload.get("output"):
        print(f"Output: {payload['output']}")
    for name, report in payload.get("reports", {}).items():
        issues = [issue for stage in report["stages"] for issue in stage["issues"]]
        errors = sum(issue["severity"] == Severity.ERROR.value for issue in issues)
        warnings = sum(issue["severity"] == Severity.WARNING.value for issue in issues)
        print(f"{name}: {errors} error(s), {warnings} warning(s)")
        for stage in report["stages"]:
            if stage["label"] == "forced ecoinvent downgrade":
                for axis, counts in stage["metrics"].get("coverage", {}).items():
                    carried = counts.get("carried_source", 0)
                    qualifier = f", {carried} retained from source" if carried else ""
                    print(f"{axis} downgrade: {counts['mapped']} mapped, {counts['omitted']} omitted{qualifier}")
        for issue in issues:
            location = f" ({issue['path']})" if issue["path"] else ""
            print(f"  [{issue['severity']}] {issue['code']}{location}: {issue['message']}")
    if payload.get("report_path"):
        print(f"Report: {payload['report_path']}")
    if payload.get("report_error"):
        print(f"Report error: {payload['report_error']}", file=sys.stderr)


def _render_capabilities(snapshot: dict) -> None:
    print("Formats")
    rows = [
        (
            item["format_id"],
            ",".join(item["read"]) or "-",
            ",".join(item["write"]) or "-",
            ",".join(item["detect"]) or "-",
        )
        for item in snapshot["formats"]
    ]
    _render_table(("FORMAT", "READ", "WRITE", "DETECT"), rows)

    print("\nMigrations")
    rows = [
        (
            item["axis"],
            (
                item["family"]
                if item["family"] == item.get("target_family", item["family"])
                else f"{item['family']} -> {item['target_family']}"
            ),
            item["system_model"] or "-",
            f"{item['source_series']} -> {item['target_series']}",
        )
        for item in snapshot["migrations"]
    ]
    _render_table(("AXIS", "FAMILY", "MODEL", "SERIES"), rows)

    print("\nCatalogs")
    technosphere = snapshot["catalogs"]["technosphere"]
    biosphere = snapshot["catalogs"]["biosphere"]
    print(f"Technosphere: {len(technosphere)}")
    print(f"Biosphere: {len(biosphere)}")


def _render_table(headers: tuple[str, ...], rows: Iterable[tuple[str, ...]]) -> None:
    values = tuple(rows)
    widths = [len(header) for header in headers]
    for row in values:
        for index, value in enumerate(row):
            widths[index] = max(widths[index], len(value))
    template = "  ".join(f"{{:{width}}}" for width in widths)
    print(template.format(*headers))
    print(template.format(*(width * "-" for width in widths)))
    for row in values:
        print(template.format(*row))


def _emit_runtime_error(arguments: argparse.Namespace, message: str, exit_code: int) -> None:
    payload = {
        "command": getattr(arguments, "command", ""),
        "success": False,
        "exit_code": exit_code,
        "error": message,
    }
    if getattr(arguments, "json_output", False):
        print(json.dumps(payload, ensure_ascii=False, allow_nan=False, indent=2, sort_keys=True))
    else:
        print(f"brightpath: error: {message}", file=sys.stderr)


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
