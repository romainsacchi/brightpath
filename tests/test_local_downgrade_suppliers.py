import json
import re
from types import SimpleNamespace
from uuid import UUID

import pytest

from brightpath import cli
from brightpath.adapters import default_adapter_registry
from brightpath.background import (
    BiosphereCatalog,
    InMemoryCatalogProvider,
    TechnosphereCatalog,
    execute_background_migration,
)
from brightpath.background.local_suppliers import attach_local_suppliers
from brightpath.core.context import (
    BackgroundContext,
    BiosphereProfile,
    FormatProfile,
    InventoryContext,
    TechnosphereProfile,
)
from brightpath.core.downgrade import DowngradeOverrides
from brightpath.core.pipeline import InventoryPipeline
from brightpath.core.policies import MigrationPolicy
from brightpath.formats.brightway_excel import load_brightway_excel, write_brightway_excel
from brightpath.models import InventoryDocument
from scripts import audit_local_supplier_coverage as coverage_audit
from scripts.audit_local_supplier_coverage import audit_local_supplier_coverage
from scripts.export_brightway_supplier_snapshot import export_snapshot

TEST_MODEL = "Allocation, cut-off by classification"
NS = "http://www.EcoInvent.org/EcoSpold02"
KEYS = (
    ("market for test module", "test module", "RoW", "kilogram"),
    ("assembly of test module", "test module", "CH", "kilogram"),
    ("test cell production", "test cell", "CH", "kilogram"),
)
REFS = tuple((str(UUID(int=i)), str(UUID(int=j))) for i, j in ((1, 4), (2, 4), (3, 5)))
TEST_FLOW = ("new emission", ("air",), "kilogram")
TEST_FLOW_ID = str(UUID(int=11))


def _setup(tmp_path, *, included_model=TEST_MODEL):
    source, target = (
        BackgroundContext(TechnosphereProfile("ecoinvent", v, "cutoff"), BiosphereProfile("ecoinvent", v))
        for v in ("3.13", "3.12")
    )
    provider = InMemoryCatalogProvider(
        technosphere=[
            TechnosphereCatalog(source.technosphere, set(KEYS), references=dict(zip(KEYS, REFS, strict=True))),
            TechnosphereCatalog(target.technosphere, {KEYS[2]}, references={KEYS[2]: REFS[2]}),
        ],
        biosphere=[
            BiosphereCatalog(source.biosphere, {TEST_FLOW}, references={TEST_FLOW: TEST_FLOW_ID}),
            BiosphereCatalog(target.biosphere, set()),
        ],
    )
    directory = tmp_path / "native"
    directory.mkdir()
    for index, key in enumerate(KEYS[0:2]):
        name, product, location, unit = key
        activity, flow = REFS[index]
        next_activity, next_flow = REFS[index + 1]
        (directory / f"{activity}_{flow}.spold").write_text(
            f'<ecoSpold xmlns="{NS}"><childActivityDataset><activityDescription>'
            f'<activity id="{activity}"><activityName>{name}</activityName></activity>'
            f"<geography><shortname>{location}</shortname></geography></activityDescription>"
            f"<modellingAndValidation><representativeness>"
            f"<systemModelName>{included_model}</systemModelName></representativeness></modellingAndValidation>"
            f'<flowData><intermediateExchange amount="1" intermediateExchangeId="{flow}">'
            f"<name>{product}</name><unitName>{unit}</unitName><outputGroup>0</outputGroup></intermediateExchange>"
            f'<intermediateExchange amount="0.75" intermediateExchangeId="{next_flow}" activityLinkId="{next_activity}">'
            f"<name>{KEYS[index + 1][1]}</name><unitName>kilogram</unitName><inputGroup>5</inputGroup>"
            "</intermediateExchange></flowData></childActivityDataset></ecoSpold>",
            encoding="utf-8",
        )
    (directory / "unused.spold").write_text("intentionally invalid", encoding="utf-8")
    identity = {"name": "foreground", "reference product": "unit service", "location": "CH", "unit": "unit"}
    exchange = dict(zip(("name", "reference product", "location", "unit"), KEYS[0], strict=True))
    inventory = InventoryDocument(
        data=[
            {
                **identity,
                "exchanges": [
                    {**identity, "type": "production", "amount": 1.0},
                    {**exchange, "type": "technosphere", "amount": 2.0, "database": "newer background"},
                ],
            }
        ],
        database_name="local inventory",
        context=InventoryContext(FormatProfile("brightway_excel"), source),
    )
    return inventory, directory, target, provider


def test_local_linked_suppliers_are_attached_only_when_reachable(tmp_path):
    inventory, directory, target, provider = _setup(tmp_path)
    appended, files = attach_local_suppliers(inventory, directory, target, provider)
    assert len(files) == 2
    assert len(inventory.data) == 1
    assert appended.data[0]["exchanges"][1]["database"] == inventory.database_name
    assert appended.data[0]["exchanges"][1]["activity"] == appended.data[1]["code"]
    assert appended.data[1]["ecospold2"]["source_activity_id"] == REFS[0][0]
    assert appended.data[1]["code"] != REFS[0][0]
    assert appended.data[1]["exchanges"][1]["amount"] == 0.75
    assert appended.data[1]["exchanges"][1]["location"] == "CH"
    assert appended.data[2]["exchanges"][1]["name"] == KEYS[2][0]
    repeat, files = attach_local_suppliers(appended, directory, target, provider)
    assert not files and repeat.data == appended.data


def test_full_source_directory_preserves_automatic_matches_for_dependencies(tmp_path):
    inventory, directory, target, provider = _setup(tmp_path)
    source = inventory.context.background
    old_assembly = ("legacy module assembly", *KEYS[1][1:])
    provider = InMemoryCatalogProvider(
        technosphere=[
            provider.load_technosphere(source.technosphere),
            TechnosphereCatalog(target.technosphere, {KEYS[2], old_assembly}, references={old_assembly: REFS[1]}),
        ],
        biosphere=[provider.load_biosphere(p) for p in (source.biosphere, target.biosphere)],
    )
    # The archive is complete enough to attach both files, but the assembly
    # has an older match through its linked activity and product UUIDs.
    report, selected = audit_local_supplier_coverage(directory, source, target, provider)
    prepared, used = attach_local_suppliers(inventory, directory, target, provider)
    assert report["usable_local_suppliers"] == 1
    assert used == selected
    assert len(prepared.data) == 2
    policy = MigrationPolicy(force_ecoinvent_downgrade=True, require_complete_downgrade=True)
    result = execute_background_migration(prepared, target, provider, policy=policy)
    assert result.succeeded
    exchange = result.value.data[1]["exchanges"][1]
    assert exchange["name"] == old_assembly[0]
    assert exchange["amount"] == 0.75


def test_local_source_directory_preserves_a_route_scoped_override(tmp_path):
    inventory, directory, target, provider = _setup(tmp_path)
    overrides = DowngradeOverrides(
        inventory.context.background,
        target,
        [
            {
                "axis": "technosphere",
                "source": KEYS[0],
                "target": KEYS[2],
                "rationale": "A synthetic substitute with a defined amount factor.",
                "amount_factor": 2,
            }
        ],
    )
    prepared, used = attach_local_suppliers(inventory, directory, target, provider, overrides=overrides)
    assert not used
    assert prepared is inventory
    policy = MigrationPolicy(
        force_ecoinvent_downgrade=True,
        require_complete_downgrade=True,
        downgrade_overrides=overrides,
    )
    result = execute_background_migration(prepared, target, provider, policy=policy)
    assert result.succeeded
    exchange = result.value.data[0]["exchanges"][1]
    assert exchange["name"] == KEYS[2][0]
    assert exchange["amount"] == 4
    assert inventory.data[0]["exchanges"][1]["amount"] == 2


def test_local_suppliers_reject_mixed_system_models(tmp_path):
    inventory, directory, target, provider = _setup(tmp_path, included_model="Substitution, consequential, long-term")
    with pytest.raises(ValueError, match="does not declare the cutoff system model"):
        attach_local_suppliers(inventory, directory, target, provider)


def test_legacy_zero_placeholders_do_not_replace_the_verified_reference_output(tmp_path):
    inventory, directory, target, provider = _setup(tmp_path)
    assembly = directory / f"{REFS[1][0]}_{REFS[1][1]}.spold"
    placeholders = (
        f'<intermediateExchange amount="0" intermediateExchangeId="{UUID(int=20)}">'
        "<name>unused output</name><unitName>kilogram</unitName><outputGroup>0</outputGroup></intermediateExchange>"
        f'<intermediateExchange amount="0" intermediateExchangeId="{UUID(int=21)}">'
        "<name>unlinked placeholder</name><unitName>kilogram</unitName><inputGroup>5</inputGroup></intermediateExchange>"
    )
    original = assembly.read_text(encoding="utf-8")
    working = original.replace("</flowData>", placeholders + "</flowData>")
    assembly.write_text(working, encoding="utf-8")
    attached, _ = attach_local_suppliers(inventory, directory, target, provider)
    assert attached.data[2]["ecospold2"]["ignored_zero_placeholders"] == 2
    assert [e["amount"] for e in attached.data[2]["exchanges"]] == [1, 0.75]
    report, _ = audit_local_supplier_coverage(directory, inventory.context.background, target, provider)
    assert report["usable_local_zero_placeholders_excluded"] == 2
    dynamic = (
        working.replace('amount="0"', 'amount="0" mathematicalRelation="a"')
        .replace('amount="0.75"', 'amount="0.75" mathematicalRelation="a" variableName="use"')
        .replace("</flowData>", '<parameter amount="0.75" variableName="a"><name>A</name></parameter></flowData>')
    )
    assembly.write_text(dynamic, encoding="utf-8")
    with pytest.raises(ValueError, match="reference output"):
        attach_local_suppliers(inventory, directory, target, provider)

    frozen, _ = attach_local_suppliers(inventory, directory, target, provider, snapshot=True)
    local = frozen.data[2]
    assert [e["amount"] for e in local["exchanges"]] == [1, 0.75]
    assert "formula" not in local["exchanges"][1] and "variable name" not in local["exchanges"][1]
    assert "parameters" not in local
    metrics = local["ecospold2"]["fixed_amount_snapshot"]
    assert metrics["dynamic_zero_placeholders_excluded"] == 2
    assert metrics["parameters_removed"] == metrics["retained_exchange_formulas_removed"] == 1
    report, _ = audit_local_supplier_coverage(directory, inventory.context.background, target, provider, snapshot=True)
    assert report["fixed_amount_snapshot"]["dynamic_zero_placeholders_excluded"] == 2
    assert report["unresolved_supplier_gaps"] == 0
    assembly.write_text(dynamic.replace('amount="0"', 'amount="0.1"'), encoding="utf-8")
    with pytest.raises(ValueError, match="reference output"):
        attach_local_suppliers(inventory, directory, target, provider, snapshot=True)


def test_excel_retains_non_breaking_spaces_in_supplier_identities(tmp_path):
    inventory, _, _, _ = _setup(tmp_path)
    data = inventory.data
    data[0]["exchanges"][1]["name"] += "\xa0"
    output = write_brightway_excel(inventory.replace(data=data), tmp_path / "non-breaking-space.xlsx")
    assert load_brightway_excel(output).data[0]["exchanges"][1]["name"] == KEYS[0][0] + "\xa0"


def test_local_coverage_audit_distinguishes_direct_and_downstream_blockers(tmp_path):
    inventory, directory, target, provider = _setup(tmp_path)
    source = inventory.context.background
    report, files = audit_local_supplier_coverage(directory, source, target, provider)
    assert (report["automatic_matches"], report["original_supplier_gaps"], report["usable_local_suppliers"]) == (
        1,
        2,
        2,
    )
    assert report["usable_local_input_decisions"] == {
        "local_supplier_dependency": 1,
        "technosphere:exact_identity": 1,
    }
    assert len(files) == 2

    assembly = directory / f"{REFS[1][0]}_{REFS[1][1]}.spold"
    saved = assembly.read_text(encoding="utf-8")
    assembly.unlink()
    report, files = audit_local_supplier_coverage(directory, source, target, provider)
    assert not files and report["direct_blockers"] == {"missing_local_file": 1}
    assert report["blocked_by_dependency_only"] == 1
    assert report["unresolved_supplier_gaps"] == 2

    assembly.write_text(
        saved.replace(
            "</flowData>",
            '<elementaryExchange amount="1"><name>new emission</name><unitName>kilogram</unitName>'
            "<compartment><compartment>air</compartment></compartment></elementaryExchange></flowData>",
        ),
        encoding="utf-8",
    )
    report, files = audit_local_supplier_coverage(directory, source, target, provider)
    assert not files and report["direct_blockers"] == {"unmapped_elementary_flow": 1}
    assert report["distinct_unmapped_elementary_flows_in_local_suppliers"] == 1
    assert report["blocked_by_dependency_only"] == 1
    augmented, files = audit_local_supplier_coverage(directory, source, target, provider, retain_source_biosphere=True)
    assert len(files) == 2 and augmented["unresolved_supplier_gaps"] == 0
    assert augmented["elementary_flows_requiring_source_database"] == 1
    assert augmented["unresolved_elementary_flows"] == 0
    assert augmented["usable_local_input_decisions"]["biosphere:carried_source"] == 1


def test_matrix_reuses_source_file_evidence_and_keeps_exact_target_profiles(tmp_path, monkeypatch):
    inventory, directory, target, original = _setup(tmp_path)
    source = inventory.context.background
    older = BackgroundContext(
        TechnosphereProfile("ecoinvent", "3.10.1", "cutoff"), BiosphereProfile("ecoinvent", "3.10.1")
    )
    wrong_model = TechnosphereProfile("ecoinvent", "3.10.1", "consequential")
    no_biosphere = TechnosphereProfile("ecoinvent", "3.9", "cutoff")
    unsupported = TechnosphereProfile("ecoinvent", "3.4", "cutoff")
    provider = InMemoryCatalogProvider(
        technosphere=[
            original.load_technosphere(source.technosphere),
            original.load_technosphere(target.technosphere),
            TechnosphereCatalog(older.technosphere, {KEYS[2]}),
            TechnosphereCatalog(wrong_model, {KEYS[2]}),
            TechnosphereCatalog(no_biosphere, {KEYS[2]}),
            TechnosphereCatalog(unsupported, {KEYS[2]}),
        ],
        biosphere=[
            original.load_biosphere(source.biosphere),
            original.load_biosphere(target.biosphere),
            BiosphereCatalog(older.biosphere, set()),
            BiosphereCatalog(BiosphereProfile("ecoinvent", "3.4"), set()),
        ],
    )
    targets = coverage_audit.older_catalog_targets(source, provider)
    assert targets == [target, older]
    assert coverage_audit.required_local_supplier_filenames(source, targets, provider) == [
        f"datasets/{activity}_{product}.spold" for activity, product in REFS[:2]
    ]
    read = coverage_audit._read_supplier
    observed = []

    def counted(path, *args, **kwargs):
        observed.append(path)
        return read(path, *args, **kwargs)

    monkeypatch.setattr(coverage_audit, "_read_supplier", counted)
    results = list(
        coverage_audit.audit_local_supplier_routes(directory, source, targets, provider, retain_source_biosphere=True)
    )
    assert len(observed) == 2
    assert [report["target"] for report, _ in results] == ["3.12", "3.10.1"]
    assert all(report["usable_local_suppliers"] == 2 for report, _ in results)
    assert all(report["unresolved_elementary_flows"] == 0 for report, _ in results)


@pytest.mark.parametrize("brightway_snapshot", [False, True])
def test_cli_migrates_and_rereads_local_suppliers(tmp_path, monkeypatch, brightway_snapshot):
    if brightway_snapshot:
        inventory, _, provider, source_path, _ = _brightway_snapshot(tmp_path)
    else:
        inventory, source_path, _, provider = _setup(tmp_path)
    pipeline = InventoryPipeline(default_adapter_registry(), provider)
    monkeypatch.setattr(cli, "_application_services", lambda: (pipeline, provider))
    source, output = tmp_path / "source.xlsx", tmp_path / "target.xlsx"
    write_brightway_excel(inventory, source)
    flags = [
        "migrate-background",
        str(source),
        str(output),
        "--target-technosphere-family",
        "ecoinvent",
        "--target-technosphere-version",
        "3.12",
        "--target-technosphere-system-model",
        "cutoff",
        "--target-biosphere-family",
        "ecoinvent",
        "--target-biosphere-version",
        "3.12",
    ]
    assert cli.main([*flags, "--local-suppliers", str(source_path)]) == cli.EXIT_USAGE
    force = [*flags, "--force-ecoinvent-downgrade", "--require-complete-downgrade"]
    assert cli.main([*force, "--local-supplier-snapshot"]) == cli.EXIT_USAGE
    assert cli.main(force) == cli.EXIT_MIGRATION
    assert not output.exists()
    extra = (
        ["--retain-source-biosphere-at", "3.13", "verified-source-biosphere"]
        if brightway_snapshot
        else ["--local-supplier-snapshot"]
    )
    assert cli.main([*force, "--local-suppliers-at", "3.13", str(source_path), *extra]) == cli.EXIT_SUCCESS
    result = load_brightway_excel(output)
    assert result.background_profile.version == "3.12"
    assert [a["name"] for a in result.data] == ["foreground", KEYS[0][0], KEYS[1][0]]
    supplier_amount = -0.75 if brightway_snapshot else 0.75
    assert [x["exchanges"][1]["amount"] for x in result.data] == [2.0, supplier_amount, supplier_amount]
    sidecar = json.loads(output.with_name(f"{output.name}.downgrade-report.json").read_text(encoding="utf-8"))
    assert sum(artifact["role"] == "local_supplier" for artifact in sidecar["artifacts"]) == (
        1 if brightway_snapshot else 2
    )
    stage = next(stage for stage in sidecar["report"]["stages"] if stage["label"] == "local ecoinvent suppliers")
    kind = "brightway" if brightway_snapshot else "fixed"
    assert stage["issues"][0]["code"] == f"migration.local_supplier_{kind}_snapshot"


def test_cli_uses_each_local_archive_only_on_its_adjacent_step(tmp_path, monkeypatch):
    inventory, first_archive, middle, base = _setup(tmp_path)
    target = BackgroundContext(
        TechnosphereProfile("ecoinvent", "3.11", "cutoff"), BiosphereProfile("ecoinvent", "3.11")
    )
    final_key = ("legacy input production", "legacy input", "CH", "kilogram")
    final_ref = (str(UUID(int=21)), str(UUID(int=22)))
    provider = InMemoryCatalogProvider(
        technosphere=[
            base.load_technosphere(inventory.context.background.technosphere),
            TechnosphereCatalog(
                middle.technosphere, {KEYS[2], final_key}, references={KEYS[2]: REFS[2], final_key: final_ref}
            ),
            TechnosphereCatalog(target.technosphere, {final_key}, references={final_key: final_ref}),
        ],
        biosphere=[
            BiosphereCatalog(profile, set())
            for profile in (
                inventory.context.background.biosphere,
                middle.biosphere,
                target.biosphere,
            )
        ],
    )
    second_archive = tmp_path / "second"
    second_archive.mkdir()
    previous = (first_archive / f"{REFS[1][0]}_{REFS[1][1]}.spold").read_text()
    substitutions = {
        REFS[1][0]: REFS[2][0],
        REFS[1][1]: REFS[2][1],
        REFS[2][0]: final_ref[0],
        REFS[2][1]: final_ref[1],
        KEYS[1][0]: KEYS[2][0],
        KEYS[1][1]: KEYS[2][1],
        KEYS[2][1]: final_key[1],
    }
    # Replace simultaneously, since the next file uses identifiers already
    # present as the earlier file's input.
    new_supplier = re.sub("|".join(map(re.escape, substitutions)), lambda m: substitutions[m[0]], previous)
    (second_archive / f"{REFS[2][0]}_{REFS[2][1]}.spold").write_text(new_supplier)
    pipeline = InventoryPipeline(default_adapter_registry(), provider)
    monkeypatch.setattr(cli, "_application_services", lambda: (pipeline, provider))
    source, output = tmp_path / "source.xlsx", tmp_path / "target.xlsx"
    write_brightway_excel(inventory, source)
    flags = [
        "migrate-background",
        str(source),
        str(output),
        "--target-technosphere-family",
        "ecoinvent",
        "--target-technosphere-version",
        "3.11",
        "--target-technosphere-system-model",
        "cutoff",
        "--target-biosphere-family",
        "ecoinvent",
        "--target-biosphere-version",
        "3.11",
        "--force-ecoinvent-downgrade",
        "--require-complete-downgrade",
        "--local-suppliers",
        str(first_archive),
    ]
    assert cli.main(flags) == cli.EXIT_MIGRATION
    assert not output.exists()
    assert cli.main([*flags, "--local-suppliers-at", "3.10.1", str(second_archive)]) == cli.EXIT_MIGRATION
    assert not output.exists()
    assert cli.main([*flags, "--local-suppliers-at", "3.12", str(second_archive)]) == cli.EXIT_SUCCESS
    result = load_brightway_excel(output)
    assert [row["name"] for row in result.data] == ["foreground", *(key[0] for key in KEYS)]
    assert [row["exchanges"][1]["amount"] for row in result.data] == [2, 0.75, 0.75, 0.75]
    assert result.data[-1]["exchanges"][1]["name"] == final_key[0]
    sidecar = json.loads(output.with_name(f"{output.name}.downgrade-report.json").read_text())
    stages = [s["metrics"] for s in sidecar["report"]["stages"] if s["label"] == "local ecoinvent suppliers"]
    assert [(s["source"], s["target"], s["suppliers_carried_forward_as_foreground"]) for s in stages] == [
        ("3.13", "3.12", 2),
        ("3.12", "3.11", 1),
    ]
    assert sum(artifact["role"] == "local_supplier" for artifact in sidecar["artifacts"]) == 3


def test_explicit_external_foreground_is_not_replaced_by_local_archived_supplier(tmp_path):
    inventory, archive, target, provider = _setup(tmp_path)
    policy = MigrationPolicy(force_ecoinvent_downgrade=True, require_complete_downgrade=True)
    result = execute_background_migration(
        inventory,
        target,
        provider,
        policy,
        foreground_technosphere_targets=[(*KEYS[0][:-1], "kg")],
        local_supplier_archives={"3.13": archive},
    )
    assert result.succeeded and result.value.data == inventory.data
    assert "local_supplier_files" not in result.report.metadata


def _brightway_snapshot(tmp_path, *, bad_link=False):
    inventory, _, target, provider = _setup(tmp_path)
    states = []
    for i, (key, (activity, flow)) in enumerate(zip(KEYS, REFS, strict=True)):
        labels = dict(zip(("name", "reference product", "location", "unit"), key, strict=True))
        bw_key = ("tech", str(i))
        state = {**labels, "activity": activity, "flow": flow}
        exchanges = [{"type": "production", "activity": activity, "flow": flow, "input": bw_key, "amount": 1}]
        if i < 2:
            dependency = {
                "type": "technosphere",
                "activity": REFS[i + 1][0],
                "flow": REFS[i + 1][1],
                "input": ("tech", str(i + 1)),
                "amount": -0.75,
                "uncertainty type": 3,
                "scale": 0.2,
                "formula": "not portable",
            }
            if bad_link:
                dependency["flow"] = REFS[0][0]
            exchanges.append(dependency)
            exchanges.append({"type": "biosphere", "input": ("bio", TEST_FLOW_ID), "flow": TEST_FLOW_ID, "amount": 0.5})
        states.append(SimpleNamespace(key=bw_key, as_dict=state.copy, exchanges=lambda ex=exchanges: ex))
    flow = {"name": TEST_FLOW[0], "categories": ("air", "unspecified"), "unit": TEST_FLOW[2]}
    biosphere = [SimpleNamespace(key=("bio", TEST_FLOW_ID), as_dict=flow.copy)]
    # The release-level catalog can include flows unused by this system model.
    source = inventory.context.background
    other_flow = ("not installed", ("water",), "kilogram")
    provider = InMemoryCatalogProvider(
        technosphere=[provider.load_technosphere(c.technosphere) for c in (source, target)],
        biosphere=[
            BiosphereCatalog(
                source.biosphere,
                {TEST_FLOW, other_flow},
                references={TEST_FLOW: TEST_FLOW_ID, other_flow: str(UUID(int=12))},
            ),
            provider.load_biosphere(target.biosphere),
        ],
    )
    snapshot = export_snapshot(states, biosphere, inventory.context.background, target, provider)
    assert len(snapshot["suppliers"]) == 2
    path = tmp_path / "private-suppliers.json"
    path.write_text(json.dumps(snapshot))
    return inventory, target, provider, path, snapshot


def test_brightway_snapshot_uses_existing_adjacent_supplier_stage(tmp_path):
    inventory, target, provider, path, snapshot = _brightway_snapshot(tmp_path)
    assert "formula" not in snapshot["suppliers"][0]["exchanges"][1]
    result = execute_background_migration(
        inventory,
        target,
        provider,
        MigrationPolicy(
            force_ecoinvent_downgrade=True,
            require_complete_downgrade=True,
            retain_source_biosphere_at={"3.13": "verified-3.13-biosphere"},
        ),
        local_supplier_archives={"3.13": path},
    )
    assert result.succeeded
    assert result.report.metadata["local_supplier_files"] == (str(path),)
    stage = next(s for s in result.report.stages if s.label == "local ecoinvent suppliers")
    assert stage.metrics["brightway_snapshot_suppliers"] == 2
    assert stage.issues[0].code == "migration.local_supplier_brightway_snapshot"
    assert len(inventory.data) == 1
    assert len(result.value.data) == 3
    exchange = result.value.data[1]["exchanges"][1]
    assert exchange["activity"] == result.value.data[2]["code"]
    assert (exchange["amount"], exchange["scale"]) == (-0.75, 0.2)
    assert result.value.data[2]["exchanges"][1]["name"] == KEYS[2][0]


@pytest.mark.parametrize("corruption", ["release", "technosphere", "biosphere", "amount", "output"])
def test_reject_unverified_brightway_snapshot_transactionally(tmp_path, corruption):
    inventory, target, provider, path, snapshot = _brightway_snapshot(tmp_path)
    row = next(r for r in snapshot["suppliers"] if r["activity"] == REFS[0][0])
    if corruption == "release":
        snapshot["source"] = "ecoinvent 3.12 cutoff"
    elif corruption == "technosphere":
        row["exchanges"][1]["flow"] = REFS[0][0]
    elif corruption == "biosphere":
        row["exchanges"][2]["flow"] = REFS[0][0]
    elif corruption == "amount":
        row["exchanges"][1]["amount"] = float("nan")
    else:
        row["exchanges"][0]["amount"] = 0
    path.write_text(json.dumps(snapshot))
    result = execute_background_migration(
        inventory,
        target,
        provider,
        MigrationPolicy(force_ecoinvent_downgrade=True, require_complete_downgrade=True),
        local_supplier_archives={"3.13": path},
    )
    assert not result.succeeded and result.value is inventory
    assert any(issue.code == "migration.local_supplier_invalid" for issue in result.report.issues)


def test_snapshot_export_checks_original_exchange_uuids(tmp_path):
    with pytest.raises(ValueError, match="does not match its original UUIDs"):
        _brightway_snapshot(tmp_path, bad_link=True)


@pytest.mark.parametrize(
    "catalog_name,uuid_matches,expected",
    [("new emission\xa0", True, True), ("new emission\xa0", False, False), ("different emission", True, False)],
)
def test_archive_restores_biosphere_whitespace_only_with_matching_uuid(tmp_path, catalog_name, uuid_matches, expected):
    inventory, directory, target, original = _setup(tmp_path)
    source = inventory.context.background
    path = directory / f"{REFS[0][0]}_{REFS[0][1]}.spold"
    raw = path.read_text()
    elementary = (
        f'<elementaryExchange amount="0.125" elementaryExchangeId="{TEST_FLOW_ID}">'
        "<name>new emission</name><unitName>kg</unitName><outputGroup>4</outputGroup>"
        "<compartment><compartment>air</compartment><subcompartment>unspecified</subcompartment></compartment>"
        "</elementaryExchange>"
    )
    path.write_text(raw.replace("</flowData>", f"{elementary}</flowData>"))
    key = (catalog_name, *TEST_FLOW[1:])
    provider = InMemoryCatalogProvider(
        technosphere=[original.load_technosphere(c.technosphere) for c in (source, target)],
        biosphere=[
            BiosphereCatalog(
                source.biosphere, {key}, references={key: TEST_FLOW_ID if uuid_matches else str(UUID(int=15))}
            ),
            original.load_biosphere(target.biosphere),
        ],
    )
    result = execute_background_migration(
        inventory,
        target,
        provider,
        MigrationPolicy(
            force_ecoinvent_downgrade=True,
            require_complete_downgrade=True,
            retain_source_biosphere_at={"3.13": "verified-biosphere"},
        ),
        local_supplier_archives={"3.13": directory},
    )
    assert result.succeeded is expected
    screening, paths = audit_local_supplier_coverage(directory, source, target, provider, retain_source_biosphere=True)
    assert (path.resolve() in paths) is expected
    assert screening["usable_local_suppliers"] == (2 if expected else 1)
    if not expected:
        assert result.value is inventory
        return
    copied = result.value.data[1]["exchanges"][-1]
    assert (copied["name"], copied["amount"], copied["input"]) == (
        catalog_name,
        0.125,
        ("verified-biosphere", TEST_FLOW_ID),
    )
    stage = next(s for s in result.report.stages if s.label == "local ecoinvent suppliers")
    assert stage.metrics["verified_biosphere_label_restorations"] == 1
