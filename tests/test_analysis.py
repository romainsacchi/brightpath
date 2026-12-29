import csv
import json

import pytest
from openpyxl import load_workbook

from brightpath import (
    BackgroundContext,
    BackgroundProfile,
    BiosphereProfile,
    BrightwayInventory,
    FormatProfile,
    InventoryContext,
    SimaProInventory,
    TechnosphereProfile,
)
from brightpath.analysis import (
    SOURCE_FORMAT_BRIGHTWAY_CSV,
    SOURCE_FORMAT_BRIGHTWAY_EXCEL,
    SOURCE_FORMAT_BRIGHTWAY_TSV,
    SOURCE_FORMAT_SIMAPRO_CSV,
    InventoryValidationError,
    analyze_inventory,
    infer_source_format,
    validate_inventory,
)
from brightpath.background import BiosphereCatalog, InMemoryCatalogProvider, TechnosphereCatalog
from brightpath.formats.brightway_delimited import _TSVExtractor


def minimal_activity(extra_exchanges=None, **overrides):
    activity = {
        "name": "test process",
        "reference product": "test product",
        "location": "GLO",
        "unit": "kilogram",
        "comment": "Documented foreground dataset.",
        "exchanges": [
            {
                "type": "production",
                "name": "test process",
                "reference product": "test product",
                "location": "GLO",
                "unit": "kilogram",
                "amount": 1.0,
                "simapro category": "Materials/Test",
            }
        ],
    }
    activity.update(overrides)
    if extra_exchanges:
        activity["exchanges"].extend(extra_exchanges)
    return activity


def make_brightway_excel(tmp_path, data, db_name="analysis_db"):
    return BrightwayInventory.from_data(
        data,
        background_profile=BackgroundProfile("ecoinvent", "3.9", "cutoff"),
        database_name=db_name,
    ).write_excel(tmp_path / "inventory", validate=False)


def make_simapro_csv(tmp_path, data, filename="inventory.csv"):
    return SimaProInventory.from_data(
        data,
        background_profile=BackgroundProfile("ecoinvent", "3.9", "cutoff"),
    ).write_csv(tmp_path / filename, validate=False)


def simapro_context(
    version="3.9",
    *,
    family="ecoinvent",
    system_model="cutoff",
    biosphere_family=None,
    biosphere_version=None,
):
    return InventoryContext(
        format=FormatProfile(SOURCE_FORMAT_SIMAPRO_CSV, encoding="latin-1"),
        background=BackgroundContext(
            technosphere=TechnosphereProfile(family, version, system_model),
            biosphere=BiosphereProfile(biosphere_family or family, biosphere_version or version),
        ),
    )


def make_brightway_delimited(tmp_path, data, *, delimiter=",", suffix=".csv", db_name="analysis_db"):
    workbook = make_brightway_excel(tmp_path, data, db_name=db_name)
    sheet = load_workbook(workbook, read_only=True, data_only=False).active
    path = tmp_path / f"inventory{suffix}"
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle, delimiter=delimiter)
        for row in sheet.iter_rows(values_only=True):
            writer.writerow(["" if cell is None else cell for cell in row])
    return path


def test_analysis_tsv_extractor_accepts_bw2io_sheet_name_keyword(tmp_path):
    source = tmp_path / "inventory.tsv"
    source.write_text("database\tanalysis_db\n", encoding="utf-8")

    filename, rows = _TSVExtractor.extract(source, sheet_name=None)

    assert filename == "inventory.tsv"
    assert rows == [["database", "analysis_db"]]


def _normalize_technosphere_entries(entries):
    normalized = []
    for row in entries:
        if isinstance(row, dict):
            normalized.append(
                (
                    str(row["name"]),
                    str(row["reference_product"]),
                    str(row["location"]),
                    str(row["unit"]),
                )
            )
            continue
        normalized.append(tuple(row))
    return normalized


def _normalize_biosphere_entries(entries):
    normalized = []
    for row in entries:
        if isinstance(row, dict):
            normalized.append(
                (
                    str(row["name"]),
                    tuple(str(item) for item in row["categories"]),
                    str(row["unit"]),
                )
            )
            continue
        name, categories, unit = row
        normalized.append((str(name), tuple(str(item) for item in categories), str(unit)))
    return normalized


def write_catalog(tmp_path, *, family, version, system_model, technosphere, biosphere):
    directory = tmp_path / "reference_catalogs"
    directory.mkdir(exist_ok=True)
    normalized_technosphere = _normalize_technosphere_entries(technosphere)
    normalized_biosphere = _normalize_biosphere_entries(biosphere)
    path = directory / f"{family}__{version}__{system_model}.json"
    path.write_text(
        json.dumps(
            {
                "profile": {
                    "family": family,
                    "version": version,
                    "system_model": system_model,
                },
                "technosphere": [
                    {
                        "name": name,
                        "reference_product": reference_product,
                        "location": location,
                        "unit": unit,
                    }
                    for name, reference_product, location, unit in normalized_technosphere
                ],
                "biosphere": [
                    {
                        "name": name,
                        "categories": list(categories),
                        "unit": unit,
                    }
                    for name, categories, unit in normalized_biosphere
                ],
            }
        ),
        encoding="utf-8",
    )
    return directory


def test_infer_source_format_uses_only_unambiguous_missing_path_suffixes():
    assert infer_source_format("inventory.xlsx") == SOURCE_FORMAT_BRIGHTWAY_EXCEL
    assert infer_source_format("inventory.tsv") == SOURCE_FORMAT_BRIGHTWAY_TSV
    with pytest.raises(ValueError, match="ambiguous"):
        infer_source_format("inventory.csv")


def test_infer_source_format_distinguishes_existing_csv_content(tmp_path):
    brightway_csv = make_brightway_delimited(tmp_path, [minimal_activity()], suffix=".csv")
    simapro_csv = make_simapro_csv(tmp_path, [minimal_activity()], filename="simapro.csv")

    assert infer_source_format(brightway_csv) == SOURCE_FORMAT_BRIGHTWAY_CSV
    assert infer_source_format(simapro_csv) == SOURCE_FORMAT_SIMAPRO_CSV


def test_analyze_inventory_reports_unrecognized_content(tmp_path):
    source = tmp_path / "inventory.csv"
    source.write_text("not an inventory\n", encoding="utf-8")

    result = analyze_inventory(path=source)

    assert result.detected_format == ""
    assert result.file_issues[0].code == "format_detection_failed"


def test_analyze_brightway_excel_returns_candidate_summaries(tmp_path):
    workbook = make_brightway_excel(tmp_path, [minimal_activity()])

    result = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cut-off",
        ),
    )

    assert result.detected_software == "brightway"
    assert result.detected_format == SOURCE_FORMAT_BRIGHTWAY_EXCEL
    assert result.source_profile.family == "ecoinvent"
    assert result.source_profile.system_model == "cutoff"
    assert result.file_issues == []
    assert len(result.candidates) == 1
    assert result.candidates[0].name == "test process"
    assert result.candidates[0].reference_product == "test product"
    assert result.candidates[0].description_hint == "Documented foreground dataset."
    assert result.candidates[0].source_hint == ""
    assert result.candidates[0].issues == []


def test_analyze_brightway_excel_extracts_description_and_source_hints(tmp_path):
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                comment="Dataset comment",
                source="Journal article",
            )
        ],
    )

    result = analyze_inventory(path=workbook, source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL)

    assert len(result.candidates) == 1
    assert result.candidates[0].description_hint == "Dataset comment"
    assert result.candidates[0].source_hint == "Journal article"


def test_analyze_brightway_excel_extracts_trailing_source_from_comment(tmp_path):
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                comment=(
                    "This dataset models a foreground process. "
                    "Source: Foteinis et al. (2023). https://doi.org/example"
                )
            )
        ],
    )

    result = analyze_inventory(path=workbook, source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL)

    assert len(result.candidates) == 1
    assert result.candidates[0].description_hint == "This dataset models a foreground process."
    assert result.candidates[0].source_hint == "Foteinis et al. (2023). https://doi.org/example"


def test_analyze_brightway_excel_keeps_comment_when_source_marker_is_not_trailing(tmp_path):
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                comment=("Source: internal screening assumptions. " "This dataset models a foreground process.")
            )
        ],
    )

    result = analyze_inventory(path=workbook, source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL)

    assert len(result.candidates) == 1
    assert (
        result.candidates[0].description_hint
        == "Source: internal screening assumptions. This dataset models a foreground process."
    )
    assert result.candidates[0].source_hint == ""


def test_analyze_brightway_excel_ignores_missing_simapro_category(tmp_path):
    invalid_activity = minimal_activity()
    del invalid_activity["exchanges"][0]["simapro category"]
    workbook = make_brightway_excel(tmp_path, [invalid_activity])

    result = analyze_inventory(path=workbook, source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL)

    assert result.file_issues == []
    assert len(result.candidates) == 1
    assert result.candidates[0].issues == []


def test_analyze_brightway_excel_blocks_dataset_without_comment(tmp_path):
    workbook = make_brightway_excel(
        tmp_path,
        [minimal_activity(comment="   ")],
    )

    result = analyze_inventory(
        path=workbook,
        source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL,
    )

    assert result.file_issues == []
    assert result.has_errors
    assert len(result.candidates) == 1
    comment_issues = [issue for issue in result.candidates[0].issues if "comment" in issue.message]
    assert len(comment_issues) == 1
    assert comment_issues[0].severity == "error"
    assert comment_issues[0].code == "inventory_validation_error"
    assert comment_issues[0].path == "activity[0]"


@pytest.mark.parametrize(
    ("suffix", "source_format"),
    [
        (".xlsx", SOURCE_FORMAT_BRIGHTWAY_EXCEL),
        (".csv", SOURCE_FORMAT_BRIGHTWAY_CSV),
        (".tsv", SOURCE_FORMAT_BRIGHTWAY_TSV),
    ],
)
def test_upload_analysis_decodes_brightway_citations_and_rejoins_long_activity_comments(tmp_path, suffix, source_format):
    from brightpath.formats.brightway_delimited import write_brightway_delimited
    from brightpath.formats.brightway_excel import load_brightway_excel

    source = " Workbook.xlsx::Vehicle components::174 "
    comment = "Reviewed. " * 3380 + "Citation::row 19"
    path = make_brightway_excel(tmp_path, [minimal_activity(comment=comment, source=source)])
    if suffix != ".xlsx":
        path = write_brightway_delimited(load_brightway_excel(path), tmp_path / f"notes{suffix}")
    result = analyze_inventory(path=path, source_format=source_format)
    assert not result.file_issues
    (candidate,) = result.candidates
    assert candidate.description_hint == comment
    assert candidate.source_hint == source.strip()
    assert not candidate.issues


@pytest.mark.parametrize(("suffix", "delimiter"), [(".csv", ","), (".tsv", "\t")])
def test_analysis_validates_the_decoded_delimited_comment(tmp_path, suffix, delimiter):
    path = make_brightway_delimited(tmp_path, [minimal_activity(comment="  ")], delimiter=delimiter, suffix=suffix)
    result = analyze_inventory(path=path)
    assert result.has_errors
    (candidate,) = result.candidates
    assert not candidate.description_hint
    assert any("comment" in issue.message and issue.severity == "error" for issue in candidate.issues)


def test_analyze_brightway_excel_surfaces_non_blocking_validation_warnings(tmp_path):
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "biosphere",
                        "name": "Water, river",
                        "categories": ("natural resource", "in water"),
                        "unit": "cubic meter",
                        "amount": 2.0,
                    }
                ]
            )
        ],
    )

    result = analyze_inventory(path=workbook, source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL)

    assert result.file_issues == []
    assert len(result.candidates) == 1
    assert len(result.candidates[0].issues) == 1
    assert result.candidates[0].issues[0].severity == "warning"
    assert result.candidates[0].issues[0].code == "inventory_validation_warning"
    assert result.candidates[0].issues[0].path == "activity[0]"
    assert "no water release flows were found" in result.candidates[0].issues[0].message


def test_analyze_brightway_csv_returns_candidate_summaries(tmp_path):
    csv_path = make_brightway_delimited(tmp_path, [minimal_activity()], suffix=".csv")

    result = analyze_inventory(
        path=csv_path,
        source_format=SOURCE_FORMAT_BRIGHTWAY_CSV,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cut-off",
        ),
    )

    assert result.detected_software == "brightway"
    assert result.detected_format == SOURCE_FORMAT_BRIGHTWAY_CSV
    assert result.source_profile.system_model == "cutoff"
    assert result.file_issues == []
    assert len(result.candidates) == 1
    assert result.candidates[0].name == "test process"
    assert result.candidates[0].issues == []


def test_analyze_brightway_tsv_returns_candidate_summaries(tmp_path):
    tsv_path = make_brightway_delimited(tmp_path, [minimal_activity()], delimiter="\t", suffix=".tsv")

    result = analyze_inventory(
        path=tsv_path,
        source_format=SOURCE_FORMAT_BRIGHTWAY_TSV,
    )

    assert result.detected_software == "brightway"
    assert result.detected_format == SOURCE_FORMAT_BRIGHTWAY_TSV
    assert result.file_issues == []
    assert len(result.candidates) == 1
    assert result.candidates[0].name == "test process"


def test_analyze_brightway_excel_infers_background_profile_from_catalogs(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
        technosphere=[
            {
                "name": "market for steel",
                "reference_product": "steel",
                "location": "GLO",
                "unit": "kilogram",
            }
        ],
        biosphere=[],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "market for steel",
                        "reference product": "steel",
                        "location": "GLO",
                        "unit": "kilogram",
                        "amount": 2.0,
                    }
                ]
            )
        ],
    )

    result = analyze_inventory(path=workbook, source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL)

    assert result.source_profile == BackgroundProfile(
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
    )
    assert any(issue.code == "background_profile_inferred" for issue in result.file_issues)


def test_analyze_brightway_excel_prefers_latest_cutoff_when_profile_matches_are_tied(tmp_path, monkeypatch):
    directory = tmp_path / "reference_catalogs"
    directory.mkdir(exist_ok=True)
    for version in ("3.9", "3.10"):
        for system_model in ("cutoff", "consequential"):
            write_catalog(
                tmp_path,
                family="ecoinvent",
                version=version,
                system_model=system_model,
                technosphere=[
                    {
                        "name": "market for steel",
                        "reference_product": "steel",
                        "location": "GLO",
                        "unit": "kilogram",
                    }
                ],
                biosphere=[],
            )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "market for steel",
                        "reference product": "steel",
                        "location": "GLO",
                        "unit": "kilogram",
                        "amount": 2.0,
                    }
                ]
            )
        ],
    )

    result = analyze_inventory(path=workbook, source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL)

    assert result.source_profile == BackgroundProfile(
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
    )
    assert len(result.file_issues) == 1
    assert result.file_issues[0].severity == "warning"
    assert result.file_issues[0].code == "background_profile_assumed"
    assert "selected ecoinvent 3.10 cutoff" in result.file_issues[0].message
    assert "override" in result.file_issues[0].suggested_fix


def test_analyze_brightway_excel_flags_missing_background_targets(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
        technosphere=[],
        biosphere=[],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "missing market",
                        "reference product": "missing product",
                        "location": "CH",
                        "unit": "kilogram",
                        "amount": 2.0,
                    },
                    {
                        "type": "biosphere",
                        "name": "mystery flow",
                        "categories": ("air", "urban air close to ground"),
                        "unit": "kilogram",
                        "amount": 1.0,
                    },
                ]
            )
        ],
    )

    result = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cutoff",
        ),
    )

    issue_codes = [issue.code for issue in result.candidates[0].issues]
    assert "unknown_technosphere_target" in issue_codes
    assert "unknown_biosphere_flow" in issue_codes


def test_analyze_brightway_excel_groups_unknown_technosphere_targets_per_candidate(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
        technosphere=[],
        biosphere=[],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "missing market a",
                        "reference product": "missing product a",
                        "location": "CH",
                        "unit": "kilogram",
                        "amount": 2.0,
                    },
                    {
                        "type": "technosphere",
                        "name": "missing market b",
                        "reference product": "missing product b",
                        "location": "RER",
                        "unit": "megajoule",
                        "amount": 3.0,
                    },
                ]
            )
        ],
    )

    result = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cutoff",
        ),
    )

    technosphere_issues = [
        issue for issue in result.candidates[0].issues if issue.code == "unknown_technosphere_target"
    ]
    assert len(technosphere_issues) == 1
    assert "missing market a | missing product a | CH | kilogram" in technosphere_issues[0].message
    assert "missing market b | missing product b | RER | megajoule" in technosphere_issues[0].message
    assert technosphere_issues[0].suggested_fix


def test_analyze_brightway_excel_accepts_additional_foreground_targets(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
        technosphere=[],
        biosphere=[],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "foreground provider",
                        "reference product": "foreground product",
                        "location": "CH",
                        "unit": "kilogram",
                        "amount": 2.0,
                    }
                ]
            )
        ],
    )

    unresolved = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cutoff",
        ),
    )
    assert any(issue.code == "unknown_technosphere_target" for issue in unresolved.candidates[0].issues)

    resolved = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cutoff",
        ),
        additional_foreground_targets=[("foreground provider", "foreground product", "CH", "kilogram")],
    )

    assert all(issue.code != "unknown_technosphere_target" for issue in resolved.candidates[0].issues)


def test_analyze_brightway_excel_fills_missing_foreground_reference_product(tmp_path):
    provider = minimal_activity(
        name="foreground provider",
        **{"reference product": "foreground product"},
    )
    provider["exchanges"][0]["name"] = "foreground provider"
    provider["exchanges"][0]["reference product"] = "foreground product"

    consumer = minimal_activity(
        name="foreground consumer",
        **{"reference product": "consumer product"},
        extra_exchanges=[
            {
                "type": "technosphere",
                "name": "foreground provider",
                "reference product": "",
                "location": "GLO",
                "unit": "kilogram",
                "amount": 2.0,
            }
        ],
    )
    consumer["exchanges"][0]["name"] = "foreground consumer"
    consumer["exchanges"][0]["reference product"] = "consumer product"

    workbook = make_brightway_excel(
        tmp_path,
        [provider, consumer],
    )

    result = analyze_inventory(path=workbook, source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL)

    assert result.candidates[1].issues == []
    assert result.inventory_data[1]["exchanges"][1]["reference product"] == "foreground product"


def test_analyze_brightway_excel_fills_missing_foreground_reference_product_canonically(tmp_path):
    provider = minimal_activity(
        name="Foreground provider",
        **{"reference product": "Foreground product"},
    )
    provider["location"] = "CH"
    provider["exchanges"][0]["name"] = "Foreground provider"
    provider["exchanges"][0]["reference product"] = "Foreground product"
    provider["exchanges"][0]["location"] = "CH"

    consumer = minimal_activity(
        name="foreground consumer",
        **{"reference product": "consumer product"},
        extra_exchanges=[
            {
                "type": "technosphere",
                "name": "  foreground   provider  ",
                "reference product": "",
                "location": "ch",
                "unit": "Kilogram",
                "amount": 2.0,
            }
        ],
    )
    consumer["exchanges"][0]["name"] = "foreground consumer"
    consumer["exchanges"][0]["reference product"] = "consumer product"

    workbook = make_brightway_excel(tmp_path, [provider, consumer])

    result = analyze_inventory(path=workbook, source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL)

    assert result.candidates[1].issues == []
    assert result.inventory_data[1]["exchanges"][1]["name"] == "Foreground provider"
    assert result.inventory_data[1]["exchanges"][1]["reference product"] == "Foreground product"
    assert result.inventory_data[1]["exchanges"][1]["location"] == "CH"
    assert result.inventory_data[1]["exchanges"][1]["unit"] == "kilogram"


def test_analyze_brightway_excel_accepts_canonical_additional_foreground_targets(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
        technosphere=[],
        biosphere=[],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "  foreground provider ",
                        "reference product": " foreground product ",
                        "location": "ch",
                        "unit": "Kilogram",
                        "amount": 2.0,
                    }
                ]
            )
        ],
    )

    resolved = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cutoff",
        ),
        additional_foreground_targets=[("Foreground provider", "Foreground product", "CH", "kilogram")],
    )

    assert all(issue.code != "unknown_technosphere_target" for issue in resolved.candidates[0].issues)
    assert resolved.inventory_data[0]["exchanges"][1]["name"] == "Foreground provider"
    assert resolved.inventory_data[0]["exchanges"][1]["reference product"] == "Foreground product"
    assert resolved.inventory_data[0]["exchanges"][1]["location"] == "CH"
    assert resolved.inventory_data[0]["exchanges"][1]["unit"] == "kilogram"


def test_analyze_brightway_excel_accepts_canonical_background_catalog_targets(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
        technosphere=[
            {
                "name": "market for palladium",
                "reference_product": "palladium",
                "location": "GLO",
                "unit": "kilogram",
            }
        ],
        biosphere=[],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "  Market   for Palladium ",
                        "reference product": "Palladium",
                        "location": "glo",
                        "unit": "Kilogram",
                        "amount": 2.0,
                    }
                ]
            )
        ],
    )

    result = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cutoff",
        ),
    )

    assert all(issue.code != "unknown_technosphere_target" for issue in result.candidates[0].issues)
    assert result.inventory_data[0]["exchanges"][1]["name"] == "market for palladium"
    assert result.inventory_data[0]["exchanges"][1]["reference product"] == "palladium"
    assert result.inventory_data[0]["exchanges"][1]["location"] == "GLO"
    assert result.inventory_data[0]["exchanges"][1]["unit"] == "kilogram"


def test_analyze_brightway_excel_accepts_technosphere_unit_alias_against_catalog(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
        technosphere=[
            {
                "name": "market for sowing",
                "reference_product": "sowing",
                "location": "GLO",
                "unit": "hectare",
            }
        ],
        biosphere=[],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "market for sowing",
                        "reference product": "sowing",
                        "location": "GLO",
                        "unit": "ha",
                        "amount": 2.0,
                    }
                ]
            )
        ],
    )

    result = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cutoff",
        ),
    )

    assert result.candidates[0].issues == []
    assert result.inventory_data[0]["exchanges"][1]["unit"] == "hectare"


def test_analyze_brightway_excel_promotes_legacy_product_field_on_technosphere_exchange(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
        technosphere=[
            {
                "name": "assembly operation, for lorry",
                "reference_product": "assembly operation, for lorry",
                "location": "RER",
                "unit": "kilogram",
            }
        ],
        biosphere=[],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "assembly operation, for lorry",
                        "product": "assembly operation, for lorry",
                        "location": "RER",
                        "unit": "kilogram",
                        "amount": 2.0,
                    }
                ]
            )
        ],
    )

    result = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cutoff",
        ),
    )

    assert result.candidates[0].issues == []
    assert result.inventory_data[0]["exchanges"][1]["reference product"] == "assembly operation, for lorry"


def test_analyze_brightway_excel_accepts_person_kilometer_unit_alias_against_catalog(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
        technosphere=[
            {
                "name": "transport, tram",
                "reference_product": "transport, tram",
                "location": "CH",
                "unit": "person-kilometer",
            }
        ],
        biosphere=[],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "transport, tram",
                        "reference product": "transport, tram",
                        "location": "CH",
                        "unit": "person kilometer",
                        "amount": 2.0,
                    }
                ]
            )
        ],
    )

    result = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cutoff",
        ),
    )

    assert result.candidates[0].issues == []
    assert result.inventory_data[0]["exchanges"][1]["unit"] == "person-kilometer"


def test_analyze_brightway_excel_fills_missing_catalog_reference_product(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
        technosphere=[
            {
                "name": "market for steel",
                "reference_product": "steel",
                "location": "CH",
                "unit": "kilogram",
            }
        ],
        biosphere=[],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "market for steel",
                        "reference product": "",
                        "location": "CH",
                        "unit": "kilogram",
                        "amount": 2.0,
                    }
                ]
            )
        ],
    )

    result = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cutoff",
        ),
    )

    assert result.candidates[0].issues == []
    assert result.inventory_data[0]["exchanges"][1]["reference product"] == "steel"


def test_analyze_brightway_excel_fills_missing_production_reference_product(tmp_path):
    activity = minimal_activity(
        name="foreground provider",
        **{"reference product": "foreground product"},
    )
    activity["exchanges"][0]["name"] = "foreground provider"
    activity["exchanges"][0]["reference product"] = ""

    workbook = make_brightway_excel(tmp_path, [activity])

    result = analyze_inventory(path=workbook, source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL)

    assert result.candidates[0].issues == []
    assert result.inventory_data[0]["exchanges"][0]["reference product"] == "foreground product"


def test_analyze_brightway_excel_normalizes_biosphere_aliases_before_link_check(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
        technosphere=[],
        biosphere=[
            {
                "name": "Particulate Matter, < 2.5 um",
                "categories": ["air", "urban air close to ground"],
                "unit": "kilogram",
            }
        ],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "biosphere",
                        "name": "Particulates, < 2.5 um",
                        "categories": ("air", "urban air close to ground"),
                        "unit": "kilogram",
                        "amount": 0.1,
                    }
                ]
            )
        ],
    )

    result = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.10",
            system_model="cutoff",
        ),
    )

    assert all(issue.code != "unknown_biosphere_flow" for issue in result.candidates[0].issues)
    assert result.inventory_data[0]["exchanges"][1]["name"] == "Particulate Matter, < 2.5 um"


def test_analyze_brightway_excel_maps_biosphere_alias_to_selected_catalog_name(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.8",
        system_model="cutoff",
        technosphere=[],
        biosphere=[
            {
                "name": "Selenium",
                "categories": ["air", "non-urban air or from high stacks"],
                "unit": "kilogram",
            }
        ],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "biosphere",
                        "name": "Selenium IV",
                        "categories": ("air", "non-urban air or from high stacks"),
                        "unit": "kilogram",
                        "amount": 0.1,
                    }
                ]
            )
        ],
    )

    result = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.8",
            system_model="cutoff",
        ),
    )

    assert all(issue.code != "unknown_biosphere_flow" for issue in result.candidates[0].issues)
    assert result.inventory_data[0]["exchanges"][1]["name"] == "Selenium"


def test_analyze_brightway_excel_applies_supplemental_biosphere_aliases(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.12",
        system_model="cutoff",
        technosphere=[],
        biosphere=[
            {
                "name": "Propylene",
                "categories": ["air", "urban air close to ground"],
                "unit": "kilogram",
            }
        ],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "biosphere",
                        "name": "Propene",
                        "categories": ("air", "urban air close to ground"),
                        "unit": "kilogram",
                        "amount": 0.1,
                    }
                ]
            )
        ],
    )

    result = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="ecoinvent",
            version="3.12",
            system_model="cutoff",
        ),
    )

    assert all(issue.code != "unknown_biosphere_flow" for issue in result.candidates[0].issues)
    assert result.inventory_data[0]["exchanges"][1]["name"] == "Propylene"


def test_analyze_brightway_excel_accepts_uvek_catalog_with_external_biosphere_reference(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="uvek",
        version="2025",
        system_model="cutoff",
        technosphere=[
            {
                "name": "market for steel",
                "reference_product": "steel",
                "location": "CH",
                "unit": "kilogram",
            }
        ],
        biosphere=[
            {
                "name": "Carbon dioxide, fossil",
                "categories": ["air"],
                "unit": "kilogram",
            }
        ],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "market for steel",
                        "reference product": "steel",
                        "location": "CH",
                        "unit": "kilogram",
                        "amount": 2.0,
                    },
                    {
                        "type": "biosphere",
                        "name": "Carbon dioxide, fossil",
                        "categories": ("air",),
                        "unit": "kilogram",
                        "amount": 1.0,
                    },
                ]
            )
        ],
    )

    result = analyze_inventory(
        path=workbook,
        source_profile=BackgroundProfile(
            family="uvek",
            version="2025",
            system_model="cutoff",
        ),
    )

    assert result.file_issues == []
    assert result.candidates[0].issues == []


def test_analyze_brightway_excel_keeps_structural_validation_errors_blocking(tmp_path):
    invalid_activity = minimal_activity()
    invalid_activity["exchanges"][0]["unit"] = "made-up unit"
    workbook = make_brightway_excel(tmp_path, [invalid_activity])

    result = analyze_inventory(path=workbook, source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL)

    assert result.file_issues == []
    assert len(result.candidates) == 1
    assert len(result.candidates[0].issues) == 1
    assert result.candidates[0].issues[0].severity == "error"
    assert result.candidates[0].issues[0].code == "inventory_validation_error"
    assert "unknown exchange unit" in result.candidates[0].issues[0].message


def test_validate_inventory_raises_for_unknown_background_targets(tmp_path, monkeypatch):
    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.10",
        system_model="cutoff",
        technosphere=[],
        biosphere=[],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "missing market",
                        "reference product": "missing product",
                        "location": "CH",
                        "unit": "kilogram",
                        "amount": 2.0,
                    }
                ]
            )
        ],
    )

    try:
        validate_inventory(
            path=workbook,
            source_profile=BackgroundProfile(
                family="ecoinvent",
                version="3.10",
                system_model="cutoff",
            ),
        )
    except InventoryValidationError as exc:
        assert exc.result.candidates[0].issues[0].code == "unknown_technosphere_target"
        assert "Technosphere exchanges do not match" in str(exc)
    else:
        raise AssertionError("InventoryValidationError was not raised")


def test_validate_inventory_raises_when_background_catalog_is_missing(tmp_path, monkeypatch):
    directory = tmp_path / "reference_catalogs"
    directory.mkdir()
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    workbook = make_brightway_excel(
        tmp_path,
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "technosphere",
                        "name": "market for steel",
                        "reference product": "steel",
                        "location": "GLO",
                        "unit": "kilogram",
                        "amount": 2.0,
                    }
                ]
            )
        ],
    )

    try:
        validate_inventory(
            path=workbook,
            source_profile=BackgroundProfile(
                family="ecoinvent",
                version="3.5",
                system_model="cutoff",
            ),
        )
    except InventoryValidationError as exc:
        assert exc.result.file_issues[0].code == "background_catalog_missing"
        assert "No local reference catalog is available" in str(exc)
    else:
        raise AssertionError("InventoryValidationError was not raised")


def test_analyze_simapro_csv_returns_candidate_summaries(tmp_path):
    filepath = make_simapro_csv(tmp_path, [minimal_activity()])

    result = analyze_inventory(
        path=filepath,
        source_context=simapro_context(),
    )

    assert result.detected_software == "simapro"
    assert result.detected_format == SOURCE_FORMAT_SIMAPRO_CSV
    assert result.file_issues == []
    assert len(result.candidates) == 1
    assert result.candidates[0].name == "test process"
    assert result.candidates[0].reference_product == "test product"
    assert result.candidates[0].location == "GLO"


def test_analyze_simapro_csv_surfaces_validation_warnings_from_converted_inventory(tmp_path, monkeypatch):
    from brightpath.analysis import analyzer as analysis_analyzer

    filepath = tmp_path / "inventory.csv"
    filepath.write_text("fake simapro content", encoding="utf-8")
    inventory_data = [
        minimal_activity(
            extra_exchanges=[
                {
                    "type": "biosphere",
                    "name": "Water, river",
                    "categories": ("natural resource", "in water"),
                    "unit": "cubic meter",
                    "amount": 2.0,
                }
            ]
        )
    ]

    class FakeSimaProInventory:
        data = inventory_data
        database_parameters = []
        project_parameters = []

        @classmethod
        def from_csv(cls, *args, **kwargs):
            return cls()

        def validate(self, **kwargs):
            return type("Report", (), {"issues": []})()

    monkeypatch.setattr(analysis_analyzer, "SimaProInventory", FakeSimaProInventory)

    result = analyze_inventory(
        path=filepath,
        source_format=SOURCE_FORMAT_SIMAPRO_CSV,
        source_context=simapro_context(),
    )

    assert result.file_issues == []
    assert len(result.candidates) == 1
    assert any(
        issue.code == "inventory_validation_warning" and "no water release flows were found" in issue.message
        for issue in result.candidates[0].issues
    )


def test_analyze_simapro_csv_validates_background_links_from_converted_inventory(tmp_path, monkeypatch):
    from brightpath.analysis import analyzer as analysis_analyzer

    directory = write_catalog(
        tmp_path,
        family="ecoinvent",
        version="3.9",
        system_model="cutoff",
        technosphere=[],
        biosphere=[],
    )
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(directory))
    filepath = tmp_path / "inventory.csv"
    filepath.write_text("fake simapro content", encoding="utf-8")
    inventory_data = [
        minimal_activity(
            extra_exchanges=[
                {
                    "type": "technosphere",
                    "name": "missing market",
                    "reference product": "missing product",
                    "location": "CH",
                    "unit": "kilogram",
                    "amount": 2.0,
                }
            ]
        )
    ]

    class FakeSimaProInventory:
        data = inventory_data
        database_parameters = []
        project_parameters = []

        @classmethod
        def from_csv(cls, *args, **kwargs):
            return cls()

        def validate(self, **kwargs):
            return type("Report", (), {"issues": []})()

    monkeypatch.setattr(analysis_analyzer, "SimaProInventory", FakeSimaProInventory)

    result = analyze_inventory(
        path=filepath,
        source_format=SOURCE_FORMAT_SIMAPRO_CSV,
        source_context=simapro_context(),
    )

    assert len(result.candidates) == 1
    assert any(issue.code == "unknown_technosphere_target" for issue in result.candidates[0].issues)


def test_analyze_simapro_csv_uses_exact_injected_311_biosphere_catalog(tmp_path):
    context = simapro_context("3.11")
    flow_identity = (
        "Release-specific flow",
        ("air", "urban air close to ground"),
        "kilogram",
    )
    filepath = SimaProInventory.from_data(
        [
            minimal_activity(
                extra_exchanges=[
                    {
                        "type": "biosphere",
                        "name": flow_identity[0],
                        "categories": flow_identity[1],
                        "unit": flow_identity[2],
                        "amount": 2.0,
                    }
                ]
            )
        ],
        context=context,
    ).write_csv(tmp_path / "exact-311.csv", validate=False)
    provider = InMemoryCatalogProvider(
        technosphere=(TechnosphereCatalog(context.background.technosphere, set()),),
        biosphere=(BiosphereCatalog(context.background.biosphere, {flow_identity}),),
    )

    result = analyze_inventory(
        path=filepath,
        source_context=context,
        catalog_provider=provider,
    )

    assert result.source_profile == BackgroundProfile("ecoinvent", "3.11", "cutoff")
    assert result.source_context == context
    assert result.file_issues == []
    assert result.candidates[0].issues == []
    exchange = result.inventory_data[0]["exchanges"][1]
    assert (exchange["name"], exchange["categories"], exchange["unit"]) == flow_identity


def test_analyze_simapro_csv_infers_unique_biosphere_catalog(tmp_path, monkeypatch):
    from brightpath.analysis import analyzer as analysis_analyzer

    filepath = tmp_path / "inventory.csv"
    filepath.write_text("fake simapro content", encoding="utf-8")
    flow_identity = (
        "Release-specific flow",
        ("air", "urban air close to ground"),
        "kilogram",
    )
    inventory_data = [
        minimal_activity(
            extra_exchanges=[
                {
                    "type": "biosphere",
                    "name": flow_identity[0],
                    "categories": flow_identity[1],
                    "unit": flow_identity[2],
                    "amount": 2.0,
                }
            ]
        )
    ]

    class FakeSimaProInventory:
        data = inventory_data
        database_parameters = []
        project_parameters = []

        @classmethod
        def from_csv(cls, *args, **kwargs):
            return cls()

        def validate(self, **kwargs):
            return type("Report", (), {"issues": []})()

    monkeypatch.setattr(analysis_analyzer, "SimaProInventory", FakeSimaProInventory)
    source_profile = BackgroundProfile("ecoinvent", "3.9", "cutoff")
    technosphere = source_profile.to_technosphere_profile()
    biosphere_39 = BiosphereProfile("ecoinvent", "3.9")
    biosphere_311 = BiosphereProfile("ecoinvent", "3.11")
    provider = InMemoryCatalogProvider(
        technosphere=(TechnosphereCatalog(technosphere, set()),),
        biosphere=(
            BiosphereCatalog(
                biosphere_39,
                {("Another flow", ("air",), "kilogram")},
            ),
            BiosphereCatalog(biosphere_311, {flow_identity}),
        ),
    )

    result = analyze_inventory(
        path=filepath,
        source_format=SOURCE_FORMAT_SIMAPRO_CSV,
        source_profile=source_profile,
        catalog_provider=provider,
    )

    assert result.source_context is not None
    assert result.source_context.background.biosphere == biosphere_311
    assert len(result.candidates) == 1
    assert result.candidates[0].issues == []
    assert "simapro_biosphere_profile_inferred" in {issue.code for issue in result.file_issues}


def test_analyze_simapro_csv_reports_ambiguous_biosphere_catalogs(tmp_path, monkeypatch):
    from brightpath.analysis import analyzer as analysis_analyzer

    filepath = tmp_path / "inventory.csv"
    filepath.write_text("fake simapro content", encoding="utf-8")
    flow_identity = (
        "Shared flow",
        ("air", "urban air close to ground"),
        "kilogram",
    )
    inventory_data = [
        minimal_activity(
            extra_exchanges=[
                {
                    "type": "biosphere",
                    "name": flow_identity[0],
                    "categories": flow_identity[1],
                    "unit": flow_identity[2],
                    "amount": 2.0,
                }
            ]
        )
    ]

    class FakeSimaProInventory:
        data = inventory_data
        database_parameters = []
        project_parameters = []

        @classmethod
        def from_csv(cls, *args, **kwargs):
            return cls()

        def validate(self, **kwargs):
            return type("Report", (), {"issues": []})()

    monkeypatch.setattr(analysis_analyzer, "SimaProInventory", FakeSimaProInventory)
    source_profile = BackgroundProfile("ecoinvent", "3.9", "cutoff")
    technosphere = source_profile.to_technosphere_profile()
    provider = InMemoryCatalogProvider(
        technosphere=(TechnosphereCatalog(technosphere, set()),),
        biosphere=tuple(
            BiosphereCatalog(BiosphereProfile("ecoinvent", version), {flow_identity}) for version in ("3.9", "3.11")
        ),
    )

    result = analyze_inventory(
        path=filepath,
        source_format=SOURCE_FORMAT_SIMAPRO_CSV,
        source_profile=source_profile,
        catalog_provider=provider,
    )

    assert result.source_context is None
    assert result.inventory_data == []
    assert result.candidates == []
    assert [issue.code for issue in result.file_issues] == ["simapro_biosphere_profile_ambiguous"]


def test_analyze_simapro_csv_reports_unmatched_biosphere_catalogs(tmp_path, monkeypatch):
    from brightpath.analysis import analyzer as analysis_analyzer

    filepath = tmp_path / "inventory.csv"
    filepath.write_text("fake simapro content", encoding="utf-8")
    inventory_data = [
        minimal_activity(
            extra_exchanges=[
                {
                    "type": "biosphere",
                    "name": "Unmatched flow",
                    "categories": ("air",),
                    "unit": "kilogram",
                    "amount": 2.0,
                }
            ]
        )
    ]

    class FakeSimaProInventory:
        data = inventory_data
        database_parameters = []
        project_parameters = []

        @classmethod
        def from_csv(cls, *args, **kwargs):
            return cls()

        def validate(self, **kwargs):
            return type("Report", (), {"issues": []})()

    monkeypatch.setattr(analysis_analyzer, "SimaProInventory", FakeSimaProInventory)
    source_profile = BackgroundProfile("ecoinvent", "3.9", "cutoff")
    provider = InMemoryCatalogProvider(
        technosphere=(TechnosphereCatalog(source_profile.to_technosphere_profile(), set()),),
        biosphere=(
            BiosphereCatalog(
                BiosphereProfile("ecoinvent", "3.9"),
                {("Known flow", ("air",), "kilogram")},
            ),
        ),
    )

    result = analyze_inventory(
        path=filepath,
        source_format=SOURCE_FORMAT_SIMAPRO_CSV,
        source_profile=source_profile,
        catalog_provider=provider,
    )

    assert result.source_context is None
    assert result.inventory_data == []
    assert result.candidates == []
    assert [issue.code for issue in result.file_issues] == ["simapro_biosphere_profile_not_inferred"]


def test_analyze_simapro_csv_requires_exact_context_or_complete_profile_before_parsing(tmp_path):
    filepath = make_simapro_csv(tmp_path, [minimal_activity()])

    result = analyze_inventory(
        path=filepath,
        source_format=SOURCE_FORMAT_SIMAPRO_CSV,
        source_profile=BackgroundProfile("ecoinvent", "3.11", ""),
    )

    assert result.inventory_data == []
    assert result.candidates == []
    assert [issue.code for issue in result.file_issues] == ["simapro_source_context_required"]


def test_analyze_simapro_csv_rejects_conflicting_legacy_profile(tmp_path):
    filepath = make_simapro_csv(tmp_path, [minimal_activity()])

    result = analyze_inventory(
        path=filepath,
        source_format=SOURCE_FORMAT_SIMAPRO_CSV,
        source_context=simapro_context("3.11"),
        source_profile=BackgroundProfile("ecoinvent", "3.9", "consequential"),
    )

    assert result.inventory_data == []
    assert result.candidates == []
    assert [issue.code for issue in result.file_issues] == ["simapro_source_profile_conflict"]
    assert "version, system_model" in result.file_issues[0].message


def test_analyze_simapro_csv_reports_invalid_application_catalog_provider(tmp_path, monkeypatch):
    filepath = make_simapro_csv(tmp_path, [minimal_activity()])
    catalog_directory = tmp_path / "catalogs"
    catalog_directory.mkdir()
    (catalog_directory / "RESOURCE_MANIFEST.json").write_text("{not-json", encoding="utf-8")
    monkeypatch.setenv("BRIGHTPATH_REFERENCE_DIR", str(catalog_directory))

    result = analyze_inventory(
        path=filepath,
        source_format=SOURCE_FORMAT_SIMAPRO_CSV,
        source_context=simapro_context(),
    )

    assert result.inventory_data == []
    assert result.candidates == []
    assert [issue.code for issue in result.file_issues] == ["simapro_biosphere_catalog_invalid"]


def test_analyze_simapro_csv_reports_missing_exact_biosphere_catalog(tmp_path):
    filepath = make_simapro_csv(tmp_path, [minimal_activity()])

    result = analyze_inventory(
        path=filepath,
        source_format=SOURCE_FORMAT_SIMAPRO_CSV,
        source_context=simapro_context("3.11"),
        catalog_provider=InMemoryCatalogProvider(),
    )

    assert result.inventory_data == []
    assert result.candidates == []
    assert [issue.code for issue in result.file_issues] == ["simapro_biosphere_catalog_missing"]


def test_analyze_simapro_csv_attaches_duplicate_identity_errors(tmp_path):
    filepath = make_simapro_csv(
        tmp_path,
        [minimal_activity(code="first"), minimal_activity(code="second")],
        filename="duplicates.csv",
    )

    result = analyze_inventory(
        path=filepath,
        source_format=SOURCE_FORMAT_SIMAPRO_CSV,
        source_context=simapro_context(),
    )

    assert result.file_issues == []
    assert len(result.candidates) == 2
    assert all(candidate.issues for candidate in result.candidates)
    assert all(candidate.issues[0].code == "duplicate_dataset_identity" for candidate in result.candidates)


def test_analyze_inventory_reports_missing_file_as_file_error(tmp_path):
    missing = tmp_path / "missing.xlsx"

    result = analyze_inventory(path=missing, source_format=SOURCE_FORMAT_BRIGHTWAY_EXCEL)

    assert len(result.file_issues) == 1
    assert result.file_issues[0].code == "brightway_excel_parse_failed"
    assert "could not be found" in result.file_issues[0].message
