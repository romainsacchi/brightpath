from copy import deepcopy

import pytest
from bw2io import ExcelImporter
from bw2io.strategies import link_iterable_by_fields

from brightpath.core import BackgroundContext, BiosphereProfile, FormatProfile, InventoryContext, TechnosphereProfile
from brightpath.formats.brightway_delimited import load_brightway_delimited, write_brightway_delimited
from brightpath.formats.brightway_excel import load_brightway_excel, write_brightway_excel
from brightpath.models import InventoryDocument


def database_document(profile):
    supplier = {
        "name": "foreground supplier",
        "reference product": "service",
        "location": "CH",
        "unit": "unit",
    }
    background = {**supplier, "name": "background supplier"}
    biosphere = {"name": "Synthetic emission", "categories": ("air",), "unit": "kilogram"}
    exchanges = [
        {**supplier, "type": "production", "amount": 1, "database": "old-foreground"},
        {**background, "type": "technosphere", "amount": 2},
        {**biosphere, "type": "biosphere", "amount": 3},
        {**background, "type": "technosphere", "amount": 4, "database": "custom-background"},
        {**biosphere, "type": "biosphere", "amount": 5, "database": "biosphere3"},
        {**background, "type": "technosphere", "amount": 6, "input": ("key-background", "code")},
    ]
    consumer = {**supplier, "name": "foreground consumer"}
    return InventoryDocument(
        data=[
            {**supplier, "exchanges": exchanges},
            {
                **consumer,
                "exchanges": [
                    {**consumer, "type": "production", "amount": 1},
                    {**supplier, "type": "technosphere", "amount": 7, "database": "old-foreground"},
                    {**supplier, "type": "substitution", "amount": -1},
                ],
            },
        ],
        context=InventoryContext(
            format=FormatProfile("brightway_excel"),
            background=BackgroundContext(profile, BiosphereProfile("ecoinvent", "3.10.1")),
        ),
        database_name="clic-test-package",
    )


@pytest.mark.parametrize("suffix", [".xlsx", ".csv", ".tsv"])
@pytest.mark.parametrize(
    "profile",
    [
        TechnosphereProfile("ecoinvent", "3.12", "cutoff"),
        TechnosphereProfile("ecoinvent", "3.10.1", "cutoff"),
        TechnosphereProfile("ecoinvent", "3.11", "consequential"),
        TechnosphereProfile("uvek", "2025", "cutoff"),
    ],
)
def test_brightway_database_labels_round_trip_without_mutation(tmp_path, suffix, profile):
    document = database_document(profile)
    original = deepcopy(document.data)
    writer = write_brightway_excel if suffix == ".xlsx" else write_brightway_delimited
    reader = load_brightway_excel if suffix == ".xlsx" else load_brightway_delimited

    first = reader(writer(document, tmp_path / f"inventory{suffix}"))
    second = reader(writer(first, tmp_path / f"again{suffix}"))

    assert document.data == original
    assert [exchange["database"] for activity in first.data for exchange in activity["exchanges"]] == [
        exchange["database"] for activity in second.data for exchange in activity["exchanges"]
    ]
    assert first.context.background == document.context.background
    assert [exchange["database"] for exchange in first.data[0]["exchanges"]] == [
        "clic-test-package",
        f"{profile.family}-{profile.version}-{profile.system_model}",
        "biosphere",
        "custom-background",
        "biosphere3",
        "key-background",
    ]
    assert {exchange["database"] for exchange in first.data[1]["exchanges"]} == {"clic-test-package"}
    assert [exchange["amount"] for exchange in first.data[0]["exchanges"]] == [1, 2, 3, 4, 5, 6]


def test_excel_importer_can_link_all_labelled_dependencies(tmp_path):
    document = database_document(TechnosphereProfile("ecoinvent", "3.12", "cutoff"))
    path = write_brightway_excel(document, tmp_path / "inventory.xlsx")
    importer = ExcelImporter(path)
    importer.apply_strategies()
    targets = []
    for activity in document.data:
        for exchange in activity["exchanges"]:
            if exchange["type"] == "production" or exchange["name"].startswith("foreground"):
                continue
            database = exchange.get("database") or (
                exchange["input"][0]
                if exchange.get("input")
                else "biosphere" if exchange["type"] == "biosphere" else "ecoinvent-3.12-cutoff"
            )
            targets.append({**exchange, "database": database, "code": f"target-{exchange['amount']}"})
    importer.data = link_iterable_by_fields(
        importer.data,
        other=targets,
        fields=["name", "reference product", "location", "unit", "categories", "database"],
    )

    assert not list(importer.unlinked)
    consumer_link = importer.data[1]["exchanges"][1]
    assert consumer_link["input"][0] == "clic-test-package"


@pytest.mark.parametrize("suffix", [".xlsx", ".csv", ".tsv"])
def test_partial_brightway_exports_retain_the_unbundled_foreground_code(tmp_path, suffix):
    profile = TechnosphereProfile("ecoinvent", "3.10", "cutoff")
    source = database_document(profile)
    supplier, consumer = source.data
    code = "c9cbe095ba8a451eb580e0e354ace63b"
    exchange = consumer["exchanges"][1]
    numeric_comment = 0.47195999999999994
    assert float(format(numeric_comment, ".16g")) != numeric_comment
    exchange.update(input=[source.database_name, code], comment=numeric_comment)
    exchange.pop("database", None)
    # This pointer cannot be reconstructed when only the consumer is shipped.
    assert exchange["name"] == supplier["name"]
    external = {**exchange, "name": "unrelated", "input": ("another inventory", "external")}
    conflict = {**exchange, "database": "other", "comment": "Documented purchase\nwith a trailing space "}
    consumer["exchanges"] = [consumer["exchanges"][0], exchange, external, conflict]
    original = deepcopy(consumer)
    doc = InventoryDocument(data=[consumer], context=source.context, database_name=source.database_name)
    writer = write_brightway_excel if suffix == ".xlsx" else write_brightway_delimited
    reader = load_brightway_excel if suffix == ".xlsx" else load_brightway_delimited
    first = reader(writer(doc, tmp_path / f"consumer{suffix}"))
    second = reader(writer(first, tmp_path / f"repeated{suffix}"))
    for document in (first, second):
        production, purchase, remote, mismatch = document.data[0]["exchanges"]
        assert production["database"] == source.database_name
        assert purchase["database"] == source.database_name
        assert purchase["input"] == (source.database_name, code)
        assert purchase["comment"] == numeric_comment
        assert "input" not in remote and remote["database"] == "another inventory"
        assert "input" not in mismatch and mismatch["database"] == "other"
        assert mismatch["comment"] == conflict["comment"]
    assert doc.data == [original]


@pytest.mark.parametrize("size", [32_767, 33_962, 70_000])
def test_excel_preserves_complete_activity_comments_and_their_neighbours(tmp_path, size):
    from openpyxl import load_workbook

    source = database_document(TechnosphereProfile("uvek", "2025", "cutoff"))
    data = source.data
    text = "Reviewed source " + "é" * (size - 25) + " evidence"
    assert len(text) == size
    data[0].update(comment=text, provenance="original")
    data[1]["comment"] = " Follow-up " * 3900
    before = deepcopy(data)
    doc = source.replace(data=data)
    path = write_brightway_excel(doc, tmp_path / "long.xlsx")
    loaded = load_brightway_excel(path)
    again = load_brightway_excel(write_brightway_excel(loaded, tmp_path / "again.xlsx"))
    for candidate in (loaded, again):
        assert [d["comment"] for d in candidate.data] == [text, data[1]["comment"]]
        assert candidate.data[0]["provenance"] == "original"
        assert not any(key.startswith("comment (continued") for d in candidate.data for key in d)
    assert doc.data == before
    # Readers that only consume two metadata columns still have every part.
    with path.open("rb") as stream:
        workbook = load_workbook(stream, read_only=True)
        comments = [row[1] for row in workbook.active.values if str(row[0]).startswith("comment")]
        workbook.close()
    assert comments[0] == text[:32_767]
    assert "".join(comments[: (size + 32_766) // 32_767]) == text


def test_excel_does_not_replace_an_existing_file_with_truncated_data(tmp_path):
    from brightpath.exceptions import ExcelSerializationError

    source = database_document(TechnosphereProfile("uvek", "2025", "cutoff"))
    data = source.data
    path = tmp_path / "existing.xlsx"
    path.write_bytes(b"original")
    data[0]["exchanges"][0]["comment"] = "x" * 32_768
    with pytest.raises(ExcelSerializationError, match="comment"):
        write_brightway_excel(source.replace(data=data), path)
    assert path.read_bytes() == b"original"
    assert list(tmp_path.iterdir()) == [path]


def test_excel_rejects_missing_or_conflicting_activity_comment_parts(tmp_path):
    from openpyxl import load_workbook
    from brightpath.exceptions import ExcelSerializationError

    source = database_document(TechnosphereProfile("uvek", "2025", "cutoff"))
    data = source.data
    data[0]["comment"] = "x" * 33_962
    path = write_brightway_excel(source.replace(data=data), tmp_path / "long.xlsx")
    workbook = load_workbook(path)
    sheet = workbook.active
    part = next(row for row in sheet if row[0].value == "comment (continued 2 of 2)")
    part[1].value = None
    workbook.save(path)
    workbook.close()
    with pytest.raises(ValueError, match="comment"):
        load_brightway_excel(path)
    data[0]["comment (continued 2 of 2)"] = "user metadata"
    with pytest.raises(ExcelSerializationError, match="comment"):
        write_brightway_excel(source.replace(data=data), tmp_path / "conflict.xlsx")


@pytest.mark.parametrize("suffix", [".xlsx", ".csv", ".tsv"])
def test_brightway_comments_with_workbook_references_are_text(tmp_path, suffix):
    source = database_document(TechnosphereProfile("uvek", "2025", "cutoff"))
    data = source.data
    text = "Reviewed source file.xlsx::Vehicle components::174."
    data[0]["comment"] = text
    data[0]["source"] = "Original provenance: "
    data[1]["source"] = text
    data[1]["exchanges"][1]["comment"] = text + " "
    doc = source.replace(data=data)
    write = write_brightway_excel if suffix == ".xlsx" else write_brightway_delimited
    read = load_brightway_excel if suffix == ".xlsx" else load_brightway_delimited
    first = read(write(doc, tmp_path / f"links{suffix}"))
    second = read(write(first, tmp_path / f"again{suffix}"))
    for loaded in (first.data, second.data):
        assert loaded[0]["comment"] == text
        assert loaded[0]["source"] == "Original provenance: "
        assert loaded[1]["source"] == text
        assert loaded[1]["exchanges"][1]["comment"] == text + " "
        assert loaded[0]["exchanges"][2]["categories"] == ("air",)
    assert doc.data == data
