from uuid import UUID

import pytest
from openpyxl import Workbook

from brightpath.background.catalogs import DirectoryCatalogProvider
from brightpath.core.context import BiosphereProfile, TechnosphereProfile
from brightpath.models import BackgroundProfile
from scripts.catalog_from_ecoinvent_overview import build_catalog


def _overview(tmp_path, *, combined, with_ids):
    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "Cut-Off AO" if combined else "activity overview"
    coverage = ["Activity UUID", "Activity Name", "Geography", "Product Name", "Unit", "Cut-Off Classification"]
    row = [str(UUID(int=1)), "production", "WECC, US only", "product", "kg", "allocatable product"]
    if combined:
        coverage.append("Product UUID")
        row.append(str(UUID(int=2)))
    sheet.append(coverage)
    sheet.append(row)
    elementary = workbook.create_sheet("Elementary Exchanges")
    elementary.append(["Name", "Compartment", "Subcompartment", "Unit Name", "ID"])
    elementary.append(["flow", "air", "unspecified", "kg", str(UUID(int=3)) if with_ids else None])
    intermediate = workbook.create_sheet("IntermediateExchanges")
    intermediate.append(["Name", "Unit", "ID"])
    intermediate.append(["product", "kg", str(UUID(int=2)) if with_ids else None])
    path = tmp_path / "publisher.xlsx"
    workbook.save(path)
    return path


@pytest.mark.parametrize(("combined", "with_ids"), [(False, False), (False, True), (True, True)])
def test_publisher_overview_to_local_identity_catalog(tmp_path, combined, with_ids):
    workbook = _overview(tmp_path, combined=combined, with_ids=with_ids)
    profile = BackgroundProfile("ecoinvent", "3.5", "cutoff")
    output = tmp_path / "catalogs"
    build_catalog(workbook, profile, output)
    provider = DirectoryCatalogProvider(output)
    supplier = ("production", "product", "US-WECC", "kilogram")
    flow = ("flow", ("air",), "kilogram")
    tech = provider.load_technosphere(TechnosphereProfile("ecoinvent", "3.5", "cutoff"))
    bio = provider.load_biosphere(BiosphereProfile("ecoinvent", "3.5"))
    assert tech.identities == {supplier}
    assert bio.identities == {flow}
    assert dict(tech.references) == ({supplier: (str(UUID(int=1)), str(UUID(int=2)))} if with_ids else {})
    assert dict(bio.references) == ({flow: str(UUID(int=3))} if with_ids else {})


def test_overview_cannot_be_labelled_as_a_different_system_model(tmp_path):
    workbook = _overview(tmp_path, combined=False, with_ids=True)
    with pytest.raises(ValueError, match="requested apos"):
        build_catalog(workbook, BackgroundProfile("ecoinvent", "3.5", "apos"), tmp_path / "catalogs")


def test_correspondence_import_uses_one_explicit_release_and_external_biosphere(tmp_path):
    from brightpath.background.catalogs import BiosphereCatalog, InMemoryCatalogProvider

    workbook = Workbook()
    sheet = workbook.active
    sheet.title = "APOS"
    cols = ["Activity UUID", "Activity Name", "Product UUID", "Product Name", "Geography", "Unit"]
    sheet.append(["3.10", None, None, None, None, None, "3.10.1"])
    sheet.append(cols + cols)
    old = [str(UUID(int=10)), "the old dataset", str(UUID(int=11)), "product", "CH", "kg"]
    new = [str(UUID(int=20)), "the new dataset", str(UUID(int=21)), "product", "DE", "kg"]
    sheet.append(old + new)
    missing_geography = [*new]
    missing_geography[4] = None
    sheet.append([None] * len(cols) + missing_geography)
    sheet.append([None] * len(cols) + [str(UUID(int=30)), "new only", str(UUID(int=31)), "another", "DE", "kg"])
    path = tmp_path / "correspondence.xlsx"
    workbook.save(path)
    p = BiosphereProfile("ecoinvent", "3.10.1")
    flow = ("flow", ("air",), "kilogram")
    biosphere = InMemoryCatalogProvider(biosphere=[BiosphereCatalog(p, {flow})])
    output = tmp_path / "catalogs"
    with pytest.warns(UserWarning, match="no geography for 3.10.1"):
        build_catalog(path, BackgroundProfile("ecoinvent", "3.10.1", "apos"), output, biosphere_provider=biosphere)
    provider = DirectoryCatalogProvider(output)
    catalog = provider.load_technosphere(TechnosphereProfile("ecoinvent", "3.10.1", "apos"))
    assert catalog.identities == {
        ("the new dataset", "product", "DE", "kilogram"),
        ("new only", "another", "DE", "kilogram"),
    }
    assert provider.load_biosphere(p).identities == {flow}
    with pytest.raises(ValueError, match="does not identify an exact 3.11"):
        build_catalog(path, BackgroundProfile("ecoinvent", "3.11", "apos"), output, biosphere_provider=biosphere)
