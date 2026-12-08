from uuid import UUID

import pytest

from brightpath.background import execute_background_migration
from brightpath.background.catalogs import DirectoryCatalogProvider
from brightpath.core.context import (
    BackgroundContext,
    BiosphereProfile,
    FormatProfile,
    InventoryContext,
    TechnosphereProfile,
)
from brightpath.core.policies import MigrationPolicy
from brightpath.models import BackgroundProfile, InventoryDocument
from scripts.catalog_from_ecospold_release import NS, build_catalog

ACTIVITY, PRODUCT, FLOW, NAME, GEO, CUTOFF, UNDEFINED = (str(UUID(int=i)) for i in range(1, 8))
FILENAME = f"{ACTIVITY}_{PRODUCT}.spold"
PROFILE = BackgroundProfile("ecoinvent", "3.7.1", "cutoff")


def _xml(path, tag, contents):
    path.write_text(f'<{tag} xmlns="{NS["es"]}">{contents}</{tag}>', encoding="utf-8")


def _archive(tmp_path, lookup, index_model, dataset_model):
    root = tmp_path / "ecoinvent 3.7.1_cutoff_ecoSpold02"
    master = root / "MasterData"
    master.mkdir(parents=True)
    lists = {
        "IntermediateExchanges": (
            f'<intermediateExchange id="{PRODUCT}"><name>test product</name><unitName>kg</unitName>'
            "</intermediateExchange>"
        ),
        "ElementaryExchanges": (
            f'<elementaryExchange id="{FLOW}"><name>test flow</name><unitName>kg</unitName>'
            "<compartment><compartment>air</compartment><subcompartment>unspecified</subcompartment>"
            "</compartment></elementaryExchange>"
        ),
        "SystemModels": (
            f'<systemModel id="{CUTOFF}"><name>Allocation, cut-off by classification</name></systemModel>'
            f'<systemModel id="{UNDEFINED}"><name>Undefined</name></systemModel>'
        ),
        "ActivityIndex": (
            f'<activityIndexEntry id="{ACTIVITY}" activityNameId="{NAME}" geographyId="{GEO}" '
            f'systemModelId="{index_model}"/>'
        ),
        "ActivityNames": f'<activityName id="{NAME}"><name>test process</name></activityName>',
        "Geographies": f'<geography id="{GEO}"><shortname>GLO</shortname></geography>',
    }
    for name, contents in lists.items():
        _xml(master / f"{name}.xml", name, contents)
    if lookup:
        (root / lookup).write_text(
            f"Filename;ActivityName;Location;ReferenceProduct\n{FILENAME};test process;GLO;test product\n",
            encoding="utf-8",
        )
    if dataset_model:
        datasets = root / "datasets"
        datasets.mkdir()
        _xml(
            datasets / FILENAME,
            "ecoSpold",
            f'<childActivityDataset><activityDescription><activity id="{ACTIVITY}"/></activityDescription>'
            f'<modellingAndValidation><representativeness systemModelId="{dataset_model}"/>'
            '</modellingAndValidation><flowData><intermediateExchange amount="37.2594"/></flowData>'
            "</childActivityDataset>",
        )
    return root


@pytest.mark.parametrize(
    ("lookup", "index_model", "dataset_model"),
    [
        ("FilenameToActivityLookup.csv", CUTOFF, None),
        ("FilenameToActivtiyLookup.csv", UNDEFINED, CUTOFF),
        (None, UNDEFINED, CUTOFF),
    ],
)
def test_catalog_from_release_keeps_only_exact_background_identity(tmp_path, lookup, index_model, dataset_model):
    root = _archive(tmp_path, lookup, index_model, dataset_model)
    destination = tmp_path / "catalogs"
    result = build_catalog(root, PROFILE, destination)

    provider = DirectoryCatalogProvider(destination)
    tech = provider.load_technosphere(TechnosphereProfile("ecoinvent", "3.7.1", "cutoff"))
    bio = provider.load_biosphere(BiosphereProfile("ecoinvent", "3.7.1"))
    assert dict(tech.references) == {("test process", "test product", "GLO", "kilogram"): (ACTIVITY, PRODUCT)}
    assert dict(bio.references) == {("test flow", ("air",), "kilogram"): FLOW}
    assert "37.2594" not in result.read_text(encoding="utf-8")
    with pytest.raises(FileExistsError):
        build_catalog(root, PROFILE, destination)


@pytest.mark.parametrize("dataset_model", [None, UNDEFINED])
def test_catalog_rejects_unverified_system_model(tmp_path, dataset_model):
    root = _archive(tmp_path, "FilenameToActivityLookup.csv", UNDEFINED, dataset_model)
    destination = tmp_path / "catalogs"
    with pytest.raises(ValueError, match="not registered in the declared cutoff model"):
        build_catalog(root, PROFILE, destination)
    assert not destination.exists()


def test_catalog_rejects_wrong_version_or_incomplete_linked_archive(tmp_path):
    root = _archive(tmp_path, "FilenameToActivityLookup.csv", CUTOFF, CUTOFF)
    destination = tmp_path / "catalogs"
    with pytest.raises(ValueError, match="does not match the requested version"):
        build_catalog(root, BackgroundProfile("ecoinvent", "3.7", "cutoff"), destination)
    (root / "datasets" / f"{PRODUCT}_{ACTIVITY}.spold").touch()
    with pytest.raises(ValueError, match="dataset filenames do not match"):
        build_catalog(root, PROFILE, destination)
    assert not destination.exists()


def test_downgrade_can_use_archive_catalog_and_preserve_amounts(tmp_path):
    root = _archive(tmp_path, None, UNDEFINED, CUTOFF)
    destination = tmp_path / "catalogs"
    build_catalog(root, PROFILE, destination)

    def context(version):
        return BackgroundContext(
            TechnosphereProfile("ecoinvent", version, "cutoff"), BiosphereProfile("ecoinvent", version)
        )

    owner = {"name": "foreground", "reference product": "widget", "unit": "kilogram", "location": "CH"}
    supplier = {"name": "test process", "reference product": "test product", "unit": "kilogram", "location": "GLO"}
    flow = {"name": "test flow", "categories": ("air",), "unit": "kilogram"}
    original = InventoryDocument(
        data=[
            {
                **owner,
                "exchanges": [
                    {**owner, "type": "production", "amount": 1},
                    {**supplier, "type": "technosphere", "amount": -2},
                    {**flow, "type": "biosphere", "amount": 0.3},
                ],
            }
        ],
        context=InventoryContext(FormatProfile("brightway_excel"), context("3.8")),
    )
    target = context("3.7.1")
    result = execute_background_migration(
        original,
        target,
        DirectoryCatalogProvider(destination),
        MigrationPolicy(force_ecoinvent_downgrade=True, require_complete_downgrade=True),
    )
    assert result.succeeded and not result.lossy
    assert result.value.context.background == target
    assert [exchange["amount"] for exchange in result.value.data[0]["exchanges"]] == [1, -2, 0.3]
    assert original.context.background == context("3.8")


def test_only_explicitly_verified_index_only_rows_can_be_excluded(tmp_path):
    lookup = "FilenameToActivityLookup.csv"
    root = _archive(tmp_path, lookup, CUTOFF, CUTOFF)
    destination = tmp_path / "catalogs"
    stale = f"{PRODUCT}_{ACTIVITY}.spold"
    path = root / lookup
    path.write_text(path.read_text() + f"{stale};stale row;GLO;test product\n")
    with pytest.raises(ValueError):
        build_catalog(root, PROFILE, destination)
    with pytest.raises(ValueError, match="Every skipped filename"):
        build_catalog(root, PROFILE, destination, skip_index_only=[stale, FILENAME])
    with pytest.warns(UserWarning, match="Excluded 1 explicitly identified"):
        build_catalog(root, PROFILE, destination, skip_index_only=[stale])
    tech = DirectoryCatalogProvider(destination).load_technosphere(TechnosphereProfile("ecoinvent", "3.7.1", "cutoff"))
    assert tuple(tech.references.values()) == ((ACTIVITY, PRODUCT),)
