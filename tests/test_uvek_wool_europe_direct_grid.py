"""The wool electricity simplification retires only one redundant helper."""

import json
from contextlib import ExitStack
from copy import deepcopy
from functools import lru_cache
from unittest.mock import patch

import pytest
from uvek_review_helpers import compiled_authoring_stage_resource

from brightpath import DATA_DIR
from scripts.review_uvek_wool_europe_direct_grid import (
    apply_wool_europe_direct_grid_review,
)

pytestmark = pytest.mark.archive_replay


def review():
    return json.loads((DATA_DIR / "export/uvek_wool_europe_direct_grid_review.json").read_text())


def before_review():
    return compiled_authoring_stage_resource(
        "review_uvek_wool_europe_direct_grid", "apply_wool_europe_direct_grid_review", before=True
    )


def test_direct_european_grid_preserves_every_original_input_statistic():
    resource = before_review()
    decision = review()
    old = deepcopy(resource["recipes"][decision["owner_recipe_id"]])
    apply_wool_europe_direct_grid_review(resource)
    assert decision["retired_recipe_id"] not in resource["recipes"]
    new = resource["recipes"][decision["owner_recipe_id"]]
    index = decision["input_index"]
    assert old["inputs"][:index] == new["inputs"][:index]
    assert old["inputs"][index + 1 :] == new["inputs"][index + 1 :]
    for key, value in old["inputs"][index].items():
        if key != "recipe":
            assert new["inputs"][index][key] == value
    assert {key: new["inputs"][index][key] for key in decision["native_supplier"]} == decision["native_supplier"]
    assert resource == compiled_authoring_stage_resource(
        "review_uvek_wool_europe_direct_grid", "apply_wool_europe_direct_grid_review"
    )


def test_direct_european_grid_replay_is_idempotent():
    resource = compiled_authoring_stage_resource(
        "review_uvek_wool_europe_direct_grid", "apply_wool_europe_direct_grid_review"
    )
    before = deepcopy(resource)
    apply_wool_europe_direct_grid_review(resource)
    assert resource == before


def test_direct_european_grid_rejects_changed_source_inventory():
    resource = before_review()
    decision = review()
    resource["recipes"][decision["owner_recipe_id"]]["inputs"][decision["input_index"]]["amount"] *= 2
    before = deepcopy(resource)
    with pytest.raises(ValueError, match="changed before review"):
        apply_wool_europe_direct_grid_review(resource)
    assert resource == before


@lru_cache(maxsize=1)
def _historical_authoring_stages():
    # Earlier reviews intentionally refuse later changes to their frozen leaves.
    # Exercise their actual generation stages rather than a final-resource proxy.
    from scripts import generate_uvek_migration_resources as generator
    from scripts import review_uvek_pilot_nitrate_market as nitrate
    from scripts import review_uvek_pilot_nitrate_wool_europe as wool

    stages = {}

    def capture(label, original):
        def apply(resource, *args, **kwargs):
            original(resource, *args, **kwargs)
            stages[label] = deepcopy(resource)

        return apply

    with ExitStack() as stack:
        for label, module, name in (
            ("wool", wool, "apply_pilot_nitrate_wool_europe_review"),
            ("nitrate", nitrate, "apply_pilot_nitrate_market_review"),
        ):
            stack.enter_context(patch.object(module, name, capture(label, getattr(module, name))))
        generator.build_resources(
            DATA_DIR / "export/reference_catalogs",
            DATA_DIR / "export/ecoinvent_to_uvek_mapping.csv",
            DATA_DIR / "export/uvek_conversion_factors.yaml",
        )
    assert set(stages) == {"wool", "nitrate"}
    return stages


def historical_authoring_stage(label):
    return deepcopy(_historical_authoring_stages()[label])
