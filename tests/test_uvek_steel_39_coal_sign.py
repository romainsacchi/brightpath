"""The inspected coal mass reference does not change historical selections."""

from copy import deepcopy

import pytest
from uvek_review_helpers import compiled_authoring_stage_resource

from brightpath import TechnosphereProfile
from brightpath.background.reference_signs import select_profile_sign_rules
from scripts.review_uvek_steel_39_coal_sign import apply_steel_39_coal_sign_review

pytestmark = pytest.mark.archive_replay


def authoring_stage(*, before=False):
    return compiled_authoring_stage_resource(
        "review_uvek_steel_39_coal_sign", "apply_steel_39_coal_sign_review", before=before
    )


def test_historical_38_selection_is_identical():
    historical = authoring_stage(before=True)
    resource = deepcopy(historical)
    apply_steel_39_coal_sign_review(resource)
    profile = TechnosphereProfile("ecoinvent", "3.8", "cutoff")
    assert select_profile_sign_rules(resource, profile) == select_profile_sign_rules(historical, profile)


@pytest.mark.parametrize("drift", [False, True])
def test_replay_is_atomic(drift):
    resource = authoring_stage(before=drift)
    if drift:
        next(r for r in resource["replace"] if r["id"] == "bp-5ede2be860ad337d")["confidence"] = 0.1
    before = deepcopy(resource)
    if drift:
        with pytest.raises(ValueError, match="parent changed"):
            apply_steel_39_coal_sign_review(resource)
    else:
        apply_steel_39_coal_sign_review(resource)
    assert resource == before
