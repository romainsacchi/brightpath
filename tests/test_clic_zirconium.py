"""Exercise the delivered sponge supply and the bounds of the M5 approval."""

from copy import deepcopy

import pytest

from brightpath.background.uvek_quality import load_uvek_quality_review
from brightpath.core.policies import MigrationPolicy
from brightpath.migrations.resources import load_uvek_technosphere_resource
from scripts import audit_clic_uvek_2025 as audit
from scripts.review_clic_zirconium import SPONGE, reviewed_zirconium_sponge


def test_zirconium_sponge_material_balance_and_recovery():
    resource = load_uvek_technosphere_resource()
    recipe = resource["recipes"][SPONGE]
    assert recipe == reviewed_zirconium_sponge()
    provenance = audit.reviewed_helper_provenance(resource)
    assert provenance[SPONGE] == "uvek_or_public"
    assert SPONGE not in audit.unreviewed_recipe_roots(resource, provenance)
    rows = recipe["inputs"]
    assert all(row["amount"] > 0 for row in rows)
    supplies = {x["name"]: x["amount"] for x in rows if x.get("type") == "technosphere"}
    assert len(supplies) == sum(x.get("type") == "technosphere" for x in rows)
    assert not any("gallium" in k.lower() or "metal working" in k.lower() for k in supplies)

    # Rebuild one kg of HZr-01 from the metal balance. Only make-up crosses the boundary.
    line = 0.9998 / 2073.574
    joint = 0.9998 / 2194.52
    salt_mg = 4331.061 * line * 24.305 / 95.205
    recycled = salt_mg * 20571.43 / 22285.72
    chlorine = salt_mg * 59600 / 22285.72
    assert supplies["Magnesium, at plant"] + recycled == pytest.approx(1111.055 * line)
    assert supplies["Chlorine, liquid, production mix, at plant"] + chlorine == pytest.approx(
        (4175.860 * joint + 3267.527 * line) * 0.996
    )
    assert supplies["Ammonia, liquid, at regional storehouse"] == pytest.approx(2383.31225 * joint)
    assert supplies["Hydrochloric acid, 30% in H2O, at plant"] == pytest.approx(525 * joint)
    assert supplies["xx 4-methyl-2-pentanone, at plant"] == pytest.approx(30 * joint)
    assert supplies["Transport, transoceanic container ship"] == pytest.approx(18 * 1.0545)
    assert 2.1 < supplies["Zircon, 50% zirconium, at plant"] < 2.12
    assert 21 < supplies["Electricity, medium voltage, at grid"] < 23
    assert supplies["Treatment, sewage, unpolluted, to wastewater treatment, class 3"] == pytest.approx(
        36.255306 * joint
    )
    assert not any(x.get("name") == "Hydrogen sulfide" for x in rows)
    assert not any(x.get("recipe") == "clic-chinese-recovered-chlorine" for x in rows)


def test_zirconium_only_for_the_archived_m5_alloy_exchange():
    rule = "bp-a8da93328b311e8a"
    decision = load_uvek_quality_review()["decisions"][rule]
    assert decision["confidence"] == "medium" and decision["alternatives_only"]
    identity = {
        "name": "zirconium cladding alloy production, epr, m5 type",
        "reference product": "zirconium cladding alloy, EPR, M5 type",
        "location": "GLO",
        "unit": "kilogram",
    }
    purchase = {
        "name": "market for zirconium sponge, nuclear-grade",
        "reference product": "zirconium sponge, nuclear-grade",
        "location": "GLO",
        "unit": "kilogram",
        "amount": 0.9884,
        "type": "technosphere",
    }
    alloy = {
        **identity,
        "code": "clic-be5c3150b9eb453d9d1f8f1fe7ec0f48",
        "exchanges": [{**identity, "amount": 1, "type": "production"}, purchase],
    }
    provider = audit.PackageCatalogProvider()
    source = audit.BackgroundContext(audit.UVEK_IMPORT_SOURCE, audit.OUTPUT_BIOSPHERE)
    doc = audit.document([deepcopy(alloy)], source)
    result = audit.execute_background_migration(doc, audit.TARGET, provider, audit.POLICY)
    assert result.succeeded, result.report.to_json()
    assert doc.data == [alloy]
    owner, *helpers = result.value.data
    (sponge,) = [x for x in helpers if x["brightpath_conversion"]["recipe_id"] == SPONGE]
    assert owner["exchanges"][1]["input"][1] == sponge["code"]
    assert owner["exchanges"][1]["amount"] == purchase["amount"]
    assert (
        audit.execute_background_migration(result.value, audit.TARGET, provider, audit.POLICY).value.data
        == result.value.data
    )

    for change in ({"amount": 1}, {"amount": -0.9884}, {"comment": "different application"}, {"code": "other"}, None):
        other = deepcopy(alloy)
        if change is None:
            other["exchanges"].append(purchase.copy())
        elif "code" in change:
            other.update(change)
        else:
            other["exchanges"][1].update(change)
        doc = audit.document([other], source)
        blocked = audit.execute_background_migration(doc, audit.TARGET, provider, MigrationPolicy.permissive())
        assert not blocked.succeeded and blocked.value is doc and not blocked.report.changes
        assert any(issue.details.get("rule_id") == rule for issue in blocked.report.issues)
