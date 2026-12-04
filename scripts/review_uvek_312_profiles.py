"""Replay signed unit-basis overrides recorded in the direct UVEK quality ledger."""

from copy import deepcopy

from brightpath.background.migration import UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
from brightpath.background.reference_signs import select_profile_sign_rules
from brightpath.background.rule_approvals import compatibility_rule_fingerprint
from brightpath.background.uvek_quality import load_uvek_quality_review


def compile_312_direct_rule(resource, rule, evidence, *, conversion_factor=1, units=None):
    """Compile the newer exact-profile decision from the quality ledger."""
    decision = load_uvek_quality_review()["decisions"][rule["id"]]
    fields = ("name", "reference product", "location", "unit")
    target = dict(zip(fields, decision["witnesses"]["target"]["identity"], strict=True))
    source_unit = rule["source"]["unit"]
    expected_units = units or (source_unit, source_unit)
    if (source_unit, target["unit"]) != expected_units or any(
        witness["reference_outputs"] != [[1, True]] for witness in decision["witnesses"].values()
    ):
        raise ValueError(f"Expected matching positive unit reference outputs for {rule['id']}.")
    profile = {"family": "ecoinvent", "version": "3.12", "system_model": "cutoff"}
    result = deepcopy(rule)
    profiles = result["reference_flow_sign_review"]["profiles"]
    entry = {
        "source_profile": profile,
        "conversion_factor": conversion_factor,
        "target": target,
        "technosphere_information_loss": None,
        "review": {
            "status": "verified",
            "source_sign": 1,
            "target_sign": 1,
            "reason": decision["reason"],
            "evidence": evidence,
        },
    }
    current = next((item for item in profiles if item["source_profile"] == profile), None)
    if current is None:
        profiles.append(entry)
    elif current != entry:
        raise ValueError(f"Direct 3.12 override changed for {rule['id']}.")
    (selected,) = select_profile_sign_rules({**resource, "replace": [result]}, UVEK_IMPORT_SOURCE)["replace"]
    if decision["disposition"] != "keep" or decision["fingerprint"] != compatibility_rule_fingerprint(
        resource, "replace", selected, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
    ):
        raise ValueError(f"Direct 3.12 approval changed for {rule['id']}.")
    return result


def apply_312_direct_review(resource, rule_ids, evidence, **quantity_basis):
    """Replay approved profile overrides without changing other source profiles."""
    pending = [
        (rule, compile_312_direct_rule(resource, rule, evidence, **quantity_basis))
        for rule in resource["replace"]
        if rule["id"] in rule_ids
    ]
    if len(pending) != len(rule_ids):
        raise ValueError("A direct 3.12 approval parent is missing.")
    for rule, revised in pending:
        rule.update(revised)
