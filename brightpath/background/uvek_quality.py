"""Evidence requirements for external suppliers on the active forward UVEK route."""

import json
from collections import defaultdict
from collections.abc import Mapping
from functools import lru_cache
from math import isfinite
from string import hexdigits

from brightpath import DATA_DIR
from brightpath.background.reference_signs import select_profile_sign_rules
from brightpath.background.rule_approvals import compatibility_rule_fingerprint
from brightpath.background.uvek_import import identity as foreground_identity
from brightpath.background.validation import _technosphere_identity
from brightpath.core.reports import Issue, Severity, StageKind, StageReport
from brightpath.exceptions import MigrationError
from brightpath.migrations.engine import _canonical_unit
from brightpath.migrations.resources import _load_resource_manifest, _verify_manifest_entry

REVIEW_FILE = "ecoinvent-3.12-to-uvek-2025-quality.json"
STAGE = StageKind.BACKGROUND_MIGRATION
OUTSIDE_FOREGROUND_SCOPE = "outside_foreground_scope"


@lru_cache(maxsize=1)
def load_uvek_quality_review():
    """Load the independently reviewed dispositions for the 3.12 crosswalk."""
    path = DATA_DIR / "migrations" / "uvek" / REVIEW_FILE
    try:
        raw = path.read_bytes()
        payload = json.loads(raw)
    except (OSError, ValueError) as error:
        raise MigrationError(f"Could not load the UVEK supplier quality review {path.name}.") from error
    if not isinstance(payload, dict):
        raise MigrationError("The UVEK supplier quality review must contain an object.")
    _verify_manifest_entry(path, raw, payload, _load_resource_manifest())
    if (
        payload.get("schema_version") != 1
        or payload.get("source_id") != "ecoinvent-3.12-cutoff"
        or payload.get("target_id") != "uvek-2025-cutoff"
        or not isinstance(payload.get("decisions"), dict)
    ):
        raise MigrationError("The UVEK supplier quality review has an invalid scope or schema.")
    for review_id, decision in payload["decisions"].items():
        if not isinstance(decision, dict):
            raise MigrationError(f"Invalid UVEK supplier quality decision {review_id}.")
        disposition = decision.get("disposition")
        fingerprint = decision.get("fingerprint")
        reason = decision.get("reason")
        confidence = decision.get("confidence")
        witnesses = decision.get("witnesses")
        dependencies = decision.get("dependency_witnesses", [])
        foregrounds = decision.get("foregrounds")
        if (
            disposition not in ("keep", "reject", "omit", "pending")
            or not isinstance(fingerprint, str)
            or len(fingerprint) != 64
            or any(char not in hexdigits for char in fingerprint)
            or not isinstance(reason, str)
            or not reason.strip()
            or not isinstance(witnesses, dict)
            or not isinstance(witnesses.get("source"), dict)
            or not isinstance(witnesses.get("target", {}), dict)
            or not isinstance(dependencies, list)
            or any(
                not isinstance(witness, dict)
                or witness.get("role") not in ("source", "target")
                or not witness.get("identity")
                for witness in dependencies
            )
            or (disposition == "keep" and confidence not in ("medium", "high"))
            or ("foregrounds" in decision and (disposition != "keep" or not _valid_foreground_scope(foregrounds)))
            or ("native_alternative" in decision and not _valid_native_alternative(decision))
            or ("recipe_alternative" in decision and not _valid_recipe_alternative(decision))
            or ("foreground_quantity_basis" in decision and not _valid_foreground_quantity_basis(decision))
        ):
            raise MigrationError(f"Invalid UVEK supplier quality decision {review_id}.")
    return payload


def _valid_foreground_scope(foregrounds):
    if not isinstance(foregrounds, list) or not foregrounds:
        return False
    seen = set()
    for foreground in foregrounds:
        if not isinstance(foreground, dict) or foreground.keys() != {"code", "identity"}:
            return False
        code, identity = foreground["code"], foreground["identity"]
        if (
            not isinstance(code, str)
            or not code.strip()
            or not isinstance(identity, list)
            or len(identity) != 4
            or any(not isinstance(part, str) or not part.strip() for part in identity)
        ):
            return False
        key = code, tuple(identity)
        if key in seen:
            return False
        seen.add(key)
    return True


def _valid_foreground_quantity_basis(decision):
    basis = decision["foreground_quantity_basis"]
    return (
        decision["disposition"] == "keep"
        and "foregrounds" in decision
        and "native_alternative" not in decision
        and "mass_basis" not in decision
        and isinstance(basis, dict)
        and basis.keys() == {"recorded", "catalog", "evidence"}
        and all(isinstance(basis[key], str) and basis[key].strip() for key in ("recorded", "catalog"))
        and basis["recorded"] != basis["catalog"]
        and isinstance(basis["evidence"], list)
        and bool(basis["evidence"])
        and all(isinstance(item, str) and item.strip() for item in basis["evidence"])
    )


def reviewed_native_alternatives(decision):
    """Return the native alternatives in a validated supplier decision."""
    alternatives = decision.get("native_alternative", ())
    return (alternatives,) if isinstance(alternatives, dict) else alternatives


def native_alternative_for_owner(decision, owner):
    """Return the reviewed native supplier for this exact foreground, if any."""
    return next(
        (alternative for alternative in reviewed_native_alternatives(decision) if owner in alternative["foregrounds"]),
        None,
    )


def _valid_native_alternative(decision):
    alternatives = reviewed_native_alternatives(decision)
    if decision["disposition"] != "keep" or not isinstance(alternatives, (list, tuple)) or not alternatives:
        return False
    if not all(_valid_native_alternative_entry(alternative) for alternative in alternatives):
        return False
    owners = [
        (owner["code"], tuple(owner["identity"]))
        for scope in (decision.get("foregrounds", ()), *(entry["foregrounds"] for entry in alternatives))
        for owner in scope
    ]
    return len(owners) == len(set(owners))


def _valid_native_alternative_entry(alternative):
    required = {"target_witness", "foregrounds", "reason", "evidence"}
    if not (
        isinstance(alternative, dict)
        and required <= alternative.keys() <= required | {"conversion_factor", "mass_basis"}
        and _valid_foreground_scope(alternative["foregrounds"])
        and isinstance(alternative["reason"], str)
        and alternative["reason"].strip()
        and isinstance(alternative["evidence"], list)
        and alternative["evidence"]
        and all(isinstance(item, str) and item.strip() for item in alternative["evidence"])
        and isinstance(alternative["target_witness"], dict)
        and (
            "mass_basis" not in alternative
            or ("conversion_factor" not in alternative and _valid_mass_basis(alternative["mass_basis"]))
        )
    ):
        return False
    witness = alternative["target_witness"]
    identity = witness.get("identity")
    factor = alternative.get("conversion_factor", 1)
    return (
        isinstance(identity, list)
        and len(identity) == 4
        and all(isinstance(part, str) and part.strip() for part in identity)
        and witness.get("reference_outputs") == [[1, True]]
        and type(factor) in (int, float)
        and 0 < abs(factor) < float("inf")
    )


def _valid_mass_basis(basis):
    fractions = {"source_mass_fraction", "target_mass_fraction"}
    required = fractions | {"evidence"}
    return (
        isinstance(basis, dict)
        and required <= basis.keys() <= required | {"quantity"}
        and all(type(basis[key]) in (int, float) and 0 < basis[key] <= 1 for key in fractions)
        and ("quantity" not in basis or (isinstance(basis["quantity"], str) and basis["quantity"].strip()))
        and isinstance(basis["evidence"], list)
        and bool(basis["evidence"])
        and all(isinstance(item, str) and item.strip() for item in basis["evidence"])
    )


def native_alternative_factor(alternative, rule, source_reference):
    """Return the factor after checking its unit basis and reference sign."""
    source_unit = _identity(rule["source"])[3]
    target_unit = alternative["target_witness"]["identity"][3]
    factor = rule.get("conversion_factor")
    if "mass_basis" in alternative:
        basis = alternative["mass_basis"]
        if (
            source_unit != "kilogram"
            or target_unit != "kilogram"
            or factor != 1
            or source_reference != 1
            or "conversion_factor" in alternative
            or not _valid_mass_basis(basis)
        ):
            return None
        ratio = basis["source_mass_fraction"] / basis["target_mass_fraction"]
        return ratio if 0 < ratio and isfinite(ratio) else None
    if source_unit != target_unit:
        factor = alternative.get("conversion_factor")
    elif "conversion_factor" in alternative or factor not in (-1, 1):
        return None
    if factor is None or source_reference not in (-1, 1) or factor * source_reference <= 0:
        return None
    return factor


def _valid_recipe_alternative(decision):
    alternative = decision["recipe_alternative"]
    return (
        decision["disposition"] == "keep"
        and "foreground_quantity_basis" not in decision
        and _valid_foreground_scope(decision.get("foregrounds"))
        and isinstance(alternative, dict)
        and alternative.keys() == {"recipe_id", "fingerprint", "foregrounds", "reason", "evidence"}
        and all(isinstance(alternative[key], str) and alternative[key].strip() for key in ("recipe_id", "reason"))
        and isinstance(alternative["fingerprint"], str)
        and len(alternative["fingerprint"]) == 64
        and all(char in hexdigits for char in alternative["fingerprint"])
        and isinstance(alternative["evidence"], list)
        and bool(alternative["evidence"])
        and all(isinstance(item, str) and item.strip() for item in alternative["evidence"])
        and _valid_foreground_scope(alternative["foregrounds"])
        and all(
            owner not in decision["foregrounds"] and native_alternative_for_owner(decision, owner) is None
            for owner in alternative["foregrounds"]
        )
    )


def _check_recipe_alternative(resource, operation, rule, source, target, decision, alternative):
    recipe_id = alternative["recipe_id"]
    recipe = resource["recipes"].get(recipe_id)
    factor = rule.get("conversion_factor")
    if (
        operation != "replace"
        or factor not in (-1, 1)
        or decision["witnesses"]["source"].get("reference_outputs") != [[factor, True]]
        or recipe is None
        or recipe.get("zero_burden")
        or _canonical_unit(recipe["unit"]) != _identity(rule["source"])[3]
    ):
        return False
    alternate_rule = {**rule, "target": {"recipe_ref": recipe_id}}
    return alternative["fingerprint"] == compatibility_rule_fingerprint(
        resource, operation, alternate_rule, source, target
    )


def _identity(record):
    name, product, location, unit = _technosphere_identity(record)
    return name, product, location, _canonical_unit(unit)


def reviewed_candidates(resource, source):
    """Index the operation and rule selected for the exact source release."""
    selected = select_profile_sign_rules(resource, source)
    index = defaultdict(list)
    for operation in ("replace", "delete", "disaggregate"):
        for rule in selected.get(operation, ()):
            index[_identity(rule["source"])].append((operation, rule))
    return index


def _reviewed_owner(foreground):
    return {"code": foreground.get("code"), "identity": list(_identity(foreground))} if foreground else None


def supplier_review(resource, candidates, decisions, source, target, *, foreground: Mapping | None = None):
    """Resolve the disposition of an exact supplier or report why it cannot run."""
    if len(candidates) != 1:
        return "unresolved", None, "The exact supplier needs one unambiguous reviewed rule."
    operation, rule = candidates[0]
    rule_id = rule["id"]
    sign_review = rule.get("reference_flow_sign_review", {})
    if sign_review.get("status") == "unresolved":
        reason = sign_review.get("reason") or "The exact 3.12 reference-flow decision is unresolved."
        return "unresolved", rule_id, reason
    decision = decisions.get(rule_id)
    if decision is None:
        return "pending", rule_id, "The supplier still needs an inventory quality review."
    fingerprint = compatibility_rule_fingerprint(resource, operation, rule, source, target)
    if decision["fingerprint"] != fingerprint:
        return "stale", rule_id, "The selected rule or its dependencies changed since the quality review."
    disposition = decision["disposition"]
    witnesses = decision["witnesses"]
    if tuple(witnesses["source"].get("identity", ())) != _identity(rule["source"]):
        return "stale", rule_id, "The source inventory evidence belongs to a different supplier."
    if disposition == "keep" and operation == "replace" and "recipe_ref" not in rule["target"]:
        if tuple(witnesses.get("target", {}).get("identity", ())) != _identity(rule["target"]):
            return "stale", rule_id, "The target inventory evidence belongs to a different supplier."
    if (disposition == "keep" and operation == "delete") or (
        disposition == "omit" and not (operation == "delete" and rule.get("approved_omission"))
    ):
        return "stale", rule_id, "The selected operation disagrees with the quality review."
    if "foreground_quantity_basis" in decision and (
        operation != "replace"
        or "recipe_ref" in rule["target"]
        or rule.get("conversion_factor") != 1
        or _identity(rule["source"])[3] != "kilogram"
        or _identity(rule["target"])[3] != "kilogram"
        or any(witnesses[role].get("reference_outputs") != [[1, True]] for role in ("source", "target"))
    ):
        return (
            "stale",
            rule_id,
            "The foreground quantity correction requires a direct link on the documented mass basis.",
        )
    scope = decision.get("foregrounds")
    recipe_alternative = decision.get("recipe_alternative")
    if scope or (foreground and "native_alternative" in decision):
        owner = _reviewed_owner(foreground)
        if alternative := native_alternative_for_owner(decision, owner):
            outputs = witnesses["source"].get("reference_outputs")
            source_reference = next((amount for amount in (-1, 1) if outputs == [[amount, True]]), None)
            if operation != "replace" or native_alternative_factor(alternative, rule, source_reference) is None:
                return "stale", rule_id, "The native alternative requires a verified unit basis and reference sign."
            return "keep", rule_id, alternative["reason"]
        if recipe_alternative and owner in recipe_alternative["foregrounds"]:
            if not _check_recipe_alternative(resource, operation, rule, source, target, decision, recipe_alternative):
                return "stale", rule_id, "The foreground recipe or its reference evidence changed since review."
            return "keep", rule_id, recipe_alternative["reason"]
        if scope and owner not in scope:
            return OUTSIDE_FOREGROUND_SCOPE, rule_id, "This supplier approval is limited to its reviewed foregrounds."
    return disposition, rule_id, decision["reason"]


def audit_uvek_supplier_quality(data, resource, source, target, foreground_targets):
    """Check external links and select the approved suppliers and recipe evidence."""
    foreground = set(foreground_targets) | {foreground_identity(row) for row in data}
    used = defaultdict(list)
    for dataset_index, dataset in enumerate(data):
        for exchange_index, exchange in enumerate(dataset.get("exchanges", ())):
            if (
                exchange.get("type") in ("technosphere", "substitution")
                and foreground_identity(exchange) not in foreground
            ):
                used[_identity(exchange)].append((dataset_index, exchange_index))

    issues = []
    native_alternatives, approved_recipes = {}, {}
    if used:
        index = reviewed_candidates(resource, source)
        decisions = load_uvek_quality_review()["decisions"]
        for identity, uses in used.items():
            candidates = index.get(identity, ())
            assessment = supplier_review(resource, candidates, decisions, source, target)
            decision = decisions.get(assessment[1], {})
            recipe_alternate = decision.get("recipe_alternative")
            grouped = defaultdict(list)
            for dataset_index, exchange_index in uses:
                owner = _reviewed_owner(data[dataset_index])
                alternate = native_alternative_for_owner(decision, owner)
                outcome = (
                    supplier_review(resource, candidates, decisions, source, target, foreground=data[dataset_index])
                    if assessment[0] == OUTSIDE_FOREGROUND_SCOPE or alternate
                    else assessment
                )
                if outcome[0] == "keep" and alternate:
                    source_reference = decision["witnesses"]["source"]["reference_outputs"][0][0]
                    native_alternatives[dataset_index, exchange_index] = (
                        tuple(alternate["target_witness"]["identity"]),
                        outcome[1],
                        alternate["reason"],
                        native_alternative_factor(alternate, candidates[0][1], source_reference),
                        alternate.get("mass_basis"),
                    )
                elif outcome[0] == "keep":
                    rule = candidates[0][1]
                    if recipe_alternate and owner in recipe_alternate["foregrounds"]:
                        selected = {**rule, "target": {"recipe_ref": recipe_alternate["recipe_id"]}}
                        evidence = recipe_alternate["evidence"]
                    elif "recipe_ref" in rule.get("target", {}):
                        selected = rule
                        evidence = decision.get(
                            "foreground_scope_evidence", rule.get("reference_flow_sign_review", {}).get("evidence", [])
                        )
                    else:
                        selected = None
                    if selected is not None:
                        approved_recipes[dataset_index, exchange_index] = (
                            selected,
                            {"rationale": outcome[2], "evidence": evidence},
                        )
                grouped[outcome].append(f"datasets[{dataset_index}].exchanges[{exchange_index}]")
            for (disposition, rule_id, reason), paths in grouped.items():
                accepted = disposition in ("keep", "omit")
                decision = decisions.get(rule_id, {})
                details = {
                    "source": identity,
                    "rule_id": rule_id,
                    "disposition": disposition,
                    "confidence": decision.get("confidence") if disposition == "keep" else None,
                    "matching_paths": paths,
                }
                if disposition == "keep" and "foreground_quantity_basis" in decision:
                    details["foreground_quantity_basis"] = decision["foreground_quantity_basis"]
                issues.append(
                    Issue(
                        severity=Severity.INFO if accepted else Severity.ERROR,
                        code=(
                            "migration.uvek_supplier_quality_approved"
                            if accepted
                            else "migration.uvek_supplier_quality_blocked"
                        ),
                        message=f"{identity[0]} ({identity[2]}). {reason}",
                        stage=STAGE,
                        path=paths[0],
                        details=details,
                    )
                )
    report = StageReport(stage=STAGE, label="UVEK 3.12 supplier quality review", issues=tuple(issues))
    return report, native_alternatives, approved_recipes
