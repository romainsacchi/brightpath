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
PROVISIONAL = "provisional"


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
    experimental = payload.get("experimental") is True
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
            or (
                disposition == "keep"
                and confidence not in ("medium", "high")
                and not (experimental and confidence == "low" and _valid_foreground_scope(foregrounds))
            )
            or (
                "provisional_foregrounds" in decision
                and (
                    not experimental
                    or disposition != "keep"
                    or not foregrounds
                    or not _valid_foreground_scope(decision["provisional_foregrounds"])
                    or any(owner in foregrounds for owner in decision["provisional_foregrounds"])
                    or not isinstance(decision.get("provisional_reason"), str)
                    or not decision["provisional_reason"].strip()
                )
            )
            or (
                "provisional_recipe" in decision
                and (
                    not experimental
                    or not _valid_recipe_alternative_entry(decision["provisional_recipe"])
                    or "exchange_match" in decision["provisional_recipe"]
                    or decision["provisional_recipe"]["foregrounds"] != decision.get("provisional_foregrounds")
                )
            )
            or ("foregrounds" in decision and (disposition != "keep" or not _valid_foreground_scope(foregrounds)))
            or (
                "alternatives_only" in decision
                and (
                    decision["alternatives_only"] is not True
                    or disposition != "keep"
                    or "foregrounds" in decision
                    or not ("native_alternative" in decision or "recipe_alternative" in decision)
                )
            )
            or (
                "preserve_base_for_other_foregrounds" in decision
                and (
                    decision["preserve_base_for_other_foregrounds"] is not True
                    or disposition != "keep"
                    or foregrounds is not None
                    or "alternatives_only" in decision
                    or not ("native_alternative" in decision or "recipe_alternative" in decision)
                )
            )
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


def native_alternative_for_owner(decision, owner, *, exchange=None, exchanges=()):
    """Return a native supplier reviewed for this foreground and, where required, exchange."""
    for alternative in reviewed_native_alternatives(decision):
        if not _alternative_owns(alternative, owner):
            continue
        if alternative.get("recorded_waste_demand") and not _is_recorded_positive_waste(exchange):
            continue
        match = alternative.get("exchange_match")
        if match is None:
            return alternative
        if _matches_unique_exchange(exchange, match, exchanges):
            return alternative
    return None


def _alternative_owns(alternative, owner):
    if owner in alternative["foregrounds"]:
        return True
    if owner is None:
        return False
    source_code = alternative.get("runtime_foreground_codes", {}).get(owner["code"])
    return source_code is not None and {**owner, "code": source_code} in alternative["foregrounds"]


def _valid_runtime_foreground_codes(alternative):
    if "runtime_foreground_codes" not in alternative:
        return True
    codes = alternative["runtime_foreground_codes"]
    return (
        "exchange_match" in alternative
        and isinstance(codes, dict)
        and bool(codes)
        and all(
            isinstance(code, str)
            and code.startswith("clic-")
            and isinstance(source, str)
            and code != source
            and sum(owner["code"] == source for owner in alternative["foregrounds"]) == 1
            for code, source in codes.items()
        )
    )


def _matches_unique_exchange(exchange, match, exchanges):
    if exchange is None or not _matches_exchange(exchange, match):
        return False
    identity = _identity(exchange)
    return sum(_identity(candidate) == identity and _matches_exchange(candidate, match) for candidate in exchanges) == 1


def _workbook_amount(amount):
    return float(format(amount, ".16g"))


def _matches_exchange(exchange, match):
    amount = exchange.get("amount")
    reviewed_amount = match["amount"]
    return (
        exchange.get("type") == "technosphere"
        and type(amount) in (int, float)
        # The Brightway Excel writer serializes numeric cells with 16 significant digits.
        # Match that one alternate representation, not a range of nearby quantities.
        and (amount == reviewed_amount or amount == _workbook_amount(reviewed_amount))
        and exchange.get("comment") == match["comment"]
    )


def _is_recorded_positive_waste(exchange):
    return (
        exchange is not None
        and exchange.get("type") == "technosphere"
        and exchange.get("categories") in ("Waste to treatment", ["Waste to treatment"], ("Waste to treatment",))
        and type(exchange.get("amount")) in (int, float)
        and isfinite(exchange["amount"])
        and exchange["amount"] > 0
    )


def _valid_native_alternative(decision):
    alternatives = reviewed_native_alternatives(decision)
    if decision["disposition"] != "keep" or not isinstance(alternatives, (list, tuple)) or not alternatives:
        return False
    if not all(_valid_native_alternative_entry(alternative) for alternative in alternatives):
        return False
    match_kinds = {"exchange_match" in entry for entry in alternatives}
    return _alternative_scopes_are_disjoint(alternatives, decision.get("foregrounds", ())) and (
        bool(decision.get("foregrounds")) or decision.get("alternatives_only") is True or len(match_kinds) == 1
    )


def _alternative_scopes_are_disjoint(alternatives, whole_foregrounds=()):
    scopes = defaultdict(list)
    for owner in whole_foregrounds:
        scopes[owner["code"], tuple(owner["identity"])].append(None)
    for entry in alternatives:
        match = entry.get("exchange_match")
        key = (match["comment"], _workbook_amount(match["amount"])) if match is not None else None
        for owner in entry["foregrounds"]:
            code, identity = owner["code"], tuple(owner["identity"])
            scopes[code, identity].append(key)
            for alias, source in entry.get("runtime_foreground_codes", {}).items():
                if source == code:
                    scopes[alias, identity].append(key)
    return all(len(keys) == len(set(keys)) and (None not in keys or len(keys) == 1) for keys in scopes.values())


def _valid_native_alternative_entry(alternative):
    required = {"target_witness", "foregrounds", "reason", "evidence"}
    bases = {"conversion_factor", "mass_basis", "recorded_energy_unit", "recorded_waste_demand"}
    optional = bases | {"exchange_match", "runtime_foreground_codes"}
    if not (
        isinstance(alternative, dict)
        and required <= alternative.keys() <= required | optional
        and _valid_foreground_scope(alternative["foregrounds"])
        and _valid_runtime_foreground_codes(alternative)
        and isinstance(alternative["reason"], str)
        and alternative["reason"].strip()
        and isinstance(alternative["evidence"], list)
        and alternative["evidence"]
        and all(isinstance(item, str) and item.strip() for item in alternative["evidence"])
        and isinstance(alternative["target_witness"], dict)
        and ("exchange_match" not in alternative or _valid_exchange_match(alternative["exchange_match"]))
        and len(bases & alternative.keys()) <= 1
        and ("mass_basis" not in alternative or _valid_mass_basis(alternative["mass_basis"]))
        and (
            "recorded_energy_unit" not in alternative
            or (alternative["recorded_energy_unit"] == "kilowatt hour" and "exchange_match" in alternative)
        )
        and ("recorded_waste_demand" not in alternative or alternative["recorded_waste_demand"] is True)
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


def _valid_exchange_match(match):
    return (
        isinstance(match, dict)
        and match.keys() == {"comment", "amount"}
        and (match["comment"] is None or (isinstance(match["comment"], str) and bool(match["comment"].strip())))
        and type(match["amount"]) in (int, float)
        and isfinite(match["amount"])
        and match["amount"] != 0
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
    if "recorded_waste_demand" in alternative:
        if (
            source_unit == target_unit
            and source_unit in {"kilogram", "cubic meter"}
            and factor == source_reference == -1
            and _valid_native_alternative_entry(alternative)
        ):
            return 1
        return None
    if "recorded_energy_unit" in alternative:
        if (
            source_unit == target_unit == "megajoule"
            and factor == source_reference == 1
            and _valid_native_alternative_entry(alternative)
        ):
            return 3.6
        return None
    if "mass_basis" in alternative:
        basis = alternative["mass_basis"]
        if (
            source_unit != "kilogram"
            or target_unit != "kilogram"
            or source_reference != 1
            or "conversion_factor" in alternative
            or not _valid_mass_basis(basis)
        ):
            return None
        ratio = basis["source_mass_fraction"] / basis["target_mass_fraction"]
        if not (0 < ratio and isfinite(ratio)):
            return None
        if factor == 1 or (
            factor == ratio and _identity(rule["target"]) == tuple(alternative["target_witness"]["identity"])
        ):
            return ratio
        return None
    if source_unit != target_unit:
        factor = alternative.get("conversion_factor")
    elif "conversion_factor" in alternative or factor not in (-1, 1):
        return None
    if factor is None or source_reference not in (-1, 1) or factor * source_reference <= 0:
        return None
    return factor


def reviewed_recipe_alternatives(decision):
    """Return the scoped recipe alternatives in a validated supplier decision."""
    alternatives = decision.get("recipe_alternative", ())
    return (alternatives,) if isinstance(alternatives, dict) else alternatives


def recipe_alternative_for_owner(decision, owner, *, exchange=None, exchanges=()):
    """Return the reviewed recipe for this foreground, if any."""
    return next(
        (
            item
            for item in reviewed_recipe_alternatives(decision)
            if _alternative_owns(item, owner)
            and ("exchange_match" not in item or _matches_unique_exchange(exchange, item["exchange_match"], exchanges))
            and (
                "corrected_amount" not in item
                or (
                    not exchange.get("formula")
                    and exchange.get("uncertainty type", 0) in (0, 1)
                    and not ({"loc", "minimum", "maximum", "scale", "shape"} & exchange.keys())
                )
            )
        ),
        None,
    )


def _valid_recipe_alternative(decision):
    alternatives = reviewed_recipe_alternatives(decision)
    if not (
        decision["disposition"] == "keep"
        and "foreground_quantity_basis" not in decision
        and ("foregrounds" not in decision or _valid_foreground_scope(decision["foregrounds"]))
        and isinstance(alternatives, (list, tuple))
        and alternatives
        and all(_valid_recipe_alternative_entry(item) for item in alternatives)
    ):
        return False
    scoped = (*alternatives, *reviewed_native_alternatives(decision))
    match_kinds = {"exchange_match" in item for item in scoped}
    return _alternative_scopes_are_disjoint(scoped, decision.get("foregrounds", ())) and (
        bool(decision.get("foregrounds")) or len(match_kinds) == 1
    )


def _valid_recipe_alternative_entry(alternative):
    return (
        isinstance(alternative, dict)
        and alternative.keys() - {"exchange_match", "runtime_foreground_codes", "corrected_amount"}
        == {"recipe_id", "fingerprint", "foregrounds", "reason", "evidence"}
        and ("exchange_match" not in alternative or _valid_exchange_match(alternative["exchange_match"]))
        and (
            "corrected_amount" not in alternative
            or (
                "exchange_match" in alternative
                and alternative["exchange_match"]["amount"] < 0
                and type(alternative["corrected_amount"]) in (int, float)
                and 0 < alternative["corrected_amount"] < float("inf")
            )
        )
        and all(isinstance(alternative[key], str) and alternative[key].strip() for key in ("recipe_id", "reason"))
        and isinstance(alternative["fingerprint"], str)
        and len(alternative["fingerprint"]) == 64
        and all(char in hexdigits for char in alternative["fingerprint"])
        and isinstance(alternative["evidence"], list)
        and bool(alternative["evidence"])
        and all(isinstance(item, str) and item.strip() for item in alternative["evidence"])
        and _valid_foreground_scope(alternative["foregrounds"])
        and _valid_runtime_foreground_codes(alternative)
    )


def _check_recipe_alternative(resource, operation, rule, source, target, decision, alternative):
    if operation != "replace":
        return False
    recipe_id = alternative["recipe_id"]
    recipe = resource["recipes"].get(recipe_id)
    approved_target = {"recipe_ref": recipe_id}
    outputs = decision["witnesses"]["source"].get("reference_outputs")
    source_reference = next((amount for amount in (-1, 1) if outputs == [[amount, True]]), None)
    factor = rule.get("conversion_factor")
    sign_review = rule.get("reference_flow_sign_review", {})
    quantity_correction = sign_review.get("scoped_quantity_correction", False)
    if quantity_correction != ("corrected_amount" in alternative) or (
        quantity_correction
        and not (
            rule["target"] == approved_target
            and decision.get("alternatives_only")
            and decision["confidence"] in {"medium", "high"}
        )
    ):
        return False
    # A scoped recipe measured in source units supplies its own unit conversion through its inputs.
    unit_change = "recipe_ref" not in rule["target"] and _identity(rule["target"])[3] != _identity(rule["source"])[3]
    exact_native_unit_change = (
        unit_change
        and "exchange_match" in alternative
        and source_reference is not None
        and factor is not None
        and factor * source_reference > 0
    )
    if (
        source_reference is None
        or (factor != source_reference and not exact_native_unit_change)
        or sign_review.get("status") != "verified"
        or recipe is None
        # Empty recipes require both a signed handoff and an exact exchange.
        or (
            recipe.get("zero_burden")
            and not (
                "exchange_match" in alternative
                and (
                    (rule["target"] == approved_target and decision.get("alternatives_only"))
                    or (
                        sign_review.get("scoped_waste_handoff") == approved_target
                        and decision["confidence"] in {"medium", "high"}
                        and alternative["exchange_match"]["amount"] < 0
                    )
                )
            )
        )
        or (not quantity_correction and _canonical_unit(recipe["unit"]) != _identity(rule["source"])[3])
    ):
        return False
    alternate_rule = {**rule, "target": approved_target}
    if factor != source_reference:
        alternate_rule["conversion_factor"] = source_reference
    if quantity_correction:
        alternate_rule["corrected_amount"] = alternative["corrected_amount"]
    return alternative["fingerprint"] == compatibility_rule_fingerprint(
        resource, operation, alternate_rule, source, target
    )


def _identity(record):
    name, product, location, unit = _technosphere_identity(record)
    return name, product, location, _canonical_unit(unit)


def reviewed_candidates(resource, source, *, identities=None):
    """Index the exact release's candidate rules, optionally for the requested suppliers only."""
    operations = ("replace", "delete", "disaggregate")
    if identities is not None:
        identities = set(identities)
        # Filter before choosing profile-specific signs, including replacements that
        # become deletions. Match units after selection so aliases behave the same.
        prefixes = {identity[:3] for identity in identities}
        resource = {
            **resource,
            **{
                operation: [
                    rule
                    for rule in resource.get(operation, ())
                    if _technosphere_identity(rule["source"])[:3] in prefixes
                ]
                for operation in operations
            },
        }
    selected = select_profile_sign_rules(resource, source)
    index = defaultdict(list)
    for operation in operations:
        for rule in selected.get(operation, ()):
            identity = _identity(rule["source"])
            if identities is None or identity in identities:
                index[identity].append((operation, rule))
    return index


def _reviewed_owner(foreground):
    return {"code": foreground.get("code"), "identity": list(_identity(foreground))} if foreground else None


def supplier_review(
    resource, candidates, decisions, source, target, *, foreground: Mapping | None = None, exchange=None
):
    """Resolve the disposition of an exact supplier or report why it cannot run."""
    if not candidates:
        return "unresolved", None, "No crosswalk candidate exists for the exact source supplier."
    if len(candidates) != 1:
        return "unresolved", None, "Multiple crosswalk candidates exist for the exact source supplier."
    operation, rule = candidates[0]
    rule_id = rule["id"]
    decision = decisions.get(rule_id)
    owner = _reviewed_owner(foreground)
    exchanges = foreground.get("exchanges", ()) if foreground else ()
    alternative = native_alternative_for_owner(decision or {}, owner, exchange=exchange, exchanges=exchanges)
    sign_review = rule.get("reference_flow_sign_review", {})
    # An exact exchange's native substitute uses its own target reference
    # witness. It does not certify the default target or any other exchange.
    if sign_review.get("status") == "unresolved" and not (alternative and "exchange_match" in alternative):
        # An exact rejection does not require deciding how to convert its sign.
        # Recipe rejections bind the recipe graph through the fingerprint, not a native target identity.
        if (
            decision is not None
            and decision["disposition"] == "reject"
            and operation == "replace"
            and tuple(decision["witnesses"]["source"].get("identity", ())) == _identity(rule["source"])
            and (
                "target" not in decision["witnesses"]
                if "recipe_ref" in rule["target"]
                else tuple(decision["witnesses"].get("target", {}).get("identity", ())) == _identity(rule["target"])
            )
            and decision["fingerprint"] == compatibility_rule_fingerprint(resource, operation, rule, source, target)
        ):
            return "reject", rule_id, decision["reason"]
        reason = sign_review.get("reason") or "The exact 3.12 reference-flow decision is unresolved."
        return "unresolved", rule_id, reason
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
    alternatives = reviewed_native_alternatives(decision)
    recipe_alternatives = reviewed_recipe_alternatives(decision)
    if sign_review.get("scoped_quantity_correction") and not (
        decision.get("alternatives_only") and recipe_alternatives and not alternatives
    ):
        return "stale", rule_id, "The quantity correction requires an exact foreground recipe approval."
    scoped_alternatives = (*alternatives, *recipe_alternatives)
    exchange_only = (
        not scope and scoped_alternatives and all("exchange_match" in entry for entry in scoped_alternatives)
    )
    if scope or scoped_alternatives:
        if alternative:
            outputs = witnesses["source"].get("reference_outputs")
            source_reference = next((amount for amount in (-1, 1) if outputs == [[amount, True]]), None)
            if operation != "replace" or native_alternative_factor(alternative, rule, source_reference) is None:
                return "stale", rule_id, "The native alternative requires a verified unit basis and reference sign."
            return "keep", rule_id, alternative["reason"]
        if recipe_alternative := recipe_alternative_for_owner(decision, owner, exchange=exchange, exchanges=exchanges):
            if not _check_recipe_alternative(resource, operation, rule, source, target, decision, recipe_alternative):
                return "stale", rule_id, "The foreground recipe or its reference evidence changed since review."
            return "keep", rule_id, recipe_alternative["reason"]
        if decision.get("alternatives_only"):
            # None of the reviewed alternatives matched. Never use the base candidate.
            return OUTSIDE_FOREGROUND_SCOPE, rule_id, decision["reason"]
        if decision.get("preserve_base_for_other_foregrounds"):
            # The original supplier remains approved, but it must not mask a
            # changed exchange in an owner with a separately identified intent.
            exchange_only = any(_alternative_owns(entry, owner) for entry in scoped_alternatives)
        if exchange_only or (scope and owner not in scope):
            if owner in decision.get("provisional_foregrounds", ()):
                provisional_recipe = decision.get("provisional_recipe")
                if provisional_recipe and not _check_recipe_alternative(
                    resource, operation, rule, source, target, decision, provisional_recipe
                ):
                    return "stale", rule_id, "The provisional recipe changed since its scope was recorded."
                return PROVISIONAL, rule_id, decision["provisional_reason"]
            return OUTSIDE_FOREGROUND_SCOPE, rule_id, "This supplier approval is limited to its reviewed foregrounds."
    if disposition == "keep" and decision["confidence"] == "low":
        return PROVISIONAL, rule_id, decision["reason"]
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
        index = reviewed_candidates(resource, source, identities=used)
        decisions = load_uvek_quality_review()["decisions"]
        for identity, uses in used.items():
            candidates = index.get(identity, ())
            assessment = supplier_review(resource, candidates, decisions, source, target)
            decision = decisions.get(assessment[1], {})
            grouped = defaultdict(list)
            for dataset_index, exchange_index in uses:
                dataset = data[dataset_index]
                owner = _reviewed_owner(dataset)
                exchanges = dataset["exchanges"]
                exchange = exchanges[exchange_index]
                alternate = native_alternative_for_owner(decision, owner, exchange=exchange, exchanges=exchanges)
                recipe_alternate = recipe_alternative_for_owner(decision, owner, exchange=exchange, exchanges=exchanges)
                outcome = (
                    supplier_review(
                        resource, candidates, decisions, source, target, foreground=dataset, exchange=exchange
                    )
                    if assessment[0] == OUTSIDE_FOREGROUND_SCOPE
                    or alternate
                    or recipe_alternate
                    or decision.get("preserve_base_for_other_foregrounds")
                    else assessment
                )
                if outcome[0] == "keep" and alternate:
                    source_reference = decision["witnesses"]["source"]["reference_outputs"][0][0]
                    native_alternatives[dataset_index, exchange_index] = (
                        tuple(alternate["target_witness"]["identity"]),
                        outcome[1],
                        alternate["reason"],
                        native_alternative_factor(alternate, candidates[0][1], source_reference),
                        {
                            key: alternate[key]
                            for key in ("mass_basis", "recorded_energy_unit", "recorded_waste_demand")
                            if key in alternate
                        },
                    )
                elif outcome[0] in ("keep", PROVISIONAL):
                    rule = candidates[0][1]
                    provisional_recipe = decision.get("provisional_recipe") if outcome[0] == PROVISIONAL else None
                    if provisional_recipe:
                        selected = {**rule, "target": {"recipe_ref": provisional_recipe["recipe_id"]}}
                        selected.pop("technosphere_information_loss", None)
                        evidence = provisional_recipe["evidence"]
                    elif recipe_alternate:
                        selected = {
                            **rule,
                            "target": {"recipe_ref": recipe_alternate["recipe_id"]},
                            "conversion_factor": decision["witnesses"]["source"]["reference_outputs"][0][0],
                        }
                        selected.pop("technosphere_information_loss", None)
                        if "corrected_amount" in recipe_alternate:
                            selected["corrected_amount"] = recipe_alternate["corrected_amount"]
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
                grouped[outcome, alternate is not None].append(f"datasets[{dataset_index}].exchanges[{exchange_index}]")
            for ((disposition, rule_id, reason), uses_native_alternative), paths in grouped.items():
                accepted = disposition in ("keep", "omit")
                provisional = disposition == PROVISIONAL
                if provisional:
                    severity, code, confidence = Severity.WARNING, "migration.uvek_supplier_quality_provisional", "low"
                elif accepted:
                    severity, code = Severity.INFO, "migration.uvek_supplier_quality_approved"
                    confidence = decisions.get(rule_id, {}).get("confidence") if disposition == "keep" else None
                else:
                    severity, code, confidence = Severity.ERROR, "migration.uvek_supplier_quality_blocked", None
                decision = decisions.get(rule_id, {})
                details = {
                    "source": identity,
                    "rule_id": rule_id,
                    "disposition": disposition,
                    "confidence": confidence,
                    "matching_paths": paths,
                }
                if disposition == "keep" and not uses_native_alternative and "foreground_quantity_basis" in decision:
                    details["foreground_quantity_basis"] = decision["foreground_quantity_basis"]
                issues.append(
                    Issue(
                        severity=severity,
                        code=code,
                        message=f"{identity[0]} ({identity[2]}). {reason}",
                        stage=STAGE,
                        path=paths[0],
                        details=details,
                    )
                )
    report = StageReport(stage=STAGE, label="UVEK 3.12 supplier quality review", issues=tuple(issues))
    return report, native_alternatives, approved_recipes
