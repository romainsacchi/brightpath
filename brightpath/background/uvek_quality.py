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
from brightpath.background.validation import _biosphere_identity, _technosphere_identity
from brightpath.core.reports import Issue, Severity, StageKind, StageReport
from brightpath.exceptions import MigrationError
from brightpath.migrations.engine import _canonical_unit
from brightpath.migrations.resources import _load_resource_manifest, _verify_manifest_entry
from brightpath.migrations.schema import IDENTITY_FIELDS

REVIEW_FILE = "ecoinvent-3.12-to-uvek-2025-quality.json"
STAGE = StageKind.BACKGROUND_MIGRATION
OUTSIDE_FOREGROUND_SCOPE = "outside_foreground_scope"
PROVISIONAL = "provisional"
APPROVED_CONFIDENCE = ("medium", "high")


def _unique_fields(pairs):
    fields = dict(pairs)
    if len(fields) != len(pairs):
        raise ValueError("Duplicate key in the UVEK supplier quality review.")
    return fields


@lru_cache(maxsize=1)
def load_uvek_quality_review():
    """Load the independently reviewed dispositions for the 3.12 crosswalk."""
    path = DATA_DIR / "migrations" / "uvek" / REVIEW_FILE
    try:
        raw = path.read_bytes()
        payload = json.loads(raw, object_pairs_hook=_unique_fields)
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
                and confidence not in APPROVED_CONFIDENCE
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
                    or not _valid_recipe_alternative_entry(decision["provisional_recipe"], provisional=True)
                    or "exchange_match" in decision["provisional_recipe"]
                    or decision["provisional_recipe"]["foregrounds"] != decision.get("provisional_foregrounds")
                )
            )
            or ("foregrounds" in decision and (disposition != "keep" or not _valid_foreground_scope(foregrounds)))
            or (
                "supplier_evidence" in decision
                and (
                    disposition != "keep"
                    or foregrounds is not None
                    or decision.get("alternatives_only")
                    or not isinstance(decision["supplier_evidence"], list)
                    or not decision["supplier_evidence"]
                    or not all(isinstance(s, str) and s.strip() for s in decision["supplier_evidence"])
                )
            )
            or not _valid_reviewed_purchases(decision, dependencies)
            or (
                "excluded_foregrounds" in decision
                and (
                    disposition != "keep"
                    or foregrounds is not None
                    or decision.get("alternatives_only")
                    or not _valid_foreground_scope(decision["excluded_foregrounds"])
                    or not decision.get("supplier_evidence")
                )
            )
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
    _check_credit_pairs(payload["decisions"])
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
        if _matches_alternative_inputs(alternative, owner, exchange, exchanges) and _matches_reviewed_purchases(
            alternative, owner, exchange, exchanges
        ):
            return alternative
    return None


def _alternative_owns(alternative, owner):
    if owner in alternative["foregrounds"]:
        return True
    if owner is None or not isinstance(owner.get("code"), str):
        return False
    source_code = alternative.get("runtime_foreground_codes", {}).get(owner["code"])
    return source_code is not None and {**owner, "code": source_code} in alternative["foregrounds"]


def requires_exchange_review(decision, owner=None):
    """Return whether the audit needs actual migrated purchases for a supplier or a particular owner."""
    if "reviewed_purchases" in decision and (owner is None or owner in decision["foregrounds"]):
        return True
    return any(
        ("exchange_match" in entry or "reviewed_purchases" in entry or entry.get("recorded_waste_demand"))
        and (owner is None or _alternative_owns(entry, owner))
        for entry in (*reviewed_native_alternatives(decision), *reviewed_recipe_alternatives(decision))
    )


def approval_scope(approval):
    """Describe the evidence needed to reuse a selected, validated approval."""
    if "required_inputs" in approval:
        return "companion_inputs"
    if "reviewed_purchases" in approval:
        return "reviewed_purchases"
    if "exchange_match" in approval:
        return "exchange"
    if approval.get("recorded_waste_demand"):
        return "positive_waste"
    return "foreground" if approval.get("foregrounds") else "supplier"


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


def _reviewed_amounts(match):
    """Return only exact amounts reachable by writing the reviewed rows to Excel."""
    amount = match["amount"]
    amounts = {amount, _workbook_amount(amount)}
    if "source_split" in match:
        # A workbook may be written before the version migration, after the
        # split, or both. Rounding and multiplication need not commute.
        split = match["source_split"]
        migrated = _workbook_amount(split["amount"]) * split["allocation"]
        amounts.update((migrated, _workbook_amount(migrated)))
    return amounts


def _matches_exchange(exchange, match):
    amount = exchange.get("amount")
    return (
        exchange.get("type") == match.get("type", "technosphere")
        and (exchange.get("formula") or None) == match.get("formula")
        and type(amount) in (int, float)
        and amount in _reviewed_amounts(match)
        and exchange.get("comment") == match.get("comment")
    )


def _valid_reviewed_purchases(approval, dependencies=()):
    """Each reviewed buyer code must have one complete set of signed purchases."""
    if "reviewed_purchases" not in approval:
        return True
    groups = approval["reviewed_purchases"]
    if (
        not isinstance(groups, list)
        or not groups
        or not approval.get("foregrounds")
        or {"exchange_match", "required_inputs", "runtime_foreground_codes"} & approval.keys()
    ):
        return False
    products = {entry["code"]: entry["identity"][1] for entry in approval["foregrounds"]}
    if len(products) != len(approval["foregrounds"]):
        return False
    optional = {"paired_input", "published_product", "published_loc", "separate_freight"}
    seen = set()
    for group in groups:
        if not isinstance(group, dict) or group.keys() - optional != {
            "codes",
            "exchanges",
            "production_amount",
        }:
            return False
        codes, matches = group["codes"], group["exchanges"]
        production = group["production_amount"]
        if (
            type(production) not in (int, float)
            or not isfinite(production)
            or production == 0
            or not isinstance(codes, list)
            or not codes
            or not all(isinstance(code, str) and code for code in codes)
            or len(codes) != len(set(codes))
            or not set(codes).issubset(products)
            or seen.intersection(codes)
            or not isinstance(matches, list)
            or not matches
            or not all(_valid_exchange_match(match) for match in matches)
        ):
            return False
        if "published_product" in group:
            label = group["published_product"]
            if not isinstance(label, str) or any(label.casefold() != products[code].casefold() for code in codes):
                return False
        if "published_loc" in group:
            loc = group["published_loc"]
            if type(loc) not in (int, float) or not isfinite(loc) or loc == production:
                return False
        if "separate_freight" in group:
            if "paired_input" in group or not _valid_separate_freight(group["separate_freight"], dependencies):
                return False
        if "paired_input" in group:
            # A retirement can be recognised by the corresponding purchased
            # mass. Both rows may carry the source workbook's uncertainty.
            pair = group["paired_input"]
            if not (
                len(matches) == 1
                and matches[0]["amount"] < 0
                and _valid_required_inputs([pair])
                and pair["type"] == "technosphere"
                and pair["amount"] == -matches[0]["amount"]
                and any(
                    witness.get("role") == "source"
                    and witness.get("identity") == list(_identity(pair))
                    and witness.get("reference_outputs") == [[1, True]]
                    for witness in dependencies
                )
            ):
                return False
        seen.update(codes)
    return seen == products.keys()


def _valid_separate_freight(rows, dependencies):
    """Require a positive freight service and a source witness for every separate leg."""
    if not isinstance(rows, list) or not rows:
        return False
    for leg in rows:
        if not isinstance(leg, dict) or leg.keys() != {"identity", "amount"}:
            return False
        identity, quantity = leg["identity"], leg["amount"]
        if (
            not isinstance(identity, list)
            or len(identity) != 4
            or not all(isinstance(value, str) and value.strip() for value in identity)
            or identity[-1] != "ton kilometer"
            or type(quantity) not in (int, float)
            or not 0 < quantity < float("inf")
            or not any(
                ref.get("role") == "source"
                and ref.get("identity") == identity
                and ref.get("reference_outputs") == [[1, True]]
                for ref in dependencies
            )
        ):
            return False
    return True


def _matches_separate_freight(expected, exchanges):
    """Preserve a plant-gate exception only with the complete recorded freight demand."""
    remaining = list(expected)
    for row in exchanges:
        if row.get("type") not in ("technosphere", "substitution"):
            continue
        identity = _identity(row)
        if identity[-1] != "ton kilometer":
            continue
        amount = row.get("amount")
        if (
            row["type"] != "technosphere"
            or type(amount) not in (int, float)
            or row.get("formula")
            or row.get("uncertainty type", 0) not in (0, 1)
            or row.get("loc", amount) != amount
            or {"minimum", "maximum", "scale", "shape"}.intersection(row)
        ):
            return False
        for i, leg in enumerate(remaining):
            if tuple(leg["identity"]) == identity and amount in _reviewed_amounts(leg):
                remaining.pop(i)
                break
        else:
            return False
    return not remaining


def _matches_production(owner, exchanges, expected, group=None):
    """Bind the signed denominator to the reviewed product, location and unit."""
    outputs = [row for row in exchanges if row.get("type") == "production"]
    if not owner or len(outputs) != 1:
        return False
    output = outputs[0]
    group = group or {}
    product, location, unit = _identity(output)[1:]
    # A published spelling may differ only in case. A stale loc on a
    # deterministic output is metadata, never an alternative denominator.
    recorded_loc = (
        "published_loc" in group
        and output.get("uncertainty type") == 1
        and type(output.get("loc")) in (int, float)
        and output["loc"] == group["published_loc"]
    )
    # The owner already binds the activity name and code. A production
    # exchange can have a different display name in the original workbook.
    return (
        (product == owner["identity"][1] or ("published_product" in group and product == group["published_product"]))
        and (location, unit) == tuple(owner["identity"][2:])
        and type(output.get("amount")) in (int, float)
        and output["amount"] in (expected, _workbook_amount(expected))
        and not output.get("formula")
        and output.get("uncertainty type", 0) in (0, 1)
        and (recorded_loc or output.get("loc", output["amount"]) == output["amount"])
        and not {"minimum", "maximum", "scale", "shape"}.intersection(output)
    )


def _matches_reviewed_purchases(approval, owner, exchange, exchanges):
    """Apply a buyer-specific correction only to the reviewed supplier lines, in any order."""
    if "reviewed_purchases" not in approval:
        return True
    if owner is None or exchange is None or exchange.get("type") != "technosphere":
        return False
    group = next((item for item in approval["reviewed_purchases"] if owner["code"] in item["codes"]), None)
    if not group or not _matches_production(owner, exchanges, group["production_amount"], group):
        return False
    if "separate_freight" in group and not _matches_separate_freight(group["separate_freight"], exchanges):
        return False
    expected = group["exchanges"]

    def matches(candidate, match):
        # Blank Excel comment cells may also be absent in the archive.
        if candidate.get("comment") == "":
            candidate = {**candidate, "comment": None}
        return _matches_exchange(candidate, match)

    if not expected or not any(matches(exchange, match) for match in expected):
        return False
    if pair := group.get("paired_input"):
        paired = [
            row
            for row in exchanges
            if row.get("type") in ("technosphere", "substitution") and _identity(row) == _identity(pair)
        ]
        if (
            len(paired) != 1
            or not matches(paired[0], pair)
            or paired[0]["amount"] != -exchange["amount"]
            or pair["unit"] != exchange.get("unit")
        ):
            return False
    # Compare the complete multiset, including repeated quantities and both
    # signs. Unrelated suppliers do not establish or invalidate this match.
    identity = _identity(exchange)
    remaining = list(expected)
    for candidate in exchanges:
        if candidate.get("type") not in ("technosphere", "substitution") or _identity(candidate) != identity:
            continue
        for i, match in enumerate(remaining):
            if matches(candidate, match):
                remaining.pop(i)
                break
        else:
            return False
    return not remaining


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
    dependencies = decision.get("dependency_witnesses", ())
    if not all(_valid_native_alternative_entry(alternative, dependencies) for alternative in alternatives):
        return False
    return _valid_alternative_scopes(decision, alternatives)


def _valid_alternative_scopes(decision, alternatives):
    """Mix buyer and exchange exceptions only with an explicit disposition for other buyers."""
    if not _alternative_scopes_are_disjoint(alternatives, decision.get("foregrounds", ())):
        return False
    return (
        bool(decision.get("foregrounds"))
        or decision.get("alternatives_only") is True
        or len({"exchange_match" in entry for entry in alternatives}) == 1
        or (decision.get("preserve_base_for_other_foregrounds") is True and bool(decision.get("supplier_evidence")))
    )


def _alternative_scopes_are_disjoint(alternatives, whole_foregrounds=()):
    scopes = defaultdict(list)
    for owner in whole_foregrounds:
        scopes[owner["code"], tuple(owner["identity"])].append(None)
    for entry in alternatives:
        match = entry.get("exchange_match")
        keys = {(match["comment"], value) for value in _reviewed_amounts(match)} if match is not None else {None}
        for owner in entry["foregrounds"]:
            code, identity = owner["code"], tuple(owner["identity"])
            scopes[code, identity].extend(keys)
            for alias, source in entry.get("runtime_foreground_codes", {}).items():
                if source == code:
                    scopes[alias, identity].extend(keys)
    return all(len(keys) == len(set(keys)) and (None not in keys or len(keys) == 1) for keys in scopes.values())


def _valid_native_alternative_entry(alternative, dependencies=()):
    required = {"target_witness", "foregrounds", "reason", "evidence", "confidence"}
    bases = {"conversion_factor", "mass_basis", "recorded_energy_unit", "recorded_waste_demand"}
    optional = bases | {"exchange_match", "runtime_foreground_codes", "required_inputs", "reviewed_purchases"}
    if not (
        isinstance(alternative, dict)
        and required <= alternative.keys() <= required | optional
        and alternative["confidence"] in APPROVED_CONFIDENCE
        and _valid_foreground_scope(alternative["foregrounds"])
        and _valid_reviewed_purchases(alternative, dependencies)
        and _valid_runtime_foreground_codes(alternative)
        and isinstance(alternative["reason"], str)
        and alternative["reason"].strip()
        and isinstance(alternative["evidence"], list)
        and alternative["evidence"]
        and all(isinstance(item, str) and item.strip() for item in alternative["evidence"])
        and isinstance(alternative["target_witness"], dict)
        and _valid_alternative_inputs(alternative, dependencies)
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


def _valid_source_split(split, amount):
    return (
        isinstance(split, dict)
        and split.keys() == {"amount", "allocation"}
        and type(split["amount"]) in (int, float)
        and isfinite(split["amount"])
        and type(split["allocation"]) is float
        and 0 < split["allocation"] < 1
        and split["amount"] * split["allocation"] == amount
    )


def _valid_exchange_match(match):
    return (
        isinstance(match, dict)
        and match.keys()
        in ({"comment", "amount"}, {"comment", "amount", "source_split"}, {"comment", "amount", "formula"})
        and (match["comment"] is None or (isinstance(match["comment"], str) and bool(match["comment"].strip())))
        and ("formula" not in match or (isinstance(match["formula"], str) and bool(match["formula"].strip())))
        and type(match["amount"]) in (int, float)
        and isfinite(match["amount"])
        and match["amount"] != 0
        and ("source_split" not in match or _valid_source_split(match["source_split"], match["amount"]))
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


def native_alternative_factor(alternative, rule, source_reference, *, dependencies=()):
    """Return the factor after checking its unit basis and reference sign."""
    source_unit = _identity(rule["source"])[3]
    target_unit = alternative["target_witness"]["identity"][3]
    factor = rule.get("conversion_factor")
    if "recorded_waste_demand" in alternative:
        if (
            source_unit == target_unit
            and source_unit in {"kilogram", "cubic meter"}
            and factor == source_reference == -1
            and _valid_native_alternative_entry(alternative, dependencies)
        ):
            return 1
        return None
    if "recorded_energy_unit" in alternative:
        if (
            source_unit == target_unit == "megajoule"
            and factor == source_reference == 1
            and _valid_native_alternative_entry(alternative, dependencies)
        ):
            return 3.6
        return None
    if "mass_basis" in alternative:
        basis = alternative["mass_basis"]
        if (
            source_unit != "kilogram"
            or target_unit != "kilogram"
            or source_reference not in (-1, 1)
            or "conversion_factor" in alternative
            or not _valid_mass_basis(basis)
        ):
            return None
        ratio = basis["source_mass_fraction"] / basis["target_mass_fraction"]
        if not (0 < ratio and isfinite(ratio)):
            return None
        if source_reference == -1:
            # Convert the solids in a specific waste demand and flip its sign once.
            match = alternative.get("exchange_match")
            return -ratio if factor == -1 and _valid_exchange_match(match) and match["amount"] < 0 else None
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


def _fixed_demand(exchange):
    return (
        exchange is not None
        and not exchange.get("formula")
        and exchange.get("uncertainty type", 0) in (0, 1)
        and not ({"loc", "minimum", "maximum", "scale", "shape"} & exchange.keys())
    )


def _required_identity(row):
    return _biosphere_identity(row) if row.get("type") == "biosphere" else _identity(row)


def _paired_credit(alternative):
    return next((row for row in alternative.get("required_inputs", ()) if "credit_rule_id" in row), None)


def _check_credit_pairs(decisions):
    """Require reciprocal approvals for negative demands on positive-reference products."""

    def entries(decision):
        return (*reviewed_native_alternatives(decision), *reviewed_recipe_alternatives(decision))

    def companions(entry):
        return [row for row in entry.get("required_inputs", ()) if "credit_rule_id" not in row]

    for rule_id, decision in decisions.items():
        for entry in entries(decision):
            if (credit := _paired_credit(entry)) is None:
                continue
            other_id = credit["credit_rule_id"]
            other = decisions.get(other_id, {})
            source = other.get("witnesses", {}).get("source", {})
            if (
                rule_id == other_id
                or decision.get("confidence") not in {"medium", "high"}
                or source.get("reference_outputs") != [[1, True]]
                or source.get("identity") != list(_identity(credit))
                or {**source, "role": "source"} not in decision.get("dependency_witnesses", ())
                or not any(
                    (peer := _paired_credit(candidate)) is not None
                    and peer["credit_rule_id"] == rule_id
                    and candidate.get("exchange_match") == {k: credit[k] for k in ("amount", "comment")}
                    and candidate["foregrounds"] == entry["foregrounds"]
                    and candidate.get("runtime_foreground_codes") == entry.get("runtime_foreground_codes")
                    and companions(candidate) == companions(entry)
                    for candidate in entries(other)
                )
            ):
                raise MigrationError(f"Unmatched UVEK market credit in supplier decision {rule_id}.")


def _valid_required_inputs(inputs, dependencies=()):
    """Check the fixed exchanges that a scoped substitution relies on."""
    if not isinstance(inputs, list) or not inputs:
        return False
    for row in inputs:
        if not isinstance(row, dict) or row.get("type") not in ("technosphere", "biosphere"):
            return False
        fields = IDENTITY_FIELDS
        if row["type"] == "biosphere":
            fields = ("name", "unit", "categories")
            categories = row.get("categories")
            if not isinstance(categories, list) or not categories:
                return False
            labels = (row.get("name"), row.get("unit"), *categories)
        else:
            labels = (row.get(key) for key in fields)
        credit = "credit_rule_id" in row
        if credit:
            fields = (*fields, "credit_rule_id")
        if "source_split" in row:
            if row["type"] != "technosphere" or credit:
                return False
            fields = (*fields, "source_split")
        if (
            row.keys() != {*fields, "type", "amount", "comment"}
            or not all(isinstance(value, str) and value.strip() for value in labels)
            or not _valid_exchange_match({k: row[k] for k in ("amount", "comment", "source_split") if k in row})
        ):
            return False
        if credit:
            # An avoided purchase is negative, but the supplier produces a positive reference.
            if (
                row["type"] != "technosphere"
                or row["amount"] >= 0
                or not isinstance(row["credit_rule_id"], str)
                or not row["credit_rule_id"].strip()
                or not row["name"].startswith("market for ")
                or not any(
                    witness.get("role") == "source"
                    and witness.get("identity") == list(_identity(row))
                    and witness.get("reference_outputs") == [[1, True]]
                    for witness in dependencies
                )
            ):
                return False
        elif row["amount"] < 0:
            # A waste market needs evidence of a negative source reference.
            if row["type"] != "technosphere" or not (
                row["name"].startswith("treatment of ")
                or any(
                    witness.get("role") == "source"
                    and witness.get("identity") == list(_identity(row))
                    and witness.get("reference_outputs") == [[-1, True]]
                    for witness in dependencies
                )
            ):
                return False
    # Two separately recorded releases can share an identity. Keep the
    # amount and the comment in the key so a duplicate cannot count twice.
    keys = [(_required_identity(row), value, row["comment"]) for row in inputs for value in _reviewed_amounts(row)]
    return len(keys) == len(set(keys))


def _valid_alternative_inputs(alternative, dependencies=()):
    if "exchange_match" not in alternative:
        return "required_inputs" not in alternative
    if not _valid_exchange_match(alternative["exchange_match"]):
        return False
    if "required_inputs" not in alternative:
        return True
    inputs = alternative["required_inputs"]
    if not _valid_required_inputs(inputs, dependencies):
        return False
    if _paired_credit(alternative) is None:
        return True
    return (
        alternative["exchange_match"]["amount"] < 0
        and len(alternative["foregrounds"]) == 1
        and sum("credit_rule_id" in row for row in inputs) == 1
        and not {"reported_waste_mass", "corrected_amount", "recorded_waste_demand"} & alternative.keys()
    )


def _matches_alternative_inputs(alternative, owner, exchange, exchanges):
    if "production_amount" in alternative and not _matches_production(
        owner, exchanges, alternative["production_amount"]
    ):
        return False
    whole_balance = "reported_waste_mass" in alternative or _paired_credit(alternative) is not None
    if whole_balance or "reported_supply" in alternative:
        # Published quantities are per unit of product. Audit snapshots can omit production.
        outputs = [e for e in exchanges if e.get("type") == "production"]
        if len(outputs) > 1 or any(e.get("amount") != 1 or not _fixed_demand(e) for e in outputs):
            return False
        if whole_balance and len(exchanges) - len(outputs) != 1 + len(alternative.get("required_inputs", ())):
            return False
    if "exchange_match" not in alternative:
        return "required_inputs" not in alternative
    return _matches_unique_exchange(exchange, alternative["exchange_match"], exchanges) and (
        "required_inputs" not in alternative
        or _has_required_inputs(exchange, alternative["required_inputs"], exchanges)
    )


def _has_required_inputs(exchange, inputs, exchanges):
    # A second use of the same supplier or flow is allowed only when
    # every occurrence is explicitly accounted for in the review.
    if not _fixed_demand(exchange):
        return False
    expected = defaultdict(list)
    # Only the review can assert a split. Unrecognized user fields must never extend its scope.
    expected[exchange["type"], _required_identity(exchange)].append(
        {key: exchange.get(key) for key in ("type", "amount", "comment")}
    )
    for row in inputs:
        expected[row["type"], _required_identity(row)].append(row)
    for (kind, identity), rows in expected.items():
        matches = [exc for exc in exchanges if exc.get("type") == kind and _required_identity(exc) == identity]
        if len(matches) != len(rows) or not all(_fixed_demand(exc) for exc in matches):
            return False
        # A single exchange cannot fulfil both the purchase and a requirement.
        if any(sum(_matches_exchange(exc, row) for row in rows) != 1 for exc in matches):
            return False
        if any(sum(_matches_exchange(exc, row) for exc in matches) != 1 for row in rows):
            return False
    return True


def recipe_alternative_for_owner(decision, owner, *, exchange=None, exchanges=()):
    """Return the reviewed recipe for this foreground, if any."""
    return next(
        (
            item
            for item in reviewed_recipe_alternatives(decision)
            if _alternative_owns(item, owner)
            and _matches_alternative_inputs(item, owner, exchange, exchanges)
            and _matches_reviewed_purchases(item, owner, exchange, exchanges)
            and ("corrected_amount" not in item or _fixed_demand(exchange))
        ),
        None,
    )


def _valid_recipe_alternative(decision):
    alternatives = reviewed_recipe_alternatives(decision)
    dependencies = decision.get("dependency_witnesses", ())
    if not (
        decision["disposition"] == "keep"
        and "foreground_quantity_basis" not in decision
        and ("foregrounds" not in decision or _valid_foreground_scope(decision["foregrounds"]))
        and isinstance(alternatives, (list, tuple))
        and alternatives
        and all(_valid_recipe_alternative_entry(item, dependencies) for item in alternatives)
    ):
        return False
    scoped = (*alternatives, *reviewed_native_alternatives(decision))
    return _valid_alternative_scopes(decision, scoped)


def _valid_reported_supply(alternative):
    """Check a count or length reported in place of a mass proxy for an exact purchase."""
    supply = alternative.get("reported_supply")
    return (
        isinstance(supply, dict)
        and supply.keys() == {"amount", "unit"}
        and supply["unit"] in ("meter", "unit")
        and type(supply["amount"]) in (int, float)
        and 0 < supply["amount"] < float("inf")
        and len(alternative.get("foregrounds", ())) == 1
        and alternative.get("runtime_foreground_codes")
        and alternative.get("required_inputs")
        and any(row["type"] == "technosphere" and row["amount"] > 0 for row in alternative["required_inputs"])
        and _valid_exchange_match(alternative.get("exchange_match"))
        and alternative["exchange_match"]["amount"] > 0
        and bool(alternative["exchange_match"]["comment"])
        and not {"corrected_amount", "reported_waste_mass"} & alternative.keys()
    )


def _valid_recipe_alternative_entry(alternative, dependencies=(), *, provisional=False):
    if not isinstance(alternative, dict):
        return False
    corrections = {"corrected_amount", "reported_waste_mass"} & alternative.keys()
    optional = {
        "exchange_match",
        "runtime_foreground_codes",
        "required_inputs",
        "reported_supply",
        "reviewed_purchases",
    }
    if "production_amount" in alternative:
        amount = alternative["production_amount"]
        if (
            "required_inputs" not in alternative
            or type(amount) not in (int, float)
            or not isfinite(amount)
            or not amount
        ):
            return False
        optional.add("production_amount")
    if not provisional:
        if alternative.get("confidence") not in APPROVED_CONFIDENCE:
            return False
        optional.add("confidence")
    return (
        len(corrections) <= 1
        and alternative.keys() - optional - corrections
        == {"recipe_id", "fingerprint", "foregrounds", "reason", "evidence"}
        and _valid_foreground_scope(alternative["foregrounds"])
        and _valid_reviewed_purchases(alternative, dependencies)
        and _valid_alternative_inputs(alternative, dependencies)
        and ("reported_supply" not in alternative or _valid_reported_supply(alternative))
        and (
            "reported_waste_mass" not in alternative
            or ("required_inputs" in alternative and len(alternative["foregrounds"]) == 1)
        )
        and all(
            "exchange_match" in alternative
            and alternative["exchange_match"]["amount"] < 0
            and type(alternative[field]) in (int, float)
            and 0 < alternative[field] < float("inf")
            for field in corrections
        )
        and all(isinstance(alternative[key], str) and alternative[key].strip() for key in ("recipe_id", "reason"))
        and isinstance(alternative["fingerprint"], str)
        and len(alternative["fingerprint"]) == 64
        and all(char in hexdigits for char in alternative["fingerprint"])
        and isinstance(alternative["evidence"], list)
        and bool(alternative["evidence"])
        and all(isinstance(item, str) and item.strip() for item in alternative["evidence"])
        and _valid_runtime_foreground_codes(alternative)
    )


def _selected_recipe_rule(rule, decision, alternative):
    """Use the same signed rule for approval and execution of a scoped recipe."""
    target = {"recipe_ref": alternative["recipe_id"]}
    # Match the canonical integer signs in the approval fingerprints.
    factor = int(decision["witnesses"]["source"]["reference_outputs"][0][0])
    if rule.get("reference_flow_sign_review", {}).get("scoped_recovered_input") == target:
        factor = 1
    selected = {**rule, "target": target}
    if rule.get("conversion_factor") != factor:
        selected["conversion_factor"] = factor
    if "corrected_amount" in alternative:
        selected["corrected_amount"] = alternative["corrected_amount"]
    if "reported_waste_mass" in alternative or "reported_supply" in alternative:
        # Bind the reported quantity, owner and source row. A generic unit
        # conversion would extend this correction to unrelated purchases.
        if "reported_supply" in alternative:
            selected["corrected_amount"] = alternative["reported_supply"]["amount"]
            selected["reported_unit"] = alternative["reported_supply"]["unit"]
        else:
            selected["corrected_amount"] = alternative["reported_waste_mass"]
        selected["reviewed_exchange"] = alternative["exchange_match"]
        selected["reviewed_foregrounds"] = alternative["foregrounds"]
        selected["reviewed_codes"] = alternative.get("runtime_foreground_codes", {})
    if "required_inputs" in alternative:
        selected["required_inputs"] = alternative["required_inputs"]
    return selected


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
    returned_input = sign_review.get("scoped_recovered_input") == approved_target
    if returned_input and not (
        source_reference == -1
        and decision.get("alternatives_only")
        and decision["confidence"] in {"medium", "high"}
        and recipe
        and recipe.get("zero_burden")
        and alternative.get("exchange_match", {}).get("amount", 0) > 0
    ):
        return False
    if quantity_correction != ("corrected_amount" in alternative) or (
        quantity_correction
        and not (
            rule["target"] == approved_target
            and decision.get("alternatives_only")
            and decision["confidence"] in {"medium", "high"}
        )
    ):
        return False
    # A recipe in source units replaces the native unit or concentration conversion.
    native = "recipe_ref" not in rule["target"]
    source_unit = _identity(rule["source"])[3]
    target_unit = _identity(rule["target"])[3] if native else None
    reported_supply = "reported_supply" in alternative
    if reported_supply and not (
        native
        and source_reference == factor == 1
        and sign_review.get("source_sign") == sign_review.get("target_sign") == 1
        and source_unit == target_unit == "kilogram"
        # A separate approval for the ordinary product may coexist with
        # the exact count or length. It cannot stand in for that purchase.
        and (
            decision.get("foregrounds")
            or (decision.get("preserve_base_for_other_foregrounds") is True and decision.get("supplier_evidence"))
        )
        and decision["confidence"] in {"medium", "high"}
        and _valid_reported_supply(alternative)
        and recipe
        and not recipe.get("zero_burden")
        and _canonical_unit(recipe["unit"]) == alternative["reported_supply"]["unit"]
    ):
        return False
    reported_mass = "reported_waste_mass" in alternative
    if reported_mass and not (
        native
        and source_reference == factor == -1
        and sign_review.get("target_sign") == 1
        and source_unit == target_unit == "megajoule"
        and decision.get("preserve_base_for_other_foregrounds") is True
        and decision["confidence"] in {"medium", "high"}
        and not quantity_correction
        and alternative.get("required_inputs")
        and recipe
        and not recipe.get("zero_burden")
        and _canonical_unit(recipe["unit"]) == "kilogram"
    ):
        return False
    basis = decision.get("mass_basis")
    mass_change = (
        source_unit == target_unit == "kilogram"
        and source_reference == 1
        and _valid_mass_basis(basis)
        and factor == basis["source_mass_fraction"] / basis["target_mass_fraction"]
    )
    exact_native_conversion = (
        native
        and (source_unit != target_unit or mass_change)
        and "exchange_match" in alternative
        and source_reference is not None
        and factor is not None
        and factor * source_reference > 0
    )
    if (
        source_reference is None
        or (factor != source_reference and not exact_native_conversion)
        or sign_review.get("status") != "verified"
        or recipe is None
        # Empty recipes require both a signed handoff and an exact exchange.
        or (
            recipe.get("zero_burden")
            and not (
                "exchange_match" in alternative
                and (
                    returned_input
                    or (rule["target"] == approved_target and decision.get("alternatives_only"))
                    or (
                        sign_review.get("scoped_waste_handoff") == approved_target
                        and decision["confidence"] in {"medium", "high"}
                        and alternative["exchange_match"]["amount"] < 0
                    )
                )
            )
        )
        or (
            not (quantity_correction or reported_mass or reported_supply)
            and _canonical_unit(recipe["unit"]) != source_unit
        )
    ):
        return False
    alternate_rule = _selected_recipe_rule(rule, decision, alternative)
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


def _reserved_buyer(owner, foregrounds, aliases=None):
    """Block a general fallback when either identifier still points to a special buyer.

    Applying the special approval still requires both the code and the full identity.
    Editing just one must not silently turn an exception into an ordinary purchase.
    """
    if not owner:
        return False
    code = owner.get("code")
    if aliases and isinstance(code, str):
        code = aliases.get(code, code)
    return any(code == entry["code"] or owner["identity"] == entry["identity"] for entry in foregrounds)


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
    if exchange is not None and _identity(exchange) != _identity(rule["source"]):
        return OUTSIDE_FOREGROUND_SCOPE, rule_id, "The purchase does not reference the reviewed supplier."
    if decision and _reserved_buyer(owner, decision.get("excluded_foregrounds", ())):
        return (
            OUTSIDE_FOREGROUND_SCOPE,
            rule_id,
            "This foreground uses the supplier label for a different function. Its source correction is required.",
        )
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
    if scope or scoped_alternatives:
        if alternative:
            if alternative.get("confidence") not in APPROVED_CONFIDENCE:
                return "stale", rule_id, "The selected native supplier needs its own medium or high confidence review."
            outputs = witnesses["source"].get("reference_outputs")
            source_reference = next((amount for amount in (-1, 1) if outputs == [[amount, True]]), None)
            if (
                operation != "replace"
                or native_alternative_factor(
                    alternative, rule, source_reference, dependencies=decision.get("dependency_witnesses", ())
                )
                is None
            ):
                return "stale", rule_id, "The native alternative requires a verified unit basis and reference sign."
            return "keep", rule_id, alternative["reason"]
        if recipe_alternative := recipe_alternative_for_owner(decision, owner, exchange=exchange, exchanges=exchanges):
            if recipe_alternative.get("confidence") not in APPROVED_CONFIDENCE:
                return "stale", rule_id, "The selected recipe needs its own medium or high confidence review."
            recovered = sign_review.get("scoped_recovered_input")
            if recovered == {"recipe_ref": recipe_alternative["recipe_id"]} and not _fixed_demand(exchange):
                return OUTSIDE_FOREGROUND_SCOPE, rule_id, "The recovered input requires the reviewed fixed demand."
            if not _check_recipe_alternative(resource, operation, rule, source, target, decision, recipe_alternative):
                return "stale", rule_id, "The foreground recipe or its reference evidence changed since review."
            return "keep", rule_id, recipe_alternative["reason"]
        if decision.get("alternatives_only"):
            # None of the reviewed alternatives matched. Never use the base candidate.
            return OUTSIDE_FOREGROUND_SCOPE, rule_id, decision["reason"]
        if any("reviewed_purchases" in item and _alternative_owns(item, owner) for item in scoped_alternatives):
            return OUTSIDE_FOREGROUND_SCOPE, rule_id, "The reviewed supplier purchases for this buyer changed."
        if not scope and any(
            _reserved_buyer(owner, entry["foregrounds"], entry.get("runtime_foreground_codes"))
            for entry in scoped_alternatives
        ):
            return OUTSIDE_FOREGROUND_SCOPE, rule_id, "A separate review is required for this buyer and purchase."
        exchange_only = (
            not scope
            and not decision.get("preserve_base_for_other_foregrounds")
            and all("exchange_match" in entry for entry in scoped_alternatives)
        )
        if exchange_only or (scope and owner not in scope):
            if owner in decision.get("provisional_foregrounds", ()):
                provisional_recipe = decision.get("provisional_recipe")
                if provisional_recipe and not _check_recipe_alternative(
                    resource, operation, rule, source, target, decision, provisional_recipe
                ):
                    return "stale", rule_id, "The provisional recipe changed since its scope was recorded."
                return PROVISIONAL, rule_id, decision["provisional_reason"]
            return OUTSIDE_FOREGROUND_SCOPE, rule_id, "This supplier approval is limited to its reviewed foregrounds."
        if not _matches_reviewed_purchases(decision, owner, exchange, exchanges):
            return OUTSIDE_FOREGROUND_SCOPE, rule_id, "The reviewed supplier purchases for this buyer changed."
    if disposition == "keep" and decision["confidence"] == "low":
        return PROVISIONAL, rule_id, decision["reason"]
    if disposition == "keep" and decision.get("confidence") not in APPROVED_CONFIDENCE:
        return "stale", rule_id, "A retained supplier requires medium or high confidence."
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
            review_each_purchase = (
                assessment[0] == OUTSIDE_FOREGROUND_SCOPE
                or "excluded_foregrounds" in decision
                or "native_alternative" in decision
                or "recipe_alternative" in decision
            )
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
                    if review_each_purchase
                    else assessment
                )
                if outcome[0] == "keep" and alternate:
                    source_reference = decision["witnesses"]["source"]["reference_outputs"][0][0]
                    basis = {
                        key: alternate[key]
                        for key in ("mass_basis", "recorded_energy_unit", "recorded_waste_demand")
                        if key in alternate
                    }
                    if credit := _paired_credit(alternate):
                        basis["paired_credit_rule_id"] = credit["credit_rule_id"]
                    native_alternatives[dataset_index, exchange_index] = (
                        tuple(alternate["target_witness"]["identity"]),
                        outcome[1],
                        alternate["reason"],
                        native_alternative_factor(
                            alternate,
                            candidates[0][1],
                            source_reference,
                            dependencies=decision.get("dependency_witnesses", ()),
                        ),
                        basis,
                    )
                elif outcome[0] in ("keep", PROVISIONAL):
                    rule = candidates[0][1]
                    provisional_recipe = decision.get("provisional_recipe") if outcome[0] == PROVISIONAL else None
                    if provisional_recipe:
                        selected = {**rule, "target": {"recipe_ref": provisional_recipe["recipe_id"]}}
                        selected.pop("technosphere_information_loss", None)
                        evidence = provisional_recipe["evidence"]
                    elif recipe_alternate:
                        selected = _selected_recipe_rule(rule, decision, recipe_alternate)
                        selected.pop("technosphere_information_loss", None)
                        evidence = recipe_alternate["evidence"]
                    elif "recipe_ref" in rule.get("target", {}):
                        selected = rule
                        evidence = (
                            decision.get("supplier_evidence")
                            or decision.get("foreground_scope_evidence")
                            or rule.get("reference_flow_sign_review", {}).get("evidence", [])
                        )
                    else:
                        selected = None
                    if selected is not None:
                        approved_recipes[dataset_index, exchange_index] = (
                            selected,
                            {"rationale": outcome[2], "evidence": evidence},
                        )
                approval = alternate or recipe_alternate or decision
                rating = approval.get("confidence") if outcome[0] == "keep" else None
                scope = approval_scope(approval) if outcome[0] == "keep" else None
                grouped[outcome, alternate is not None, rating, scope].append(
                    f"datasets[{dataset_index}].exchanges[{exchange_index}]"
                )
            for ((disposition, rule_id, reason), uses_native_alternative, confidence, scope), paths in grouped.items():
                accepted = disposition in ("keep", "omit")
                provisional = disposition == PROVISIONAL
                if provisional:
                    severity, code, confidence = Severity.WARNING, "migration.uvek_supplier_quality_provisional", "low"
                elif accepted:
                    severity, code = Severity.INFO, "migration.uvek_supplier_quality_approved"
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
                if scope:
                    details["approval_scope"] = scope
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
