"""Exact foreground exchange preparation shared by CLIC audits and migration."""

import hashlib
import json
from collections import defaultdict
from functools import lru_cache
from math import isclose, isfinite

from brightpath import DATA_DIR
from brightpath.background.validation import _biosphere_identity, _technosphere_identity
from brightpath.core.reports import Change, Issue, Severity, StageKind
from brightpath.migrations.scaling import scale_exchange

CLIC_FOREGROUND_REVIEWS = DATA_DIR / "export" / "clic_24278693_foreground_renames.json"
TECHNOSPHERE_FIELDS = ("name", "reference product", "location", "unit")
ZERO_DEMAND_FIELDS = {
    *TECHNOSPHERE_FIELDS,
    "allocation",
    "amount",
    "categories",
    "comment",
    "database",
    "input",
    "loc",
    "normalization",
    "pedigree",
    "product",
    "simapro name",
    "type",
    "uncertainty type",
}


def inactive_zero_demand(exchange):
    """Identify a fixed zero demand with no formula or variable uncertainty."""
    amount = exchange.get("amount")
    location = exchange.get("loc", 0)
    return (
        exchange["type"] in ("technosphere", "substitution")
        and type(amount) in (int, float)
        and amount == 0
        and type(location) in (int, float)
        and location == 0
        and exchange.get("uncertainty type", 0) in (0, 1)
        and exchange.keys() <= ZERO_DEMAND_FIELDS
    )


@lru_cache(maxsize=1)
def _packaged_reviews():
    return _index_reviews(json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes()))


@lru_cache(maxsize=1)
def _packaged_blockers():
    return _index_reviews(json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes()), ("open_supplier_intent_reviews",))


def inactive_supplier_reviews(proof):
    """Expand fixed zero demands without duplicating the owner and supplier records."""
    yield from proof.get("inactive_background_supplier_reviews", ())
    if zeros := proof.get("fixed_zero_demand_review"):
        for owner in zeros["links"]:
            for position, key in owner["fixed_zeros"].items():
                supplier = zeros["suppliers"][key]
                yield {
                    "basis": zeros["basis"],
                    "evidence": zeros["evidence"],
                    "archived_amount": zeros["archived_amount"],
                    **supplier,
                    "links": [{**owner, **supplier, "exchange_index": int(position)}],
                }


def _index_reviews(
    proof,
    keys=(
        "background_supplier_corrections",
        "inactive_background_supplier_reviews",
        "background_supplier_combinations",
        "foreground_quantity_corrections",
        "foreground_sign_corrections",
    ),
):
    indexed = defaultdict(list)
    for key in keys:
        reviews = (
            inactive_supplier_reviews(proof) if key == "inactive_background_supplier_reviews" else proof.get(key, ())
        )
        for review in reviews:
            if key == "foreground_sign_corrections":
                # Reuse the signed waste-service checks and uncertainty scaling.
                review = {**review, "corrected_amount": -review["archived_amount"], "restore_treatment_demand": True}
            for link in review["links"]:
                if owner := link.get("runtime_owner"):
                    for code in (owner["code"], *link.get("runtime_code_aliases", ())):
                        coordinates = (owner["source_version"], code, tuple(owner["identity"]))
                        indexed[coordinates].append((review, link))
    return indexed


def _runtime_supplier_corrections(proof):
    return (
        link
        for review in proof.get("foreground_supplier_corrections", ())
        if review.get("premise_runtime") is True
        for link in review["links"]
    )


def reviewed_clic_market_links():
    """Return exact archive links approved for runtime foreground resolution."""
    proof = json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes())
    return tuple(
        {**link, "use_published_producer": True} if review.get("use_published_producer") is True else link
        for review in proof.get("foreground_market_reviews", ())
        if review.get("premise_runtime") is True
        for link in review["links"]
    ) + tuple({**link, "use_published_producer": True} for link in _runtime_supplier_corrections(proof))


def reviewed_clic_background_links():
    """Return exact CLIC archive links reserved for background migration."""
    proof = json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes())
    return tuple(
        {
            **link,
            "retain_background": True,
            "archived_identity": review["archived_identity"],
            "archived_database": review["archived_database"],
        }
        for review in proof.get("retain_background_reviews", ())
        for link in review["links"]
    )


@lru_cache(maxsize=1)
def _reviewed_producer_pairs():
    proof = json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes())
    grade_pairs = frozenset(
        (tuple(link["archived_identity"]), tuple(link["supplier_identity"]))
        for review in proof.get("foreground_market_reviews", ())
        if review.get("use_published_producer") is True and review.get("verified_reference_grade") is True
        for link in review["links"]
    )
    return grade_pairs.union(
        (tuple(link["archived_identity"]), tuple(link["supplier_identity"]))
        for link in _runtime_supplier_corrections(proof)
    )


def matches_reviewed_clic_producer(archived, target):
    """Check the reference basis of a producer or explicitly reviewed correction."""
    if (archived, target) in _reviewed_producer_pairs():
        return bool(target[2]) and archived[3] == target[3]
    return (
        archived[0].startswith("market for ")
        and not target[0].startswith("market for ")
        and bool(target[2])
        and archived[3] == target[3]
        and archived[2] == "RoW"
        and archived[1] == target[1]
    )


def matches_reviewed_clic_supplier_amount(exchange, link):
    """Match a purchase or an explicitly reviewed, same-product substitution credit."""
    amount = exchange.get("amount")
    if type(amount) not in (int, float) or not isfinite(amount) or amount != link["archived_amount"]:
        return False
    if link.get("substitution_credit") is not True:
        return amount > 0
    return (
        amount < 0
        and link["archived_identity"][1] == link["supplier_identity"][1]
        and exchange.get("database") == link["archived_database"]
        and exchange.get("comment") == link["archived_comment"]
    )


def _matching_archived_exchanges(dataset, source, review, link, *, allow_reversed_sign=False):
    identity = tuple(review["archived_identity"])
    amount = link["archived_amount"] if "archived_amount" in link else review["archived_amount"]
    # The same two numeric representations must trigger the hold and the
    # corresponding edit. Only the hold also checks the opposite sign.
    written_amount = float(format(amount, ".16g"))
    recorded_amounts = (amount, written_amount)
    if allow_reversed_sign:
        recorded_amounts += (-amount, -written_amount)
    database = review.get("archived_database", link["archived_database"])
    input_keys = (tuple(review.get("archived_input") or ()), *map(tuple, review.get("archived_input_aliases", ())))
    # Brightway fills a missing database from the input key, or from the
    # source profile for an unkeyed purchase. Keep each label bound to its
    # own reviewed key and never relax an explicit archive database.
    pointers = [(database, key) for key in input_keys]
    if database is None:
        profile = f"{source.family}-{source.version}-{source.system_model}"
        pointers.extend((key[0] if key else profile, key) for key in input_keys)
    if amount == 0 and "fixed_zeros" in link:
        # Stand-alone exports can retain only the database of an external
        # supplier. This applies solely to static zeros, never to a purchase
        # or a row carrying a conflicting key. The caller also checks
        # inactive_zero_demand, the owner, and uniqueness.
        pointers.extend((database or key[0], ()) for key in input_keys if key)
    return [
        (position, exchange)
        for position, exchange in enumerate(dataset.get("exchanges", ()))
        if exchange.get("type") == "technosphere"
        and _technosphere_identity(exchange) == identity
        and type(exchange.get("amount")) in (int, float)
        and exchange["amount"] in recorded_amounts
        and (exchange.get("database"), tuple(exchange.get("input") or ())) in pointers
        and ("archived_comment" not in link or exchange.get("comment") == link["archived_comment"])
        and not exchange.get("code")
    ]


def reviewed_edit_satisfies_supplier_intent(edit, link):
    """Check that an exact edit is the kind required to clear a supplier hold."""
    if edit is None:
        return False
    if link.get("allow_reviewed_subtotal_correction") is True:
        return edit[2].get("companion", {}).get("subtract_subtotal") is True
    if link.get("allow_reviewed_elementary_correction") is True:
        return isinstance(edit[0], dict) and edit[0].get("type") == "biosphere"
    if link.get("allow_reviewed_group_correction") is True:
        return link["exchange_index"] in edit[2].get("correction_group", ())
    if link.get("allow_reviewed_supplier_removal") is True:
        return edit[0] is None and bool(edit[2].get("remove_spurious_purchase_when_present"))
    return False


def published_purchase_fingerprint(dataset):
    """Match fixed purchases per unit without pooling repeated rows or relying on row order."""
    rows = []
    outputs = 0
    for exchange in dataset.get("exchanges", ()):
        amount = exchange.get("amount")
        if (
            type(amount) not in (int, float)
            or not isfinite(amount)
            or amount <= 0
            or exchange.get("uncertainty type", 0) not in (0, 1)
            or {"formula", "loc", "scale", "shape", "minimum", "maximum"} & exchange.keys()
        ):
            return None
        identity = _technosphere_identity(exchange)
        if exchange["type"] == "production":
            if amount != 1 or identity != _technosphere_identity(dataset):
                return None
            outputs += 1
        elif exchange["type"] == "technosphere":
            # An input key can disambiguate otherwise identical suppliers. JSON makes
            # workbook tuples and the archive's lists equivalent without dropping the key.
            fields = [exchange.get(key) for key in ("comment", "database", "input", "code")]
            rows.append(json.dumps([identity, float(amount), *fields], separators=(",", ":")))
        else:
            return None
    if outputs != 1 or not rows:
        return None
    return hashlib.sha256("\n".join(sorted(rows)).encode()).hexdigest()


def _quantity_reviews(proof):
    reviews = {}
    for review in proof.get("published_quantity_reviews", ()):
        owner = review["runtime_owner"]
        for code in (owner["code"], *review.get("runtime_code_aliases", ())):
            key = owner["source_version"], code, tuple(owner["identity"])
            if key in reviews:
                raise ValueError("Overlapping published CLIC quantity reviews.")
            reviews[key] = review
    return reviews


@lru_cache(maxsize=1)
def _packaged_quantity_reviews():
    return _quantity_reviews(json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes()))


def published_quantity_review(dataset, source, *, proof=None):
    """Find an explicitly warned, complete published inventory with unchanged purchase amounts."""
    if source.family != "ecoinvent" or source.system_model != "cutoff":
        return None
    reviews = _packaged_quantity_reviews() if proof is None else _quantity_reviews(proof)
    key = source.version, dataset.get("code"), _technosphere_identity(dataset)
    review = reviews.get(key)
    if (
        review
        and review.get("warning", "").strip()
        and review.get("evidence")
        and review.get("purchases_sha256")
        and review["purchases_sha256"] == published_purchase_fingerprint(dataset)
    ):
        return review
    return None


def published_quantity_covers(review, link):
    """Limit a published comparison to the exact inventory, release and positions under review."""
    return (
        review is not None
        and link.get("allow_published_purchases") is True
        and review["consumer_id"] == link["consumer_id"]
        and review["consumer_publication"] == link["consumer_publication"]
        and link["exchange_index"] in review["positions"]
    )


def reviewed_clic_exchange_blockers(data, source):
    """Refuse exact archived demands whose supplier cannot serve the documented foreground intent."""
    if source.family != "ecoinvent" or source.system_model != "cutoff":
        return ()
    blockers = _packaged_blockers()
    issues = []
    for number, dataset in enumerate(data):
        owner = (source.version, dataset.get("code"), _technosphere_identity(dataset))
        seen = set()
        edits = None
        published = published_quantity_review(dataset, source)
        for review, link in blockers.get(owner, ()):
            if published_quantity_covers(published, link):
                continue
            for position, _ in _matching_archived_exchanges(dataset, source, review, link, allow_reversed_sign=True):
                if (
                    link.get("allow_reviewed_subtotal_correction")
                    or link.get("allow_reviewed_elementary_correction")
                    or link.get("allow_reviewed_group_correction")
                    or link.get("allow_reviewed_supplier_removal")
                ):
                    if edits is None:
                        edits = reviewed_exchange_edits(dataset, source)
                    if reviewed_edit_satisfies_supplier_intent(edits.get(position), link):
                        continue
                key = position, link["consumer_publication"], review["basis"]
                if key in seen:
                    continue
                seen.add(key)
                issues.append(
                    Issue(
                        code="migration.clic_supplier_intent_unresolved",
                        message=review["basis"],
                        severity=Severity.ERROR,
                        stage=StageKind.BACKGROUND_MIGRATION,
                        path=f"datasets[{number}].exchanges[{position}]",
                        details={"consumer_publication": link["consumer_publication"], "evidence": review["evidence"]},
                    )
                )
    return tuple(issues)


def _reviewed_elementary_flow(dataset, source, exchange, review, link):
    """Restore a documented release or land transformation from its archived supplier proxy."""
    name, categories, unit = link["elementary_flow"]
    identity = name, tuple(categories), unit
    amount = review["corrected_amount"]
    if (
        exchange.get("formula")
        or exchange.get("uncertainty type", 0) not in (0, 1)
        or type(amount) not in (int, float)
        or not isfinite(amount)
        or amount <= 0
        or any(e.get("type") == "biosphere" and _biosphere_identity(e) == identity for e in dataset["exchanges"])
    ):
        return None
    if review.get("restore_land_transformation") is True:
        if (
            exchange["amount"] != amount
            or exchange["unit"] != "cubic meter"
            or unit != "square meter"
            or tuple(categories) != ("natural resource", "land")
            or not name.startswith("Transformation, to ")
        ):
            return None
    else:
        if required := review.get("required_companion"):
            companions = _matching_archived_exchanges(dataset, source, required, required)
        else:
            companions = _matching_archived_exchanges(dataset, source, review["required_reagent"], link)
        if (
            exchange["amount"] >= 0
            or exchange["unit"] != unit
            or len(companions) != 1
            or companions[0][1].get("formula")
            or companions[0][1].get("uncertainty type", 0) not in (0, 1)
        ):
            return None
    replacement = {k: v for k, v in exchange.items() if k not in ("reference product", "product", "location")}
    replacement.update(name=name, categories=tuple(categories), unit=unit, type="biosphere", database="biosphere")
    scale_exchange(replacement, amount / exchange["amount"])
    replacement["amount"] = amount
    return replacement


def _reviewed_supplier_split(exchange, targets, archived_amounts):
    """Separate a combined purchase, checking the original components before scaling."""
    if (
        len(targets) < 2
        or exchange["amount"] <= 0
        or exchange.get("formula")
        or exchange.get("uncertainty type", 0) not in (0, 1)
    ):
        return None
    amounts = [amount for _, amount in targets]
    if archived_amounts is None:
        archived_amounts = amounts
    if (
        len(archived_amounts) != len(targets)
        or not all(type(amount) in (int, float) and isfinite(amount) and amount > 0 for amount in archived_amounts)
        or not isclose(sum(archived_amounts), exchange["amount"], rel_tol=1e-12)
    ):
        return None
    replacements = []
    seen = set()
    for (target, amount), archived_amount in zip(targets, archived_amounts, strict=True):
        if (
            type(amount) not in (int, float)
            or not isfinite(amount)
            or not 0 < amount <= archived_amount
            or not target
            or target[-1] != exchange["unit"]
        ):
            return None
        if len(target) == len(TECHNOSPHERE_FIELDS) and all(isinstance(field, str) and field for field in target):
            identity = tuple(target)
            replacement = {**exchange, **dict(zip(TECHNOSPHERE_FIELDS, identity, strict=True)), "product": identity[1]}
        elif len(target) == 3 and isinstance(target[0], str) and target[0] and target[1] == ["air"]:
            name, categories, unit = target
            identity = name, tuple(categories), unit
            replacement = {
                "name": name,
                "categories": identity[1],
                "unit": unit,
                "type": "biosphere",
                "database": "biosphere",
            }
        else:
            return None
        if identity in seen:
            return None
        seen.add(identity)
        if replacement["type"] == "technosphere":
            scale_exchange(replacement, amount / exchange["amount"])
        replacement["amount"] = amount
        replacements.append(replacement)
    if replacements[0]["type"] != "technosphere":
        return None
    return tuple(replacements)


def reviewed_exchange_edits(dataset, source, *, proof=None):
    """Return uniquely matched edits keyed by exchange position in an exact source owner."""
    if source.family != "ecoinvent" or source.system_model != "cutoff":
        return {}
    reviews = _packaged_reviews() if proof is None else _index_reviews(proof)
    edits = {}
    for review, link in reviews.get((source.version, dataset.get("code"), _technosphere_identity(dataset)), ()):
        if archived_flow := link.get("archived_biosphere_exchange"):
            corrected = review.get("corrected_amount")
            original = archived_flow["amount"]
            if not (
                type(corrected) in (int, float)
                and isfinite(corrected)
                and corrected * original > 0
                and corrected != original
            ):
                continue
            accepted = [archived_flow]
            if "database" not in archived_flow and "input" not in archived_flow:
                accepted.append({**archived_flow, "database": "biosphere"})
            matches = [
                (position, exchange)
                for position, exchange in enumerate(dataset["exchanges"])
                if exchange.get("type") == "biosphere"
                and {**exchange, "categories": list(exchange.get("categories") or ())} in accepted
            ]
            if len(matches) == 1:
                ((position, exchange),) = matches
                if position not in edits:
                    replacement = dict(exchange)
                    scale_exchange(replacement, corrected / original)
                    replacement["amount"] = corrected
                    edits[position] = (replacement, review, link)
            continue
        identity = tuple(review["archived_identity"])
        target = link.get("supplier_identity")
        matches = _matching_archived_exchanges(dataset, source, review, link)
        elementary = link.get("elementary_flow")
        split = link.get("supplier_split")
        if target is None and elementary is None and split is None:
            if required := link.get("remove_spurious_purchase_when_present"):
                required_matches = _matching_archived_exchanges(dataset, source, required, required)
                archived_sign = review.get("archived_amount_sign", 1)
                if len(required_matches) != 1 or archived_sign not in (-1, 1):
                    continue
                ((required_position, _),) = required_matches
                matches = [
                    (position, exchange)
                    for position, exchange in matches
                    if position != required_position
                    and exchange["amount"] * archived_sign > 0
                    and inactive_zero_demand({**exchange, "amount": 0})
                ]
            else:
                matches = [(position, exchange) for position, exchange in matches if inactive_zero_demand(exchange)]
        if len(matches) != 1:
            continue
        ((position, exchange),) = matches
        if position in edits:
            continue
        if "correction_group" in link or "required_companion" in link or "required_companions" in link:
            if not inactive_zero_demand({**exchange, "amount": 0}):
                continue
            # An exhaustive group can cover every input or leave named
            # companions unchanged. Reject any extra purchase or release.
            if "remaining_inputs" in link:
                if len(dataset["exchanges"]) != len(link["correction_group"]) + len(link["remaining_inputs"]) + 1:
                    continue
                outputs = [row for row in dataset["exchanges"] if row.get("type") == "production"]
                if (
                    len(outputs) != 1
                    or outputs[0].get("amount") != 1
                    or _technosphere_identity(outputs[0]) != _technosphere_identity(dataset)
                ):
                    continue
            companions = (*link.get("remaining_inputs", ()), *link.get("required_companions", ()))
            if required := link.get("required_companion"):
                companions = (*companions, required)
            matches = (_matching_archived_exchanges(dataset, source, row, row) for row in companions)
            if any(len(m) != 1 or not inactive_zero_demand({**m[0][1], "amount": 0}) for m in matches):
                continue
        subtract_subtotal = False
        retained_companion = None
        if companion := link.get("companion"):
            other = _matching_archived_exchanges(dataset, source, companion, companion)
            if len(other) != 1:
                continue
            ((companion_position, companion_exchange),) = other
            subtract_subtotal = companion.get("subtract_subtotal") is True
            amount, companion_amount = exchange["amount"], companion_exchange["amount"]
            retained_amount = companion.get("retained_amount")
            if (
                target is None
                or split is not None
                or elementary is not None
                or position == companion_position
                or companion_position in edits
                or exchange.get("formula")
                or companion_exchange.get("formula")
                or exchange.get("uncertainty type", 0) not in (0, 1)
                or companion_exchange.get("uncertainty type", 0) not in (0, 1)
                or target[3] != exchange["unit"]
                or (retained_amount is None and companion_exchange["unit"] != exchange["unit"])
                or "corrected_amount" not in review
                or not isinstance(link.get("corrected_comment"), str)
                or not link["corrected_comment"]
            ):
                continue
            if retained_amount is not None:
                if (
                    subtract_subtotal
                    or type(retained_amount) not in (int, float)
                    or not 0 < retained_amount < companion_amount < float("inf")
                    or not isinstance(companion.get("corrected_comment"), str)
                    or not companion["corrected_comment"]
                ):
                    continue
                retained_companion = dict(companion_exchange)
                scale_exchange(retained_companion, retained_amount / companion_amount)
                retained_companion.update(amount=retained_amount, comment=companion["corrected_comment"])
            if subtract_subtotal:
                if not (
                    isfinite(amount)
                    and amount <= companion_amount < 0
                    and review["corrected_amount"] == amount - companion_amount
                ):
                    continue
                if amount == companion_amount:
                    if tuple(target) == identity and inactive_zero_demand({**exchange, "amount": 0}):
                        edits[position] = (None, review, link)
                    continue
            elif amount <= 0 or companion_amount <= 0:
                continue
        if split is not None:
            if (
                target is None
                and elementary is None
                and (replacements := _reviewed_supplier_split(exchange, split, link.get("archived_split_amounts")))
            ):
                edits[position] = (replacements, review, link)
            continue
        if review.get("restore_treatment_route") is True and not (
            target is not None
            and identity[0].startswith(("market for ", "treatment of "))
            and target[0].startswith("treatment of ")
            and target[3] == identity[3]
            and exchange["amount"] < 0
            and not exchange.get("formula")
            and "corrected_amount" not in review
        ):
            continue
        if elementary is not None:
            if target is None and (replacement := _reviewed_elementary_flow(dataset, source, exchange, review, link)):
                edits[position] = (replacement, review, link)
            continue
        replacement = None
        if target is not None:
            replacement = dict(exchange)
            if tuple(target) != identity:
                replacement.update(zip(TECHNOSPHERE_FIELDS, target, strict=True), product=target[1])
        if "corrected_amount" in review:
            corrected = review["corrected_amount"]
            archived = exchange["amount"]
            if replacement is None or type(corrected) not in (int, float) or not isfinite(corrected):
                continue
            if corrected == 0 and "consolidate_into" in link:
                if (
                    archived > 0
                    and tuple(target) == identity
                    and link["consolidate_into"] != link["exchange_index"]
                    and link["consolidate_into"] in link.get("correction_group", ())
                ):
                    edits[position] = (None, review, link)
                continue
            if review.get("restore_treatment_demand") is True:
                direct_treatment = archived < 0 and target[0].startswith("treatment of ")
                negative_reference = (
                    archived > 0
                    and tuple(target) == identity
                    and (
                        target[0].startswith("market for ")
                        or (target[0].startswith("treatment of ") and not exchange.get("formula"))
                    )
                )
                if corrected != -archived or target[3] != identity[3] or not (direct_treatment or negative_reference):
                    continue
            elif review.get("restore_recovery_handoff") is True:
                if not (
                    archived > 0
                    and corrected == -archived
                    and link.get("archived_amount", review.get("archived_amount")) == archived
                    and target[3] == identity[3] == "kilogram"
                    and target[0] == f"{target[1]}, Recycled Content cut-off"
                    and not exchange.get("formula")
                    and exchange.get("uncertainty type", 0) in (0, 1)
                ):
                    continue
            elif archived * corrected <= 0:
                continue
            scale_exchange(replacement, corrected / archived)
            replacement["amount"] = corrected
        if companion or (link.get("correction_group") and link.get("corrected_comment")):
            replacement["comment"] = link["corrected_comment"]
        if companion and not subtract_subtotal:
            edits[companion_position] = (retained_companion, review, link)
        edits[position] = (replacement, review, link)
    # Interdependent quantities must match together, even in a reordered inventory.
    if any("correction_group" in link for _, _, link in edits.values()):
        matched = {link["exchange_index"] for _, _, link in edits.values() if "correction_group" in link}
        edits = {pos: edit for pos, edit in edits.items() if matched.issuperset(edit[2].get("correction_group", ()))}
    return edits


@lru_cache(maxsize=1)
def _packaged_bindings():
    proof = json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes())
    # The market records describe their source exchange on each link.
    markets = _index_reviews(proof, ("foreground_market_reviews", "foreground_supplier_corrections"))
    flows = tuple(proof.get("foreground_biosphere_name_corrections", ()))
    return markets, _index_reviews({"flows": [{"links": [row]} for row in flows]}, ("flows",))


def _foreground_binding(target, link, suppliers, declared):
    """Distinguish a verified in-file producer from a separately declared identity."""
    matches = suppliers.get(target, ())
    if not matches:
        # A caller declaring only an identity need not use the archive's database or code.
        return {} if target in declared else None
    if len(matches) != 1:
        return None
    (supplier,) = matches
    references = [row for row in supplier.get("exchanges", ()) if row.get("type") == "production"]
    if (
        len(references) != 1
        or _technosphere_identity(references[0]) != target
        or type(references[0].get("amount")) not in (int, float)
        or references[0]["amount"] != 1
        or references[0].get("formula")
    ):
        return None
    if key := link.get("supplier_key"):
        if (supplier.get("database"), supplier.get("code")) != tuple(key):
            return None
        return {"database": key[0], "input": tuple(key)}
    return {} if target in declared else None


def _reviewed_binding_edits(dataset, source, suppliers, declared, source_biosphere, target_biosphere):
    owner = (source.version, dataset.get("code"), _technosphere_identity(dataset))
    markets, flows = _packaged_bindings()
    edits = {}
    for review, link in markets.get(owner, ()):
        target = tuple(link["supplier_identity"])
        binding = _foreground_binding(target, link, suppliers, declared)
        if binding is None or (not binding and target == tuple(link["archived_identity"])):
            continue
        matches = _matching_archived_exchanges(dataset, source, link, link)
        if len(matches) != 1:
            continue
        ((position, exchange),) = matches
        if exchange.get("formula") or (exchange["amount"] < 0) != (link.get("substitution_credit") is True):
            continue
        replacement = dict(exchange)
        replacement.pop("database", None)
        replacement.update(zip(TECHNOSPHERE_FIELDS, target, strict=True), product=target[1], **binding)
        edits[position] = (replacement, review, link)
    for _, review in flows.get(owner, ()):
        if (
            source_biosphere is None
            or [source_biosphere.family, source_biosphere.version] != review["source_biosphere"]
            or [target_biosphere.family, target_biosphere.version] != review["target_biosphere"]
        ):
            continue
        original = review["archived_exchange"]
        matches = [
            (position, exchange)
            for position, exchange in enumerate(dataset["exchanges"])
            if exchange.get("type") == "biosphere"
            and {**exchange, "categories": list(exchange.get("categories") or ())} == original
        ]
        if len(matches) == 1:
            ((position, exchange),) = matches
            edits[position] = ({**exchange, "name": review["corrected_name"]}, review, review)
    return edits


def prepare_clic_foregrounds(data, source, *, foreground_targets=(), source_biosphere=None, target=None):
    """Apply reviewed CLIC edits to working data and describe each exact exchange change."""
    changes = []
    suppliers = defaultdict(list)
    declared = set(foreground_targets)
    if (
        target is not None
        and target.technosphere.family == "uvek"
        and source.family == "ecoinvent"
        and source.system_model == "cutoff"
    ):
        for dataset in data:
            suppliers[_technosphere_identity(dataset)].append(dataset)
    for dataset_index, dataset in enumerate(data):
        if review := published_quantity_review(dataset, source):
            warning = review["warning"]
            before = dataset.get("comment")
            if warning not in (before or ""):
                dataset["comment"] = "\n".join(filter(None, (before, warning)))
            changes.append(
                Change(
                    "migration.clic_published_quantities",
                    warning,
                    StageKind.BACKGROUND_MIGRATION,
                    path=f"datasets[{dataset_index}].comment",
                    before=before,
                    after=dataset["comment"],
                    details={
                        key: review[key]
                        for key in ("consumer_id", "consumer_publication", "positions", "purchases_sha256", "evidence")
                    },
                )
            )
        edits = reviewed_exchange_edits(dataset, source)
        if suppliers:
            bindings = _reviewed_binding_edits(dataset, source, suppliers, declared, source_biosphere, target.biosphere)
            if edits.keys() & bindings.keys():
                raise ValueError("Overlapping reviewed CLIC exchange edits.")
            edits.update(bindings)
        if not edits:
            continue
        exchanges, extra = [], []
        for exchange_index, exchange in enumerate(dataset["exchanges"]):
            if exchange_index not in edits:
                exchanges.append(exchange)
                continue
            replacement, review, link = edits[exchange_index]
            if isinstance(replacement, tuple):
                exchanges.append(replacement[0])
                extra.extend(replacement[1:])
            elif replacement is not None:
                exchanges.append(replacement)
            after = None
            if isinstance(replacement, tuple):
                after = tuple(
                    _biosphere_identity(item) if item["type"] == "biosphere" else _technosphere_identity(item)
                    for item in replacement
                )
            elif replacement is not None:
                after = (
                    _biosphere_identity(replacement)
                    if replacement["type"] == "biosphere"
                    else _technosphere_identity(replacement)
                )
            changes.append(
                Change(
                    "migration.clic_reviewed_exchange",
                    review["basis"],
                    StageKind.BACKGROUND_MIGRATION,
                    path=f"datasets[{dataset_index}].exchanges[{exchange_index}]",
                    before=(
                        _biosphere_identity(exchange)
                        if exchange["type"] == "biosphere"
                        else _technosphere_identity(exchange)
                    ),
                    after=after,
                    details={
                        "amount": exchange["amount"],
                        **(
                            {"split_amounts": [item["amount"] for item in replacement]}
                            if isinstance(replacement, tuple)
                            else {}
                        ),
                        **(
                            {"corrected_amount": replacement["amount"] if replacement is not None else 0}
                            if "corrected_amount" in review
                            and (replacement is not None or review["corrected_amount"] == 0)
                            else {}
                        ),
                        "consumer_id": link["consumer_id"],
                        "consumer_publication": link["consumer_publication"],
                        **{key: link[key] for key in ("supplier_id", "supplier_publication") if key in link},
                        "evidence": review["evidence"],
                    },
                )
            )
        dataset["exchanges"] = exchanges + extra
    return tuple(changes)
