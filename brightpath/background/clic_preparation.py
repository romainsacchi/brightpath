"""Exact foreground exchange preparation shared by CLIC audits and migration."""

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


def _index_reviews(
    proof,
    keys=(
        "background_supplier_corrections",
        "inactive_background_supplier_reviews",
        "background_supplier_combinations",
        "foreground_quantity_corrections",
    ),
):
    indexed = defaultdict(list)
    for key in keys:
        for review in proof.get(key, ()):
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


def _matching_archived_exchanges(dataset, review, link, *, allow_reversed_sign=False):
    identity = tuple(review["archived_identity"])
    amount = link["archived_amount"] if "archived_amount" in link else review["archived_amount"]
    if allow_reversed_sign:
        # Excel writes numeric cells with sixteen significant digits.
        written_amount = float(format(amount, ".16g"))
        recorded_amounts = (amount, -amount, written_amount, -written_amount)
    else:
        recorded_amounts = (amount,)
    database = review.get("archived_database", link["archived_database"])
    input_keys = (tuple(review.get("archived_input") or ()), *map(tuple, review.get("archived_input_aliases", ())))
    return [
        (position, exchange)
        for position, exchange in enumerate(dataset.get("exchanges", ()))
        if exchange.get("type") == "technosphere"
        and _technosphere_identity(exchange) == identity
        and exchange.get("amount") in recorded_amounts
        and exchange.get("database") == database
        and ("archived_comment" not in link or exchange.get("comment") == link["archived_comment"])
        and tuple(exchange.get("input") or ()) in input_keys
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
    if link.get("allow_reviewed_supplier_removal") is True:
        return edit[0] is None and bool(edit[2].get("remove_spurious_purchase_when_present"))
    return False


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
        for review, link in blockers.get(owner, ()):
            for position, _ in _matching_archived_exchanges(dataset, review, link, allow_reversed_sign=True):
                if (
                    link.get("allow_reviewed_subtotal_correction")
                    or link.get("allow_reviewed_elementary_correction")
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


def _reviewed_elementary_flow(dataset, exchange, review, link):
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
            companions = _matching_archived_exchanges(dataset, required, required)
        else:
            companions = _matching_archived_exchanges(dataset, review["required_reagent"], link)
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
        identity = tuple(review["archived_identity"])
        target = link.get("supplier_identity")
        matches = _matching_archived_exchanges(dataset, review, link)
        elementary = link.get("elementary_flow")
        split = link.get("supplier_split")
        if target is None and elementary is None and split is None:
            if required := link.get("remove_spurious_purchase_when_present"):
                required_matches = _matching_archived_exchanges(dataset, required, required)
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
        subtract_subtotal = False
        retained_companion = None
        if companion := link.get("companion"):
            other = _matching_archived_exchanges(dataset, companion, companion)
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
            if target is None and (replacement := _reviewed_elementary_flow(dataset, exchange, review, link)):
                edits[position] = (replacement, review, link)
            continue
        replacement = (
            {**exchange, **dict(zip(TECHNOSPHERE_FIELDS, target, strict=True)), "product": target[1]}
            if target is not None
            else None
        )
        if "corrected_amount" in review:
            corrected = review["corrected_amount"]
            archived = exchange["amount"]
            if replacement is None or type(corrected) not in (int, float) or not isfinite(corrected):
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
        if companion:
            replacement["comment"] = link["corrected_comment"]
            if not subtract_subtotal:
                edits[companion_position] = (retained_companion, review, link)
        edits[position] = (replacement, review, link)
    return edits


def prepare_clic_foregrounds(data, source):
    """Apply reviewed CLIC edits to working data and describe each exact exchange change."""
    changes = []
    for dataset_index, dataset in enumerate(data):
        edits = reviewed_exchange_edits(dataset, source)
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
                    before=_technosphere_identity(exchange),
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
                        "evidence": review["evidence"],
                    },
                )
            )
        dataset["exchanges"] = exchanges + extra
    return tuple(changes)
