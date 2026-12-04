"""Exact foreground exchange preparation shared by CLIC audits and migration."""

import json
from collections import defaultdict
from functools import lru_cache
from math import isfinite

from brightpath import DATA_DIR
from brightpath.background.validation import _technosphere_identity
from brightpath.core.reports import Change, StageKind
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


def _index_reviews(proof):
    indexed = defaultdict(list)
    for key in ("background_supplier_corrections", "inactive_background_supplier_reviews"):
        for review in proof.get(key, ()):
            for link in review["links"]:
                if owner := link.get("runtime_owner"):
                    coordinates = (owner["source_version"], owner["code"], tuple(owner["identity"]))
                    indexed[coordinates].append((review, link))
    return indexed


def reviewed_clic_market_links():
    """Return exact archive links approved for runtime foreground resolution."""
    proof = json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes())
    return tuple(
        {**link, "use_published_producer": True} if review.get("use_published_producer") is True else link
        for review in proof.get("foreground_market_reviews", ())
        if review.get("premise_runtime") is True
        for link in review["links"]
    )


@lru_cache(maxsize=1)
def _reviewed_producer_grade_pairs():
    proof = json.loads(CLIC_FOREGROUND_REVIEWS.read_bytes())
    return frozenset(
        (tuple(link["archived_identity"]), tuple(link["supplier_identity"]))
        for review in proof.get("foreground_market_reviews", ())
        if review.get("use_published_producer") is True and review.get("verified_reference_grade") is True
        for link in review["links"]
    )


def matches_reviewed_clic_producer(archived, target):
    """Check the reference basis of a producer replacing an exact archived market."""
    return (
        archived[0].startswith("market for ")
        and not target[0].startswith("market for ")
        and bool(target[2])
        and archived[3] == target[3]
        and (
            (archived[2] == "RoW" and archived[1] == target[1])
            or (archived, target) in _reviewed_producer_grade_pairs()
        )
    )


def reviewed_exchange_edits(dataset, source, *, proof=None):
    """Return uniquely matched edits keyed by exchange position in an exact source owner."""
    if source.family != "ecoinvent" or source.system_model != "cutoff":
        return {}
    reviews = _packaged_reviews() if proof is None else _index_reviews(proof)
    edits = {}
    for review, link in reviews.get((source.version, dataset.get("code"), _technosphere_identity(dataset)), ()):
        identity = tuple(review["archived_identity"])
        target = link.get("supplier_identity")
        matches = [
            (position, exchange)
            for position, exchange in enumerate(dataset.get("exchanges", ()))
            if exchange.get("type") == "technosphere"
            and _technosphere_identity(exchange) == identity
            and exchange.get("amount") == review["archived_amount"]
            and exchange.get("database") == link["archived_database"]
            and not exchange.get("input")
            and not exchange.get("code")
            and (target is not None or inactive_zero_demand(exchange))
        ]
        if len(matches) != 1:
            continue
        ((position, exchange),) = matches
        replacement = (
            {**exchange, **dict(zip(TECHNOSPHERE_FIELDS, target, strict=True)), "product": target[1]}
            if target is not None
            else None
        )
        if "corrected_amount" in review:
            corrected = review["corrected_amount"]
            archived = exchange["amount"]
            if (
                replacement is None
                or type(corrected) not in (int, float)
                or not isfinite(corrected)
            ):
                continue
            if review.get("restore_treatment_demand") is True:
                direct_treatment = archived < 0 and target[0].startswith("treatment of ")
                waste_market = archived > 0 and tuple(target) == identity and target[0].startswith("market for ")
                if corrected != -archived or target[3] != identity[3] or not (direct_treatment or waste_market):
                    continue
            elif archived * corrected <= 0:
                continue
            scale_exchange(replacement, corrected / archived)
            replacement["amount"] = corrected
        edits[position] = (replacement, review, link)
    return edits


def prepare_clic_foregrounds(data, source):
    """Apply reviewed CLIC edits to working data and describe each exact exchange change."""
    changes = []
    for dataset_index, dataset in enumerate(data):
        edits = reviewed_exchange_edits(dataset, source)
        if not edits:
            continue
        exchanges = []
        for exchange_index, exchange in enumerate(dataset["exchanges"]):
            if exchange_index not in edits:
                exchanges.append(exchange)
                continue
            replacement, review, link = edits[exchange_index]
            if replacement is not None:
                exchanges.append(replacement)
            changes.append(
                Change(
                    "migration.clic_reviewed_exchange",
                    review["basis"],
                    StageKind.BACKGROUND_MIGRATION,
                    path=f"datasets[{dataset_index}].exchanges[{exchange_index}]",
                    before=_technosphere_identity(exchange),
                    after=_technosphere_identity(replacement) if replacement is not None else None,
                    details={
                        "amount": exchange["amount"],
                        **({"corrected_amount": replacement["amount"]} if "corrected_amount" in review else {}),
                        "consumer_id": link["consumer_id"],
                        "consumer_publication": link["consumer_publication"],
                        "evidence": review["evidence"],
                    },
                )
            )
        dataset["exchanges"] = exchanges
    return tuple(changes)
