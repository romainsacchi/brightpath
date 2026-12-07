"""Keep verified retired reviews outside the executable migration resource."""

import hashlib
import json
from collections import Counter
from pathlib import Path

from brightpath.background.reference_signs import select_profile_sign_rules
from brightpath.background.rule_approvals import compatibility_rule_fingerprint
from brightpath.background.uvek_quality import OUTSIDE_FOREGROUND_SCOPE, reviewed_recipe_alternatives, supplier_review
from brightpath.core.context import TechnosphereProfile
from brightpath.migrations.schema import intern_review

ROOT = Path(__file__).resolve().parents[1]
ARCHIVE_PATH = "brightpath/data/export/uvek_archived_unreferenced_reviews.json"
ARCHIVE_SHA256 = "94f11a0f81d70bb213ce83602d796a07f99780f172901608cdd4953fc084094f"
RECIPE_ARCHIVE_PATH = "brightpath/data/export/uvek_archived_unreferenced_recipes.json"
RECIPE_ARCHIVE_SHA256 = "8fe3a28d59f7548116ae5c1e356e6643678c732c34bc2f9318a1fc3448aa4575"
SALT_POND_MACHINE_RULE = "bp-9e135fbcb0ded21f"
RETIRED_OPERATING_AND_CABLE_RULES = {
    "bp-44303018c0e8802f",
    "bp-5cf391e403d6bc65",
    "bp-9a89a1def5ba6bba",
}
EXACT_OPERATING_AND_WASTE_RULES = {"bp-452d8a3ac0cdfae0", "bp-a38412fa92e914af", "bp-735e189847cfb1be"}
LEGACY_TITANIUM_RULES = {"bp-49e229b952f6983c", "bp-375988c6d6244191"}
TITANIUM_DEPENDENT_RULES = {"bp-c4e4184b24112209", "bp-ab66d17baa663f1c"}


def salt_pond_machine_rule(source, resource):
    """Build the scoped-review candidate with a public fuel-per-hour basis."""
    name = "Diesel, burned in building machine, average"
    evidence = [
        "Schenker et al., solar evaporation methods and original workbook, https://zenodo.org/records/8228815",
        "Lai et al., lithium workbooks PR7 and PR9, https://zenodo.org/records/15075067",
        "SQM Litio 2024 sustainability report, emissions management and salt harvest loader comparison, "
        "https://sqmlitio.com/wp-content/uploads/2025/09/reporte-sostenibilidad-2024.pdf",
        "Caucharí-Olaroz technical report, sections 15.4 and 21.5.3.1, "
        "https://www.sec.gov/Archives/edgar/data/1440972/000106299326005797/exhibit99-1.htm",
        "Caterpillar Performance Handbook 49, page 25-39, https://puckettmachinery.com/"
        "wp-content/uploads/2022/10/Cat-Performance-Handbook-2020.pdf",
        "SQM 2025 sustainability report, diesel density, https://ir.sqm.com/static-files/9a9cd2dd-5820-44da-a470-2a285913ce84",
        "Stolz et al., Table 6.4, https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/"
        "Mobility/544-LCI-Road-NonRoad-Transport-Services-v2.0.pdf",
    ]
    reason = (
        "The reviewed brine inventories purchase positive hours of diesel machinery to harvest pond salts. "
        "Use the midpoint of Caterpillar's published high-load range for the conventional 988K wheel loader "
        "as a representative duty proxy, with SQM's diesel density and UVEK's net calorific value. "
        "The complete Swiss supplier includes diesel, machine wear, lubricants, used-oil treatment and exhaust. "
        "UVEK uses its own fuel supply, emissions and capital allocation per megajoule."
    )
    factor = ((44.7 + 55.3) / 2) * 0.84 * 42.8  # L/h × kg/L × MJ/kg
    return {
        "id": SALT_POND_MACHINE_RULE,
        "source": source,
        "target": {"name": name, "reference product": name, "location": "CH", "unit": "megajoule"},
        "confidence": 1,
        "mapping_method": "reviewed_salt_pond_machine",
        "classification": "proxy",
        "report_correspondence": True,
        "review_ref": intern_review(resource, {"rationale": reason, "evidence": evidence}),
        "reference_flow_sign_review": {
            "status": "unresolved",
            "reason": "The machine service has a verified review for the exact source profile below.",
            "evidence": evidence,
            "profiles": [
                {
                    "source_profile": {"family": "ecoinvent", "version": "3.12", "system_model": "cutoff"},
                    "conversion_factor": factor,
                    "review": {
                        "status": "verified",
                        "source_sign": 1,
                        "target_sign": 1,
                        "reason": reason,
                        "evidence": evidence,
                    },
                }
            ],
        },
    }


def referenced_review_ids(resource):
    """Return the review IDs used by rules and exact-profile omissions."""
    references = {
        rule["review_ref"]
        for operation in ("replace", "disaggregate", "delete")
        for rule in resource.get(operation, [])
        if "review_ref" in rule
    }
    references.update(
        entry["review_ref"]
        for rule in resource["replace"]
        for entry in rule.get("reference_flow_sign_review", {}).get("profiles", [])
        if "review_ref" in entry
    )
    return references


def archive_unreferenced_reviews(resource, root=ROOT, *, retain_referenced=False):
    """Remove frozen, unreferenced cards, optionally keeping cards used by an earlier review stage."""
    raw = (root / ARCHIVE_PATH).read_bytes()
    if hashlib.sha256(raw).hexdigest() != ARCHIVE_SHA256:
        raise ValueError("Archived review evidence changed; repeat review.")
    archived = json.loads(raw)["reviews"]
    references = referenced_review_ids(resource)
    reviews = resource.get("reviews", {})
    if not retain_referenced and set(archived) & references:
        raise ValueError("An archived review is referenced; retain it and repeat review.")
    if set(reviews) - references - set(archived):
        raise ValueError("Additional unreferenced reviews need independent archival review.")
    if any(key in reviews and reviews[key] != expected for key, expected in archived.items()):
        raise ValueError("A retired review changed; repeat review before archiving.")
    resource["reviews"] = {key: value for key, value in reviews.items() if key not in archived or key in references}


def archive_unreferenced_recipes(resource, decisions, root=ROOT):
    """Remove exact archived copies only where this set of rules does not use them."""
    raw = (root / RECIPE_ARCHIVE_PATH).read_bytes()
    if hashlib.sha256(raw).hexdigest() != RECIPE_ARCHIVE_SHA256:
        raise ValueError("Archived helper recipes changed; repeat review.")
    archived = json.loads(raw)["recipes"]
    recipes = resource["recipes"]
    candidates = {key for key, recipe in archived.items() if recipes.get(key) == recipe}
    targets = [rule["target"] for rule in resource["replace"]]
    targets.extend(
        entry["target"]
        for rule in resource["replace"]
        for entry in rule.get("reference_flow_sign_review", {}).get("profiles", [])
        if "target" in entry
    )
    pending = list(recipes.keys() - candidates)
    pending.extend(target["recipe_ref"] for target in targets if "recipe_ref" in target)
    pending.extend(
        alternative["recipe_id"]
        for decision in decisions.values()
        for alternative in (*reviewed_recipe_alternatives(decision), decision.get("provisional_recipe"))
        if alternative
    )
    retained = set()
    while pending:
        key = pending.pop()
        if key in retained or key not in recipes:
            continue
        retained.add(key)
        pending.extend(exchange["recipe"] for exchange in recipes[key]["inputs"] if "recipe" in exchange)
    resource["recipes"] = {key: recipe for key, recipe in recipes.items() if key in retained}


def remove_retired_operating_and_cable_reviews(resource, decisions):
    """Keep the exact forward rules while removing obsolete operating and cable inputs."""
    source = TechnosphereProfile("ecoinvent", "3.12", "cutoff")
    target = TechnosphereProfile("uvek", "2025", "cutoff")
    exact_scope = {"family": source.family, "version": source.version, "system_model": source.system_model}
    selected_rules = {rule["id"]: rule for rule in select_profile_sign_rules(resource, source)["replace"]}
    reviewed_successors = RETIRED_OPERATING_AND_CABLE_RULES & decisions.keys()
    for rule_id in reviewed_successors:
        rule = selected_rules.get(rule_id, {})
        decision = decisions[rule_id]
        if (
            rule.get("mapping_method") != "reviewed_clic_supplier"
            or decision.get("disposition") != "keep"
            or decision.get("confidence") not in {"medium", "high"}
            or not decision.get("foregrounds")
            or supplier_review(resource, [("replace", rule)], decisions, source, target)[0] != OUTSIDE_FOREGROUND_SCOPE
        ):
            raise ValueError(f"A retired operating or cable rule has no reviewed successor: {rule_id}.")
    retired_rules = RETIRED_OPERATING_AND_CABLE_RULES - reviewed_successors
    exact_rules = {key: rule for key, rule in selected_rules.items() if key in EXACT_OPERATING_AND_WASTE_RULES}
    if exact_rules.keys() != EXACT_OPERATING_AND_WASTE_RULES:
        raise ValueError("An exact operating or waste rule is missing.")

    previous_review_ids = referenced_review_ids(resource)
    rules = []
    for rule in resource["replace"]:
        rule_id = rule["id"]
        if rule_id in retired_rules:
            continue
        if rule_id == SALT_POND_MACHINE_RULE:
            rule = salt_pond_machine_rule(rule["source"], resource)
        elif rule_id in exact_rules:
            sign = rule["reference_flow_sign_review"]
            (scope,) = [entry for entry in sign["profiles"] if entry["source_profile"] == exact_scope]
            exact = exact_rules[rule_id]
            rule = {
                **rule,
                "target": exact["target"],
                "conversion_factor": exact["conversion_factor"],
                "reference_flow_sign_review": {
                    "status": "unresolved",
                    "reason": "Use only the verified exact-source decision below.",
                    "evidence": exact["reference_flow_sign_review"]["evidence"],
                    "profiles": [scope],
                },
            }
        rules.append(rule)

    retired_recipe_ids = {key for key in resource["recipes"] if key.startswith("cable-39-")}
    if any(
        alternative["recipe_id"] in retired_recipe_ids
        for decision in decisions.values()
        for alternative in reviewed_recipe_alternatives(decision)
    ):
        raise ValueError("The quality ledger still references a retired cable recipe.")

    published = {
        **resource,
        "replace": rules,
        "recipes": {key: value for key, value in resource["recipes"].items() if key not in retired_recipe_ids},
    }
    selected = {
        rule["id"]: rule
        for rule in select_profile_sign_rules(published, source)["replace"]
        if rule["id"] in exact_rules
    }
    if selected != exact_rules:
        raise ValueError("Removing retired inputs changed an exact operating or waste rule.")
    retired_review_ids = previous_review_ids - referenced_review_ids(published)
    published["reviews"] = {key: value for key, value in resource["reviews"].items() if key not in retired_review_ids}

    refresh_forward_coverage(published)
    return published


def remove_retired_titanium_reconstruction(resource, decisions):
    """Remove the historical titanium recipe tree and preserve its approved hub replacements."""
    source = TechnosphereProfile("ecoinvent", "3.12", "cutoff")
    target = TechnosphereProfile("uvek", "2025", "cutoff")
    hub_scope = {"family": source.family, "version": source.version, "system_model": source.system_model}
    recipes = resource["recipes"]
    retired = {key for key in recipes if key.startswith("deferred-titanium-")}
    if not retired:
        return resource
    while parents := {
        key
        for key in recipes.keys() - retired
        if any(exchange.get("recipe") in retired for exchange in recipes[key]["inputs"])
    }:
        retired.update(parents)
    # The retained hub ferrosilicon decision supplies this use without the older recipe branch.
    if "ferrosilicon-39-final-0281677fb9d20241" in recipes:
        retired.add("ferrosilicon-39-final-0281677fb9d20241")
    if any(
        alternative["recipe_id"] in retired
        for decision in decisions.values()
        for alternative in reviewed_recipe_alternatives(decision)
    ):
        raise ValueError("A reviewed foreground alternative still uses the historical titanium model.")

    impacted = set()
    selected = {rule["id"]: rule for rule in select_profile_sign_rules(resource, source)["replace"]}
    replacements = []
    for rule in resource["replace"]:
        rule_id = rule["id"]
        sign = rule.get("reference_flow_sign_review", {})
        profiles = sign.get("profiles", [])
        if rule["target"].get("recipe_ref") not in retired and not any(
            profile.get("target", {}).get("recipe_ref") in retired for profile in profiles
        ):
            replacements.append(rule)
            continue
        impacted.add(rule_id)
        exact = selected[rule_id]
        if rule_id in LEGACY_TITANIUM_RULES:
            if rule_id in decisions or exact["reference_flow_sign_review"]["status"] != "unresolved":
                raise ValueError(f"A current supplier decision uses the historical titanium model: {rule_id}.")
            continue
        hub = next((profile for profile in profiles if profile["source_profile"] == hub_scope), {})
        approval = decisions.get(rule_id, {})
        if (
            rule_id not in TITANIUM_DEPENDENT_RULES
            or exact["target"].get("recipe_ref") in retired
            or hub.get("target") != exact["target"]
            or hub.get("review", {}).get("status") != "verified"
            or approval.get("disposition") != "keep"
            or approval.get("confidence") not in {"medium", "high"}
            or approval.get("fingerprint") != compatibility_rule_fingerprint(resource, "replace", exact, source, target)
        ):
            raise ValueError(f"The historical titanium dependency has no independent hub approval: {rule_id}.")
        replacements.append(
            {
                **rule,
                "target": exact["target"],
                "conversion_factor": exact["conversion_factor"],
                "reference_flow_sign_review": {**sign, "profiles": [hub]},
            }
        )
    if impacted != LEGACY_TITANIUM_RULES | TITANIUM_DEPENDENT_RULES:
        raise ValueError("The historical titanium rule set changed.")

    published = {
        **resource,
        "replace": replacements,
        "recipes": {key: value for key, value in recipes.items() if key not in retired},
    }
    selected_after = {rule["id"]: rule for rule in select_profile_sign_rules(published, source)["replace"]}
    if any(selected_after[key] != selected[key] for key in TITANIUM_DEPENDENT_RULES):
        raise ValueError("Removing historical titanium recipes changed an exact hub replacement.")
    retained_reviews = referenced_review_ids(published)
    published["reviews"] = {key: value for key, value in resource["reviews"].items() if key in retained_reviews}
    refresh_forward_coverage(published)
    return published


def mean_forward_confidence(rules):
    """Average the available mapping scores without assigning scores to reviewed rules."""
    scores = [rule["confidence"] for rule in rules if "confidence" in rule]
    return round(sum(scores) / len(scores), 6) if scores else 0.0


def refresh_forward_coverage(resource):
    """Update the forward coverage after adding or removing reviewed suppliers."""
    rules = resource["replace"]
    coverage = resource["coverage"]
    omissions = coverage["omitted_identities"]
    unresolved = coverage["source_identities"] - len(rules) - omissions
    dispositions = Counter(
        "recipe" if "recipe_ref" in rule["target"] else rule.get("classification", "unclassified") for rule in rules
    )
    dispositions["omitted"] = omissions
    if unresolved:
        dispositions["unresolved"] = unresolved
    resource["coverage"] = {
        **coverage,
        "mapped_identities": len(rules) + omissions,
        "unresolved_identities": unresolved,
        "mapping_methods": dict(sorted(Counter(rule["mapping_method"] for rule in rules).items())),
        "mean_confidence": mean_forward_confidence(rules),
        "dispositions": dict(dispositions),
    }
