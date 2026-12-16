"""Keep the active 3.12 correspondence and archive historical authoring inputs."""

from copy import deepcopy
from dataclasses import asdict

from brightpath.background.migration import UVEK_IMPORT_SOURCE
from brightpath.background.reference_signs import select_profile_sign_rules
from brightpath.background.uvek_quality import reviewed_recipe_alternatives
from brightpath.migrations.schema import IDENTITY_FIELDS
from scripts.archive_uvek_unreferenced_reviews import referenced_review_ids, refresh_forward_coverage


def scope_forward_resource(resource, decisions, additional_recipes=()):
    """Compile a smaller resource with identical exact 3.12 operations and helper bodies."""
    additional_recipes = tuple(additional_recipes)
    while True:
        scoped = _scope_once(resource, decisions, additional_recipes)
        if scoped == resource:
            return scoped
        # An archived recipe can be the last reference to an older stock or
        # omission review. Recheck reachability after removing such recipes.
        resource = scoped


def _scope_once(resource, decisions, additional_recipes):
    source = asdict(UVEK_IMPORT_SOURCE)
    selected = select_profile_sign_rules(resource, UVEK_IMPORT_SOURCE)
    selected_replacements = {rule["id"]: rule for rule in selected["replace"]}
    recipes = resource["recipes"]
    historical_omission_sources = {
        tuple(omission["source_activity"][field] for field in IDENTITY_FIELDS)
        for recipe in recipes.values()
        for omission in recipe.get("source_input_omissions", [])
        if omission["source_profile"] != source
    }
    historical_stock_rules = {
        binding["rule_id"]
        for recipe in recipes.values()
        for exchange in recipe["inputs"]
        if (binding := exchange.get("zero_burden_supplier")) and binding["source_profile"] != source
    }
    scoped = {**resource, "status": "active", "replace": []}
    pending = list(additional_recipes)
    for original in resource["replace"]:
        rule = deepcopy(original)
        review = rule.get("reference_flow_sign_review", {})
        identity = tuple(rule["source"][field] for field in IDENTITY_FIELDS)
        if (
            "profiles" in review
            and rule["id"] not in historical_stock_rules
            and identity not in historical_omission_sources
        ):
            exact = next((entry for entry in review["profiles"] if entry["source_profile"] == source), None)
            base_is_recipe = "recipe_ref" in rule["target"]
            # Preserve the historical authority of a base helper when this rule
            # has no verified 3.12 replacement. It remains blocked at the hub.
            if not base_is_recipe or (exact and exact["review"]["status"] == "verified"):
                if exact:
                    review["profiles"] = [exact]
                    # A foreground-only approval does not replace the stored
                    # base recipe. The exact-profile override stays on its review entry.
                    alternatives_only = decisions.get(rule["id"], {}).get("alternatives_only")
                    if base_is_recipe and "target" in exact and not alternatives_only:
                        rule["target"] = exact["target"]
                else:
                    rule["reference_flow_sign_review"] = selected_replacements[rule["id"]]["reference_flow_sign_review"]
        scoped["replace"].append(rule)
        profiles = rule.get("reference_flow_sign_review", {}).get("profiles", [])
        for target in [rule["target"], *(entry.get("target", {}) for entry in profiles)]:
            if "recipe_ref" in target:
                pending.append(target["recipe_ref"])
    pending.extend(
        alternative["recipe_id"]
        for decision in decisions.values()
        for alternative in (*reviewed_recipe_alternatives(decision), decision.get("provisional_recipe"))
        if alternative
    )
    retained = set()
    while pending:
        recipe_id = pending.pop()
        if recipe_id in retained or recipe_id not in recipes:
            continue
        retained.add(recipe_id)
        pending.extend(exchange["recipe"] for exchange in recipes[recipe_id]["inputs"] if "recipe" in exchange)
    scoped["recipes"] = {key: recipe for key, recipe in recipes.items() if key in retained}
    reviews = referenced_review_ids(scoped)
    scoped["reviews"] = {key: value for key, value in resource["reviews"].items() if key in reviews}
    refresh_forward_coverage(scoped)
    after = select_profile_sign_rules(scoped, UVEK_IMPORT_SOURCE)
    if any(after[operation] != selected[operation] for operation in ("replace", "delete", "disaggregate")):
        raise ValueError("Scoping the forward resource changed the exact 3.12 operations.")
    return scoped
