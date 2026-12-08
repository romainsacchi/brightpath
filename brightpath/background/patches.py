"""Explicit identity-preserving patch routes, with exact target validation."""

import json
from functools import lru_cache

from brightpath import DATA_DIR
from brightpath.migrations.resources import _load_resource_manifest, _verify_manifest_entry


@lru_cache(maxsize=1)
def compatibility_resource():
    path = DATA_DIR / "migrations/compatibility/patch-links.json"
    raw = path.read_bytes()
    resource = json.loads(raw)
    _verify_manifest_entry(path, raw, resource, _load_resource_manifest())
    if resource.get("schema_version") != 1 or resource.get("patches") != {"3.9": "3.9.1", "3.10": "3.10.1"}:
        raise ValueError("Invalid patch compatibility resource.")
    seen = set()
    for rule in resource.get("reverse_proxies", []):
        source = rule["source"]
        target = rule["target"]
        fields = {"name", "reference product", "location", "unit"}
        key = (rule["source_version"], rule["target_version"], tuple(sorted(source.items())))
        if set(source) != fields or set(target) != fields or key in seen:
            raise ValueError("Malformed or duplicate reverse proxy.")
        if source["unit"] != target["unit"] or not rule["rationale"] or not rule["evidence"]:
            raise ValueError("Reverse proxies require unchanged units and documented evidence.")
        seen.add(key)
    return resource


PATCH_VERSIONS = {"3.9": "3.9.1", "3.10": "3.10.1"}


def patch_pair(source, target):
    compatibility_resource()
    return PATCH_VERSIONS.get(source) == target or PATCH_VERSIONS.get(target) == source


def patch_resource(source, target, axis):
    if not patch_pair(source, target):
        raise ValueError("No reviewed patch route for these exact versions.")
    return {
        "name": f"ecoinvent-{source}-to-{target}-{axis}-identity-validation",
        "replace": [],
        "disaggregate": [],
        "delete": [],
    }


def exact_ecoinvent_resources(resources):
    """Use the declared version in each resource, not its migration-series lookup key."""
    exact = {}
    for resource in resources.values():
        target = resource.get("target_profile", {})
        if target.get("family") != "ecoinvent":
            continue
        for source in resource.get("source_profiles", ()):
            if source.get("family") == "ecoinvent":
                exact[source["version"], target["version"]] = resource
    # The reviewed 3.11 rules were written against the 3.10 series and
    # independently checked on 3.10.1. Validate against the patch before
    # taking another step, rather than visiting 3.10 and moving forward.
    reviewed = exact.get(("3.11", "3.10"))
    if reviewed and reviewed.get("require_exact_links") and reviewed.get("reverse_policy") == "explicit_only":
        exact.setdefault(
            ("3.11", "3.10.1"), {**reviewed, "target_profile": {**reviewed["target_profile"], "version": "3.10.1"}}
        )
    return exact
