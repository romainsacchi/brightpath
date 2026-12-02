"""Prepare a separate BrightPath checkout with opt-in CLIC supplier proxies."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import tarfile

from brightpath.background.migration import UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
from brightpath.background.reference_signs import select_profile_sign_rules
from brightpath.background.rule_approvals import compatibility_rule_fingerprint
from brightpath.migrations.schema import intern_review
from scripts.archive_uvek_unreferenced_reviews import refresh_forward_coverage
from scripts.clic_38_provisional import fallbacks as older_fallbacks
from scripts.review_clic_supplier_endpoints import _native, apply_clic_supplier_endpoints

ARCHIVE = "https://zenodo.org/records/24278693"
MSA_PATENT = "https://patents.google.com/patent/EP3634597B1/en"
CASTING_ASSESSMENT = (
    "https://portal.cenia.cz/eiasea/download/"
    "RUlBX1pMSzgwNV9vem5hbWVuaURPQ18xMTMzNzc1MjgzODE0Mzk4OTg0LnBkZg/ZLK805_oznameni.pdf"
)
WASTEWATER = _native("Treatment, sewage, to wastewater treatment, class 3", "CH", "cubic meter")
RARE_EARTH = _native("Neodymium oxide, at plant", "CN", "kilogram")

# Premise preserves each source activity code during the UVEK supplier review.
CASES = {
    "bp-abc1d07ff55a5bbe": (
        "65be9a1524279f2af34afb025b8a686c",
        ("1,2-dichloro-1,1-difluoroethane (R-132b) production", "R-132b", "RER", "kilogram"),
        1330,
    ),
    "bp-607f324065d6487f": (
        "clic-2b1585015ee6405985eae9df6dd95c09",
        ("holmium production, calcium reduction", "holmium", "GLO", "kilogram"),
        3694,
    ),
    "bp-082cc2361b7e427d": (
        "clic-8e4be536f0764b13b9c6a4b2cdd763d3",
        ("terbium production, calcium reduction", "terbium", "GLO", "kilogram"),
        3695,
    ),
    "bp-9dba49829fbe9454": (
        "fe948acb16f3b3d5c408d124905496c5",
        ("pack packaging, for Li-O2 battery", "pack packaging", "RER", "kilogram"),
        1140,
    ),
    "bp-bd607c2b482c81a5": (
        "aa01a1b9c4910720cb689189ec3de76d",
        (
            "trifluoromethanesulphonyl fluoride (CF3SO2F) production, for LiS battery",
            "trifluoromethanesulphonyl fluoride (CF3SO2F)",
            "GLO",
            "kilogram",
        ),
        1156,
    ),
    "bp-d79552cf92e20874": (
        "8679530e2ba74c38ab4fdeeb10d6cdb7",
        (
            "cobalt hydroxide, via hydrometallurigcal ore procesing, economic allocation",
            "cobalt hydroxide",
            "CD",
            "kilogram",
        ),
        1824,
    ),
}


def _recipe(name, product, location, inputs, reason, evidence):
    return {
        "name": name,
        "reference product": product,
        "location": location,
        "unit": "kilogram",
        "inputs": [{**supplier, "type": "technosphere", "amount": amount} for supplier, amount in inputs],
        "rationale": reason,
        "evidence": evidence,
    }


def provisional_endpoints():
    """Describe provisional substitutes using native inventories and public quantities."""
    rare_reason = (
        "Use Chinese neodymium oxide by mass to represent a separated rare-earth oxide burden. "
        "Its bastnasite ore, beneficiation, yields and allocation can differ substantially from "
        "the holmium and terbium routes. Retain the actual oxide demand and foreground chemistry."
    )
    rare_evidence = [ARCHIVE, "https://doi.org/10.1016/j.resconrec.2025.108709"]
    casting_reason = (
        "Represent the forming service using Czech plant inputs from the Alucast design. "
        "Use raw kaolin and silica as proxies for processed shell ingredients, paraffin for the "
        "pattern materials, and generic sewage and inert landfill for reported wastes. Retain the "
        "separate foreground alloy and infrastructure. The shell balance and actual treatment are incomplete."
    )
    casting_evidence = [ARCHIVE, CASTING_ASSESSMENT]
    casting_inputs = (
        (_native("Electricity, medium voltage, production CZ, at grid", "CZ", "kilowatt hour"), 11),
        (_native("Natural gas, burned in industrial furnace 1MW", "CH", "megajoule"), 11.88),
        (_native("Kaolin, at plant", "RER", "kilogram"), 1.17),
        (_native("Silica sand, at plant", "DE", "kilogram"), 0.3936),
        (_native("Zircon, 50% zirconium, at plant", "AU", "kilogram"), 0.175),
        (_native("Paraffin, at plant", "RER", "kilogram"), 0.30),
        (_native("Disposal, inert waste, 5% water, to construction waste landfill", "CH", "kilogram"), 1.30),
        (_native("Disposal, hazardous waste, 25% water, to hazardous waste incineration", "CH", "kilogram"), 0.01),
        (WASTEWATER, 0.006),
    )
    msa_reason = (
        "Represent methanesulfonic acid made by direct methane sulfonation. Use near-stoichiometric "
        "fresh reactants, with natural gas on a fuel-energy basis as the methane source. Electricity "
        "and gas heat for purification are screening assumptions. The model omits purge treatment "
        "and claims no recovered acid credit."
    )
    msa_evidence = [ARCHIVE, MSA_PATENT, "https://doi.org/10.1126/science.aav0177"]
    msa_inputs = (
        (_native("Sulphur trioxide, at plant", "RER", "kilogram"), 0.88),
        (_native("Natural gas, high pressure, at consumer", "DE", "megajoule"), 9.0),
        (_native("Hydrogen peroxide, 50% in H2O, at plant", "RER", "kilogram"), 0.014),
        (_native("Electricity, medium voltage, production DE, at grid", "DE", "kilowatt hour"), 0.4),
        (_native("Heat, natural gas, at industrial furnace 1MW", "CH", "megajoule"), 2.0),
    )
    return {
        "bp-607f324065d6487f": {"target": RARE_EARTH, "factor": 1, "reason": rare_reason, "evidence": rare_evidence},
        "bp-082cc2361b7e427d": {"target": RARE_EARTH, "factor": 1, "reason": rare_reason, "evidence": rare_evidence},
        "bp-9dba49829fbe9454": {
            "target": {"recipe_ref": "clic-provisional-aluminium-lost-wax"},
            "factor": 1,
            "reason": casting_reason,
            "evidence": casting_evidence,
            "recipe": _recipe(
                "Aluminium lost-wax casting, provisional",
                "casting, aluminium, lost-wax",
                "CZ",
                casting_inputs,
                casting_reason,
                casting_evidence,
            ),
        },
        "bp-bd607c2b482c81a5": {
            "target": {"recipe_ref": "clic-provisional-methanesulfonic-acid"},
            "factor": 1,
            "reason": msa_reason,
            "evidence": msa_evidence,
            "recipe": _recipe(
                "Methanesulfonic acid production, provisional",
                "methanesulfonic acid",
                "DE",
                msa_inputs,
                msa_reason,
                msa_evidence,
            ),
        },
        "bp-d79552cf92e20874": {
            "target": _native("Disposal, sulfidic tailings, off-site", "GLO", "kilogram"),
            "factor": -1,
            "reason": (
                "Use a global sulfidic tailings impoundment at the recorded wet mass. Its groundwater "
                "release factors can materially change metal toxicity results for this cobalt chain."
            ),
            "evidence": [ARCHIVE, "https://www.doka.ch/SulfidicTailingsDisposalDoka.pdf"],
        },
    }


def write_experimental_resources(checkout, *, include_38=False):
    """Write a separately fingerprinted, scoped set of experimental resources."""
    root = checkout / "brightpath/data/migrations"
    crosswalk = root / "uvek/ecoinvent-to-uvek-2025.json"
    quality = root / "uvek/ecoinvent-3.12-to-uvek-2025-quality.json"
    manifest_path = root / "RESOURCE_MANIFEST.json"
    manifest = json.loads(manifest_path.read_bytes())
    resource = json.loads(crosswalk.read_bytes())
    review = json.loads(quality.read_bytes())
    review["experimental"] = True
    endpoints = provisional_endpoints()
    cases = {key: [owner] for key, owner in CASES.items()}
    retained = {
        "bp-abc1d07ff55a5bbe": {
            "reason": "Provisionally model the archived volume as average wastewater. The underlying mass "
            "balance does not identify the liquid phase, acid recovery or pretreatment."
        }
    }
    if include_38:
        for key, (owners, endpoint) in older_fallbacks().items():
            cases[key] = owners
            if endpoint.get("retain_reviewed"):
                retained[key] = endpoint
                if "recipe" in endpoint:
                    resource["recipes"][endpoint["target"]["recipe_ref"]] = endpoint["recipe"]
            else:
                endpoints[key] = endpoint
    for endpoint in endpoints.values():
        endpoint["clear_shared_loss"] = True
    apply_clic_supplier_endpoints(resource, endpoints)
    for rule in resource["replace"]:
        if rule["id"] in endpoints:
            endpoint = endpoints[rule["id"]]
            rule.update(
                confidence=0.3,
                mapping_method="provisional_clic_supplier",
                classification="proxy",
                review_ref=intern_review(resource, {"rationale": endpoint["reason"], "evidence": endpoint["evidence"]}),
            )
    refresh_forward_coverage(resource)
    selected = select_profile_sign_rules(resource, UVEK_IMPORT_SOURCE)
    rules = {rule["id"]: rule for rule in selected["replace"]}
    for rule_id, owner_rows in cases.items():
        rule = rules[rule_id]
        foregrounds = [{"code": code, "identity": list(identity)} for code, identity, _ in owner_rows]
        if rule_id in retained:
            endpoint = retained[rule_id]
            decision = review["decisions"][rule_id]
            decision["provisional_foregrounds"] = foregrounds
            decision["provisional_reason"] = endpoint["reason"]
            if "recipe" in endpoint:
                alternate_rule = {**rule, "target": endpoint["target"]}
                decision["provisional_recipe"] = {
                    "recipe_id": endpoint["target"]["recipe_ref"],
                    "fingerprint": compatibility_rule_fingerprint(
                        resource, "replace", alternate_rule, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
                    ),
                    "foregrounds": foregrounds,
                    "reason": endpoint["reason"],
                    "evidence": endpoint["evidence"],
                }
            continue
        endpoint = endpoints[rule_id]
        fields = ("name", "reference product", "location", "unit")
        witnesses = {"source": {"identity": [rule["source"][field] for field in fields]}}
        if "recipe_ref" not in rule["target"]:
            witnesses["target"] = {"identity": [rule["target"][field] for field in fields]}
        review["decisions"][rule_id] = {
            "confidence": "low",
            "disposition": "keep",
            "fingerprint": compatibility_rule_fingerprint(
                resource, "replace", rule, UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET
            ),
            "foregrounds": foregrounds,
            "foreground_scope_evidence": [
                *(f"{ARCHIVE} (record {record_id})" for _, _, record_id in owner_rows),
                *endpoint["evidence"],
            ],
            "reason": endpoint["reason"],
            "witnesses": witnesses,
        }
    for path, payload in ((crosswalk, resource), (quality, review)):
        previous = path.read_bytes()
        contents = (json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n").encode()
        (entry,) = (item for item in manifest["resources"] if item["path"] == path.relative_to(root).as_posix())
        if entry["sha256"] != hashlib.sha256(previous).hexdigest():
            raise ValueError(f"{path.name} does not match the committed manifest.")
        entry.update(sha256=hashlib.sha256(contents).hexdigest(), size=len(contents))
        path.write_bytes(contents)
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("destination", type=Path, help="New directory outside the BrightPath working tree.")
    parser.add_argument("--include-38", action="store_true", help="Include the ecoinvent 3.8 cohort fallbacks.")
    args = parser.parse_args()
    source = Path(__file__).resolve().parents[1]
    destination = args.destination.resolve()
    if destination.is_relative_to(source):
        parser.error("The experimental checkout must be outside the working tree.")
    destination.mkdir()
    with subprocess.Popen(["git", "archive", "HEAD", "brightpath"], cwd=source, stdout=subprocess.PIPE) as process:
        with tarfile.open(fileobj=process.stdout, mode="r|") as archive:
            archive.extractall(destination, filter="data")
        if process.wait():
            raise RuntimeError("Could not extract the committed BrightPath checkout.")
    write_experimental_resources(destination, include_38=args.include_38)
    print(f"Prepared low-confidence CLIC supplier fallbacks in {destination}.")


if __name__ == "__main__":
    main()
