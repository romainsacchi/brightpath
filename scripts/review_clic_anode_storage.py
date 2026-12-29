"""Preserve the signed stockpiling service specified by the B10 contact inventory."""

if __package__:
    from scripts.clic_chemical_utilities import material
else:
    from clic_chemical_utilities import material

STORAGE = "clic-perovskite-anode-slime-stockpiling"
SERVICE = "bp-faa3dea4ec86b897"
TANK = "Liquid storage tank, chemicals, organics"
SLIME = "Anode slime, silver and tellurium containing, primary copper production"


def reviewed_stockpiling_recipe():
    """Model one kilogram of stock held for one year, with separate storage and material inputs."""
    # USGS Copper 2022, Tables 1 and 22. Pool the five years of output in
    # thousand tonnes. The world series also includes primary fire refining.
    us_electrolytic = (538, 457, 315, 360, 375)
    world_primary_excluding_electrowinning = (16_200, 16_100, 16_900, 16_900, 17_300)
    material_share = sum(us_electrolytic) / sum(world_primary_excluding_electrowinning)
    # Palabora's average as-packed mass per drum estimates occupied capacity.
    # UVEK models a bank of four 4,000 m³ tanks with a 50-year life.
    volume_per_kg = 0.210 / 295
    tanks_per_kg_year = volume_per_kg / (4 * 4_000 * 50)
    return {
        "name": "Stockpiling of copper anode slime, annual storage scenario",
        "reference product": "stockpiling service for copper anode slime, one year",
        "location": "GLO",
        "unit": "kilogram",
        "inputs": [
            material(TANK, tanks_per_kg_year, "CH", "unit"),
            material(SLIME, material_share, "GLO"),
        ],
        "rationale": (
            "Preserve the signed stockpiling comparison in CLIC 347. The negative B10 entry reduces the result. "
            "It establishes neither a measured recovery of silver paste nor an actual avoided purchase. "
            "The global service covers tank capacity everywhere and primary slime supply in the US branch. "
            "Approximate that branch by the 2018–2022 US share of primary copper output outside electrowinning. "
            "This is a refinery output proxy. Actual stock volumes and holding times are unknown. "
            "Allocate one year of Swiss tank capacity per kg using the average occupied volume of packed slime. "
            "No freight, losses, waste treatment or recovered silver are added. Check the effect of omitting this "
            "credit before interpreting the result."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC 347, B10, exchange 17 and separate silver, tin and organic inputs)",
            "https://clic.psi.ch/datasets/perovskite-cell-contact-formation/versions/1.0.0/ (negative stockpiling service)",
            "https://doi.org/10.1039/D2SE00096B (Roffeis et al., section 2.2.1, Table 2 and Figure 4, process and paste)",
            "https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/10946 (US stockpiling service boundary)",
            "https://doi.org/10.1016/j.resconrec.2022.106434 (tellurium in electrorefining slimes by country)",
            "https://pubs.usgs.gov/myb/vol1/2022/myb1-2022-copper.pdf#page=12 (Table 1, US primary electrolytic output)",
            "https://pubs.usgs.gov/myb/vol1/2022/myb1-2022-copper.pdf#page=34 (Table 22, world primary other, note 2)",
            "https://www.palabora.co.za/Our-Activities/Our-products/Anode-slimes (average 295 kg per 210 litre drum)",
            "UVEK 2025 Swiss liquid chemical tank capacity and lifetime and global allocated primary copper anode slime.",
        ],
    }


def reviewed_stockpiling_endpoint():
    """Replace the primary-material-only candidate for the exact 3.12 profile."""
    recipe = reviewed_stockpiling_recipe()
    return {
        "target": {"recipe_ref": STORAGE},
        "factor": 1,
        "reason": "The stockpiling service has a positive reference. Retain the single negative demand in B10.",
        "evidence": recipe["evidence"],
        "recipe": recipe,
    }
