"""Chinese synthetic graphite powder and battery anode material for selected CLIC purchases.

The powder leaves graphitization before particle shaping and pitch coating.
The two products share coke, electricity and crucible production. All burdens
stay with the product and there is no credit for recovered carbon residues.
"""

if __package__:
    from scripts.clic_chemical_utilities import material, release
else:
    from clic_chemical_utilities import material, release

POWDER = "clic-graphitized-powder"
ANODE = "clic-coated-synthetic-graphite"
_CN_POWER = "Electricity, medium voltage, at grid"
_GAS = "Natural gas, burned in industrial furnace 1MW"
_POWDER_KG = 1.620
_PROCESS = (
    "https://doi.org/10.1039/D5VA00171D (Pandey et al., 2025, Fig. 1, sections 2.2–2.3 and China grid sensitivity)",
    "https://www.osti.gov/servlets/purl/3008207#page=5 (process stages and waste outputs, Figure 1)",
    "https://www.rsc.org/suppdata/d5/va/d5va00171d/d5va00171d1.pdf#page=3 "
    "(Table S3, stage inputs per kilogram of packaged graphite)",
    "https://doi.org/10.1016/j.est.2024.112356 (Carrère et al., commercial powder route)",
    "https://publikationen.bibliothek.kit.edu/1000192012/178698938#page=5 "
    "(industrial data for the Acheson powder process and its use for lithium-ion cells)",
)


def reviewed_graphite_recipes():
    """Yield separate, mass-normalized supplies of powder and packed active material."""
    # The published batch gives 1.620 kg after graphitization and 1 kg after
    # micronizing and coating. Keep the two yields distinct. Coke is supplied
    # as a material. Only losses of packing coke contribute process CO2 here.
    packing = 0.791 / _POWDER_KG
    yield POWDER, {
        "name": "Synthetic graphite powder, uncoated, at plant",
        "reference product": "synthetic graphite powder, uncoated",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            {"recipe": "clic-anode-grade-calcined-petroleum-coke", "amount": 2.029 / _POWDER_KG},
            {"recipe": "clic-synthetic-graphite-crucible", "amount": 0.433 / _POWDER_KG},
            material("Hard coal coke, at plant", packing * 28.6, "RER", "megajoule"),
            material(_CN_POWER, (3.043 + 25.916) / _POWDER_KG, "CN", "kilowatt hour"),
            material(_GAS, 0.334 * 3.6 / _POWDER_KG, "CH", "megajoule"),
            release("Carbon dioxide, fossil", packing * 0.47 * 0.85 * 44 / 12),
        ],
        "rationale": (
            "Model synthetic powder from milled calcined coke through Acheson graphitization. Divide the milling "
            "and graphitization inputs by the 1.620 kg powder yield. Use a single-use graphite crucible including "
            "its block and machining. Supply packing coke as material at 28.6 MJ/kg. Estimate direct fossil carbon "
            "dioxide from the 47% packing loss at 85% carbon. Assign the production burdens to powder. Send fines, "
            "spent packing and crucibles out at the plant gate with no treatment or recovery credit. The Indian "
            "calciner, European coke, Swiss gas furnace and Chinese electricity are proxies. The industrial model "
            "omits site infrastructure, specific air controls and delivery. A particular grade, particle size "
            "and supplier have not been identified for the plate."
        ),
        "evidence": [
            *_PROCESS,
            "https://doi.org/10.1021/acs.est.8b02073.s001 (Weber et al., section 1.2.4 and Table S6, synthetic "
            "graphite, polypropylene and separate plate processing)",
            "https://www.neograf.com/products/Powders-and-Additives/grafplus-graphite-powders "
            "(dry synthetic conductive graphite powders from graphitized coke for polymer additives)",
            "https://zenodo.org/records/24278693 (CLIC 1382, synthetic graphite and separate binder)",
        ],
    }
    # The pitch loses 45% of its mass, including 35% of the initial mass as
    # volatile carbon. The thermal step leaves 0.972 + 0.051 * 0.55 kg.
    pitch = 0.051
    yield ANODE, {
        "name": "Synthetic graphite, coated battery anode material, packed at plant",
        "reference product": "synthetic graphite, battery grade",
        "location": "CN",
        "unit": "kilogram",
        "inputs": [
            {"recipe": POWDER, "amount": _POWDER_KG},
            {"recipe": "clic-medium-temperature-coal-tar-pitch", "amount": pitch},
            material(_CN_POWER, 3.240 + 0.170 + 0.212 + 0.047, "CN", "kilowatt hour"),
            material(_GAS, (0.267 + 2.149 + 0.031) * 3.6, "CH", "megajoule"),
            release("Carbon dioxide, fossil", pitch * 0.35 * 44 / 12),
            material("Packaging, corrugated board, mixed fibre, single wall, at plant", 0.020),
            material("EUR-flat pallet", 0.020 / 25, "RER", "unit"),
            material("Polypropylene, granulate, at plant", 0.001),
            material("Extrusion, plastic film", 0.001),
        ],
        "rationale": (
            "Use the industrial synthetic graphite powder route and the Chinese grid. Each packed kilogram takes "
            "1.620 kg of graphitized feed. The 60% micronizing yield gives 0.972 kg of fine material. Add coal-tar "
            "pitch and retain 55% of its mass. Model the volatile carbon as fossil carbon dioxide. Include thermal "
            "finishing and packing. The other fines leave without credit or further treatment. European board, "
            "a 25 kg pallet and polypropylene with film extrusion approximate the packaging. The bulk bag proxy "
            "omits weaving and stitching. The calciner, pitch, crucible and grid are engineering proxies. "
            "Crucible reuse, yields and supply regions can change the burdens. Keep the dry graphite mass. "
            "Delivery, slurry mixing and electrode manufacture are outside this supply."
        ),
        "evidence": [
            *_PROCESS,
            "https://www.epal-pallets.org/eu-en/load-carriers/epal-euro-pallet (nominal pallet mass)",
            "https://fibca.com/wp-content/uploads/_pda/_mediavault/2015/01/Customs-FIBC-Tariff-Classification.pdf#page=5 "
            "(woven polypropylene bulk bags from China)",
            "https://zenodo.org/records/24278693 (dry synthetic battery graphite inputs in 1215, 1225, 1231, 3642 and 3920)",
        ],
    }


def reviewed_battery_graphite(sources):
    """Review the Chinese supply for the three Crenna cells and NMC955 paste."""
    recipe = dict(reviewed_graphite_recipes())[ANODE]
    return {
        "target": {"recipe_ref": ANODE},
        "factor": 1,
        "clear_shared_loss": True,
        "reason": (
            "CLIC 1215, 1225, 1231 and 3642 buy dry synthetic battery graphite. Use a Chinese Acheson powder "
            "scenario including the crucible, carbon losses, sizing, coating and packing. Preserve graphite mass "
            "and leave silicon, binders and electrode processing separate. This factory-gate scenario omits delivery. "
            "The coke supply, equipment, grid mix and production yields are approximate."
        ),
        "evidence": list(dict.fromkeys([*sources, *recipe["evidence"]])),
    }
