"""Public treatment balances for spent solvents in CLIC 4009 and 1374."""

if __package__:
    from scripts.clic_chemical_utilities import material, release
else:
    from clic_chemical_utilities import material, release

RAM_WASH = "clic-ram-acetone-water-wash-treatment"
QAPS_SOLVENT = "clic-qaps-spent-dimethylformamide-treatment"
RULE = "bp-14c85826881a6371"


def wash_inputs(*, energy_basis=10.0):
    """Return inputs per nominal cubic metre of the archived wash at plant gate."""
    # Francini Table A20. CLIC applies the allocation to the waste volume.
    # The same allocation cancels in the composition. Do not repeat it here.
    acetone = 1000 * (78.4 - 1.57) / 274.83
    water = 1000 - acetone
    # NIST formation enthalpies in kJ/mol, with water vapour as product.
    # Allow for evaporation of the original wash water as well.
    heat = (3 * (393.51 + 241.826) - 249.4) * acetone / 58.08 - (285.830 - 241.826) * water / 18.015
    # Attribute the energy shortfall to the wet charge. No heat credit.
    # The Swiss plant operation has its own gas for emission controls.
    oil = max(0, 1000 * energy_basis - heat)
    # Upper estimate of unburnt solvent at 99.99% destruction and removal.
    # The UVEK solvent and aqueous liquid models use the same CO per wet kg.
    slip = acetone * 1e-4
    oxidised = (acetone - slip) / 58.08
    co = 1000 * 1.2076e-5
    rows = [
        material("Process-specific burdens, hazardous waste incineration plant", 1000, "CH"),
        material("Hazardous waste incineration plant", 1000 / (20_000_000 * 40), "CH", "unit"),
        release("Acetone", slip),
        release("Carbon monoxide, fossil", co),
        release("Carbon dioxide, fossil", (3 * oxidised - co / 28.01) * 44.009),
        release("Water", (water + 3 * oxidised * 18.015) / 1000, ("air",), "cubic meter"),
    ]
    if oil:
        rows.append(material("Light fuel oil, burned in boiler 100kW, non-modulating", oil, "CH", "megajoule"))
    return rows


def reviewed_ram_wash():
    """Treat the published acetone and water residue, separate from chiller water."""
    return {
        "name": "Treatment, acetone and water wash, thermal oxidation with mixed waste, at plant",
        "reference product": "acetone and water wash treatment",
        "location": "RER",
        "unit": "cubic meter",
        "inputs": wash_inputs(),
        "rationale": (
            "Only CLIC 4009, first leaching wash. Table A20 calls this spent solvent. The original average "
            "wastewater proxy misses a 28% acetone load. Preserve the published water-density convention, "
            "allocation, separate air losses and chiller treatment. Use a treatment-at-plant scenario with "
            "no collection, solvent recovery or energy credit. Italian laboratory solvent waste can go to "
            "thermal treatment. Arnoldstein reports burning halogen-free solvent-water mixtures with other "
            "wastes. Charge the difference between the wash heating value and the typical 10 MJ/kg blend "
            "as light fuel oil. Use Swiss hazardous waste plant operation and infrastructure by wet mass, "
            "with direct emissions based on the remaining solvent. Medium confidence. The actual contractor, "
            "co-feed, auxiliary fuel and trace contaminants are unknown."
        ),
        "evidence": [
            "https://zenodo.org/records/17348137/files/LCI_data_NMs_recovery.xlsx "
            "(Francini et al., LCI_leaching_recovery, Table A20 rows 43–45 and 61–66)",
            "https://zenodo.org/records/24278693 (CLIC 4009, publication 6210, exchanges 23 and 24)",
            "https://www.regione.sicilia.it/system/files/2021-09/Decreto%20AIA_149_GAB_15_09_2021.pdf#page=54 "
            "(Sicily, decree 149/GAB, Catania laboratory waste 070104*, D10, p. 40 of the technical report)",
            "https://www.umweltbundesamt.at/fileadmin/site/publikationen/rep0831.pdf#page=30 "
            "(Austrian Environment Agency REP-0831, pp. 30–31, Table 6, Arnoldstein mixtures and auxiliary fuel)",
            "https://webbook.nist.gov/cgi/cbook.cgi?ID=C67641&Mask=2 (NIST, liquid acetone formation enthalpy)",
            "https://webbook.nist.gov/cgi/cbook.cgi?ID=C124389&Mask=1 (NIST, gaseous carbon dioxide)",
            "https://webbook.nist.gov/cgi/cbook.cgi?ID=C7732185&Mask=3 (NIST, liquid water and vapour)",
            "https://archive.epa.gov/epawaste/hazard/web/pdf/incin-permits.pdf "
            "(US EPA incinerator permit guidance, destruction and removal benchmark only)",
            "UVEK 2025, hazardous waste plant and process-specific operation, CO from the Swiss solvent "
            "mixture and antifreeze disposal models, same light fuel oil supplier.",
        ],
    }


def reviewed_qaps_solvent():
    """Treat the unaccounted casting solvent per nominal cubic metre in CLIC 1374."""
    # The published purchases less polymer product and the two separate air
    # releases leave exactly the DMF purchase. The volume is a service unit.
    mass = 8.2329 / 0.0082
    dmf = mass / 73.094
    # C3H7NO + 4.25 O2 -> 3 CO2 + 3.5 H2O + 0.5 N2. Normal dry exhaust
    # at 11% O2. Use 2025 Dormagen stack means and assign all organic C to DMF.
    exhaust = dmf * 22.414 * (3.5 + 4.25 * 79 / 21) / (1 - 11 / 21)
    slip = exhaust * 0.29e-6 / (3 * 12.011)
    co = exhaust * 4.16e-6
    nox = exhaust * 96.72e-6
    # DE17R in the European survey. Keep UVEK's ammonia slip and its
    # solvent-disposal N2O proxy. Add only the increment over plant operation.
    ammonia = mass * 0.0034
    n2o = mass * 3.6886e-5
    reacted = (ammonia - mass * 1e-5) / 17.031
    nitrogen = dmf - slip + reacted - nox / 46.005 - 2 * n2o / 44.013
    return {
        "name": "Treatment, spent dimethylformamide from membrane casting, thermal oxidation, at plant",
        "reference product": "spent dimethylformamide treatment",
        "location": "RER",
        "unit": "cubic meter",
        "inputs": [
            material("Process-specific burdens, hazardous waste incineration plant", mass, "CH"),
            material("Hazardous waste incineration plant", mass / (20_000_000 * 40), "CH", "unit"),
            material("Ammonia, liquid, at regional storehouse", ammonia - mass * 0.000369, "CH"),
            release("N,N-Dimethylformamide", slip * 73.094, ("air",)),
            release("Carbon monoxide, fossil", co),
            release("Carbon dioxide, fossil", (3 * (dmf - slip) - co / 28.01) * 44.009),
            release("Nitrogen oxides", nox - mass * 0.000181),
            release("Dinitrogen monoxide", n2o),
            release("Nitrogen", nitrogen * 14.007),
            release("Water", (3.5 * (dmf - slip) + 1.5 * reacted) * 18.015 / 1000, ("air",), "cubic meter"),
        ],
        "rationale": (
            "Only CLIC 1374, chloride-form polymer. The polymer feed plus retained amine accounts for the product. "
            "The separate air releases account for the ethanol and excess amine. This leaves 8.2329 kg of "
            "dimethylformamide (DMF) for one nominal 8.2 L treatment demand. No process water or recovery "
            "utilities appear in this step. A comparable membrane experiment dries the film before the alkaline "
            "bath. Model the solvent as collected for thermal treatment at a European hazardous waste plant. "
            "Keep both air releases, the original drying electricity and the separate alkaline bath. No transport, "
            "solvent or energy credit. Medium confidence. Solvent capture, actual contractor and trace emissions "
            "are uncertain. The reported volume is an accounting unit, not a measured concentration."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC 1374, exchanges 0–9, separate alkaline bath in 1373)",
            "https://github.com/polca/premise/blob/21dc818a46f9cfecdf25b2cfd8797808b7e85a2f/premise/data/"
            "additional_inventories/lci-batteries-organic-and-hybrid-redox-flow.xlsx "
            "(Zhang inventory, rows 836–845, compare solvent recirculation in rows 864 and 868–870)",
            "https://zenodo.org/records/18549935/files/d4eb00027g3.pdf#page=10 (Zhang et al., Section S2.1, membranes)",
            "https://doi.org/10.1016/j.apenergy.2023.122247 (Schropp et al., Fig. 3, membrane steps)",
            "https://doi.org/10.1039/C4TA02942A (independent polysulfone experiment, pp. 16490–16491, film drying)",
            "https://epawebapp.epa.ie/licences/lic_eDMS/090151b28011fdbb.pdf#page=50 "
            "(industrial dryers, solvent condensation and treatment of exhaust)",
            "https://www2.mst.dk/Udgiv/publications/2014/11/978-87-93283-20-6.pdf#page=25 "
            "(Danish Environmental Protection Agency, DMF waste treatment, Section 4.2)",
            "https://www.currenta.de/wp-content/uploads/2025/01/ZZET012000048012_EFB-Zertifikat.pdf#page=70 "
            "(Dormagen hazardous waste plant, 07 01 04* organic solvents, pp. 68–70, 79, 87 and 91)",
            "https://www.chempark.de/wp-content/uploads/sites/3/2026/02/Emi-Werte_RVAD_2025.pdf "
            "(Dormagen 2025, Table 1, total organic carbon, NOx and CO, mixed waste)",
            "https://www.mpo.gov.cz/assets/cz/prumysl/ippc-integrovana-prevence-a-omezovani-znecisteni/"
            "referencni-dokumenty-bref/2021/5/Waste-Incineration-_2019_.pdf#page=638 "
            "(EU waste incineration reference document, DE17R, Fig. 8.47, ammonia dose, and Section 5.1, dry gas)",
            "https://webbook.nist.gov/cgi/cbook.cgi?ID=C68122&Mask=2 (NIST, DMF formula and combustion enthalpy)",
            "UVEK 2025, Swiss hazardous waste plant and operation, ammonia supply and nitrous oxide from "
            "disposal of the solvent mixture. Deduct ammonia feed and NOx already in plant operation.",
        ],
    }
