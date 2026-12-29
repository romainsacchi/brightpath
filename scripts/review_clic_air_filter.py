"""Granular carbon reactivation for recovered product and for the Francini filter service."""

if __package__:
    from scripts.clic_chemical_utilities import material, release
else:
    from clic_chemical_utilities import material, release

FILTER = "clic-industrial-air-filter-carbon-reactivation"
CAPTURE = "clic-spent-carbon-adsorbed-ammonia-and-water"
WATER = "clic-spent-carbon-adsorbed-water-evaporation"
RULE = "bp-d45f6d5a9aebbea2"
POOL = "clic-delivered-granular-carbon-blend"
RECOVERED = "clic-reactivated-granular-carbon-at-plant"
VIRGIN = "clic-virgin-granular-hard-coal-activated-carbon-plant"
_FRANCINI = "https://zenodo.org/records/17348137/files/LCI_data_NMs_recovery.xlsx"
_SICAV = "https://sicavsrl.com/img/DA_2021.pdf#page=19"
_GAS = (186525 + 217204 + 278626 + 445748) * 36 / (1896.57 + 2445.12 + 3271.20 + 3915.63) / 1000
_INDUSTRIAL = 3590.93 + 3874.28 + 3232.35
_BOTH = _INDUSTRIAL + 6524.68 + 7209.50 + 8072.26
_FINES = 0.0015
_DUST = (0.095 + 0.036 + 0.200) / _INDUSTRIAL + (0.135 + 0.007 + 0.007) / _BOTH
_POWER = (640.74 + 667.90 + 687.89) / _BOTH


def reactivation_inputs(*, oxidation=0.03, gas=_GAS, power=_POWER, steam=0):
    """Return plant and residue services per kg of spent filter medium."""
    # SICAV, 2022–24, Tables 6 and 7. The two furnaces share site services.
    # Furnace A handles industrial feed. Only the earlier declaration
    # separates its purchased gas from that for drinking-water carbon.
    industrial, both = _INDUSTRIAL, _BOTH
    water = (888 + 632 + 1546) / both
    diesel = (0.87 + 1.16 + 0.91) * 43 / both
    # Wet sludge goes to landfill cover. Approximate its entrained
    # fines from the sieving trial. Count only the remainder as water.
    sludge = (87.07 + 81.23 + 61.56) / both
    # Illustrative external evaporation and dry deposit for the spent
    # scrubber liquor. Use historical site caustic as a salt equivalent.
    purge = (35.68 + 46.40 + 70.10) / both
    caustic = 0.193 * 0.30 / 1000
    salt = caustic * 58.44 / 39.997
    vapour = water + caustic * 0.70 / 0.30 - (sludge - _FINES) + steam
    # Account for the stack once. The fuel supplier ends at delivery.
    # Use plant-average volatile organics as NMVOC, dust as fine PM.
    co = (1.177 + 0.169 + 0.514) / industrial
    # Bound the fraction of media converted to gases separately from
    # carry-over of solid carbon. Do not interpret wet yield as burn-off.
    co2 = gas * 0.0561 + (oxidation / 12.011 - co / 28.01) * 44.009
    inputs = [
        material("Natural gas, high pressure, at consumer", gas, "IT", "megajoule"),
        material("Industrial furnace, 1MW, natural gas", gas * 2.777e-9, unit="unit"),
        material("Electricity, medium voltage, at grid", power, "IT", "kilowatt hour"),
        material("Diesel, burned in building machine, average", diesel, "CH", "megajoule"),
        material("Tap water, water balance according to MoeK 2013, at user", water, "IT"),
        material("Sodium hydroxide, 50% in H2O, production mix, at plant", caustic),
        material("Process-specific burdens, sanitary landfill", sludge, "CH"),
        material("Sanitary landfill facility", sludge * 5.56e-10, "CH", "unit"),
        material("Heat, natural gas, at industrial furnace 1MW", (purge - salt) * 3.27, "CH", "megajoule"),
        material("Disposal, hazardous waste, 0% water, to underground deposit", salt, "DE"),
        material("Transport, freight, lorry, fleet average", (sludge + purge + salt) * 0.05, unit="ton kilometer"),
        release("Water", vapour / 1000, ("air",), "cubic meter"),
        release("Carbon dioxide, fossil", co2),
        release("Methane, fossil", gas * 1e-6),
        release("Dinitrogen monoxide", gas * 1e-7),
        release("Carbon monoxide, fossil", co),
        release("Sulfur dioxide", (0.260 + 0.648 + 0.043) / industrial),
        release("Nitrogen oxides", (1.515 + 1.885 + 1.628) / industrial),
        release("Particulate Matter, < 2.5 um", _DUST),
        release("NMVOC, non-methane volatile organic compounds", (0.039 + 0.039 + 0.091) / industrial),
    ]
    if steam:
        inputs.append(material("Steam, for chemical processes, at plant", steam))
    return inputs


def captured_inputs(*, no_fraction=0.53):
    """Partition the captured mass using the two uncaptured vapours, both at 99% removal."""
    ammonia = 26 / 87 / 17.031
    return [
        {"recipe": WATER, "amount": 61 / 87},
        release("Nitrogen oxides", ammonia * no_fraction * 46.0055),
        release("Nitrogen", ammonia * (1 - no_fraction) * 14.007),
        release("Water", ammonia * 1.5 * 18.015 / 1000, ("air",), "cubic meter"),
    ]


def reviewed_pooled_carbon_recipes():
    """Supply the granular product bought by CLIC 4602, with no assumption about its use."""
    cycles = (
        "https://www.aspire2050.eu/sites/default/files/users/user735/Deliverables/WP6/"
        "D6%201_Virgin%20activated%20carbon%20%20Thermal%20regeneration_v4_FINAL.pdf#page=16 "
        "(PORTABLECRAC D6.1, Figure 3 and Table 3, physical mass and delivery schedule)"
    )
    # Muñoz, Tables 6.29–30. Count the carbon in fines and flue dust once,
    # before applying the study's combustion proxy to the remaining loss.
    loss = 0.10
    inputs = reactivation_inputs(oxidation=loss - _FINES - _DUST, gas=10.5, power=0.03, steam=0.6)
    kiln = dict(reviewed_air_filter_recipes())[FILTER]
    yield RECOVERED, {
        "name": "Reactivated granular hard-coal carbon, at plant",
        "reference product": "activated carbon, granular",
        "location": "IT",
        "unit": "kilogram",
        "inputs": [{**e, "amount": e["amount"] / (1 - loss)} for e in inputs],
        "rationale": (
            "One kg of dry recovered granules. Spent medium enters without its earlier production burden. "
            "Use the Hutchins dry-feed utilities and the 90% yield in Muñoz. Assign the kiln entirely to the "
            "product. Assume purchased steam evaporates. Approximate scrubber, residue and stack flows with "
            "SICAV per incoming kg. Treat all dry loss except fines and dust as fossil carbon oxidised in "
            "the furnace. This is a conservative estimate. Actual moisture, attrition, adsorbates and ash "
            "content are unknown. Exclude contaminant-specific loads, replacement granules and delivery."
        ),
        "evidence": [
            "https://www.psa.es/en/unidades/tsa/projects/cadox/documents/THESIS.pdf#page=198 "
            "(Muñoz, Tables 6.29 and 6.30, Hutchins utilities and combustion of lost carbon)",
            cycles,
            *kiln["evidence"][2:],
        ],
    }

    # One initial fill and three replenished charges. Only recovered mass
    # returns from the kiln. Fresh make-up travels with the virgin fraction.
    feed = 135 / (4 * 45)
    recovered = feed * (1 - loss)
    virgin = 1 - recovered
    road = (virgin * 1902 + (feed + recovered) * 1555) / 1000
    sea = virgin * 11_999 * 1.852 / 1000
    yield POOL, {
        "name": "Granular hard-coal activated carbon, virgin and reactivated, delivered",
        "reference product": "activated carbon, granular",
        "location": "GLO",
        "unit": "kilogram",
        "inputs": [
            {"recipe": VIRGIN, "amount": virgin},
            {"recipe": RECOVERED, "amount": recovered},
            material(
                "Transport, freight, lorry, diesel, 40t gross weight, 2006, EURO-IV, long haul",
                road,
                unit="ton kilometer",
            ),
            material("Transport, transoceanic container ship", sea, "OCE", "ton kilometer"),
        ],
        "rationale": (
            "Only CLIC 4602. Preserve the positive purchase of granular carbon and the separate anode. "
            "Model pooled supply with 32.5% virgin and 67.5% reactivated hard-coal granules. Use European "
            "production proxies and a published trade scenario for import and regional reactivation. "
            "Use dry mass for the kiln trip in both directions. Exclude use, spent-carbon treatment after "
            "use and any displacement credit. The Indian inventory reports 87.4 kg per tonne of steel. "
            "The application, mass, trade route and actual blend are unconfirmed. Verify the source "
            "before interpreting steel results. Do not infer a fuel, an electrode or a filtration step."
        ),
        "evidence": [
            "https://zenodo.org/records/15075067/files/Fe_LCIs_BW_Final_v1.xlsx "
            "(PR7_CrudeSteel_IN, rows 12–15 and 34–36)",
            "https://norit.com/reactivation (pooled product and virgin make-up)",
            cycles,
            "https://www.epa.gov/system/files/documents/2026-06/activated-carbon-supply-chain-profile.pdf "
            "(EPA, regenerated material in replacement orders after the first delivery)",
            "Local ecoinvent 3.10 and 3.12 cut-off checks, positive virgin and reactivated granular products "
            "and freight. Only the public four-charge scenario determines the blend and distances.",
        ],
    }


def reviewed_air_filter_recipes():
    """Yield the medium treatment and incremental adsorbate load as separate services."""
    yield FILTER, {
        "name": "Reactivation, spent hard coal carbon from industrial air filters, at plant",
        "reference product": "spent air filter carbon reactivation",
        "location": "IT",
        "unit": "kilogram",
        "inputs": reactivation_inputs(),
        "rationale": (
            "Only CLIC 3997. Table A8 charges for reactivating the same mass of spent carbon as the lifetime "
            "purchase of granular carbon. Use an Italian industrial kiln with afterburning and wet scrubbing. "
            "Keep fresh carbon, housing and inbound materials transport in the foreground. Assign the treatment "
            "to the spent medium with no new carbon, product credit or collection trip. Model 3% dry fossil "
            "carbon oxidation at the midpoint of the 1–5% furnace range. Use measured industrial-line stack "
            "totals and gas per incoming kg, allocating shared services and residues by feed mass. Model wet "
            "fines as landfill cover and evaporate spent scrubber liquor before dry disposal. Medium confidence. "
            "The contractor, dry loss, particle sizes, salt load and external treatment are scenarios."
        ),
        "evidence": [
            _FRANCINI + " (Table A8, LCI_equipment rows 89–94)",
            "https://zenodo.org/records/24278693 (CLIC 3997, publication 6198, exchanges 1 and 6)",
            _SICAV + " (SICAV 2025, pp. 19–20, 26–31, 34, 39–42. Tables 6–7, 10, 20, 24, 26 and 31)",
            "https://www.sicavsrl.com/img/DA_Sicav_new.pdf#page=39 "
            "(SICAV 2019, Table 7 and Figure 26, furnace A only, 2015–18. Landfill cover on p. 42)",
            "https://synectics.net/public/library/StreamResource.axd?DSN=pub&ID=387&Mode=FileImage_Inline#page=43 "
            "(USACE DG 1110-1-2, furnace losses excluding transport and handling)",
            "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=9101SCGK.TXT (US EPA, run 65, sieved fines)",
            "https://www.politesi.polimi.it/handle/10589/16004 "
            "(Nessi, Table 4.29, only the caustic purchase intensity from the operator declaration)",
            "https://www.ipcc-nggip.iges.or.jp/public/2006gl/pdf/2_Volume2/V2_2_Ch2_Stationary_Combustion.pdf#page=18 "
            "(IPCC 2006, Table 2.3, industrial natural gas)",
            "https://www.ipcc-nggip.iges.or.jp/public/2006gl/pdf/2_Volume2/V2_1_Ch1_Introduction.pdf "
            "(IPCC 2006, Table 1.2, diesel net calorific value)",
            "https://emis.vito.be/sites/emis.vito.be/files/pages/migrated/BREF_waste_treatment.pdf "
            "(external scrubber water evaporation as a treatment option)",
            "https://doi.org/10.3390/en12101927 (heat per kg of evaporated water, drying analogue)",
            "https://www.ks-cz.com/en-data/documents/waste-management-underground-waste-disposal_en.pdf "
            "(K+S, dry filtration and evaporation residues, subject to acceptance)",
            "https://doi.org/10.1007/s11367-016-1228-0 (Hong et al., Figure 1b, 50 km residue haul scenario)",
            "UVEK 2025, Italian gas at 36 MJ/Nm³, furnace construction per MJ, landfill per wet kg.",
        ],
    }
    yield CAPTURE, {
        "name": "Treatment, water and ammonia retained by an air filter, during carbon reactivation",
        "reference product": "captured water and ammonia treatment",
        "location": "IT",
        "unit": "kilogram",
        "inputs": captured_inputs(),
        "rationale": (
            "Only CLIC 4010. The 8.6 mg is the captured load on the filter already bought from Table A8. "
            "Keep the two fugitive emissions. Their mass ratio gives the split of the retained water and "
            "ammonia because the same capture efficiency applies to both. Add water evaporation and the "
            "incremental products of ammonia oxidation in the afterburner. Approximate dilute ammonia "
            "conversion to NO at 53% of nitrogen, report NOx as NO2 and the balance as N2. No second "
            "filter, kiln operation or energy recovery. Medium confidence. This uses a dilute methane flame "
            "as an analogue. Actual nitrogen partition and residual ammonia were not measured."
        ),
        "evidence": [
            _FRANCINI + " (Table A21, LCI_leaching_recovery rows 83 and 90–92, and Table A8)",
            "https://zenodo.org/records/24278693 (CLIC 4010, publication 6211, exchanges 14 and 21–23)",
            _SICAV + " (SICAV 2025, pp. 19–20, furnace A thermal afterburner and two wet stages)",
            "https://ccse.lbl.gov/Publications/bell/Ammonia/LBNL-49347.pdf#page=8 "
            "(Sullivan et al., section 4 and Figure 3, about 78 minus 25 ppm NO at 100 ppm added NH3)",
            "BrightPath water evaporation helper, same retained-water basis as other Francini leaching steps.",
        ],
    }
