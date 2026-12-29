"""Treatment of the combined R-132b process residual in CLIC 1330."""

if __package__:
    from scripts.clic_chemical_utilities import material, release
else:
    from clic_chemical_utilities import material, release

R132B_WASTE = "clic-r132b-acid-and-organic-residue"
RULE = "bp-abc1d07ff55a5bbe"
BATCH_VOLUME = 0.0013
_TCE, _HF, _HCL, _WATER = 131.38, 20.006, 36.458, 18.015
# C2HCl3 + 2 HF -> C2H2Cl2F2 + HCl. Use consistent kg/kmol throughout.
_PRODUCT = _TCE + 2 * _HF - _HCL


def residue_loads():
    """Return the residual kg per published batch before recovery or treatment."""
    # Zhang et al., inventory_chemical!AC37:AC44. This is a difference
    # of masses. The rounded exchange is only a key to this batch.
    moles = 2.17 / _PRODUCT
    return {
        "trichloroethylene": 2.17 - _TCE * moles,
        "hydrogen_fluoride": 1.085 - 2 * _HF * moles,
        "hydrogen_chloride": _HCL * moles,
        "water": 0.217,
    }


def treatment_inputs(*, acid_fraction=1.0, organic_fraction=1.0, acid_strength=0.035, cake_water=0.5):
    """Model the residual sent to treatment, normalized per archived cubic metre."""
    if not (
        0 < acid_fraction <= 1
        and 0 < organic_fraction <= 1
        and 0.03 <= acid_strength <= 0.04
        and 0.46 <= cake_water <= 0.65
    ):
        raise ValueError("Invalid residual fractions, scrubber acid strength or filter cake moisture.")
    loads = residue_loads()
    organic = loads["trichloroethylene"] * organic_fraction
    hf = loads["hydrogen_fluoride"] * acid_fraction
    hcl = loads["hydrogen_chloride"] * acid_fraction
    # Only the separated chlorinated organic cut enters the oxidiser.
    # Gujarat Fluorochemicals, second monitoring report, Appendix 1.
    # Use its utilities and final caustic scrubber per kg of gross feed.
    # This is an operating proxy, not the composition of the waste gas.
    scale = organic / 78_270
    gas = 11_181 * scale
    steam = 23_535 * scale
    soda = 25_840 * 0.47 * scale
    power = 163_172 * scale
    # Bound stack slip with the US EPA kiln trials. Estimate dry stack
    # volume for 4.75% residual oxygen with methane as auxiliary fuel.
    # C2HCl3 + H2O + 1.5 O2 -> 2 CO2 + 3 HCl. Fuel CO2 is in UVEK.
    slip = organic * 1e-5
    burnt = (organic - slip) / _TCE
    methane = gas / 16.043
    oxygen = 1.5 * burnt + 2 * methane
    flue = 22.414 * (2 * burnt + methane + oxygen * 79 / 21) / (1 - 0.0475 / 0.21)
    emitted_hcl = flue * 7.87e-6  # monitored maximum in mg/Nm3
    # Neutralise the original acids and the oxidiser wash, after polishing.
    # Precipitate fluoride. Keep calcium and sodium chloride in solution.
    chloride = hcl / _HCL + 3 * burnt - emitted_hcl / _HCL
    fluoride = hf / _HF
    caustic = soda / 39.997
    if chloride < caustic:
        raise ValueError("The caustic demand exceeds the available chloride.")
    lime = (fluoride + chloride - caustic) * 74.092 / 2
    cake = fluoride * 78.074 / 2
    salt = (chloride - caustic) * 110.978 / 2 + caustic * 58.440
    reaction_water = (chloride + fluoride) * _WATER
    # Internal distillate supplies the dilution loop. Account once for the
    # original reaction water charge, the 50% caustic carrier and the net
    # water from treatment. Process steam supplies H for the organic cut.
    dilute = hf + (chloride - caustic) * _HCL
    circulating = dilute * (1 / acid_strength - 1)
    moisture = cake * cake_water / (1 - cake_water)
    liquid = circulating + reaction_water + soda - moisture
    # Concentrate the filtrate to about 200 g/L before crystallising the
    # salt. Use a water-density volume proxy for both energy coefficients.
    feed = (liquid + salt) / 1000
    concentrate = salt / 200
    if not (0 < concentrate < feed and steam > burnt * _WATER):
        raise ValueError("Invalid filtrate concentration or steam allowance.")
    power += 22.5 * feed + 60 * concentrate
    heat = 3.27 * moisture + 2.75 * steam
    net_water = loads["water"] + soda + reaction_water - moisture
    # CH operating service already includes 0.2 MJ auxiliary gas per kg.
    # Scale plant capital at the native design throughput and life.
    dry = cake + salt
    rows = [
        material("Process-specific burdens, hazardous waste incineration plant", organic, "CH"),
        material("Hazardous waste incineration plant", organic / (20_000_000 * 40), "CH", "unit"),
        material("Natural gas, burned in industrial furnace 1MW", gas * 48 - 0.2 * organic, "CH", "megajoule"),
        material("Heat, natural gas, at industrial furnace 1MW", heat, "CH", "megajoule"),
        material("Electricity, medium voltage, at grid", power, unit="kilowatt hour"),
        material("Lime, hydrated, loose, at plant", lime, "CH"),
        material("Sodium hydroxide, 50% in H2O, membrane cell, at plant", soda),
        material("Disposal, hazardous waste, 0% water, to underground deposit", dry, "DE"),
        material("Transport, freight, lorry, fleet average", dry * 0.05, unit="ton kilometer"),
        release("Water", (moisture + steam - burnt * _WATER) / 1000, ("air",), "cubic meter"),
        material("Water, deionised, water balance according to MoeK 2013, at plant", steam + max(0.0, -net_water)),
        release("Trichloroethylene", slip),
        release("Carbon dioxide, fossil", 2 * burnt * 44.009),
        release("Hydrochloric acid", emitted_hcl),
    ]
    if net_water > 0:
        rows.append(release("Water", net_water / 1000, ("water", "surface water"), "cubic meter"))
    return [{**x, "amount": x["amount"] / BATCH_VOLUME} for x in rows]


def reviewed_r132b_waste():
    """Supply the treatment of the difference in the published balance, without credits."""
    return {
        "name": "Treatment, R-132b process residue, acid neutralisation and organic oxidation",
        "reference product": "R-132b process residue treatment",
        "location": "RER",
        "unit": "cubic meter",
        "inputs": treatment_inputs(),
        "rationale": (
            "Only CLIC 1330. Zhang's 1.302 kg residual is total feed plus water less product. The 0.0013 m3 "
            "is a rounded representation of that batch, not the volume reaching a sewer. Retain the archived "
            "amounts. Use a single-reaction balance with no unreported recovery or credits. Separate the acid "
            "wash from chlorinated residue. Neutralise the acids, oxidise the organic residue, scrub the gas, "
            "filter and dry precipitated fluoride and crystallise the remaining salts. Recycle condensate "
            "and return surplus water without a reuse credit. Use the German dry deposit and a 50 km local "
            "haul. Medium confidence in this treatment scenario. The actual recovery, side products, water "
            "loop, plant utilities, trace releases and residue destination are unreported. The gas treatment "
            "proxy comes from another halocarbon line. No claim of a measured effluent or site-specific fate."
        ),
        "evidence": [
            "https://zenodo.org/records/24278693 (CLIC 1330, publication 4449, exchange 4)",
            "https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx "
            "(Zhang et al., inventory_chemical, AC37 to AC44, waste calculation)",
            "https://patents.google.com/patent/US2399024A/en (R-132b, separate scrubbing and washing)",
            "https://patents.google.com/patent/CN103508841A/en (purification and alternative by-products)",
            "https://www.changshu.gov.cn/zgcs/UploadFile/ddd64d9a-f02c-4988-92bb-a7bd9c12e6d1/20180905105928585.pdf#page=10 "
            "(Daikin fluorochemical plant, neutralisation of separate acid and gas wash streams)",
            "https://webapps.sgs.com/quality-network/full/GHG%20Emission%20Reduction%20By%20Thermal%20Oxidation%20Of%20HFC%2023.pdf#page=22 "
            "(GFL design, 3–4% acid, lime, filtration, drying and stack oxygen, pp. 22–25)",
            "https://cdm.unfccc.int/UserManagement/FileStorage/QS6TUTMCQT4D68HAMKUX41I4OYNK28 "
            "(GFL, 3 March to 30 April 2006, section 3.3 and Appendix 1, utilities, caustic and HCl only)",
            "https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=300059HL.TXT (US EPA, TCE trial destruction and removal)",
            "https://www.ipcc-nggip.iges.or.jp/public/2006gl/pdf/2_Volume2/V2_1_Ch1_Introduction.pdf "
            "(IPCC natural gas net calorific value)",
            "https://hb.jdz.gov.cn/zwzx/hbzl/hbcs/t1021317.shtml (fluorochemical filter cake moisture range)",
            "https://doi.org/10.3390/en12101927 (sludge dryer heat per kg of water evaporated)",
            "https://doi.org/10.1021/acs.est.6b01000 (Tong and Elimelech, brine concentration and crystallisation)",
            "https://www.usbr.gov/research/publications/download_product.cfm?id=2893#page=163 "
            "(US Bureau of Reclamation, crystalliser power)",
            "https://www.ks-cz.com/en-data/documents/waste-management-underground-waste-disposal_en.pdf "
            "(K+S, screened dry filtration and evaporation residues)",
            "https://doi.org/10.1007/s11367-016-1228-0 (Hong et al., Figure 1b, haul distance scenario)",
            "UVEK 2025, process-specific thermal operation, separate incinerator infrastructure and dry deposit.",
        ],
    }
