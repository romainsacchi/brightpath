"""Reproduce the two-material GENESIS purchases for three CLIC turboprops.

The unit is one kg of gross stock delivered to the engine works. These
engineering scenarios do not represent a named supplier's measured LCI.
All inputs are native UVEK products, reviewed helpers or elementary flows.
"""

from math import isclose

if __package__:
    from scripts.clic_chemical_utilities import (
        DRY_CHEMICAL_BASIS,
        PLANT_EVIDENCE,
        UTILITY_EVIDENCE,
        material,
        plant_units,
        release,
        utilities,
    )
    from scripts.review_clic_air_filter import VIRGIN
    from scripts.review_clic_methylchlorosilanes import reviewed_trimethylchlorosilane, silane_inputs
else:
    from clic_chemical_utilities import (
        DRY_CHEMICAL_BASIS,
        PLANT_EVIDENCE,
        UTILITY_EVIDENCE,
        material,
        plant_units,
        release,
        utilities,
    )
    from review_clic_air_filter import VIRGIN
    from review_clic_methylchlorosilanes import reviewed_trimethylchlorosilane, silane_inputs

DICHLOROSILANE = "clic-dimethyldichlorosilane-for-polysilane"
POLYSILANE = "clic-dry-polydimethylsilane"
FIBRE = "clic-continuous-silicon-carbide-fibre"
CERAMIC = "clic-prepreg-silicon-infiltrated-sic-composite"
ALLOY = "clic-stir-cast-sic-aluminium-composite"
STOCK = "clic-genesis-turboprop-composite-stock"

_WATER = "Tap water, water balance according to MoeK 2013, at user"
_POWER = "Electricity, medium voltage, at grid"
_ROAD = "Transport, freight, lorry, 16t-32t gross weight, fleet average"
_WASTE = "Disposal, hazardous waste, 25% water, to hazardous waste incineration"
_DRY = "Disposal, hazardous waste, 0% water, to underground deposit"
_SOLVENT = "Disposal, solvents mixture, 16.5% water, to hazardous waste incineration"
_VOC = "NMVOC, non-methane volatile organic compounds"
_C = 12.011
_SI = 28.085
_UNIT = _SI + 2 * _C + 6 * 1.008
_PCS = 1.5
_FIBRE_DENSITY = 2.65
_BN_DENSITY = 2.08
_GENESIS = (
    "https://doi.org/10.5281/zenodo.8155003 (GENESIS powerplant engineering, Manufacturing, "
    "A1.1 material fractions, buy-to-fly, engine utilities and diagrams at references 20 and 22)",
    "https://doi.org/10.5281/zenodo.8250228 (GENESIS assembled workbooks, Powerplant and 1. processes "
    "rows 71–72 and PP1. processes rows 78–79, two engines per aircraft)",
)
_DAISHAN = (
    "https://www.daishan.gov.cn/module/download/downfile.jsp?classid=0&filename=08f704e74fb24562a5e775a62a7f9b95.pdf"
)
_BAOTI = "https://www.xixianxinqu.gov.cn/web_files/xixianxinqu/file/2026/11/18/202611181519022186017.pdf"
_GRADE = "https://www.ngs-advanced-fibers.com/eng/item/ (Hi-Nicalon density, tow mass, C/Si and oxygen)"
_SHIPPING = (
    "https://nhess.copernicus.org/articles/24/2115/2024/ (Vessey et al., Tokyo–Rotterdam sea distance)",
    "https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng (PEF 4.4.3.4, logistics scenarios)",
)


def _recipe(name, product, location, inputs, rationale, evidence):
    return {
        "name": name,
        "reference product": product,
        "location": location,
        "unit": "kilogram",
        "inputs": inputs,
        "rationale": rationale,
        "evidence": list(evidence),
    }


def _silane():
    # The Dongyue burden is shared by mass. This is a separate cut with
    # a different chemical identity from the trimethylchlorosilane.
    return _recipe(
        "Dimethyldichlorosilane for fibre precursor, direct synthesis and rectification, at plant",
        "dimethyldichlorosilane",
        "CN",
        silane_inputs(),
        "Use the same mass allocation over 153,730 tonnes of useful direct-synthesis cuts at Dongyue. "
        "The 95,685 tonne dimethyldichlorosilane cut provides the precursor. Include joint purification, "
        "recycle, off-gas treatment, residue management and utilities. The shares of common equipment, "
        "merchant purity and actual source are uncertain. No other silane substitutes for this cut.",
        reviewed_trimethylchlorosilane()["recipe"]["evidence"],
    )


def _polysilane(recovery=0.95):
    if not 0 < recovery < 1:
        raise ValueError("The polysilane solvent loop needs a positive purge and recovery")
    # Per kg isolated polymer. Treat the yield loss as rejected polymer.
    # Close both chlorines as salt. Sodium above stoichiometry goes to
    # alkaline residue after quench. Do not recover any coproduct value.
    units = 1 / (_UNIT * 0.85)
    feed = units * (_UNIT + 2 * 35.45)
    sodium = feed * 0.36
    excess = sodium / 22.990 - 2 * units
    salt = 2 * units * (22.990 + 35.45) + excess * 39.997
    wash = 12 * feed
    water = wash - excess * 18.015
    xylene = 5 * 0.86
    recovered = recovery * (xylene + feed)
    purge = (1 - recovery) * (xylene + feed)
    if excess <= 0 or not isclose(feed + sodium + wash, 1 / 0.85 + salt + water + excess * 1.008):
        raise ValueError("Inconsistent polysilane and wash balance")
    # Geisler Table 2, one midpoint reaction plus regenerated solvent.
    return _recipe(
        "Polydimethylsilane for polycarbosilane, dry powder, at plant",
        "polydimethylsilane",
        "CN",
        [
            {"recipe": DICHLOROSILANE, "amount": feed},
            {"recipe": "clic-technical-grade-sodium-downs", "amount": sodium},
            material("Xylene, at plant", (1 - recovery) * xylene),
            material("Methanol, at plant", (1 - recovery) * feed, "GLO"),
            material("Water, deionised, water balance according to MoeK 2013, at plant", wash, "CN"),
            material(_DRY, salt, "DE"),
            material(_SOLVENT, purge, "CH"),
            material(_WASTE, 1 / 0.85 - 1, "CH"),
            *utilities(
                annual=200,
                power=(2.85 + 0.2 * recovered) / 3.6 + 0.046 * (water + salt),
                heat=2.75 * (4.45 + 1.5 * recovered),
                cooling=400 + 80 * recovered,
                fresh=0,
                wastewater=water,
                nitrogen=0.23 + 0.01 * recovered,
            ),
            release("Hydrogen", excess * 1.008),
        ],
        "Use the BARC isolated yield and xylene circulation. Use the independent sodium, methanol and "
        "four-wash ratios for workup. Assume 95% solvent recovery, 0.86 kg/L xylene, specialty chemical "
        "utilities, vapour recompression at 46 kWh per tonne of brine feed, dry salt containment and "
        "incineration of purges and rejected polymer. Allow a 200 t/year small chemical line. The feed "
        "purity, extent of recovery, residue speciation and scale are proxies.",
        [
            "https://www.barc.gov.in/barc_nl/2022/20220910.pdf#page=68 (BARC, polydimethylsilane yield and solvent)",
            "https://patents.google.com/patent/CN121362330A/zh (example 3, charges and washes)",
            "https://www.mee.gov.cn/xxgk2018/xxgk06/202603/W020260324681862567284.pdf#page=11 "
            "(MEE, industrial brine concentration)",
            "https://www.xny365.com/huanbao/article-21190.html (power per tonne of concentrate feed)",
            *UTILITY_EVIDENCE,
        ],
    )


def fibre_balance():
    """Trace carbon and silicon per kg of bare yarn across resin manufacture and firing."""
    # kg/kg spun precursor. Volatile and rejected carbosilanes carry
    # feed-average composition. Methane and hydrogen are separate.
    polymer = 1 / 0.67
    volatile, methane, hydrogen = 0.331, 0.060, 0.014
    rejects = polymer - 1 - volatile - methane - hydrogen
    fraction = polymer - rejects - volatile
    resin_c = fraction * 2 * _C / _UNIT - methane * _C / 16.043
    resin_si = fraction * _SI / _UNIT
    # Allocate the combined cooling and carbon-bed capture by mass.
    # Treat the undisclosed balance of the captured organics as xylene.
    captured = 1.283
    xylene = captured / 0.8 - volatile
    # Baoti kg per 2,000 kg saleable fibre. Use absolute waste masses.
    early = (60 + 15) / 2_000
    broken, dust, collected = 151.7 / 2_000, 27.76 / 2_000, 21.1 / 2_000
    fired = 1 + broken + dust
    fibre_si = 0.99 * _SI / (_SI + 1.39 * _C)
    fibre_c = 0.99 - fibre_si
    vapour = 15.6 / 2_000
    carbon = (_PCS - early) * resin_c - fired * fibre_c - vapour * 2 * _C / _UNIT
    silicon = (_PCS - early) * resin_si - fired * fibre_si - vapour * _SI / _UNIT
    if not (carbon > 0 and silicon > 0 and rejects >= 0.068 and xylene >= 0.908):
        raise ValueError("Check precursor losses and fired composition")
    return {
        "polysilane": _PCS * polymer,
        "precursor_residue": _PCS * rejects,
        "xylenes": _PCS * xylene,
        "methane": _PCS * methane,
        "hydrogen": _PCS * hydrogen,
        "adsorbed": _PCS * captured,
        "resin_voc": _PCS * (xylene + volatile - captured),
        "early": early,
        "solid_fibre": broken + collected,
        "dust": dust - collected,
        "retention": fired / (_PCS - early),
        "carbon": carbon,
        "silicon": silicon,
        "firing_voc": vapour,
    }


# All-electric equivalent at the published nameplate. Resin synthesis,
# spinning, curing, firing and support plant share this estimate.
SITE_POWER = (4_102 / 10 / 0.510 + 4_016 / 10 / 0.469) / 2


def _fibre():
    b = fibre_balance()
    cooling = _PCS * 910
    sewer = _PCS * 100 + 825
    evaporation = cooling + 2_046 - sewer
    # Four changes per year for the solid-precursor bed. The fibre
    # cleaning and spinning bed is separate, as is its captured load.
    beds = _PCS * 4 * 2.2 + 198 / 2_000
    cleaning = 376 / 2_000
    solvent = cleaning + 24 / 2_000
    ethanol = 40 / 2_000
    trapped = 39.6 / 2_000
    vapour = b["firing_voc"] + (solvent - cleaning) + ethanol - trapped
    # Remaining silicon in the combusted gas goes to collected oxide
    # after allowing for the reported prefiring particulate outlet.
    silica = b["silicon"] * 60.083 / _SI - 0.37 / 2_000
    hazardous = beds + b["adsorbed"] + trapped + b["precursor_residue"] + b["early"] + 50 / 2_000
    return _recipe(
        "Continuous silicon carbide fibre, solid precursor and electron curing, at plant",
        "continuous silicon carbide fibre",
        "JP",
        [
            {"recipe": POLYSILANE, "amount": b["polysilane"]},
            {"recipe": VIRGIN, "amount": beds},
            material("Xylene, at plant", b["xylenes"] + solvent),
            material("Ethanol, 99.7% in H2O, from biomass, at distillation", ethanol),
            material("Lubricating oil, at plant", 450 / 2_000),
            material("Argon, liquid, at plant", _PCS * 2.8),
            material(_POWER, SITE_POWER, "JP", "kilowatt hour"),
            material(_WATER, cooling + 2_046, "JP"),
            material(
                "Treatment, sewage, unpolluted, to wastewater treatment, class 3", sewer / 1_000, "CH", "cubic meter"
            ),
            material("Chemical plant, organics", plant_units(10), unit="unit"),
            material(_SOLVENT, cleaning, "CH"),
            material("Disposal, used mineral oil, 10% water, to hazardous waste incineration", 450 / 2_000, "CH"),
            material(_WASTE, hazardous, "CH"),
            material("Disposal, inert material, 0% water, to sanitary landfill", b["solid_fibre"] + silica, "CH"),
            release("Water", evaporation / 1_000, ("air",), "cubic meter"),
            release("Water", sewer / 1_000, ("water", "surface water"), "cubic meter"),
            release("Hydrogen", b["hydrogen"]),
            release("Methane, fossil", b["methane"]),
            release(_VOC, b["resin_voc"] + vapour),
            release("Carbon dioxide, fossil", b["carbon"] * 44.009 / _C),
            release("Nitrogen oxides", 2.43 / 2_000),
            release("Particulate Matter, < 2.5 um", b["dust"] + 0.37 / 2_000),
        ],
        "Bare Hi-Nicalon analogue. Use a single 10 t/year Japanese site scenario for resin through fired "
        "fibre. Interpret the 2019 and 2020 energy CO2 totals as electricity at regional factors. Capacity, "
        "grade mix and fuel shares are uncertain. This is a scale estimate, without a second curing, steam "
        "or kiln load. Use 67% spin-grade resin yield and infer 1.5 kg precursor from two independent Xi'an "
        "waste ratios. Apply pilot water and abatement designs. Net the steam condensate from make-up. "
        "Assume the unidentified organic load is xylene, methane passes the carbon bed, both beds use new "
        "granules, and the cleaning waste and mixed oil are solvent and lubricant. Close the firing gas as "
        "CO2 and silica after retained fibre, broken ends, dust and organics. Use hazardous incineration "
        "for spent carbon, packaging and polymer residues, hydraulic treatment for cooling blowdown and "
        "contain inert solids. The distillery supplies dry ethanol kilograms for the cleaning loss. "
        "Solvent recovery, vent composition and especially filter turnover are uncertain.",
        [
            "https://patents.google.com/patent/CN113667129B/zh (example 1, 13.4 kg of spinning resin from 20 kg)",
            DRY_CHEMICAL_BASIS,
            _DAISHAN + "#page=99 (Daishan, Tables 4.5-4 to 4.5-15, precursor gases, water and 80% collection)",
            _DAISHAN + "#page=156 (Daishan, S7-3, solid grade, 1.283 t adsorbed and 2.2 t bed changed quarterly)",
            _BAOTI + "#page=55 (Baoti Xi'an, design water, energy and on-site nitrogen)",
            _BAOTI + "#page=67 (section 3.1.4 and Tables 3.1-3 and 3.3-3, waste, cleaning and kiln outlets)",
            _GRADE,
            "https://www.carbon.co.jp/recruit/fresh/special/project02.html (Nippon Carbon, electron curing)",
            "https://www.r-agent.com/company/a0329/ (NGS Toyama, precursor resin, spinning and firing on site)",
            "https://www.ngs-advanced-fibers.com/jpn/news/20140904.pdf (NGS, high-performance annual capacity)",
            "https://www.aviationwire.jp/archives/99880 (Toyama, 10 t/year design)",
            "https://policies.env.go.jp/earth/ghg-santeikohyo/result.html (Japan GHG register, operator 92008824, "
            "worksheets 411, FY2019 row 215 and FY2020 row 211, energy CO2)",
            "https://www.rikuden.co.jp/kankyodata/attach/integratedreport2021p59_60.pdf "
            "(Hokuriku Electric, unadjusted retail factors)",
            *PLANT_EVIDENCE,
        ],
    )


def _film_volume(thickness):
    # Coaxial shell on a nominal 14 micrometre filament.
    return (1 + 2 * thickness / 14) ** 2 - 1


def panel_balance(fibre_volume=0.23, carbon_yield=0.35):
    """Separate the retained phases from powder, binder, solvent and infiltrant purchases."""
    pore = 0.01
    film = fibre_volume * _film_volume(0.8)
    matrix = 1 - fibre_volume - pore - film
    if not (0 < fibre_volume and matrix > 0 and 0 < carbon_yield <= 0.7):
        raise ValueError("Check fibre volume and binder char")
    phases = {
        "fibre": fibre_volume * _FIBRE_DENSITY,
        "film": film * _BN_DENSITY,
        "free_si": matrix * 0.13 * 2.33,
        "carbide": matrix * 0.87 * 3.21,
    }
    density = sum(phases.values())
    kg = {key: mass / density for key, mass in phases.items()}
    # A relative slurry charge, no consumption of the grinding balls.
    # Convert carbon powder and resin char with part of the infiltrant.
    c = 15 + 14 * carbon_yield
    scale = kg["carbide"] / (35 + c * (_SI + _C) / _C)
    recipe = {
        "density": density,
        "powder": 35 * scale,
        "black": 15 * scale,
        "char": 14 * carbon_yield * scale,
        "silicon": kg["free_si"] + c * scale * _SI / _C,
        "pvb": 8 * scale,
        "resin": 14 * scale,
        "dispersant": 2 * scale,
        "toluene": 40.32 * scale,
        "ketone": 26.77 * scale,
    }
    if not isclose(sum(recipe[k] for k in ("powder", "black", "char", "silicon")), kg["carbide"] + kg["free_si"]):
        raise ValueError("Infiltrant and matrix do not balance")
    return {**kg, **recipe}


def coating_balance(fibre, capture=1 - 0.05**2):
    """Scale a continuous plain BN interface by dry fibre throughput. Gas amounts are in kmol."""
    if not (0 < fibre < 1 and 0 < capture < 1):
        raise ValueError("Check fibre and gas capture fractions")
    # Jacques et al., 3 m/h, 0.20 g/m, 100 cm³/min with
    # Ar/(BF3+NH3) = 0.1 and NH3/BF3 = 2. Use normal litres.
    hours = fibre / (3 * 0.0002)
    total = 0.1 * 60 * hours / 22_414
    boron = total / 1.1 / 3
    coated = fibre * _film_volume(0.8) * _BN_DENSITY / _FIBRE_DENSITY / 24.817
    excess = boron - coated
    # Assign all boron outside the tow to metaborate after
    # hydrolysis. Close F as CaF2 or an HF-equivalent stack release.
    # Attribute remaining N to ammonia scrubbing or the stack.
    fluoride = 3 * boron
    ammonia = 2 * boron - coated
    captured_f = fluoride * capture
    captured_n = ammonia * capture
    return {
        "coated": coated,
        "boron": boron,
        "nh3": 2 * boron,
        "argon": total - 3 * boron,
        "lime": (captured_f + excess) / 2,
        "acid": captured_n / 2,
        "fluorite": captured_f / 2,
        "metaborate": excess / 2,
        "sulfate": captured_n / 2,
        "vent_hf": fluoride * (1 - capture),
        "vent_nh3": ammonia * (1 - capture),
    }


def panel_power(film):
    """Approximate kWh for continuous coating and infiltration per kg of densified stock."""
    # Gassner, industrial low-pressure thermal deposition. Tables 3 and
    # 4 have the same normalisation. Scale only the deposition part of
    # the batch cycle to the BN retained by the continuously moving tow.
    deposited = 79.5e-5 * 0.0035
    coating = film * 7.79e-3 / deposited * (326 / 974)
    # Narres, use midpoint process energy per gross kg before cuttings
    # as a furnace and forming proxy. No cuttings in the stock balance.
    gross = 1 + (0.152 + 0.195) / 2
    forming = (60 + 82) / 2 / gross / 3.6
    return coating + forming


def _panel_inputs(p):
    g = coating_balance(p["fibre"])
    if not isclose(p["film"], g["coated"] * 24.817):
        raise ValueError("Coated yarn and finished panel disagree")
    salts = g["fluorite"] * 78.075 + g["metaborate"] * 125.694 + g["sulfate"] * 132.14
    # A 20% bleed is an engineering assumption. Count make-up and
    # recompression on that stream only, without gross recirculation.
    water = 4 * salts
    # Organic carbon in C8H14O2, C5H4O and a C18 fatty acid, less
    # char transferred to the matrix, plus oxidised solvent carbon.
    benzene = p["toluene"] * 7 * _C / 92.141
    ketone = p["ketone"] * 6 * _C / 100.161
    sizing = p["fibre"] / 99
    burnt = (
        p["pvb"] * 8 / 142.198 + p["resin"] * 5 / 80.086 + p["dispersant"] * 18 / 282.47 + sizing * 2 / 44.053
    ) * _C
    burnt += (benzene + ketone) * 0.98 - p["char"]
    return [
        {"recipe": FIBRE, "amount": p["fibre"]},
        material("Polyvinylalcohol, at plant", sizing),
        material("Boron trifluoride, at plant", g["boron"] * 67.805, "GLO"),
        material("Ammonia, steam reforming, liquid, at plant", g["nh3"] * 17.031),
        material("Argon, liquid, at plant", g["argon"] * 39.948),
        material("Lime, hydrated, loose, at plant", g["lime"] * 74.092, "CH"),
        material("Sulphuric acid, liquid, at plant", g["acid"] * 98.079),
        material("Silicon carbide, at plant", p["powder"]),
        material("Carbon black, at plant", p["black"], "GLO"),
        material("MG-silicon, at plant", p["silicon"], "CN"),
        material("Polyvinylbutyral, powder, at plant", p["pvb"]),
        material("Phenolic resin, at plant", p["resin"]),
        material("Fatty acids, from vegetarian oil, at plant", p["dispersant"]),
        material("Toluene, liquid, at plant", p["toluene"]),
        material("xx 4-methyl-2-pentanone, at plant", p["ketone"]),
        material(_POWER, panel_power(p["film"]) + (salts + water) * 0.046, unit="kilowatt hour"),
        material(_WATER, water, "CH"),
        material("Treatment, sewage, unpolluted, to wastewater treatment, class 3", water / 1_000, "CH", "cubic meter"),
        material(_DRY, salts, "DE"),
        material("Transport, transoceanic container ship", 20.9 * p["fibre"], "OCE", "ton kilometer"),
        material(_ROAD, 0.3 * p["fibre"], unit="ton kilometer"),
        release("Water", water / 1_000, ("water", "surface water"), "cubic meter"),
        release("Carbon dioxide, fossil", burnt * 44.009 / _C),
        release("Hydrogen fluoride", g["vent_hf"] * 20.006),
        release("Ammonia", g["vent_nh3"] * 17.031),
        release("Toluene", p["toluene"] * 0.02),
        release("4-Methyl-2-pentanone", p["ketone"] * 0.02),
    ]


def _panel():
    return _recipe(
        "Continuous silicon carbide fibre in silicon carbide, coated prepreg and melt infiltration, at plant",
        "silicon carbide fibre reinforced silicon carbide stock",
        "RER",
        _panel_inputs(panel_balance()),
        "Use GE prepreg geometry, 23% fibre by volume, 1% pores and 13% residual silicon in the matrix. "
        "Use the plain 0.8 micrometre BN film on Hi-Nicalon from Jacques et al. in place of the patent's "
        "silicon-doped interface. The gas flows are scaled by tow length. Assume two 95% polishing steps "
        "for HF and NH3, hydrolysis of the off-tow boron, lime and sulfuric acid treatment, dry containment "
        "of all salts and a 20% bleed. The deposition yield and waste treatment are especially uncertain. "
        "Use fired resin char and powder in the reaction with silicon. Use metallurgical silicon, phenolic "
        "resin for furfuryl resin, fatty acid for dispersant and 1% PVA sizing. Assume thermal oxidation "
        "of lost binder and 98% of solvents. Scale industrial ceramic coating electricity per deposited "
        "mass to the BN film, excluding batch heating and cooling. Use industrial carbon-fibre forming "
        "and infiltration energy per gross kg for densification. The very small direct contribution of "
        "trimming in that benchmark is unresolved. Exclude cutting losses, machining and engine energy. "
        "Assume shipment of the bare yarn from Japan to Europe. The actual grade, coating chemistry, "
        "electricity, furnace purge, excess infiltrant, service life of tooling and scrap are unmeasured.",
        [
            *_GENESIS,
            "https://www.osti.gov/servlets/purl/936318 (GE, sections 3.2.2 and 3.4.2.1, HGS and 8-ply panels)",
            "https://application.wiley-vch.de/books/sample/352734778X_c01.pdf#page=5 "
            "(HiPerComp prepreg, Table 1.1, density and porosity check)",
            "https://patents.google.com/patent/EP1059274A1/en (GE, Hi-Nicalon tape, slurry charges and infiltration)",
            _GRADE,
            "https://doi.org/10.1016/S0266-3538(99)00012-3 (Hi-Nicalon, nominal filament diameter)",
            "https://coiceramics.com/technology/fiber/nicalon.html (polyvinyl alcohol sizing for ceramic composites)",
            "https://doi.org/10.1006/jssc.2001.9387 (Jacques et al., pp. 358 and 362–363, continuous BN coating)",
            "https://www.momentivetech.com/products/ceramics/ceramic-coatings/pyrolytic-boron-nitride-pbn-coating-and-shapes "
            "(pyrolytic BN density range)",
            "https://boreal-laser.com/wp-content/uploads/2016/01/Honeywell-BF3-technical-information-brochure-lr4-002.pdf#page=15 "
            "(Honeywell, calcium precipitation of boron and fluoride)",
            "https://doi.org/10.1186/s42834-021-00094-8 (HF and ammonia scrubber analogues, separate applications)",
            "https://www.xny365.com/huanbao/article-21190.html (concentrate treatment electricity)",
            "https://publikationen.sulb.uni-saarland.de/bitstream/20.500.11880/27257/1/Dissertation_Benjamin%20Kr%C3%BCner_2018.pdf#page=15 "
            "(Krüner, Table 1, polyfurfuryl alcohol char yield)",
            "https://archive.epa.gov/compliance/resources/publications/assistance/sectors/web/pdf/honvolume1.pdf#page=50 "
            "(US EPA, organic vapour control benchmark)",
            "https://pure.unileoben.ac.at/ws/portalfiles/portal/3369051/AC15256138n01.pdf#page=58 "
            "(Gassner, Publication I, Figure 6 and Tables 3 and 4, thermal CVD of ceramic coatings on tools)",
            "https://doi.org/10.1111/jace.71481 (Narres et al., industrial carbon-fibre LSI, temperature and power check)",
            *_SHIPPING,
        ],
    )


def _metal():
    return _recipe(
        "Aluminium alloy with silicon carbide particles, stir-cast stock, at plant",
        "silicon carbide reinforced aluminium stock",
        "RER",
        [
            material("Aluminium, production mix, wrought alloy, at plant", 0.94),
            material("Silicon carbide, at plant", 0.06),
            material(_POWER, 1.01 * 0.21, unit="kilowatt hour"),
            material(
                "Natural gas, burned in industrial furnace 1MW", (0.94 * 0.8 + 1.01 * 0.79) * 3.6, "CH", "megajoule"
            ),
        ],
        "Use a wrought alloy proxy and the middle 6% particle trial in AA7075. Use the midpoint foundry "
        "remelting range for the solid charge, followed by an ingot casting benchmark for preheating, "
        "stirring, holding and casting. Assume gas for the melt and non-electric casting energy. "
        "Allow no additional metal loss or downstream forming. Alloy grade, particle loading, dross "
        "and the energy split of Al7075 or Al6082 processing are uncertain.",
        [
            *_GENESIS,
            "https://doi.org/10.1155/2022/2381425 (AA7075 stir casting, Figure 1 and Table 4)",
            "https://mepr.gov.ua/wp-content/uploads/2023/07/sf_bref_0505_1-eng.pdf#page=6 "
            "(European Commission, non-ferrous melting)",
            "https://www1.eere.energy.gov/manufacturing/resources/aluminum/pdfs/al_theoretical.pdf#page=92 "
            "(US DOE, section 9.1, primary casting from liquid aluminium)",
        ],
    )


def reviewed_turboprop_recipes():
    """Yield the shared supplier for the three evidenced stock purchases and its precursors."""
    metal = 0.0934 / (0.0934 + 0.390366)
    yield DICHLOROSILANE, _silane()
    yield POLYSILANE, _polysilane()
    yield FIBRE, _fibre()
    yield CERAMIC, _panel()
    yield ALLOY, _metal()
    yield STOCK, _recipe(
        "Turboprop composites, aluminium and silicon carbide matrix stocks, delivered",
        "turboprop composite stock",
        "RER",
        [
            {"recipe": ALLOY, "amount": metal},
            {"recipe": CERAMIC, "amount": 1 - metal},
            material(_ROAD, 0.3, unit="ton kilometer"),
        ],
        "Only the named GENESIS turboprop charges combine 19.307% particle-reinforced alloy and "
        "80.693% continuous-fibre ceramic by mass. Both components already include the same 1.5 "
        "buy-to-fly allowance. Preserve the two-engine gross purchase through cast and infiltrated stock. "
        "Assume 300 km road delivery in Europe. Keep component preparation, assembly, process energy, "
        "scrap and end of life with the aircraft inventories. Medium confidence in this functional match. "
        "The fibre production scale, precursor controls, coating losses and electricity are scenarios. "
        "Check sensitivity before interpreting aircraft impacts. Do not apply to ordinary alloy purchases.",
        ["https://zenodo.org/records/24278693 (CLIC 4268, 4275 and 4291)", *_GENESIS, *_SHIPPING],
    )
