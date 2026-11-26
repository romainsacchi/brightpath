Ecoinvent-to-UVEK conversion resource
=====================================

BrightPath relinks foreground inventories between **ecoinvent cut-off** and
**UVEK cut-off** across supported releases. It rejects changes between cut-off
and consequential models before choosing direct or composed technosphere routes.
This also applies to routes through UVEK 2026. Permissive and warning policies
cannot enable a cross-model conversion. Format conversion and biosphere
migration remain independent operations.

The only direct forward cross-family technosphere route is **ecoinvent 3.12 cut-off → UVEK 2025**.
Older supported ecoinvent releases use the ordered ecoinvent migration files
to reach 3.12 before crossing to UVEK. A UVEK 2026 output adds the explicit
2025 → 2026 migration. For example, source 3.8 takes the path
3.8 → 3.9 → 3.10 → 3.11 → 3.12 → UVEK 2025 and then UVEK 2026 if requested.
The two supported ecoinvent patches first validate shared identities against
their exact base release. Every supplier entering the cross-family step must
match the exact 3.12 catalog or the foreground. The complete operation rolls
back if a required step fails.

The direct route uses the existing 3.12 decisions in
``brightpath/data/migrations/uvek/ecoinvent-to-uvek-2025.json``, including signed
factors and recipe graphs. Older direct decisions remain in the resource as
review evidence.
The case studies below describe the profiles originally inspected for each
decision. During conversion, a case uses the mapping selected for its 3.12
supplier after any ecoinvent release migration.

Accepting heuristic mappings
----------------------------

The quality review decides which suppliers can be used for conversion. The
heuristic mapping setting records whether the caller accepts using reviewed
approximations between the databases. For example, two datasets can supply the
same process per kilogram and use different electricity mixes. Strict policy
stops at ``migration.heuristic_mapping``. Setting it to warn lets the route
proceed and records the warning in the report::

    from brightpath.core.policies import MigrationPolicy, PolicyAction

    policy = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
    converted = inventory.migrate_background(target_context, policy=policy)

For the CLI, add ``--allow-heuristic-mapping`` to ``migrate-background``.
The conversion still requires approved suppliers, valid unit factors and
compatible system models. Approved omissions and helpers can require separate
information-loss acceptance. Reports preserve the source exchange and explain
excluded contributions. An omission cannot establish zero impact.

Each external supplier used by the forward route also requires a disposition in
the 3.12 supplier quality review. The review binds an approved correspondence
or omission to the exact selected rule and its dependencies. Pending, rejected,
ambiguous and stale decisions raise ``migration.uvek_supplier_quality_blocked``
before any links change, including under permissive policy. The finding names
the supplier and its exchange paths. Caller-supplied compatibility fingerprints
apply in addition to the packaged quality decision.

Different foregrounds can need different supplies for the same background
link. Each alternative in the quality review is bound to the exact
foreground identity and activity code. The primary approval and
alternatives for a source cannot cover the same foreground. A direct
alternative records the target inventory and preserves the unit and
reference sign convention. A recipe alternative also binds the recipe
and its inputs. The migration report identifies the selected supplier.
When a helper is used, its report entry and the converted exchange note
explain the approval that applies to that foreground.

A direct link requires the same supplied function and a compatible inventory
boundary. Check where each dataset starts and ends, which stages it includes,
and which burdens it assigns to the reference output. Equivalent services can
use different modelling conventions for energy, emissions, infrastructure or
upstream suppliers. Document differences on a retained link when the evidence
supports using the UVEK model for the same purpose. A numerical difference alone
is a reason to inspect the inventories.

Reject a direct link when it would deliver a different product or service,
confound the reference amounts, or misrepresent a stage the foreground relies
on. A focused helper can bridge a specific gap when the missing stage defines
the service and its inputs and quantities can be verified. Use the native
dataset directly when its modelling assumptions adequately represent the
required function. A link stays pending when the evidence leaves that unclear.

For example, the ecoinvent waste-steel market starts with waste that has already
been generated. It includes delivery and a mix of landfill and incineration
treatment. The UVEK building-waste candidate includes deconstruction and uses
different disposal steps. The direct link is rejected because it adds an
upstream step and replaces the delivery and treatment mix.

The cryogenic hydrogen tank and solid oxide electrolyzer stack use the
same direct UVEK link for final disposal of dry chromium steel. Wei et al.
give the tank's steel mass in the manufacturing inventory. CLIC adds final
disposal for that same mass. Gerloff explicitly models the scrap-steel
market as a disposal service for the stack. Inert landfill dominates that
service in the stack's original ecoinvent 3.9 background and in its 3.12
successor, which the tank also uses. The scoped link uses the Swiss
dry-steel landfill at waste receipt and preserves the mass as a positive
treatment demand. The landfill uses a generic steel composition and its
own leaching model. The original markets also cover delivery and a small
incineration route. Both inventories pass with their dependencies. Their
parent inventories still have open links.
`Wei et al., Supplementary Table S30 <https://ars.els-cdn.com/content/image/1-s2.0-S0306261926003181-mmc1.docx>`_,
`CLIC cryogenic tank with retirement <https://clic.psi.ch/datasets/cryogenic-hydrogen-storage-tank-production-with-retirement/versions/1.0.0/>`_,
`Gerloff, section 2.1.9 and Table 4 <https://doi.org/10.1016/j.est.2021.102759>`_,
`CLIC solid oxide electrolyzer stack treatment <https://clic.psi.ch/datasets/treatment-of-electrolyzer-stack-1mwe-soec/versions/1.0.1/>`_,
`Doka, landfill inventory <https://www.doka.ch/13_III_Landfills.pdf>`_.

Five other electrolyzer retirement inventories use the same dry-steel
landfill with a collection leg. The PEM and alkaline stacks send their
chromium steel for disposal. The three balance-of-plant inventories
send ordinary and stainless steel, with cast iron and reinforcement in
separate routes. The helper adds 100 km of road freight using a published
delivery scenario for separated steel going to landfill. The actual
disposal sites and travel distances are unspecified. The Swiss landfill
uses its own steel composition and leaching model.
`Gerloff, section 2.1.9 and Table 4 <https://doi.org/10.1016/j.est.2021.102759>`_,
`Electrolyzer manufacturing material tables S9–S13 <https://www.rsc.org/suppdata/d3/ee/d3ee03875k/d3ee03875k1.pdf>`_,
`RT Metals steel structures declaration, module C2 <https://www.kiwa.com/globalassets/germany/veroffentlichte-epds/2022/10-1222/epd-rtmetals-254-en.pdf/>`_.

The alkaline balance of plant identifies its mixed-plastic disposal
exchange as elastomeric tube insulation. One helper supplies dry-rubber
incineration with the published 100 km road scenario for industrial
insulation. Cables, electronics plastics and polyethylene retain
their separate treatment exchanges. The reviewed helpers keep the
recorded waste masses and use UVEK's positive treatment convention.
The stack's mixed-plastic stream includes fluorinated gaskets and
diaphragm polymers. It still needs a treatment inventory representing
fluorine in the flue gas and residues.
`Published CLIC archive, records 2063–2065 and 2071 <https://zenodo.org/records/24278693>`_,
`Armacell elastomeric insulation declaration, sections 3.3 and 3.5 <https://www.armacell.com/sites/default/files/2025/05/23/AF-ArmaFlex%20-%20Environmental%20Product%20Declaration%20-%20no-NO.pdf>`_,
`Gehrmann et al., pilot measurements of fluoropolymer combustion <https://pubmed.ncbi.nlm.nih.gov/39321883/>`_.

One helper supplies delivered municipal incineration for the electronics
plastics recorded in 64 passenger-car inventories, three electrolyzer
balance-of-plant retirements and perovskite wafer cleaning. For each
kilogram of discarded plastic, it uses one kilogram of the native Swiss
electronics-plastics incineration service. It adds the published Swiss
haul for the separated plastic fraction, 50 km split 80% by lorry and 20%
by rail. The native freight inventories cover a 16–32 tonne lorry fleet
and electric rail with shunting. The conversion preserves the waste mass
and records it as positive treatment demand. The actual plants, material
composition and routes are unspecified. The incineration inventory uses
15.3% moisture on a wet-mass basis and its own residue treatment.
`Published CLIC archive <https://zenodo.org/records/24278693>`_,
`Hischier et al., Table 3, disposal of separated plastics <https://doi.org/10.1016/j.eiar.2005.04.003>`_.

The historical auxiliary-battery recipe used by the passenger cars restores
the European plant-gate sulfuric acid specified in the original starter
battery table. The conversion preserves the active acid dose. The auxiliary
battery and stationary lead-acid capacity inventories also use the existing
input-free lead-acid scrap stock for their signed handoffs of whole
batteries. The original scrap market forwards that stock. Recycling after
handoff is outside the exchange.
`Published CLIC auxiliary-battery inventory <https://clic.psi.ch/datasets/auxiliary-battery-production-and-attributed-treatment-passenger-car-historical-burden-proxy/>`_,
`Notter et al., supplementary Table S2 <https://doi.org/10.1021/es903729a>`_.

The auxiliary battery's case-production offcuts use the same Swiss
mixed-plastic treatment as the reviewed historical motorcycle powertrain.
Both CLIC models use polyphenylene sulfide as a material proxy and generic
mixed waste for the offcuts. The historic electric and dry combustion
powertrains also keep their separately recorded fabrication and retirement
waste masses under the mixed-plastic model. The Swiss electric-bicycle
maintenance inventory uses this route for its combined plastic waste and
keeps the rubber waste separate. Its AlMg3 alloy uses the matching native
plant-gate supplier, with extrusion still modelled separately. The
incineration link uses the Swiss mixed-plastic composition and residue
model. It ends at the treatment gate. Actual case grades, treatment sites
and collection trips are unspecified.
`Published CLIC archive, records 3147, 3641, 3782, 3783 and 3785 <https://zenodo.org/records/24278693>`_,
`FOEN, plastics disposal <https://www.bafu.admin.ch/en/plastics>`_.

The historical dry combustion equipment uses native European useful heat
from a 1 MW oil-fired industrial furnace for its non-gas heat. The
historical drivetrain table documents light fuel oil among its
manufacturing utilities. The native furnace supplies the recorded
megajoules, and the separate gas heat keeps its supplier. The same
equipment inventory books its tap-water input as a matching wastewater
volume. The Swiss class 3 plant covers that nominal volume and the sewer.
Four separate quantities for used oil, glycol and trace catalyst residues
retain their generic hazardous-incineration proxy at the Swiss plant gate.
The conversion preserves their masses and the original attribution of
treatment burdens. The actual heat mix, effluent chemistry, waste sites
and collection trips remain unspecified.
`Published CLIC archive, record 3785 <https://zenodo.org/records/24278693>`_,
`Notter et al., supplementary Table S2, manufacturing auxiliaries <https://doi.org/10.1021/es903729a>`_.

The 1.1 kW industrial motor drive uses the native PE/PP incineration route
for its discarded expanded-polypropylene packaging. The declared carton and
installed drive are separate. The native route includes truck delivery
and low-moisture polyolefin incineration. The recorded packaging mass
carries through unchanged. The delivery and treatment assumptions are
Swiss.
`ABB ACS880-01 R1 environmental declaration, p. 9 <https://library.e.abb.com/public/8eb29c5519684381bfc61d575364e663/Self-Declared_Environmental_Claim_ACS880-01_R1_3AXD10002202558_RevB_EN_20240617.pdf>`_.

Five CLIC wafer, tray, effluent-treatment and flexible-circuit inventories
use the existing native ultrapure water production inventory for their
positive purchases from the European market. The native purification model
and power supply differ. The conversion keeps every recorded water mass,
including repeated purchases, as well as the separate wafer-water system
and purchases from other regions. The archived exchanges specify no exact
purity grade.
`Published CLIC archive, records 338, 342, 354, 356 and 4093 <https://zenodo.org/records/24278693>`_.

The native polyvinyl fluoride (PVF) incineration inventory accounts for
fluoride, hydrogen fluoride and residual disposal. Its modelled film
contains about 33% fluorine. If the alkaline stack's gasket proxy
represents unfilled PTFE, the archived mixed-plastic stream contains
about 59% fluorine by mass. The PVF inventory would underrepresent that
load. The conversion still needs a verified gasket composition and a
treatment inventory that follows the corresponding fluorine through
the air, water and residue routes.
`Published CLIC archive, alkaline stack records 2062 and 2063 <https://zenodo.org/records/24278693>`_,
`Doka, waste-PVF composition, section 4.2.9 <https://www.doka.ch/13_I_WasteTreatmentGeneral.pdf>`_.

The PEM, alkaline and solid oxide balance-of-plant inventories send used
cables, cast iron and reinforcing steel to three native UVEK treatment
services. The cable service models mechanical separation. The two metal
services sort the separately recorded cast iron and reinforcement
fractions. The reinforcement supplier includes transport to dismantling
explicitly. The source describes transport as part of its service, and
the archived foregrounds have no separate haul for that waste. The
conversion keeps each waste mass and uses the native collection and
sorting assumptions.
`Published CLIC archive, records 2060, 2065 and 2071 <https://zenodo.org/records/24278693>`_,
`Gerloff, section 2.1.9 and Table 4 <https://doi.org/10.1016/j.est.2021.102759>`_.

The solid oxide electrolyzer balance-of-plant inventory (2071) sends its
remaining ABS and elastomer to mixed-plastic disposal. The separate
polyethylene, electronics housings and drive hardware retain their own
routes. UVEK supplies Swiss municipal incineration for the combined mass
and uses a positive treatment demand. Its generic composition, moisture
and residue model represent the mixture approximately. The original
German market includes collection and other treatment fates. The Swiss
proxy covers the treatment gate. The actual waste site and elastomer
formulation are unspecified.
`Published CLIC archive, record 2071 <https://zenodo.org/records/24278693>`_.

The rail converter (3713), 2050 aircraft fuel-cell plant (4314) and
Peruvian gold process (4539) buy HDPE granulate by mass. The converter
uses it for the engineering proxy's general plastics allowance. The
aircraft inventory records it with anode and electrolyte manufacturing
inputs. The gold inventory has four individually documented resin
purchases. The existing European UVEK plant supplies bulk HDPE for all
migrated regional branches of these purchases. The conversion retains
each mass and the separate LLDPE and other material inputs. The native
plant uses European production assumptions and ends before finished
resin delivery. The hydrogen compressor (4240) still has a quantity gap.
Its published proxy uses the number of insulation pieces as kilograms,
and the mass of a piece is unspecified.
`Published CLIC archive, records 3713, 4240, 4314 and 4539 <https://zenodo.org/records/24278693>`_.

The SHIFT6m chip packaging inventories use the supplier models found in the
corresponding UVEK 2025 memory and logic chip inventories. These supply
silica-filled epoxy, injection-moulded glass-filled polyamide for logic
chips, and liquid white phosphorus for memory chips. UVEK's broad
organic chemical mix covers the published unspecified chemical input.
The separate sourcing case that specifies a naphtha fraction remains
open. The non-gas heat purchases use the native chip inventories'
heavy-fuel-oil furnace. Its useful heat replaces the supplier mix,
delivery and emissions assumptions of the original heat markets. The
conversion keeps the archived masses, useful heat, separate electricity
and wafer links. The named liquid-epoxy supply scenarios also retain
their separate review requirements.
`Published CLIC archive, records 4083, 4089 and 4106–4112 <https://zenodo.org/records/24278693>`_,
`Original SHIFT6m openLCA dataset <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_.

Sixteen photovoltaic, power, steel, electrolyte and aluminium records
buy European liquid argon by kilogram. The photovoltaic coating records
convert the original gas volumes to masses before linking to that supply.
The existing UVEK inventory provides the same liquid argon and uses its
own European air separation, purification and allocation. It ends at
the plant gate. The original market includes truck and rail delivery.
The conversion preserves each published mass and the separate foreground
utilities and releases. The supplier trips and argon grades are unspecified.
`Published CLIC archive, reviewed European argon purchases <https://zenodo.org/records/24278693>`_.

Treatment references and signed quantities
-------------------------------------------

An ecoinvent treatment supplier can have a negative reference production amount
while its UVEK counterpart has a positive service reference. An inspected
correspondence therefore uses a negative conversion factor: negative waste inputs
become positive treatment demands, and positive avoided-treatment inputs become
negative service credits. BrightPath never applies an absolute value to exchanges.
Recovery credits to positive product references retain their own signs.

Reference signs alone do not establish a matching function. Every retained
profile-specific approval binds the inspected inventories and suppliers. Caller
quantities, supported uncertainty, bounds and formulas are scaled consistently.
Foreground suppliers, production exchanges and separately listed emissions remain
under caller ownership. An error rolls back the complete conversion.

Separately listed emissions
----------------------------

The canonical ecoinvent biosphere bridge used with UVEK 2025 selects each
correspondence from the declared source biosphere release. It requires the same
publisher flow UUID, physical unit and complete receiving compartment. Two
explicitly reviewed older groundwater-ion synonyms have different UUIDs but
matching CAS numbers, units, compartments and publisher synonym evidence.
Version-specific decisions distinguish reused manganese labels; an activity in
kilo Becquerel cannot become a mass in kilograms.

The bridge accounts for 11,470 distinct source name/context/unit identities:
5,390 have at least one verified release correspondence and 6,080 have none.
Coverage is selected per release, so a verified correspondence in one release
does not authorize another. Unsupported chemical identities, receiving contexts
or units cause ``migration.biosphere_identity_unresolved`` and roll back the
whole conversion, including under permissive policy. No emission is deleted or
replaced by a guessed chemical or compartment.

Verified renames retain signed quantities, formulas and uncertainty fields.
Publisher flow identifiers are updated together with the target name, unit and
compartment. The two synonym decisions are recorded in
``brightpath/data/export/uvek_canonical_biosphere_identity_review.json``;
``scripts/generate_uvek_canonical_biosphere.py`` reproduces the bridge from the
packaged catalogs. Native UVEK biosphere mappings have their own independently
reviewed coverage and are not extended by this canonical bridge.

Supplier review results
-----------------------

The review accounts for all 26,533 supplier identities in the packaged
ecoinvent 3.12 cut-off catalog. The direct route to UVEK 2025 now has
5,115 generally approved links, or 19.3% of that catalog. It retains 39 links
at high confidence and 5,076 at medium confidence. Another 368 supplier identities have
medium-confidence approval for specified foreground activities.

.. list-table::
   :header-rows: 1
   :widths: 52 24 24

   * - Supplier outcome
     - Crosswalk candidates
     - After review
   * - Direct link
     - 24,791
     - 4,623
   * - Direct link for specified foregrounds
     - —
     - 327
   * - Link using a helper
     - 828
     - 492
   * - Link using a helper for specified foregrounds
     - —
     - 41
   * - Omission
     - 356
     - 0
   * - Rejected
     - —
     - 18,730
   * - Pending a specific question
     - —
     - 1,762
   * - Unresolved crosswalk candidate
     - 558
     - 558

Of the helpers,
45 preserve an explicitly allocated cut-off stock, 85 preserve a market's stock
and any associated delivery, 11 preserve country-specific hard-coal ash
treatment and freight, and five preserve treatment of bottom ash from starch
wastewater sludge and any associated delivery. Another 45 preserve PET waste
markets and market groups, 28 preserve unmanaged waste treatment, 103
preserve landfilling or collection of waste residues, 33 preserve waste-specific
landfarming and 27 preserve other waste collection and treatment mixes.
One preserves a coal-slurry impoundment treatment and one adds delivery
to the native Swiss ready-mix concrete inventory.
Another 30 preserve waste collection and treatment or the delivery of
already allocated packaging paper. Seven preserve the original delivery of
specialty materials or hazardous-waste collection, or the generation shares
of the European natural-gas heat mix. Five preserve excavation, airport
gravel disposal, hardwood shavings or the supply of Parkes process crust.
Three preserve recorded refrigerant venting and one preserves the cut-off
allocation of recovered R134a. Eight more preserve sewage digestion,
allocated sludge or biogas, or wire-plastic incineration and collection.
Another 14 preserve landfill operation and collection, chemical-plant steam
with its water balance, sour-gas flaring, cement delivery or allocated
blast-furnace gas. Seven preserve regional waste treatment and collection, the
European titanium dioxide production and delivery mix, or Swedish anode slime
for secondary gold production. Two preserve the European AE7 production and
delivery mix and the global supply of civil works for sea and inland ports.
Four more retain used cable treatment and collection, hazardous-waste
collection, and delivery of packed stone wool.
Thirteen retain waste-specific steel-residue landfill treatment or its share
in a market, including the original freight where applicable.
One retains the regional producer shares for a global plastic-film extrusion
service where all three reviewed producers use the same native operation.
The rejected links include direct mismatches, helpers with an unsuitable
dependency or missing service, and all 356 proposed omissions, which would
discard a nonzero linked input or elementary flow.
Each pending candidate has an individual review finding and stays blocked.
The original unresolved references also stay blocked. The report records the
reason for each exact source profile. These include older candidates that
still lack a 3.12 decision and 127 that cross between a treatment and a material
output. Successful conversion also depends on the declared policies and
validation of all used biosphere and helper links.

The follow-up settled 333 of the original 2,172 pending links. It approved
94 direct matches and 13 existing helpers and rejected 226 candidates. Direct
approvals include European sawmill models with matching timber and processing
specifications, plastics fabrication with matching operations and yields,
and markets whose exact suppliers already map to the same UVEK activity and
which add no freight, losses or processing. Regional electricity, forestry
and freight assumptions can differ. The review also confirmed that some
chemical and bare-board markets include finished-product freight, while the
proposed UVEK replacement accounts for transporting the manufacturing inputs.
`ecoinvent market documentation <https://support.ecoinvent.org/market-activities>`__,
`ecoinvent version 2 inventory methodology, table 4.2 <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/overview_methodology_ecoinvent%20version%202.pdf#page=22>`__

After the follow-up, the CLIC foreground review settled nine more candidates.
It approved the medium-duty EURO V diesel freight link and the global
film-extrusion market helper. The engine shredding link was rejected because
the native inventory sends the separated plastics to municipal incineration
and the source routes most to landfill, dumping or open burning. The spent catalyst
handoff carries no process burden. The silver, acetic acid, isohexane, sulfuric
acid and European gaseous chlorine candidates were rejected after checking the
actual production shares or delivery legs.
`CLIC public inventory archive, 16 November 2026 <https://zenodo.org/records/24278693>`__

The archive contains 799 latest published records with an ecoinvent 3.12
cut-off background. After the two approvals, 182 pass individual migration
dry runs, up from 107. Among these, 61 also have every identified archived
foreground dependency pass, up from 41. A five-dataset adhesive-pad supply
chain passes as a single foreground inventory, and representative 3.8
water-treatment inventories pass through the intermediate ecoinvent releases.

The full CLIC audit checks the latest published version of all 4,731
inventories. Migrated inventories use the exact UVEK 2025 supplier catalog
with the canonical ecoinvent 3.10 biosphere. The audit records both target
profiles. All 317 inventories declared against UVEK 2025 validate in their
declared profiles. The latest full installed-wheel run verifies 3,694
inventories on their own and 2,708 with their identified dependencies.
Four additional workbook dependencies also pass. Subsequent targeted
installed-wheel runs verified the lorry cabin, two battery electrolyte
inventories, LFP cathode paste, battery-free bicycle maintenance, LTO
electrode material and LTO anode paste. This brings coverage to 3,702
individually and 2,715 with their dependencies. Of the 2,016 published
inventories still open, 987 pass their own checks and depend on an
inventory that is still open. Activated
carbon and enzymes account for 72 and 26 inventories whose only observed
blocker is the respective supplier. A targeted replay also verified the
soda ash link for the BAT4EVER lithium carbonate inventory. Other checks
in that chain remain open.

An earlier archive-wide rerun from the installed wheel found that
3,274 inventories pass their own link checks and 2,396 pass together with every
identified foreground dependency. The exact archive and workbook evidence
matched the previous full audit. The rerun reproduced the expected set of
passing inventories and all four workbook dependencies and their native
counterparts. It confirmed the two truck-tank supply chains and retained
every previously passing inventory.
The full rerun also verified the scoped 25-bar hydrogen mapping for the
marine liquefaction inventory and the unalloyed steel mapping for the Mt Weld
monazite milling inventory. It confirmed the carbon storage infrastructure
and its two dependent injection inventories, nine lithium-brine
inventories and their downstream systems, six SHIFT6m surface-mount
capacitor inventories and their six delivery inventories, six through-hole
tantalum capacitor inventories and their six delivery inventories, and two
Shehong lithium processing inventories and four downstream site and
lithium-content inventories. The rerun also confirmed fifteen
fuel-at-station inventories and eleven ferromolybdenum and downstream
inventories with their dependencies. It reproduced the targeted results
for the Schenker Atacama brine inventory, the Bayan Obo rare-earth chloride
inventory, fifteen EPR equipment and construction inventories, the first
Olaroz lithium carbonate precipitation inventory and nine additional
lithium-brine inventories from Atacama, Cauchari-Olaroz and Hombre Muerto.
Later targeted checks also verified the SHIFT6m capacitor replacement,
the biochar application inventory and five Atacama lithium inventories
with all their dependencies. The Caucharí–Olaroz delivery review verified
the magnesium removal inventory and its dependencies. The SHIFT6m
panel-component review verified the polarisation-filter supply and its
delivery inventory. The calcium chloride review verified four more
Caucharí–Olaroz inventories through carbonate production. The power-cable
review verified the cable component and its parent electric-road catenary.
The steel disposal review verified the cryogenic tank and solid oxide
electrolyzer stack with their dependencies. The laboratory equipment
review verified the stainless-steel milling balls and the silicone-oil
container. The onboard diesel review verified the ocean-liming inventory
with its five dependencies. The mixed-waste review verified three conventional
regional airport inventories. The next full archive run from the installed
wheel confirmed all eight gains since the preceding full run. It verified
3,294 individual inventories and 2,423 of 4,731 with all their identified
dependencies. All 317 native UVEK inventories, all four workbook dependencies
and their native counterparts passed. The finished-NCA, battery-binder and
Mountain Pass electricity reviews each accounted for one of the gains. The
later coal-workbook review identified a foreground quantity issue affecting
31 already blocked inventories. The flow-battery review found a foreground
supplier question affecting four inventories. Twelve synthetic kerosene
inventories need a check on the sign of the separator-sludge exchange.
The subsequent installed-wheel audit checked 131 inventories around the
factory-gate NMC622 cell and the steam scenarios. The factory-gate cell
passed and the two steam scenarios need clarification on the calciner heat
supply. The forest-residue ethanol review verified three fermentation
and three station inventories with their dependencies. The new rail link
also cleared the individual checks of 44 other US stations. A later
installed-wheel run checked all 4,731 published inventories and four
workbook dependencies. It reproduced the individual and dependency
pass decisions for every record and identified the same supplier links
as blockers. For 179 blocked supplier links, it identified an existing
approval limited to a different foreground. The full run verified 3,401
published inventories individually and 2,546 with their dependencies.
The subsequent supplier checks and foreground reviews give 3,479
individual passes and 2,586 passes with dependencies. The aluminium
current collector, stir bar and tin(IV) chloride inventories pass, as
does the bus high-voltage power distribution unit. The board review
rechecked 65 downstream inventories.
The buffer tank, DFN package and tungsten carbide inventories also pass.
The SHIFT6m speaker magnets, perovskite cooling and ultrapure water,
lithium hydroxide production and its market, and Cerro Matoso mining
and concentration pass as well. The four low-voltage battery inventories
pass with their dependencies after review of the passive components and
nylon. The audit rechecked 81 downstream records.
The 28 European lorry production inventories pass their own checks after
the pack and treatment review and still have open foreground dependencies.
Both hot-dip pipe coating inventories also pass with their dependencies.
Both hydrogen pipeline networks and their construction inventories pass
after the helicopter and multi-storey building reviews.
The wheat-straw supply, fermentation and fuelling-station inventories
pass after the electricity, diesel and process supplier reviews.
The European crop review verified 12 fertiliser links across four
inventories. Three planting-seed purchases also pass their supplier
checks. The rapeseed purchase resolves seven regional successors of its
migrated supplier. Each crop still has other open checks.
Five battery inventories now pass their wastewater supplier checks. The
lithium-sulfur cell assembly passes its own checks and has open dependencies.
Four biomethane and synthetic-natural-gas generation inventories pass
their own checks after the caustic soda and process-water review. Their
upstream fuel or carbon capture inventories still have open checks.
The silica-gel inventory passes with the two reagent solution conversions.
The polyethyleneimine recipe and ten dependent inventories pass after
review of the acid and caustic soda supplied to the polymer recipe.
The Malaysian rare-earth chloride inventory also passes with its
dependencies after the sulfuric acid review.
The two waste-heat capture variants, the linked electrochemical methanation
inventory and the residential synthetic-gas boiler using carbon from air
pass with all identified dependencies after the recovered-heat and chimney
reviews.
The residential LPG boiler and flow-battery fastener inventories also
pass with all dependencies after the fuel and forming reviews.
Four existing UVEK metal suppliers cover 102 additional links across 65
reviewed inventories. The links preserve the archived mass of refined
nickel, zinc, silver or palladium and keep the separate formulation and
manufacturing exchanges. UVEK uses its own sourcing, allocation and
delivery boundaries. In the A100 inventory, the zinc rule stays blocked
because the archived zinc identity also covers Zamak alloy. The silicon
nanowire inventory still needs a supplier decision for the silver-nitrate
input represented by elemental silver in the archive.
The alkaline electrolyzer stack and the flexible class 2 0805 capacitor
pass their own supplier checks and have open upstream inventories.
The three BAT4EVER tab inventories specify 99.99% nickel. The scope review
withdrew their approval for the 99.5% UVEK nickel supplier, reopening the
supplier check for the baseline and both sensitivity cases.
`BAT4EVER workbook, sheet 7.Cell container, B4, B47 and B64 <https://zenodo.org/records/12724732>`_.

The material review covers 114 more supplier links across 86 inventories.
It uses the existing European liquid epoxy and zinc oxide plants, the
generic furnace carbon black plant and the regional gold stock. The
A100 electronics inventory specifically calls for primary gold in four
exchanges. Its scoped link uses the existing UVEK global primary refinery
supply and preserves each recorded mass. The historical production and
allocation mixes and plant-gate delivery boundaries can affect the
results. Zinc oxide for perovskite deposition and carbon black for the
PEM electrolyzer's electrocatalyst support still need grade and form
evidence.
`Published CLIC archive, including A100 source rows 648, 679, 711 and 744 <https://zenodo.org/records/24278693>`_.

The process-supply review verified 104 links across 98 inventories. The
BAT4EVER lithium hydroxide monohydrate inventory passes with its
dependencies after review of packed quicklime, useful gas heat and
deionised water. The native suppliers use Swiss and European production
and distribution assumptions. The Pangang quicklime inventory now passes
its own checks with native washed limestone. Its upstream coke inventory
still requires coking coal.
`BAT4EVER workbook, sheet 0.Li, rows 111, 114 and 115 <https://zenodo.org/records/12724732>`_.

The mineral and electronics review verified 44 supplier links across
43 inventories. The direct links cover bulk silica sand, fabricated
wafer, titanium dioxide and specialty manganese. The metallurgical-grade
silicon inventory (4932) passes its own checks and has an open upstream
inventory. The TPD6E004 chip's material declaration specifies fused silica
in the mold compound. Its wafer and titanium dioxide links pass, while
the filler still needs a supplier that covers fusion. Elkem documents
electric fusion of high-purity quartz for refractory grades. A Lianyungang
permit identifies a closer candidate for high-fill fused-silica powder.
The Lushi project revision removes the proposed fused-powder line and
reports only shared electricity for the earlier design. The Lianyungang
semiconductor quartz permit gives a separate fusion balance for cast
ingots. The packaging filler still needs a production balance for fused
powder, including its milling or particle formation.
The nanowire
inventory combines the study's silicon-powder and nanowire models. Its
silicon-powder step specifies 1.25 kg of silica flour per kilogram of
silicon. Even pure silica at that mass supplies at most 0.585 kg of
elemental silicon. The audit records this balance as a separate foreground
issue and retains the archived quantities.
`TI TPD6E004RSER material declaration <https://www.ti.com/quality-reliability-packaging-download/ko-kr/report?opn=TPD6E004RSER>`_,
`Elkem fused-silica production description <https://www.elkem.com/pt-br/markets/advanced-manufacturing-industrial/refractories/fused-silica/>`_,
`Lianyungang fused-silica powder approval reference, section XVII.2(3) <https://pdf.dfcfw.com/pdf/H2_AN201910121368577262_1.pdf>`_,
`Lushi quartz project revision, tables 18–19 <https://www.lushixian.gov.cn/group1/M00/02/BA/CqDIKWMN0PSAE-mfADaxMHSv4c0491.pdf>`_,
`Lianyungang semiconductor quartz permit, tables 2.2-18 to 2.2-20 <https://www.lyg.gov.cn/zglygzfmhwz/upload/7fa9a4d3-2088-4b11-9d41-7c7be9a349ae.pdf>`_,
`BAT4EVER workbook, sheet 3.Anode materials, rows 213–214 <https://zenodo.org/records/12724732>`_,
`Li et al., supporting information, tables S9 and S10 <https://doi.org/10.1021/es4037786>`_.

The ordinary process-water review verified 59 tap-water links. The
European network supplies the reviewed European and generic process
inventories. Separate native networks cover the reviewed Chinese
industrial and US ammonium paratungstate purchases. The conversion
preserves each kilogram of treated water and the separately recorded
purified water and effluent. The regional networks use their own water
withdrawal, distribution and return assumptions.

The generic hazardous-waste review verifies 25 links to the native Swiss
incineration service. These cover the documented aircraft, phone-electronics,
nickel sensitivity, oxide electrolyte and electric vehicle cases. Each
negative kilogram of waste becomes a positive kilogram of treatment.
The native model uses its own assumed water content, energy recovery
and residues. It starts at the plant gate and leaves the foreground's
separate transport, specialist disposal and recovery exchanges in place.
`Published CLIC archive <https://zenodo.org/records/24278693>`_.

The potassium iodide solution passes supplier validation. Its
formulation balance remains a separate foreground finding.
Of the 2,145 still open, 893 pass their own checks and have an open
dependency. The other 1,252 have an open check in their own inventory.
The audit identifies 153 inventories whose only observed blocker is one
supplier link. The copper sorting, corn ethanol capture and PVC pipe
reviews record five foreground questions. These findings add a separate
blocker to six inventories that previously showed only one supplier gap.
Activated carbon is the sole observed gap for 72 of them.
For each supplier in the audit's priority list,
``dataset_ids_with_only_this_observed_blocker`` identifies the published
inventories ready for a targeted replay once that mapping is available. The
list excludes inventories with another observed blocker. The blocker can
originate in a published inventory or an unpublished workbook dependency.

The coal-gasification inventories with and without carbon capture use
separate capital shares for an organic chemical plant and liquid storage.
The native tank represents the same four-tank design and planned lifetime.
The two inventories also use deionised water. The Swiss UVEK plant represents
industrial demineralisation with feedwater and regeneration chemicals. It
uses Swiss electricity and water supply as a proxy for the archived
Rest-of-World supply. The three approvals apply to these two inventories
and preserve the six original inputs. Other inputs in these chains remain
open.
`CLIC coal gasification <https://clic.psi.ch/datasets/hydrogen-production-coal-gasification/>`_,
`CLIC coal gasification with capture <https://clic.psi.ch/datasets/hydrogen-production-coal-gasification-with-ccs/>`_,
`Li et al., coal-based hydrogen in China <https://doi.org/10.1016/j.jclepro.2022.132514>`_.

Both workbooks use one hard-coal market as their Chinese gasifier feed.
The version migrations divide that input among three markets. The scoped
approvals send the full recorded mass to the existing Chinese supply mix,
which covers bulk hard coal delivered to regional storage. The native
portfolio represents non-coking steam coal and uses its own mine, freight
and loss assumptions. The separate railway input comes from the older
German scenario. It uses the European fleet-average rail service by
tonne-kilometre, including diesel and electric operation and infrastructure.
`Simons and Bauer, coal-gasification scenario <https://doi.org/10.1017/CBO9781139018036.006>`_,
`FOEN solid fossil fuels inventory <https://www.bafu.admin.ch/dam/de/sd-web/XVkGRavfv4GQ/report_lci_solid_fossil_fuel.pdf>`_.

The capture inventory's one liquid-nitrogen purchase becomes five market
links in the version route. All five reuse the existing liquid-nitrogen
delivery helper and preserve the combined mass. Chinese suppliers document
cryogenic tanker delivery, and the case gives no named supplier or route.
The helper uses European production and road freight as a proxy for the
Chinese supply. The other capture reagents remain separate. These approvals
bring the open supplier counts from 14 to 10 for conventional gasification
and from 20 to 11 for gasification with capture.
`Messer China bulk liquid nitrogen delivery <https://www.messergroup.cn/en/supply/bulk>`_,
`Qiaoyuan gas supply and delivery prospectus <https://reportdocs.static.szse.cn/UpFiles/rasinfodisc1/202203/RAS_202203_00017E6884D6FB3FD27128AC31EFAC3F.pdf>`_.

Both published gasification workbooks buy metallurgical aluminium oxide by
kilogram. The version migrations divide that one purchase into seven regional
market shares. Each share uses the native European Bayer-process alumina
refinery. Together they keep the recorded positive mass and the workbook's
bulk-grade proxy. The native refinery uses European inputs and residue
handling and ends at the factory gate, so finished-alumina delivery and the
regional producer mix differ from the source. The approval is specific to
the two gasification inventories.
`Li et al., coal-based hydrogen in China <https://doi.org/10.1016/j.jclepro.2022.132514>`_,
`Stolz and Frischknecht, aluminium oxide inventory, section 3.2 <https://www.dflca.ch/inventories/Hintergrund/Stolz_Frischknecht_2016-Oekobilanz-Aluminium-Bauprodukte_v1.0-Web.pdf>`_.

Felder's gasification inventory lists gypsum and hard-coal ash separately.
The Swiss inert landfill takes the same gypsum mineral fraction by mass.
The mapping keeps the received mass and changes the sign to UVEK's
positive treatment demand. It applies to both reviewed workbooks. The
capture workbook's separate anhydrous liquid ammonia purchase uses the
native European regional storehouse. Its conventional production mix
and transport serve as a proxy for the generic purchase in the Chinese
case. The original gasification chapter describes molten coal slag from a
high-temperature entrained-flow gasifier. Figure 8 locates the solid
slag stream at the gasifier before syngas cleaning. Both workbooks take
that stream from the German hard-coal scenario and assign it to residual
landfill. The native German hard-coal ash treatment supplies that service
for the recorded dry mass, expressed as positive treatment demand. The
native waste is combustion ash. The glassy slag and fine syngas-cleaning
residue have different compositions and leaching. A read-only comparison
of the 12 native hard-coal ash landfill inventories found nearly identical
EF 3.1 climate scores per kilogram, with much greater variation in human
toxicity. The two scoped links use the German ash assumptions as a proxy
for the gasifier slag.

The conventional workbook has one generic wastewater treatment exchange.
The capture workbook has two exchanges to the same supplier, one of which
explicitly models treatment and release of freshwater after evaporation.
Measurements from Chinese coal-gasification plants show that raw process
wastewater can contain trace metals at levels that require specific treatment.
The Chinese environment ministry distinguishes cooling or wash water from
more concentrated wastewater from synthesis-gas processing. A Chinese
plant study gives inputs per cubic metre for its biological treatment
step. NETL's hydrogen designs instead recycle gas-contact water and
report cooling-tower discharge separately. The conventional workbook specifies
a generic treatment service at a nominal one million cubic metres per year.
The native Swiss class 4 model is close to that capacity and preserves the
recorded volume as positive treatment demand. It includes sewer infrastructure
and uses its own Swiss treatment, sludge and effluent assumptions. The
supplier comparison found material differences in carcinogenic toxicity,
ionising radiation and ozone depletion. The link covers the conventional
workbook's generic treatment choice. A Fujian plant assessment illustrates
the industrial treatment boundary. Process water passes through an on-site
biological plant before going to the industrial park's wastewater plant.
Cooling and steam-system blowdown go through a separate reuse system.
An installed-wheel replay of 105 published inventories confirmed that the
two direct waste mappings clear 33 inventories with their dependencies.
The capture workbook still needs a review of its two water returns.

The capture case also has a foreground quantity issue in the published
workbook. The return calculation in cell B36 starts with 42.24 litres of
cooling and desalinated water per kilogram of hydrogen. It subtracts an
evaporation rate stated per kilogram of captured CO₂ without multiplying
by the 15.29 kilograms of CO₂ in B32. Using the workbook's own inputs and
scaling that rate would give about 7.51 litres of freshwater return per
kilogram of hydrogen. The published exchange is about 39.97 litres. Cell
B28 also counts the 10.24 litres of desalinated water separately. Both
discharges need to be reconciled, and the cooling-water assumption in B34
needs its reference basis confirmed. The cited Argonne analysis estimates
incremental water consumption for coal power with storage and does not
identify the plant's freshwater return stream. The archive audit records
the quantity issue alongside the open wastewater supplier link. It affects
the 31 inventories that still depend on the capture workbook.
`Felder, coal-gasification inventory, Table C-23 <https://www.research-collection.ethz.ch/bitstream/handle/20.500.11850/150260/eth-30096-02.pdf>`_,
`Doka, building-material disposal <https://www.doka.ch/13_V_building_material_disposal.pdf>`_,
`IEA ammonia production routes <https://www.iea.org/reports/ammonia-technology-roadmap/executive-summary>`_,
`Simons and Bauer, section 2.3.5 <https://doi.org/10.1017/CBO9781139018036.006>`_,
`Doka, residual-waste models, section 8.3 <https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf>`_,
`Ningdong study, coarse and fine residues from entrained-flow gasification <https://doi.org/10.3390/min8050202>`_,
`Doka, wastewater plant capacity classes, Table 2.1 <https://www.doka.ch/13_IV_WastewaterTreatment.pdf>`_,
`Fujian coal-hydrogen plant assessment, sections 3.3.1 and 3.3.4 <https://sthjt.fujian.gov.cn/zwgk/ywxx/hpsp/huanpingshenpi/202511/P020260722407685708439.pdf>`_,
`Wang et al., measured trace elements in residues and wastewater of three gasifiers <https://pubmed.ncbi.nlm.nih.gov/30870753/>`_,
`China Ministry of Ecology and Environment, HJ 1302–2023, Table B.2 <https://www.mee.gov.cn/ywgz/fgbz/bz/bzwb/kxxjszn/202309/W020230926500969034590.pdf>`_,
`Chinese coal-gasification wastewater study, Tables 2–3 <https://gyscl.magtechjournal.com/CN/10.19965/j.cnki.iwt.2024-0172>`_,
`NETL fossil hydrogen study, section 4.4.14 and Exhibit 4-24 <https://netl.doe.gov/projects/files/ComparisonofCommercialStateofArtFossilBasedHydrogenProductionTechnologies_041222.pdf>`_,
`Published Premise capture workbook <https://github.com/polca/premise/blob/8a4085813b2a821db3eb741561aa612ad819ff76/premise/data/additional_inventories/lci-hydrogen-coal-gasification_CCS.xlsx>`_,
`Harto, water consumption for carbon capture and storage, slide 13 <https://netl.doe.gov/sites/default/files/event-proceedings/2014/carbon_storage/10--Christopher-Harto.pdf>`_.

Forty-five additional European lorry
inventories pass their own link checks after reviewing the refrigerant and
road inputs.
An earlier run found mismatched or ambiguous references
in 21 inventories. These affected 76 published inventories when traced
through their dependencies. The full audit confirms the 40 resolutions
documented below. Later targeted checks restored the ten exchanges whose
archived database labels made them look like missing background suppliers.
The last was the Boureima truck assembly's carbon-fibre input.
The full audit includes all
four verified native workbook counterparts, the 47 associated bus chains,
the two chains using the delivered
diethylene glycol helper and 128 passenger-car chains using the R134a helper
with or without the newly reviewed direct fuel links. It also verified the
48 bus chains using the reviewed wear helpers and the 19 inventories that
passed after fixed zero demands were excluded. It includes five verified
GaAs wafer inventory chains and the verified European zinc chloride synthesis
inventory. It also includes two EPR transformer inventories, six
control-cabinet and switchgear inventories, a
gas-to-liquid plant construction inventory, five production inventories
that use it, two US metals inventories and two inventories using the German
grid or compressed-air links. Subsequent flow-battery retirement checks
verified the electrolyte tank. Checks of the SHIFT6m
frames, USB cable and their transport verified five more inventories.
Four cobalt and tungsten recycling inventories passed the effluent-treatment
checks. Two semiconductor material inventories, the biomass-methanol supply
inventory, two wood-gasification inventories, the methanol construction
inventory and the reverse water–gas shift catalyst also passed. A
hydrogen peroxide link cleared three cobalt recycling inventories and a
sodium chloride link cleared the SHIFT6m copper(I) chloride inventory.
The full audit also verified the BAT4EVER chargers, carbon storage chains,
EDTA disodium salt, forest-residue ethanol, three photovoltaic chemical
inventories, six mounting inventories, four European photovoltaic inverters
and both polyvinyl fluoride backsheet stages. It also verified four
metallurgical-silicon inventories, silane,
four polysilicon inventories, four regional silicon mixes, four casting
inventories and four Czochralski inventories. Focused checks
verified eight wafer inventories, six regional wafer-storage inventories
and four cadmium telluride laminate inventories and their market. Four
reviewed links for the single-crystal cell supply chain cleared 24
inventories across paste, factory, cell, laminate, panel and regional
storage stages. Three reagent links cleared another 20 inventories in
the multicrystalline supply chain. Three previously reviewed direct links
cleared five more material inventories. Four direct links and an extension
of the existing wood-chip helper cleared another five inventories. Two
direct links cleared the two archived primary-aluminium tab inventories.
The native plastics factory and delivered ABS helper cleared the aluminium
busbar for a lithium–sulfur battery. A delivered copper scrap helper cleared
the bimetallic and copper busbars. Direct supplier links cleared the onshore
and offshore oil and gas wells and both diesel-generator variants. Three
direct links cleared 32 gas production inventories and 70 downstream
inventories that use them. The onshore pipeline and offshore platform
links cleared 32 crude oil production inventories, the platform itself
and 18 downstream inventories. The polycarbonate, zinc and road freight
links cleared eight photovoltaic electrical installations and 51
downstream inventories. The German and Japanese low-voltage electricity
links cleared another 27 photovoltaic installations and two downstream
inventories. The Spanish electricity link cleared two photovoltaic
installations and their two electricity-production inventories. The vessel,
maintenance and hypochlorite links cleared 43 LNG transport, evaporation
and downstream inventories. The pressure-specific pipeline links cleared
the remaining twelve consumer gas inventories from the ESU oil and gas
study, completing all 221 published chains in that group.
The scooter helper and the three direct powertrain links cleared 18
vehicle manufacturing inventories and their shared powertrain inventory.
Reusing the existing road, tyre and brake helpers cleared 18 two-wheeler
use inventories.
Restoring the original suppliers for three photovoltaic polymer
inventories also cleared the polyvinylbutyral foil that uses them.
The bicycle helper cleared conventional bicycle production and use.
The Swiss class 3 wastewater links cleared the treatment inventory and
the nitrogen trifluoride production inventory that uses it.
The micro-Si production links cleared the laminate and panel inventories
and eight downstream inventories.
The CIS laminate supplier links cleared the laminate and 171
downstream inventories in an installed-package audit.
The cadmium telluride panel recycling links cleared six recycling
inventories and 330 downstream inventories in an installed-package audit.
The CO₂ pipeline and capture-solvent links cleared five inventories
in an installed-package audit.
The deep-borehole links cleared the borehole and 48 downstream inventories
in an installed-package audit.
The ferrosilicon link cleared the non-oriented electrical steel inventory
in an installed-package audit.
The capacitor material links cleared the calcium zirconate inventory
and three C0G capacitor inventories in an installed-package audit.
The inorganic chemical link cleared the lithium–oxygen battery recycling
inventory in a targeted dry run.
The US low-voltage grid link cleared ten photovoltaic installations and
the US photovoltaic generation inventory that uses them in a targeted dry run.
The onshore wind and switchgear gas links cleared two lithium–sulfur
storage electricity inventories in a targeted dry run.
The two PVC approvals cleared the Swiss and European EPR cable
inventories in an installed-package audit.
The recovered magnesium chloride link cleared tungsten purification
and two downstream hardmetal recycling inventories in an installed-package audit.
Direct links to the native composite and film cleared the pantograph contact dome
and Brazilian sugarcane straw supply.
The native ventilation filter and ultrapure water cleared three perovskite
exhaust inventories.
The existing native liquid epoxy supply cleared the asynchronous traction motor.
Direct cast iron and rubber links cleared the Wolff lorry engine and its
locomotive adaptation.
Six supplier links cleared the Wolff lorry tyres and wheels inventory.
The native iron pellets cleared the electric pellet preheating inventory.
Direct links cleared the flow-battery acid additive, Chaerhan lithium
brine and electric-road transformer inventories. Reusing the native
diesel combustion link cleared the crude-oil extraction inventory. The
native fluid matches also cleared the two electric and hybrid lorry
auxiliary-component inventories. Native copper drawing and HDPE granulate
cleared the SHIFT6m antenna cable supply and its transport inventory.
Existing native LFP and NMC622 cells cleared the two reviewed cell
references.
Native dried silica sand and network-supplied compressed air cleared
the Pelamis sand-blasting inventory.
Existing zinc, lubricant, cast iron and wire-drawing supplies cleared the
flow-battery zinc-foil and home-storage inductor inventories.
The native fluoropolymer film cleared the vanadium flow-battery pipe inventory.
Native HDPE, copper drawing and ribbon cable cleared the bus-charger feeder cable.
The full archive run through the reviewed foreground links verified 3,024
published inventories individually and 2,205 with every identified
foreground dependency. This includes all 317 inventories already declared
against UVEK 2025. Of the 2,526 still open in that run, 819 passed
individually and had at least one blocked dependency. The audit found
1,666 distinct 3.12 supplier identities with an observed mapping gap.
It found just one observed mapping blocker and no other observed blocker
for 114 of the remaining inventories. One activated-carbon supply accounts
for 60 of those. These counts reflect the identified gaps at this stage.

The German copper indium selenide (CIS) laminate uses kilograms of
nitrogen for its urea input. The conversion preserves that quantity
on the UVEK nitrogen basis. It also keeps the archive's corrected
through-hole diode, separate freight and signed waste quantities.
`IEA PVPS 2020, table 27 <https://iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`CLIC CIS laminate <https://clic.psi.ch/datasets/photovoltaic-laminate-cis-at-plant/>`_.

Three small helpers retain native plant operations and adjust the
feedstock links for that laminate. The hydrogen sulphide helper uses
recovered refinery sulphur in place of the native mineral sulphur
withdrawal. The zinc oxide helper uses verified post-consumer zinc
stock, removes the historical iron scrap input and keeps the native
feedstock freight. The selenium helper connects the native finishing
plant to allocated copper anode slime. Its feedstock demand uses a
published selenium grade and a high-recovery scenario. Other slime
grades and joint refining allocations can change that estimate.
`ecoinvent 3.12 change report, zinc oxide production <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.12/Change%20Report%20v3.12.pdf>`_,
`Paschalidou et al., section 2.4 <https://doi.org/10.3390/su18126273>`_,
`JRC selenium factsheet <https://rmis.jrc.ec.europa.eu/uploads/CRM_2020_Factsheets_non-critical_Final.pdf>`_.

The six cadmium telluride panel recycling inventories use the original
European plant-gate caustic soda, Swiss deionised water, a Swiss mineral
waste landfill and the Swiss class 3 photovoltaic effluent treatment
proxy. The conversion keeps the total active caustic soda mass through
the ecoinvent release steps and turns signed waste outputs into positive
treatment demand. Collection freight and plastics disposal remain
separate. The conversion keeps the Serbian medium-voltage electricity
recorded in CLIC. The published source report specified the German
grid.
`IEA PVPS 2020, tables 32 and 33 <https://iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`CLIC CdTe module treatment <https://clic.psi.ch/datasets/treatment-cdte-pv-module/versions/1.0.0/>`_.

The CO₂ pipeline inventory specifies packed rock wool, inert and
mineral-wool landfill disposal, helicopter flight hours, and separate
take-off and landing cycles. It records road and rail freight directly.
The conversion uses Swiss plant-gate packed rock wool and the intended
landfill services. The helicopter helper exposes the native cruise-only
inventory in hours. The native catalog labels that reference in years,
and the source report defines it per flight hour. The conversion keeps
the original cycle count and uses the native single-engine cycle.
The European hydrogen distribution and transmission networks use those
same two services for use and maintenance. Their ecoinvent 3.7 links
migrate to the reviewed 3.12 references. The conversion preserves each
network's flight hours and separate take-off and landing cycles.
`Wildbolz, table 17 <https://www.doka.ch/CCSDiplomaWildbolz07.pdf>`_,
`Messmer and Frischknecht, section 3.2 and tables 3.2 and 3.5 <https://www.dflca.ch/inventories/Hintergrund/Messmer_Frischknecht_2016-LCI-Air-Transport-Services_v2.0.pdf>`_.

The Volkart capture solvent uses liquid dimethyl sulfate, virgin
triethylene glycol and conventional methanol. All three links use
native production at the plant gate and keep the separately recorded
road and rail delivery. The split ecoinvent methanol entries retain
their combined mass. The native dimethyl sulfate estimate has
incomplete emissions data, and the native glycol process uses its own
co-product allocation.
`Published Volkart solvent inventory, table S3 <https://www.rsc.org/suppdata/d3/ee/d3ee03875k/d3ee03875k1.pdf>`_.

The deep-borehole conversion retains the original diesel fuel energy
per metre drilled. The historical drilling inventory and its UVEK
counterpart support that interpretation of the archived quantity.
The later ecoinvent generator link changed from electrical output to
fuel input in release 3.7. The approval applies to this archived
borehole. It also restores the original Portland cement and barite
supplies, generic drilling auxiliaries, lubricating oil and lignite.
The native barite inventory models mining and process electricity.
The later ecoinvent inventory explicitly models beneficiation.
`Wildbolz, section 4.4.2.1 <https://www.doka.ch/CCSDiplomaWildbolz07.pdf>`_,
`Terlouw et al., supplementary table 6 <https://chemrxiv.org/engage/api-gateway/chemrxiv/assets/orp/resource/item/60c7593a4c8919c972ad4d29/original/si-life-cycle-assessment-of-direct-air-carbon-capture-and-storage-with-low-carbon-energy-sources.pdf>`_,
`ecoinvent 3.7 change report, section 5.5 <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/change-report_v3-7_20200918.pdf>`_.

The non-oriented electrical steel inventory uses a ferrosilicon helper
because UVEK 2025 has no matching alloy supplier. The helper keeps the
purchased mass of the specified 75% silicon alloy. It represents
conventional Chinese production with delivery by truck. The alloy inputs use
published Chinese plant data. The UVEK inventory supplies the materials,
Chinese furnace electricity, capital equipment and waste treatment.
The scenario assumes closed-loop cooling, allocates production to the alloy
and sends captured silica fume to landfill. Direct emissions combine
independent sources. The fine-particle and aggregated PAH estimates have
limited detail for toxicity calculations. The original approval covered
the archived electrical steel inventory.
`CLIC non-oriented electrical steel, version 1.0.0 <https://clic.psi.ch/datasets/electrical-steel-production-non-oriented/versions/1.0.0/>`_,
`IMA, tables 6 and 7 <https://cdn.ymaws.com/www.intlmag.org/resource/resmgr/docs/membership_central/mg_industry_studies/IMA_Life_Cycle_Analysis_Stud.pdf>`_,
`Chinese ferrosilicon inventory, tables 1 and 4 <https://files.sciengine.com/pdfs/1007-7545/9DE56A51D4D84BB28DD9947A31C0A471.pdf>`_,
`JRC non-ferrous metals reference, tables 8.7 and 8.26 <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC107041/kjna28648enn.pdf>`_,
`Norwegian air emissions inventory, table 4.16 <https://www.miljodirektoratet.no/globalassets/publikasjoner/M704/M704.pdf>`_.

The three RAWCLIC ferromolybdenum inventories use the same ferrosilicon
recipe. Wei et al. specify a 75% silicon alloy for the U.S. and Chinese
charges. The workbooks record purchased alloy mass and separate aluminium
and iron inputs. The Chinese procurement proxy uses its own freight and
production assumptions. The underlying study assumes local auxiliary
supplies.

The underlying study also specifies iron pellets and quicklime for the
charge. The workbook represents the pellets with crude iron ore and uses
the older packed lime label that was renamed to packed limestone in
ecoinvent 3.11. The reviewed mapping supplies native iron pellets and
packed quicklime. The native pellet model covers beneficiation and
pelletizing, with its own feedstock, fuel and transport assumptions. The
quicklime model covers calcination, milling and packing. Native European
prepared scrap includes collection, sorting and pressing. The existing
network-air supply delivers air at 800 kPa gauge. All five mappings keep
the workbook quantities, including the two separate sets of inputs in the
U.S. primary-mine inventory. The installed-wheel audit checked fourteen
inventories and confirmed eleven newly complete chains.
`RAWCLIC ferromolybdenum workbook, sheets PR1, PR2 and PR3 <https://zenodo.org/records/15075067/files/Mo_LCIs_BW_Final_v1.xlsx>`_,
`Wei et al., process data, Table 4 and supplementary Table 4 <https://doi.org/10.1007/s40831-019-00260-8>`_,
`Ecoinvent 3.11 change report, section 10.3 <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf?hsLang=en>`_,
`FOEN, pellet production and scrap preparation <https://www.bafu.admin.ch/dam/en/sd-web/jJ0hrb9-EBjK/life-cycle-inventories-of-steel-and-iron-processes.pdf>`_.

The capacitor engineering inventories use native UVEK metallic nickel,
and the barium titanate inventory uses the native European titanium dioxide
mix. These are bulk material links. The inventories use nominal material
amounts and do not specify a nickel paste or a titanium dioxide powder
assay. The target mix uses different industrial production shares and
ends at the plant gate. The published inventories keep their own ceramic
processing, electrode material quantities and waste assumptions.
`KEMET ceramic capacitor material declarations <https://yageogroup.com/content/Resource%20Library/Material%20Declaration/MCD-Ceramic.pdf>`_,
`Murata, multilayer ceramic capacitor manufacture <https://article.murata.com/en-eu/article/basics-of-capacitors-3>`_,
`CLIC barium titanate inventory <https://clic.psi.ch/datasets/barium-titanate-production-for-capacitors/versions/1.0.0/>`_.

The six SHIFT6m surface-mount capacitor models buy bulk titanium dioxide,
uncoated flat glass, barite and metallic palladium. UVEK's own capacitor
inventory uses the same four suppliers for these materials. Both archived
titanium dioxide branches use the European plant mix. Both glass branches
use uncoated European float glass. The conversion keeps the original
combined masses and the separate component production effort and freight.
The barite inventory uses generic mining inputs and a different boundary
for beneficiation and delivery. The native palladium stock has its own
primary and recycled mix and freight profile. The comparison found lower
climate impacts for the native palladium and for the titanium dioxide
branch assigned to the rest of the world in the archive. The approvals
apply to the six reviewed capacitor models. Those models and all six
linked road delivery inventories pass with their dependencies.
`SHIFT6m original process files <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_,
`Schomberg et al., SHIFT6m study <https://doi.org/10.54175/hsustain4010003>`_,
`UVEK ICT inventories, Table 8.4-17 <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_.

The replacement inventory specifies an intercontinental flight from
Hangzhou to Frankfurt and gives no carrier or aircraft type. A mixed
passenger and cargo service on that route was licensed in 2020 and flew
during the modelling period. The route-specific approval uses native
long-haul cargo carried on passenger flights. It preserves the original
tonne-kilometres and the three separate road legs. The native model uses
European fleet, load and airport assumptions. The archive's global market
also includes dedicated cargo flights and other distances. The repair
inventory and its component supplier both pass the targeted dry run.
`SHIFT6m repair process and transport notes <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_,
`Civil Aviation Administration of China, route licence 16 <https://www.caac.gov.cn/XXGK/XXGK/TZTG/202011/P020201109611832713352.pdf>`_,
`China Civil Aviation News, MU7157 service in September 2022 <https://finance.sina.com.cn/jjxw/2022-09-12/doc-imqmmtha6998030.shtml>`_,
`UVEK air transport inventory, section 5.2 and table 5.1 <https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Mobility/735_aircraftTransport_2021_v1.2.pdf>`_.

Eleven additional SHIFT6m supply, repair and use inventories specify
air freight from China to Frankfurt in the original process files.
They use the native long-haul service with their recorded tonne-kilometres
and separate road legs. The five-year use scenario retains all eight
individual air freight exchanges. The display replacement names Hangzhou
in its foreground notes and Shanwei in the flight row. Both imply the
same long-haul service class. The conversion keeps the archived flight
quantity. Carriers and flight-specific load factors use the generic
UVEK assumptions.
`SHIFT6m original process files <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_,
`Published CLIC archive, SHIFT6m long-haul freight records <https://zenodo.org/records/24278693>`_.

The six SHIFT6m through-hole tantalum capacitor models use native UVEK
capacitor-grade tantalum powder and the same material proxies as the
published UVEK capacitor inventory. The mapping retains the contained
manganese basis of the metallic manganese proxy for manganese dioxide,
the generic inorganic chemical proxy for antimony oxide and the historical
tetrafluoroethylene proxy for PTFE. Both liquid epoxy branches keep their
recorded mass and use the native European plant inventory. Both pig-iron
branches retain their mass with the native global blast-furnace supply.
Those suppliers have their own production and allocation assumptions and
end before finished-resin or finished-iron delivery. Capacitor production
effort and transport remain separate. The native powder uses primary ore
and regional storage and gives higher climate impacts in the comparison.
The older specialty manganese proxy gives lower climate impacts. These
approvals cover the six named models. All six and their road and sea
delivery inventories pass with their dependencies. The superseded pending
pig-iron recipe has been removed from the packaged resources.
`SHIFT6m original process files <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_,
`Hischier et al., original capacitor model, Tables 6.7 and 6.11 <https://www.scribd.com/document/1070780233/2007-LCI-Electric-and-Electronic-Equipment-Hischier>`_,
`UVEK ICT inventories, Table 8.4-19 <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_.

The calcium zirconate inventory buys dry precipitated calcium carbonate.
Its scoped helper uses native hydrated lime, liquid carbon dioxide,
utilities and bulk road delivery. Public operating ranges and the
precipitation mass balance cover drying, water, mineral residues and
vented carbon dioxide. The helper uses an estimated drying duty and
processing electricity. Site-specific dust and particle-grade data are
limited. The separately reviewed wet scrubbers use their ground limestone
recipe for neutralisation. Calcium zirconate also uses native zirconium
oxide at the Australian plant gate. The capacitor waste links use native
Swiss hazardous-waste incineration. These two direct links use native
plant and treatment assumptions in place of the source's market delivery.
BrightPath preserves the reagent mass and turns signed waste output into
positive treatment demand.
`CLIC calcium zirconate inventory <https://clic.psi.ch/datasets/calcium-zirconate-production-for-capacitors/versions/1.0.0/>`_,
`Solvay high-purity calcium carbonate applications <https://www.solvay.com/en/chemical-categories/rare-earth-and-metal-oxides/barium-and-strontium/high-purity-products>`_,
`JRC inorganic chemicals reference, section 7.12 and Table 7.77 <https://bureau-industrial-transformation.jrc.ec.europa.eu/node/42>`_,
`UNIDO industrial opportunity study, Annex A15 <https://downloads.unido.org/ot/48/19/4819516/15001-20000_17160.pdf>`_.

The lithium–oxygen battery recycling inventory uses the native global
average inorganic chemical supply for its generic hydrometallurgical
auxiliary. The inventory specifies sulfuric acid and hydrated lime
separately. The plant-gate supplier uses a different chemical mix.
The link is limited to that inventory and preserves its recorded
kilograms of chemical and signed battery waste reference.
`CLIC lithium–oxygen battery recycling inventory <https://clic.psi.ch/datasets/treatment-of-lio2-battery-for-recycling/>`_,
`Wang et al. (2020) <https://doi.org/10.1016/j.jclepro.2020.121339>`_,
`Deng et al. (2017) <https://doi.org/10.1016/j.jpowsour.2017.01.036>`_.

Ten generic US rooftop and facade photovoltaic installations take their
one-off erection electricity from the native US low-voltage grid. The
national mix represents the study's country-level installation scenario.
It uses 2023 data and includes grid losses and distribution infrastructure.
The archived supplier uses the Western Interconnection, so the regional
generation mix changes. The approval is limited to these construction
exchanges and preserves the purchased kilowatt hours, equipment and
transport. The photovoltaic generation inventory keeps its original
installation shares and energy yield.
`IEA PVPS 2020, section 3.10 and Table 51 <https://iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`UVEK 2025 electricity mixes report <https://www.aramis.admin.ch/Texte/?ProjectID=60027&Sprache=en-US>`_.

The lithium–sulfur storage scenario buys electricity produced by 1–3 MW
onshore turbines. UVEK's 2.3 MW European wind-farm inventory supplies the
recorded kilowatt hours and includes the farm's cables and substation.
It uses European wind conditions and newer equipment assumptions in
place of the archived German model. The archived downstream voltage
transformation stays in the foreground. The medium-voltage delivery
inventory also buys liquid sulphur hexafluoride from the existing UVEK
supply. Its separately reported gas release and network infrastructure
remain as published. Both approvals apply to these specific electricity
inventories.
`Wickerts et al., supporting information, Tables S31 and S39 <https://doi.org/10.1021/acssuschemeng.3c00141.s001>`_,
`UVEK wind energy inventories, sections 4.1 and 4.3 <https://www.aramis.admin.ch/Default?DocumentID=73552&Load=true>`_.

The 16 country production tables name two plant-gate chemical proxies
and a Swiss disposal proxy for mineral scale from extraction equipment.
The audit matched the original quantities and signs across 32 onshore
and offshore natural gas inventories and 32 crude oil inventories.
The UVEK chemical proxies keep the published kilogram demands and the
separate freight. The disposal proxy represents surface or trench
disposal without leakage. The later global market mainly represents
interim storage, with other treatments. The direct link restores the
study's original disposal model and turns the negative waste volume
into positive treatment demand.
`Meili et al., section 11.1 and the country production tables <https://esu-services.ch/fileadmin/download/publicLCI/meili-2021-LCI%20for%20the%20oil%20and%20gas%20extraction.pdf>`_.

The study specifies the native European onshore oil pipeline by kilometre
and names the cast iron, de-icing-resistant concrete, Norwegian
metallurgical-grade silicon and European zinc suppliers for its offshore
platform. The direct links preserve the original quantities and separate
platform freight. For the platform's discarded concrete, the native
Swiss construction landfill is the documented successor to the older
inert landfill inventory. It adds modelled landfill emissions and
retains site construction and operation. BrightPath preserves the waste
mass and converts the negative waste reference to positive disposal
demand.
`Meili et al., table 6.4 and the country production tables <https://esu-services.ch/fileadmin/download/publicLCI/meili-2021-LCI%20for%20the%20oil%20and%20gas%20extraction.pdf>`_,
`Doka, section 5.1 and table 5.1 <https://www.doka.ch/05_InertLandfillsDoka2020.pdf>`_.

The original photovoltaic inventories specify European plant-gate
polycarbonate and primary zinc at regional storage. The ecoinvent
release steps split the polycarbonate among three European producers.
All three direct UVEK links use the same native European supplier and
preserve the total resin mass. For the reviewed Euro IV lorry inputs,
UVEK uses a 26 tonne regional vehicle. The conversion retains the
recorded tonne-kilometres, including the 3 kWp inventory's own road
freight quantity, and the independent rail freight.
`Jungbluth et al., tables 11.30 and 11.31 <https://www.dflca.ch/inventories/Hintergrund/Jungbluth_et_al_2012-LCI-Photovoltaics_v1.1.pdf>`_,
`CLIC 3 kWp electrical installation <https://clic.psi.ch/datasets/photovoltaics-electric-installation-for-3kwp-module-at-building/versions/1.0.0/>`_.

The photovoltaic installation inventories use German, Japanese or Spanish
low-voltage electricity for mounting. UVEK's national consumption
mixes retain the delivered kilowatt-hours and account for distribution
losses. UVEK models low voltage as a step down from medium voltage.
The ecoinvent markets also include generation connected directly to
low voltage. The Spanish 569 kWp installation uses its own recorded
electricity amount, which matches its reported waste heat. Six
installations with reviewed electricity still depend
on other inventories that need supplier review.
`IEA PVPS inventory documentation <https://iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`UVEK 2025 electricity mix model, step 24 <https://www.bafu.admin.ch/dam/en/sd-web/sk1lTsVsPFP8/report_update_lci_electricity_mixes.pdf>`_.

The original LNG study uses a generic freight vessel and a lifetime
repainting proxy. The links restore those suppliers for six shipping
inventories. The vessel represents generic hull construction, and the
maintenance service covers repainting. Ship operation, port and bilge
treatment remain separate foreground demands. The six shipping and six
evaporation inventories record kilograms of 15% sodium hypochlorite
solution. Their later supplier label refers to active ingredient. The
direct UVEK supplier uses kilograms of solution, so the conversion keeps
the recorded mass and reports the basis correction.
`Bussa et al., table 4.13 and LNG country inventories <https://esu-services.ch/fileadmin/download/publicLCI/bussa-2021-LCI%20for%20the%20gas%20distribution.pdf>`_.

The Swiss and European gas consumer inventories use the study's Swiss
pipeline proxies for both pressure levels. The links preserve the
original pipeline length per unit of gas and retain the separate
compression energy and leakage. The high-pressure UVEK pipeline
includes landfill disposal of removed pipeline material. The older
low-pressure model includes disposal of bitumen and mixed plastic.
The later ecoinvent models account separately for removed steel and
concrete.
`Bussa et al., chapters 5 and 6 and the Swiss and European consumer inventories <https://esu-services.ch/fileadmin/download/publicLCI/bussa-2021-LCI%20for%20the%20gas%20distribution.pdf>`_.

Ten published inventories buy Swiss high-pressure natural gas as a fuel
or feedstock. The native Swiss consumer supply covers the same delivered
gas function, with its own import mix, pipeline infrastructure, compression
and leakage assumptions. Ecoinvent 3.8 used a normal cubic metre at
0 °C. The 3.8 to 3.9 migration adjusts that volume to the standard
conditions at 15 °C. The UVEK link converts it back to normal volume and
then uses the native net calorific value of 36 MJ per normal cubic metre.
This preserves the gas quantity through both conversions. Combustion and
vehicle refuelling remain separate from this supply. The link was verified
on all ten gas inputs. Other suppliers in those inventories require their
own checks.
`Ecoinvent fuel overview <https://support.ecoinvent.org/fuels>`_,
`Meili et al., section 5.2.1 <https://esu-services.ch/fileadmin/download/publicLCI/meili-2022-LCI%20for%20the%20oil%20and%20gas%20extraction.pdf>`_,
`IEA and Eurostat natural gas reporting instructions <https://iea.blob.core.windows.net/assets/ab4b8b34-0e5e-47eb-b903-5d7fc2cf9289/MGS_instructions_2026.pdf>`_.

The CLIC scooter and motorcycle manufacturing inventories use a 50 cc
scooter as a proxy for parts of the vehicle and model delivery from China
to Europe separately. A helper combines native UVEK scooter supply and
end-of-life treatment. It subtracts the exact overseas shipment included
in the native scooter supply to avoid counting the finished-vehicle
shipment twice. It keeps the recorded number of scooter units and the
other manufacturing inputs.
`Sacchi and Bauer, sections II.G and II.I <https://zenodo.org/records/7788737>`_,
`Leuenberger and Frischknecht, table 1.16 and the end-of-life inventory <https://esu-services.ch/fileadmin/download/leuenberger-2010-TwoWheelVehicles.pdf>`_.

The shared motorcycle powertrain uses the factory-gate polyphenylene
sulfide and lubricant specified in the original inventory. UVEK supplies
both on the original kilogram basis. The archived model treats plastic
fabrication rejects as mixed waste. The direct UVEK treatment link keeps
their mass, converts the negative waste reference to positive demand,
and represents Swiss municipal incineration with energy recovery.
`Notter et al., supporting information <https://doi.org/10.1021/es903729a.s001>`_,
`FOEN, plastics disposal in Switzerland <https://www.bafu.admin.ch/en/plastics>`_.

The original vehicle model uses passenger-car tyre and brake profiles
for particle composition in both cars and two-wheelers. Each vehicle
inventory keeps its own wear mass per kilometre. The same reviewed
European wear helpers apply when the foreground refers directly to the
European treatment process. The two-wheeler road link reuses the UVEK
Swiss construction and European removal helper on a metre-year basis.
The native road model accounts for discarded materials differently.
Independent road maintenance stays in the foreground where the
original study includes it.
`Sacchi and Bauer, section II.C.2 and table 16 <https://zenodo.org/records/7788737>`_,
`Carculator, abrasion emissions <https://carculator.readthedocs.io/en/latest/modeling.html#abrasion-emissions>`_.

The conventional urban bicycle foreground scales the original 17 kg
stock model to 12 kg and separately accounts for delivery by road and
sea. A helper uses the native UVEK stock model and subtracts both
delivery exchanges included in it. This keeps the original foreground
mass, transport and separate maintenance.
`Sacchi and Bauer, section II.E and table 25 <https://zenodo.org/records/7788737>`_.

The photovoltaic polymer inventories specify European 8 bar compressed
air, a plant-gate organic chemical proxy and Swiss treatment of
unpolluted process water. The polyvinyl alcohol inventory specifies
Swiss regional-storage methanol, European plant-gate methyl acetate and
European plant-gate caustic soda. The ecoinvent release steps split
these three reagent demands among regional markets. The UVEK links
restore the original suppliers, retain the total reagent masses and
keep the study's separate freight. For polyvinylbutyral powder, the
native water supplier covers decarbonisation by kilogram, including
treatment of its own process residuals. The archived foreground
separately treats its used water.
`Jungbluth et al., tables 15.15, 15.16 and 15.20 <https://treeze.ch/fileadmin/user_upload/downloads/PublicLCI/jungbluth-2012-LCI-Photovoltaics.pdf>`_.

The archived nitrogen trifluoride wastewater inventory uses the original
Swiss class 3 treatment plant and models the sewer network, sludge
incineration, and ash-landfill infrastructure and operation separately.
The links retain those demands and the original cement and caustic soda
proxies. The recovered heat and electricity retain their negative
quantities. UVEK assigns incineration burdens to waste treatment, so
these two recovered-energy exchanges carry no avoided burden. The source
reuse markets include some suppliers with allocated burdens.
`Jungbluth et al., section 15.9.6.7 <https://treeze.ch/fileadmin/user_upload/downloads/PublicLCI/jungbluth-2012-LCI-Photovoltaics.pdf>`_,
`Doka, wastewater treatment <https://www.doka.ch/13_IV_WastewaterTreatment.pdf>`_,
`Doka, waste incineration allocation <https://www.doka.ch/13_II_WasteIncineration.pdf>`_.

The micro-Si laminate and panel inventories retain separate demands for
deionised water, decarbonised water and 7 bar compressed air. The
Jakobsberg link supplies useful heat from the same small cogenerator
and uses exergy to allocate its burdens between heat and electricity.
The detergent exchange retains the original mass of 50% zeolite
slurry. The hydrogen link restores the original plant-gate supply.
Separate incoming freight, return freight for scrap, wastewater and
nonhazardous rubber disposal keep their recorded quantities.
`CLIC micro-Si laminate <https://clic.psi.ch/datasets/photovoltaic-laminate-micro-si-at-plant/>`_,
`CLIC micro-Si panel <https://clic.psi.ch/datasets/photovoltaic-panel-micro-si-at-plant/>`_.

The oil and gas study names 52.5 Portland cement, processed barite,
processed bentonite, lignite from the mine, organic and inorganic chemical
proxies, and lubricating oil. UVEK supplies the named materials. The well
inventories retain their separate road and rail freight. The chemical
proxies follow the published study's original selections and UVEK uses
its own ingredient mixes and conventions. Both diesel-generator variants
use the study's European regional-storage diesel and factory-gate
lubricant. UVEK's fuel supply includes biodiesel. The archived fuel
quantity and the two distinct combustion-emission inventories stay as
published.
`Meili et al., oil and gas life cycle inventories, tables 6.2, 6.3 and 9.7 <https://esu-services.ch/fileadmin/download/publicLCI/meili-2021-LCI%20for%20the%20oil%20and%20gas%20extraction.pdf>`_.

The three lithium–sulfur busbars buy generic ABS insulation and allocate a
fraction of a plastics processing factory. The native European factory
covers the same infrastructure, including the hall, multistorey building,
machinery and internal roads. The delivered ABS helper buys one kilogram of
native European granulate per kilogram supplied. It adds the JRC's public
ABS delivery scenario for domestic and imported resin using native road,
rail, barge and container freight. The study uses European production
electricity for its base case. The helper also uses European resin
production as a proxy for the imported material.
`Wickerts et al., study and supporting information, section S3.7 <https://doi.org/10.1021/acssuschemeng.3c00141.s001>`_,
`JRC plastics case study draft, section 10.4.2.4 and table 10.5 <https://eplca.jrc.ec.europa.eu/permalink/PLASTIC_LCI/Plastics%20LCA_Report%20II_LCA%20Case%20Studies_2020.06.03.pdf>`_.

The bimetallic and copper busbars and the lithium–sulfur battery's
high-voltage system all buy sorted copper scrap alongside cathode copper
and metalworking. They share the existing delivery helper. It supplies
one kilogram of allocated scrap stock and adds the 43 km road journey
reported for purchased scrap in the Altech declaration. The UVEK
European articulated lorry fleet represents that regional journey.
The Polish shaft and flash smelter inventories use the same helper for
purchased copper scrap. The original study specifies scrap as a furnace
input, and KGHM describes its group's scrap supply. The 43 km road trip
is a European delivery proxy. The study does not specify the smelters'
scrap routes. The direct compressed-air and coke links keep the archived
8 bar gauge air volumes and solid coke energy. Separate blast, air and
oxygen entries retain their published modelling roles. The flow-battery
stack and periphery inventories send copper out for electrolytic refining.
They still need a treatment supplier with a reference per kilogram of
scrap accepted. The existing purchased-scrap helper supplies material
and freight for a different use.
`Altech declaration, inbound transport table 4 <https://www.rskdatabasen.se/infoDocs/EPD/EPD_0001601.pdf>`_,
`Copper environmental footprint rules, table 19 <https://internationalcopper.org/wp-content/uploads/2024/06/1.-Copper-OEFSR.pdf>`_,
`Wickerts et al., supporting information section S3.8 <https://doi.org/10.1021/acssuschemeng.3c00141.s001>`_,
`Kulczycka et al., Polish smelter inputs, Table S3 <https://doi.org/10.1111/jiec.12369>`_,
`KGHM integrated report, scrap procurement <https://raportcsr2022.kghm.com/en/governance-and-ethics/sustainable-and-ethical-supply-chain/>`_,
`Weber et al., flow-battery recycling tables S33 and S36 <https://zenodo.org/records/10589869>`_.

Both Głogów smelters use the existing high-pressure gas supply to Polish
industrial customers. The conversion uses 36 net megajoules per archived
standard cubic metre to retain fuel energy. It keeps the separate heat
services and the flash inventory's recorded emissions. The gas is supplied
up to the factory connection. The native import mix uses a more recent
year than the furnace studies, with UVEK assumptions for infrastructure,
compression and leaks. The flash furnace's approval carries its own unit
factor so the same background source can continue to serve the separately
reviewed synthetic-diamond methane feedstock use.
`Kulczycka et al., furnace fuel volumes, Table S3 <https://media.springernature.com/original/springer-static/esm/art:10.1111%2Fjiec.12369/MediaObjects/44498_2016_2002009_MOESM1_ESM.pdf>`_,
`RAWCLIC copper workbook <https://zenodo.org/records/15075067/files/Cu_LCIs_BW_Final_v2.xlsx>`_,
`Bussa et al., high-pressure gas distribution <https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf>`_.

The two Polish foregrounds also document material proxy errors. The shaft
inventory represents sodium lignosulfonate with sodium cumenesulfonate.
The flash inventory represents copper matte with copper sulfate. These
two links still need a supplier for the material the study specifies.
The flash furnace also uses two copper-anode market exchanges for different
inputs. Table S3 and the workbook quantities identify row 12 as blister
copper and row 14 as semi-finished copper products. The shaft furnace's
single anode exchange represents semi-finished products. UVEK 2025 has a
blister-copper supplier at a primary smelter, which is a candidate for the
flash furnace's row 12. That row still needs separate identification and
review. The published table does not specify a composition or grade for
the semi-finished products.
`Kulczycka et al., Table S3 <https://media.springernature.com/original/springer-static/esm/art:10.1111%2Fjiec.12369/MediaObjects/44498_2016_2002009_MOESM1_ESM.pdf>`_,
`RAWCLIC copper workbook <https://zenodo.org/records/15075067/files/Cu_LCIs_BW_Final_v2.xlsx>`_,
`CLIC shaft furnace inventory <https://clic.psi.ch/datasets/copper-production-and-refining-cathode-pyrometallurgical-shaft-furnace/versions/1.0.0/>`_,
`CLIC flash furnace inventory <https://clic.psi.ch/datasets/copper-production-and-refining-cathode-pyrometallurgical-flash-furnace/versions/1.0.0/>`_.

The aluminium-tab inventories buy primary ingot through a wrought-alloy
market link and record casting infrastructure and sheet rolling separately.
The source market link supplies generic primary ingot. The native European
primary-ingot data cover casting through the plant gate, with different
electricity and material inputs. Its source study covers several ingot
shapes and uses. The tab inventories specify no alloy grade. The approval
retains both foreground service purchases and the original quantities.
`CLIC aluminium tab <https://clic.psi.ch/datasets/tab-aluminum/>`_,
`CLIC aluminium tab variant <https://clic.psi.ch/datasets/tab-aluminum-2/>`_,
`European Aluminium Association, cast-house inventory section 3.1.4 <https://european-aluminium.eu/wp-content/uploads/2022/10/environmental-profile-report-for-the-european-aluminium-industry.pdf>`_.

Fourteen additional battery inventories use the existing UVEK sheet-rolling
service. They buy aluminium stock separately and specify rolling on a
kilogram basis for collectors, tabs, pouches, module packaging or cell
assembly. The native mill models hot and cold rolling, make-up material
and scrap handling. Its energy and processing assumptions differ. The
conversion preserves the archived rolling quantities and the separate
metal, resin, freight and other demands.

The LFP and LTO cathode current collectors still need a supplier for
primary ingot from the IAI Asian region excluding China and the Gulf
states. Both foregrounds buy the ingot by kilogram and specify rolling
separately. The native finished-collector foil already includes rolling,
uses a wrought-alloy production mix and adds chemical treatment and freight.
The native plant-gate ingot supplies the right material form. It draws on a
UVEK aluminium-industry electricity model that includes 17% hard coal and
54% hydropower. The public IAI 2019 survey for Other Asia reports 97% coal
and 3% hydro, rounded, with participating producers from India, Kazakhstan
and Türkiye. Its measured electrolysis electricity demand is about
14.9 kWh per kilogram of liquid aluminium, close to UVEK's 14.88 kWh.
The generation mix accounts for the main mismatch in electricity supply.
In a sensitivity check with the exact UVEK inventories, replacing only the
smelting and casting power generation with the reported coal and hydro shares
raised the ingot's climate-change score from 8.91 to 24.2 kg CO₂ equivalent
per kilogram. The check used the native Indian hard-coal plant and European
hydropower, and retained the native transmission losses. This tests the
scale of the power difference using available generators.
The published UVEK inventory also assigns 7 kg of inert landfill demand per
kilogram of liquid aluminium. Its underlying report repeats that quantity.
The IAI survey reports individual smelter waste streams on a kilogram-per-tonne
basis. Removing this line in a separate sensitivity check changed the
climate score by 0.1% and the freshwater eutrophication score by 6.7%.
The landfill quantity needs a source-unit check before inheriting the UVEK
smelter inventory in a regional helper. Both collector links remain open.
`CLIC LFP current collector <https://clic.psi.ch/datasets/cathode-current-collector-lfp/versions/1.0.2/>`_,
`CLIC LTO current collector <https://clic.psi.ch/datasets/cathode-current-collector-lto/versions/1.0.2/>`_,
`CLIC published battery inventories <https://zenodo.org/records/24278693>`_,
`International Aluminium Institute, 2019 LCI report, table 2 and Appendix A <https://international-aluminium.org/resources/2019-life-cycle-inventory-lci-data-and-environmental-metrics/>`_,
`Stolz and Frischknecht, liquid aluminium inventory, table 3.5 <https://www.dflca.ch/inventories/Hintergrund/Stolz_Frischknecht_2016-Oekobilanz-Aluminium-Bauprodukte_v1.0-Web.pdf>`_.

The three BAT4EVER nickel-tab variants use a generic Class I nickel
market to model their specified 99.99% nickel and account for sheet
rolling separately. The 99.5% UVEK plant-gate nickel approval was
withdrawn for these tabs. The published specifications still require
a suitable high-purity supply.
`BAT4EVER workbook, sheet 7.Cell container <https://zenodo.org/records/12724732>`_.

The CLIC methanation catalyst uses refined nickel and AlMg3 as a material
proxy. Both links use existing UVEK plant-gate inventories and retain the
published metal masses. The native inventories use their own metal supply
and omit finished-material delivery. The same nickel inventory supplies
the nominal heater alloy in the Li–O2 pack, the metal input for sodium-ion
battery nickel plating, and the elemental nickel proxy for a DFN lead-frame
package. The conversion preserves the separate material, processing and
emission exchanges. The native nickel inventory is historical and uses a
different purity label, sourcing and allocation.
`CLIC methanation catalyst <https://clic.psi.ch/datasets/production-of-nickel-based-catalyst-for-methanation/>`_,
`CLIC Li–O2 pack packaging <https://clic.psi.ch/datasets/pack-packaging-for-li-o2-battery/>`_,
`CLIC nickel plating <https://clic.psi.ch/datasets/nickel-plating/>`_,
`GaN package material study, table 5 <https://www.mdpi.com/2071-1050/16/2/901>`_.

The Li–O2 pack still needs a supplier for its aluminium lost-wax
casting workload. The foreground buys the metal and plant share
separately. UVEK's casting plant reference supplies infrastructure,
and its sheet-rolling reference supplies a different process. The
legacy 3.9 helper depends on licensed inventory quantities. An
independently documented casting service would need the mould and
wax operations, energy and treatment of casting losses per kilogram
of work.
`CLIC Li–O2 pack packaging and casting exchange <https://clic.psi.ch/datasets/pack-packaging-for-li-o2-battery/>`_.

The Li–O2 thermal pad (1155) retains the European glass fibre and German
electronic-grade silicon specified in the original recipe. The two
supplier links preserve the recorded masses and keep ABS, moulding and
freight separate. The native glass plant uses its own materials and
furnace inputs. The silicon plant uses its own energy and allocation
between coproducts. The approval keeps the study's silicon filler proxy.
The actual filler grade remains unspecified. The pad and its
cooling-system parent (1150) pass with their identified dependencies.
`Ellingsen et al., supplementary Table S44 <https://media.springernature.com/original/springer-static/esm/art%3A10.1111%2Fjiec.12072/MediaObjects/44498_2014_1801016_MOESM1_ESM.pdf>`_,
`Published CLIC archive, records 1150 and 1155 <https://zenodo.org/records/24278693>`_.

The Mont Soleil inverter (464) reuses the German electronic-grade
silicon and Swiss polyethylene incineration used in the corresponding
UVEK inverter. The original suspension PVC purchase splits into five
suppliers during version migration. The European plant supplies their
combined mass as suspension resin. That link ends at the plant gate,
with the foreground's recorded road and rail freight kept separately.
The native Euro IV lorry provides the specified vehicle class and
regional transport service.

In the archived inverter, the original varnish amount is on an active
mass basis. The ecoinvent version migrations carry that amount through
to an exchange labelled as 53% varnish in water. The corresponding UVEK
inverter uses the same original quantity, and its varnish supplier
documents a 100% inventory basis. The scoped mapping carries the original
active mass directly to that supplier. The approval covers this
documented inverter use.
`Published CLIC archive, record 464 <https://zenodo.org/records/24278693>`_.

The archived material quantities and separated waste masses for the
Mont Soleil open-ground structure (480) match its UVEK counterpart.
Swiss refinery bitumen supplies the specified petroleum pitch. The
European PVC resin represents the five migrated branches of the original
suspension-grade purchase and preserves their combined mass. The recorded
road freight keeps its Euro IV vehicle class. The ecoinvent upgrades
convert the original active binder amount to a wet solution. The approved
binder factor restores the active mass recorded in the historical mounting
inventory.

The UVEK waste links route concrete to construction landfill and
reinforcement to sorting. The fibreboard, polyurethane, PVC and
polyethylene/polypropylene services collect and incinerate the separated
materials with Swiss assumptions. For PVC this restores the local
incineration scenario and replaces the generic market's dumping and open
burning branches. The replay checks the original material quantities and
keeps both separate polyethylene/polypropylene disposal exchanges.
`Published CLIC archive, records 377, 447 and 480 <https://zenodo.org/records/24278693>`_.

The sodium-ion battery nickel-plating inventory buys deionised rinse water
and sends the matching water volume to an average European wastewater
service. The existing UVEK class 3 sewage inventory provides treatment and
sewer service per cubic metre. The link preserves the volume, converts the
waste-treatment sign and keeps the separate nickel releases and residue.
UVEK uses a Swiss plant and its own influent and sludge assumptions. The
approval covers the generic wastewater service represented in the published
model. The plating bath chemistry and onsite pretreatment are unspecified.
The installed-package audit verified the plating inventory. Nine dependent
battery inventories still have other supplier gaps.
`CLIC nickel plating v1.0.1 <https://clic.psi.ch/datasets/nickel-plating/versions/1.0.1/>`_,
`Zhang et al., inventory_chemical sheet, rows 137–148 <https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx>`_,
`ecoinvent wastewater treatment documentation <https://support.ecoinvent.org/waste-management-and-recycling>`_,
`Doka, wastewater treatment inventory <https://www.doka.ch/13_IV_WastewaterTreatment.pdf>`_.

The battery-container surface-cleaning inventory uses dry Solvay soda ash
from the existing European UVEK plant. The ecoinvent release migration splits
the original soda ash supplier by region. Both successor links preserve the
archived neutralising capacity by supplying 1.325 g of dry sodium carbonate
per gram of sodium hydroxide-equivalent. The native model ends at the plant
gate and uses its own production and co-product allocation. The rinse-water
volume and separate acid input remain as published. UVEK's class 3 sewage
inventory supplies the generic wastewater service, using its own influent and
sludge assumptions. The original Chordia inventory uses 10 g of dry sodium
hydroxide in 50% solution per square metre. The later Zhang workbook keeps
the dose and the caustic soda label and names soda ash as its background
source. The archive requests 1 g of neutralising capacity per square metre.
The reduction in dose remains unexplained. The conversion follows the
published CLIC scenario. The installed-package audit verified the cleaning
inventory and removed its supplier gaps from nine dependent inventories.
`CLIC surface-cleaning inventory <https://clic.psi.ch/datasets/cleaning-surface-production-for-sib-battery/>`_,
`Zhang et al., inventory_chemical sheet, rows 127–136 <https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx>`_,
`Chordia et al., supporting information, Tables S5-9 and S7-19 <https://static-content.springer.com/esm/art%3A10.1007%2Fs11367-021-01976-0/MediaObjects/11367_2021_1976_MOESM1_ESM.pdf>`_,
`USGS acid-neutralising capacity method, p. 10 <https://www.nemi.gov/methods/method_pdf/9212/>`_.

The sodium-ion battery container uses existing European UVEK inventories
for cast low-alloy converter steel, nylon 6 resin and average rail freight.
The steel link keeps the mass of primary cast stock and the separate sheet
rolling, cleaning and plating. The native steel model uses its own charge,
alloying and residue assumptions. The nylon link supplies the resin specified
for the seal. The native plant-gate model excludes finished-resin delivery.
The rail link keeps each tonne-kilometre and the separate road freight.
Both rail models cover electric and diesel traction, rolling stock and track.
The native service uses a different European fleet and country mix. This
rail mapping verified all 22 archived uses of the same generic European
freight service. The installed-package audit verified the complete
container and reduced supplier gaps across 59 inventory chains.
`CLIC sodium-ion battery container <https://clic.psi.ch/datasets/21700-container-production-for-sib-battery/>`_,
`Zhang et al., inventory_chemical sheet, rows 114–126 <https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx>`_,
`FOEN steel inventories, sections 5.5 and 5.7 <https://www.bafu.admin.ch/dam/en/sd-web/jJ0hrb9-EBjK/life-cycle-inventories-of-steel-and-iron-processes.pdf>`_,
`PlasticsEurope primary nylon 6 inventory <https://plasticseurope.lca-data.com/datasetdetail/process.xhtml?uuid=c3a53e26-b87f-4d41-bffa-785fc0ca4935&version=01.00.000>`_,
`ecoinvent transport documentation <https://support.ecoinvent.org/transport>`_.

The four low-voltage battery inventories use a generic passive-electronics
mix as a proxy for the wiring harness. The conversion keeps that proxy and
the recorded mass by using the existing UVEK passive-components inventory.
Three related battery inventories also qualify for this scoped link. The
polymer links keep nylon 6 and nylon 66 separate and retain the recorded
resin mass, separate moulding and foreground freight. The native inventories
end at the factory gate. Supplier delivery contributed less than five percent
in each of the 16 EF 3.1 categories screened for the passive components alone
and for the combined passive-component and nylon purchases in each of the
four low-voltage inventories. The screening covers these purchases only.
`FOEN ICT inventories, section 8.4.30 <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_,
`Ellingsen et al., Table S38 <https://media.springernature.com/original/springer-static/esm/art%3A10.1111%2Fjiec.12072/MediaObjects/44498_2014_1801016_MOESM1_ESM.pdf>`_,
`PlasticsEurope primary nylon 6 inventory <https://plasticseurope.lca-data.com/datasetdetail/process.xhtml?uuid=c3a53e26-b87f-4d41-bffa-785fc0ca4935&version=01.00.000>`_,
`PlasticsEurope primary nylon 66 inventory <https://plasticseurope.lca-data.com/datasetdetail/process.xhtml?uuid=35d4884b-e15d-453c-8f61-5090e273678a&version=01.00.000>`_.

Six sodium-ion electrode inventories use Super C65 as a conductive
additive. The study models it with a generic furnace-black market. The
additive-to-active-material ratios in all six CLIC inventories match the
study workbook, including the two NVPF records that use different batch
sizes. The conversion keeps the recorded additive mass and uses existing
UVEK oil-furnace carbon black as the production proxy. Its inventory
uses older manufacturing and emissions estimates, ends at the factory
gate and gives no grade-specific finishing data. Active material, binders
and electrode processing remain separate.
`Zhang et al., Table 1 <https://research.slu.se/ws/portalfiles/portal/19076947/fulltext.pdf>`_,
`Zhang et al., inventory_chemical rows 18–20 and 34–36 <https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx>`_,
`WO2023054375A1, Super C65 furnace black in comparative example 6 <https://patents.google.com/patent/WO2023054375A1/en>`_.

The shared sodium-ion anode binder retains its published split of 0.7 kg
of carboxymethyl cellulose powder and 0.3 kg of styrene-butadiene on a dry
basis. The powder uses the existing UVEK European plant, with its older
manufacturing data and factory-gate boundary. The latex helper uses one
UVEK European styrene-butadiene dispersion model and three UVEK freight
services. It models European delivery with the Product Environmental
Footprint defaults for road, rail and barge. A commercial anode-binder
specification gives 46% solids. This determines the cargo mass only.
The model keeps the dry binder amount and the separate electrode mixing
water. It uses representative freight and a generic production model
for the stated battery-binder function. The binder passes against exact
UVEK 2025 with all identified dependencies.
`Zhang et al., inventory_chemical rows 59–65 <https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx>`_,
`Synthomer LITEX LB 420, total solids content <https://www.synthomer.com/Media/tds/LITEX%20LB%20420.pdf>`_,
`European Commission Product Environmental Footprint, Annex I section 4.4.3.4 <https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng>`_.

The hard-carbon inventory uses native European benzaldehyde produced
from benzal chloride. The plant-gate mapping preserves the reagent mass.
The petroleum pitch still needs a supply. The source workbook records
0.83 kg of hard-carbon output and gives the wastewater in kilograms.
The archived inventory declares one kilogram of hard carbon, keeps
the original pitch and reagent amounts, and records wastewater in
cubic metres with a magnitude equal to the workbook value multiplied
by 0.83. The intended output normalization, wastewater quantity and
treatment route remain open.
`Zhang et al., petroleum pitch precursor in section 2.2.2 <https://research.slu.se/ws/portalfiles/portal/19076947/fulltext.pdf>`_,
`Zhang et al., inventory_chemical rows 15–17, 27 and 33 <https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx>`_,
`CLIC archive, record 1318 <https://zenodo.org/records/24278693>`_.

The Sabatier methanation unit purchases generic HDPE granulate and
stainless steel for a European construction reference. The ecoinvent
3.11 to 3.12 migration splits the single global HDPE link among six
regional markets. All six links use the existing European UVEK HDPE
plant for this foreground. The conversion preserves the published
660 kg of HDPE and 5,940 kg of steel per unit. The UVEK model uses
European feedstock and energy and omits distribution of the finished
resin. The construction inventory gives no supplier country, resin
grade or delivery route.
`CLIC Sabatier unit construction <https://clic.psi.ch/datasets/sabatier-reaction-methanation-unit-construction/versions/1.0.1/>`_,
`Zhang et al., life cycle assessment of power-to-gas <https://doi.org/10.1039/C9SE00986H>`_,
`PlasticsEurope eco-profiles <https://plasticseurope.org/sustainability/circularity/life-cycle-thinking/eco-profiles-set/>`_.

Five synthetic methane inventories use the general European market for
low-pressure hydrogen as a separate feedstock. The UVEK Swiss natural gas
steam reformer represents the main supply technology in that market.
Both references supply gaseous hydrogen at about 25 bar by kilogram
without finished-hydrogen transport. The plant uses its own feedstock
and utilities and replaces the European blend of reforming and coproduct
supply. The conversion keeps the archived hydrogen, carbon, heat,
catalyst and construction demands. The coal-based route still needs a
coal-gasification supplier that preserves its associated carbon dioxide
accounting.
`CLIC cement-carbon methanation inventory <https://clic.psi.ch/datasets/methane-from-electrochemical-methanation-with-carbon-from-cement-plant/>`_,
`ecoinvent hydrogen supply specifications <https://ecoinvent.org/wp-content/uploads/2023/11/Change-Report-v3.10.pdf>`_,
`FOEN power-to-X inventory, natural gas steam reforming <https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf>`_,
`ACER European hydrogen markets, 2026 monitoring report <https://www.acer.europa.eu/sites/default/files/documents/Publications/ACER-2026-Monitoring-Report-European-hydrogen-markets.pdf>`_.

Seven residential boiler, CHP and fuel-cell inventories explicitly
specify grid-powered PEM hydrogen delivered by pipeline. The original
study and the exact UVEK 2025 counterparts use the same Swiss delivered
supplier for both useful fuel and extra gas to cover end-use losses.
The archived CLIC records use two generic hydrogen exchanges in its
place. The conversion restores the named supplier after the ecoinvent
version steps and preserves the sum of each purchase across the four
regional branches. UVEK includes compression, pipe infrastructure,
geological storage and upstream leakage. The archived end-use
emissions and equipment remain separate. The two CHP inventories also
reuse the original study's Swiss incineration service for spent mineral
oil. The conversion changes its sign once and preserves the mass.
The generic pipeline service and the hydrogen-heat carbon-capture
scenarios require separate evidence about their production route.
`Sacchi and Bauer, residential inventories and pipeline supply <https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf>`_,
`Published CLIC archive, residential heat and power <https://zenodo.org/records/24278693>`_.

The three biological methanation inventories reproduce the material
balance and operating assumptions in table 65 of the FOEN power-to-X
report. BrightPath restores that table's Swiss grid-powered PEM
hydrogen supply, which leaves the plant at 30 bar. The archived market
represents approximately 25 bar and the foreground gives no fixed
intake pressure. The same table specifies Swiss class 1 sewage
treatment. The BioCat II appendix identifies the sewage stream and
its reported volume for the demonstration case. BrightPath retains that
volume as a positive demand for the treatment service. The native
inventory includes the sewer network and the Swiss treatment and sludge
models. The original report describes the transferred sewage quantity
as uncertain.
`FOEN power-to-X study, section 4.2.3.2 and table 65 <https://www.aramis.admin.ch/Default?DocumentID=74171&Load=true>`_,
`BioCat II life cycle analysis, appendix mass flows <https://carbonstorage.io/media/project_files/Biocat_Life_Cycle_Analysis.pdf>`_,
`CLIC biological methanation using cement-plant carbon <https://clic.psi.ch/datasets/methane-from-biological-methanation-with-carbon-from-cement-plant/>`_.

The calcium-metal inventory uses packed basic refractory as a furnace-lining
allowance. The German native producer retains the packed brick supply and
the foreground's existing residue treatment. The Australian spodumene
inventory purchases soda ash for wet ore concentration. The native solid
sodium carbonate retains the dissolved reagent function. Its Hou process
allocation, sourcing and factory-gate boundary differ from the original
dense soda ash market.
`BAT4EVER source workbook, sheet 7 <https://doi.org/10.5281/zenodo.12724732>`_,
`CLIC calcium-metal inventory <https://clic.psi.ch/datasets/calcium-production-aluminothermic-reduction/versions/1.0.0/>`_,
`RAWCLIC source inventories <https://zenodo.org/records/15075067>`_,
`Greenbushes ore-processing study, section 2.5 <https://www.epa.wa.gov.au/sites/default/files/Referral_Documentation/Appendix%20E%20-%20Material%20Characterisation%20Studies.pdf>`_.

The ferroboron engineering inventory buys dry boric oxide and bulk graphite
by mass. Its notes specify native boric oxide and a generic graphite proxy
for the combined reductant and electrode carbon. The UVEK boric oxide
includes production from boric acid and uses its own estimated inputs and
emissions. The European graphite provides milled material and uses limestone
mining as a proxy. Its model covers the recorded material supply, while
electrode fabrication remains unspecified in the foreground. The ferroboron,
neodymium, praseodymium, holmium, terbium and dysprosium inventories use
the native German packed basic refractory for their generic lining allowances. The
conversion preserves the material masses and keeps the specified furnace
energy, wastes and direct releases separate.

The ferroboron inventory sends captured dry boric oxide dust to underground
disposal and sends the spent graphite and refractory to separate inert
disposal. The existing native German treatment represents the same salt mine
as the source treatment market. It includes packaging and underground
operations, with no additional collection freight. The conversion preserves
the recorded dry mass as positive treatment demand. The archived waste
classification remains an engineering assumption. In a read-only EF 3.1
screen, product delivery and waste collection each contributed less than
one tenth to the ferroboron background in every category. Replacing the
boric oxide production model had a larger effect, including changes in
acidification and freshwater ecotoxicity. These direct links apply to the
reviewed recipe. The installed-wheel audit now verifies ferroboron with
its dependencies. This clears one upstream blocker for 200 published
inventories. Those inventories still depend on other unresolved magnet
inputs.
`Published CLIC archive, records 3690–3695 <https://zenodo.org/records/24278693>`_,
`Takeuchi et al., ferroboron process examples <https://patents.google.com/patent/US7704450B2/en>`_,
`FOEN critical-metal inventory, section on boron <https://www.bafu.admin.ch/dam/fr/sd-web/kZz7icAC7FGo/bericht_r%C3%BCckgewinnung_technologiemetalle.pdf>`_,
`Jungbluth, graphite production, section 2.2 <https://www.aramis.admin.ch/Default?DocumentID=63372&Load=true>`_,
`Doka, underground disposal, sections 10.1–10.2 <https://www.doka.ch/13_III_Landfills.pdf>`_.

The five rare-earth metal recipes also use ordinary deionised process
water and buy active hydrogen fluoride for preparing dry fluoride.
The water link uses the native Swiss ion-exchange plant. The native
hydrogen fluoride model condenses HF after removing water from the gas
and is measured by active mass. It uses fluorspar and sulfuric acid for
primary production. Its European utilities and processing assumptions
replace the original market mix, including recovered HF. Generic
finished-product delivery is omitted. The five recipes also use the
native German underground treatment for the dry residues assigned
there in the foreground. Wastewater and the spent lining are separate
exchanges. In a read-only EF 3.1 screen, omitting delivery or collection
for these two suppliers had a small effect on the checked background.
The neodymium and praseodymium recipes use the native milled graphite
proxy for their combined carbon and graphite pot allowances. The links
preserve each mass and leave the foreground processing and releases
intact.

The neodymium recipe buys separated Nd₂O₃. The native Chinese process
supplies the oxide from bastnäsite and represents sulfuric-acid
processing. It uses estimated inputs and its own waste and co-product
allocation, with no finished-product delivery. Differences in the
oxide production model materially affect most of the assessed
background indicators. The link applies to the documented Chinese
oxide route. The praseodymium recipe assumes Pr₆O₁₁ and counts the
separated oxide by mass. Use the native Chinese bastnäsite supply for
that recipe. Published bastnäsite separation and commercial oxide
specifications support Pr₆O₁₁ as the nominal product. The native model
does not give a measured phase or assay. The conversion preserves oxide
mass and the foreground's reduction and fluorination steps. The native
plant uses its own processing and allocation and ends before finished
oxide delivery. The read-only comparison found a small contribution
from delivery and large differences from the production model.
`Schreiber et al., neodymium oxide and molten-salt electrolysis <https://doi.org/10.1002/adem.201901206>`_,
`Chen et al., praseodymium oxide feed <https://doi.org/10.1016/j.jelechem.2024.118724>`_,
`US Bureau of Mines, bastnäsite separation, Figure 27 <https://stacks.cdc.gov/view/cdc/236122/cdc_236122_DS1.pdf>`_,
`Chinese patent for separating rare-earth oxides in a sulfuric acid system <https://patents.google.com/patent/CN86105043A/en>`_,
`Jining Maikerui, commercial praseodymium oxide specification <https://en.jnmkr.com/productview?edit_id=22>`_,
`Hung et al., anhydrous rare-earth fluoride preparation <https://doi.org/10.1016/j.mtchem.2021.100608>`_,
`Jungbluth et al., hydrogen fluoride, section 15.1 <https://treeze.ch/fileadmin/user_upload/downloads/PublicLCI/jungbluth-2012-LCI-Photovoltaics.pdf>`_,
`IMOA, molybdenum production and forms <https://www.imoa.info/molybdenum-media-centre/facts-and-figures.php>`_,
`IMOA, metallurgical molybdenum inventory <https://www.imoa.info/download_files/HSE/LCI/IMOA_LCI_SUMMARY_Report_2024-MoMetallurgicalProducts-_FINAL-19Nov24.pdf>`_.

The three BAT4EVER salt inventories reuse the native hydrogen fluoride
plant. The masses recorded for sodium bifluoride and the two lithium
fluoride routes agree with their active HF reaction balances. The
conversion keeps the archived acid mass, the separate dilution water
and the distinct lithium carbonate suppliers. The UVEK model uses
European production and ends at the plant gate. The records specify no
delivery route for the finished acid. Sodium bifluoride now passes
against UVEK 2025 with all identified dependencies.
`Published CLIC archive, records 3841, 3845 and 3846 <https://zenodo.org/records/24278693>`_.

The neodymium and praseodymium recipes buy dry lithium carbonate to
prepare lithium fluoride. The native plant supplies the same salt
from Chilean brine. It uses its own inputs and waste treatment and
ends at the plant gate. The source market also includes hard-rock
and recovered carbonate. The conversion preserves the carbonate
mass and keeps the fluoride preparation in the foreground.

Both recipes model their cathode with bulk elemental molybdenum. The
native regional-stock inventory keeps the source's zinc-metallurgy
approximation. It replaces zinc concentrate with molybdenite and retains
the zinc supply's utilities, disposal services and co-product accounting.
Its own sourcing and distribution account for differences including
freshwater ecotoxicity and carcinogenic toxicity. The small foreground
demands limit the effect on the checked backgrounds. Industrial pure
molybdenum is made by hydrogen reduction. Both inventories use the zinc
proxy for the metal and leave cathode fabrication unspecified.

Holmium, terbium and dysprosium use the existing UVEK liquid argon as
the supply for an inert gas atmosphere. The model uses European cryogenic
air separation and purification. The scoped link preserves the mass and
ends at the factory gate. The three inventories also buy capacitor-grade
tantalum powder as a material proxy for the vessel. The native supply
keeps the powder mass, with the vessel-forming energy and allocated
service life taken from the foreground. UVEK represents primary ore and
its own refining and stockholding assumptions. The supplier link covers
the powder used by these recipes.
`European Patent Office, lithium fluoride from lithium carbonate <https://data.epo.org/publication-server/rest/v1.2/publication-dates/2024-12-25/patents/EP4480919NWA1/document.pdf>`_,
`EURARE, rare-earth electrolysis and cathode materials <https://www.eurare.org/technologies/REE-metal-production.html>`_,
`CLIC dysprosium inventory, argon and tantalum vessel <https://clic.psi.ch/datasets/dysprosium-production-calcium-reduction/>`_,
`Giant Metals, industrial uses and materials for tantalum crucibles <https://www.giant-metals.com/tantalum-crucible.html>`_.

The installed-wheel replay confirmed that these four supplier rules
clear ten additional gaps across the five inventories. Neodymium now
has one open supplier link, for wastewater treatment.

The praseodymium and terbium recipes also purchase hydrogen for oxide
pre-reduction before fluorination. Both use the European merchant supply
as a proxy and explicitly exclude separate liquefaction. The terbium
recipe's ecoinvent 3.9 liquid hydrogen label resolves to the same gaseous
merchant hydrogen used in the praseodymium recipe. Both can use the existing
200-bar delivery helper at medium confidence. It uses Swiss steam methane
reforming and a European compression and road delivery scenario. The link
preserves each recipe's recorded hydrogen mass. Its geography describes
the archived supply proxy, whose actual source and delivery route are
unspecified.
`CLIC praseodymium inventory, version 1.0.0 <https://clic.psi.ch/datasets/praseodymium-production-molten-salt-electrolysis/versions/1.0.0/>`_,
`CLIC terbium inventory, version 1.0.0 <https://clic.psi.ch/datasets/terbium-production-calcium-reduction/versions/1.0.0/>`_.

The B3 and A1 magnet recipes buy the same gaseous European hydrogen
as a reagent for breaking up the cast alloy before milling. The
existing merchant model covers the delivery of that gas. Its 200-bar
pressure applies at delivery. The foregrounds model their own process
electricity and release the hydrogen separately at sintering. The
mapping preserves the purchase and each recipe's existing process
and release assumptions.
`CLIC B3 magnet inventory <https://clic.psi.ch/datasets/permanent-magnet-production-neodymium-iron-boron-b3-grade/versions/1.0.0/>`_,
`CLIC A1 magnet inventory <https://clic.psi.ch/datasets/permanent-magnet-production-neodymium-iron-boron-a1-grade/versions/1.0.0/>`_,
`Sprecher et al., magnet manufacturing inventory <https://doi.org/10.1021/es404596q>`_,
`Air Liquide, commercial gaseous hydrogen delivery specification <https://fr.airliquide.com/product-assets/c/0/3/a/c03a3ec723a8422d5ff0f737475e0e0e02d5ecef_HYDROGENE_HG_fr_FR_v1.5.pdf>`_.

Both magnet recipes also buy elemental cobalt for the alloy charge.
The native cobalt inventory supplies the metal by mass. Its older
primary-production model includes mining and reduction estimates and
ends at the plant gate. The recipes specify the cobalt mass and give
no supplier, metal form or assay. The conversion preserves the
cobalt dose and excludes the original market's secondary share and
finished-metal transport. In the read-only screening, transport
contributed little to the checked background. The change in the
production model materially affected several toxicity, resource and
water indicators.
`Cobalt Institute, refined cobalt product and scope <https://www.cobaltinstitute.org/wp-content/uploads/2025/02/Cobalt-Institute-LCA-Final-Report_v5.02_final.pdf>`_,
`Legacy metallic cobalt process and reduction inputs, table S22 <https://pstorage-acs-6854636.s3.amazonaws.com/4309258/es103607c_si_001.pdf>`_.

Both magnet recipes use a generic hazardous-waste incineration exchange
for their fabrication losses. They give no scrap form or measured disposal
route. Manufacturing scrap can include spills, slag, ribbon and machining
swarf. The US Commerce report documents swarf returning to manufacturing.
Ask the CLIC authors which fabrication stage the exchange represents
and whether the assigned incineration is intentional. The treatment
mapping remains open.
`US Bureau of Mines, manufacturing scrap types <https://stacks.cdc.gov/view/cdc/233811/cdc_233811_DS1.pdf>`_,
`US Commerce Department, manufacturing losses and swarf <https://www.govinfo.gov/content/pkg/FR-2023-02-14/pdf/2023-03078.pdf>`_.

The five rare-earth recipes send deionised process water and water
formed during fluoride preparation to a generic treatment market.
Recalculating the archived balances reproduces all five water volumes,
including the water consumed by lime hydration. The balances assign
captured fluoride to dry residues and record hydrogen fluoride
releases to air separately. The native Swiss class 3 treatment
represents the collection and treatment required for the recorded
water volume. The mapping converts the negative waste exchange to a
positive treatment purchase and preserves the volume and all separate
fluoride exchanges. It applies only to these five recipes.
The installed-wheel replay verified the neodymium and praseodymium
recipes with all their dependencies. Holmium, terbium and dysprosium
still have an open oxide supply link.

The receiving facility and actual dissolved fluoride concentrations
are unspecified. The Dechang and Meizhou assessments for rare-earth
electrolysis both return scrubber water to the process. Dechang sends
pretreated domestic wastewater and initial stormwater to the park
plant. A British fluoride facility consigns spent scrubber solution
as hazardous waste. Those operating boundaries differ from the
archived water balances.
`Doka, volume-based wastewater treatment and contaminant loads <https://www.doka.ch/13_IV_WastewaterTreatment.pdf>`_,
`Shenghe Dechang rare-earth plant assessment, sections 2.2.4.2 and 6.2 <https://sthjt.sc.gov.cn/sthjt/c103939/2022/4/7/8d95404b9b9f43588e000543bc331ba3/files/488c317e4fc641e5bb0b3c0626b64dd1.pdf>`_,
`Meizhou praseodymium–neodymium plant assessment, section 4.3.1 <https://www.meizhou.gov.cn/attachment/0/31/31151/523036.pdf>`_,
`Environment Agency, Less Common Metals fluoride permit, process description <https://assets.publishing.service.gov.uk/media/61a9f10ce90e0704423dc01d/Decision_Document_final__pdf_.pdf>`_,
`Rare-earth wastewater precipitation and recovery experiment <https://gyscl.magtechjournal.com/EN/10.19965/j.cnki.iwt.2025-0097>`_.

The P204 extractant workbook and the Argonne process inventory agree
on the carbon monoxide and phosphorus trichloride purchases. The two
carbon monoxide supplies reached through the ecoinvent release migration
both link to the native European plant. UVEK uses an estimate based on
partial oxidation of heavy heating oil, the same process family used
in the original ecoinvent 3.10 background. Ecoinvent 3.11 added natural-gas
synthesis gas and carbon monoxide separation. The model difference materially
changes several toxicity, energy and water indicators. The native
phosphorus trichloride plant supplies the same liquid reagent and omits
generic finished-product delivery, which contributed little in the
read-only comparison. Both links preserve the recorded reagent masses.
The Argonne table and the workbook differ on the propylene, chlorine,
hydrogen and nitrogen entries. Confirm those quantities with the
foreground authors.
`Published rare-earth workbook, PR3_REO_CN_BayanObo_Bast-Mona, rows 190–195 <https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx>`_,
`Argonne critical materials inventory, Table 31 <https://publications.anl.gov/anlpubs/2022/12/178670.pdf>`_,
`ecoinvent 3.11 change report, synthesis gas and carbon monoxide <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf>`_,
`Vahidi and Zhao, rare-earth solvent extraction <https://doi.org/10.1016/j.jenvman.2017.07.076>`_.

The clay-leaching workbook buys dry ammonium sulfate. The native
regional stock supplies the same salt by kilograms of nitrogen.
Convert the archived dose using the dry salt's 21.2 percent nitrogen
content. The converted dose reproduces the midpoint of the earlier
study on its nitrogen-labelled basis. The study's description gives
the dose as ammonium sulfate, so confirm whether its reported input
was weighed as dry salt or as contained nitrogen. The conversion
retains the archived purchase and leaves the water and emitted ions
as recorded. The native stock has different production and distribution.
`Published rare-earth workbook, PR5_REO_CN_IAC, row 11 <https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx>`_,
`Vahidi et al., ion-adsorption clay inventory <https://doi.org/10.1016/j.resconrec.2016.05.006>`_,
`UNIDO, Fertilizer Manual, ammonium sulfate properties <https://www.unido.org/publications/ot/9660800/pdf>`_.

The clay-leaching and rare-earth sulfate inventories buy sulfuric
acid for processing. Ecoinvent's version migration splits each
purchase across two producers. The general production model uses
kilograms of active acid. The Tunisian plant reports a 98.5 percent
product by mass, so its share converts to kilograms of active acid.
The native European plant supplies that reference for both branches.
UVEK uses European feedstocks and utilities and handles energy
recovery differently. The foregrounds retain their separate water
and processing exchanges. The clay-leaching inventory now passes with
its dependencies.
`Published rare-earth workbook, PR3_REO_CN_BayanObo_Bast-Mona row 105 and PR5_REO_CN_IAC row 19 <https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx>`_,
`Althaus et al., sulphuric acid, section 83 <https://www.scribd.com/document/1003674374/08-Chemicals-Ecoinvent%E6%95%B0%E6%8D%AE%E5%BA%93>`_,
`Tunisian acid product and production boundary <https://ecoquery.ecoinvent.org/3.11/cutoff/dataset/93632>`_.

Thirteen reviewed inventories buy anhydrous liquid ammonia by mass.
Their uses include rare-earth processing, battery precursors, glass,
iron sinter and tungsten carbide. The native European regional stock
supplies the same liquid reagent and includes road and rail distribution.
Its production mix uses steam reforming and partial oxidation of heavy
fuel oil. The original Chinese market has a larger coal contribution.
The changes in production and distribution materially affect several
indicators, including freshwater eutrophication and water use.

The ammonia solution inventory keeps its separate deionised water input
and makes the same 10 percent solution in the foreground. Its reagent
quantity counts anhydrous ammonia. The low-case nickel refining
sensitivity inventory still requires a review of the comparison between
its supply scenarios.
`Published CLIC archive <https://zenodo.org/records/24278693>`_,
`Lai et al., Bayan Obo workbook, PR3_REO_CN_BayanObo_Bast-Mona, rows 139 and 176 <https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx>`_.

The Mt Weld monazite crushing and milling inventory buys generic unalloyed
steel by mass. The original workbook gives no specific grade or supplier.
Use the existing European UVEK converter steel as a proxy for that material
input. The steel mass and separate lorry exchange are preserved. UVEK uses
European production and ends at the factory gate. The read-only comparison
showed higher climate impacts and differences in several resource and
emissions categories for the steel input. The milling inventory now
passes with its dependencies. The change clears one supplier gap in each
of 38 downstream inventories that still have other open links.
`RAWCLIC rare-earths workbook, PR4_REO_AU-MY_MtWeld_Monazite, rows 47–59 <https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx>`_,
`Lynas Mt Weld Mine Closure Plan, sections 9.5.6.1.1 and 9.5.6.1.2 <https://www.epa.wa.gov.au/sites/default/files/PER_documentation2/Appx%20G%20-%20Mine%20Clousure%20Plan.pdf>`_,
`UVEK steel and iron inventories, section 5.5.3 <https://www.bafu.admin.ch/dam/bafu/en/dokumente/wirtschaft-konsum/externe-studien-berichte/life-cycle-inventories-of-steel-and-iron-processes.pdf.download.pdf/Life_Cycle_Inventories_of_Steel_and_Iron_Processes_2021.pdf>`_.

The same existing steel supplier covers 11 additional inventories that
buy generic unalloyed stock. The SHIFT6m source files verify the steel
masses in three memory-chip inventories and one waste-paper-sorting
inventory. Four CLIC alloy recipes account for this steel separately from
the other metals and fabrication services. The carbon storage
infrastructure and magnetite preparation inventories retain their
published steel quantities, including the magnetite reference
normalisation. The concentrating solar tower retains both purchases, for
the solar field and the power block. UVEK supplies the European
factory-gate proxy for these specific material inputs.
`SHIFT6m source process files <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_,
`CLIC engineering alloy inventories <https://clic.psi.ch/datasets/ferritic-steel-production-grade-430-charger-enclosure/>`_,
`Boyce et al., ammonia foreground model <https://github.com/premise-community-scenarios/ammonia-prospective-scenarios>`_,
`Weber et al., supplementary Table S10 <https://doi.org/10.1021/acs.est.8b02073.s001>`_,
`Gasa et al., section 2.2.6 and nine-hour construction inventory <https://repositori.udl.cat/bitstreams/ab9761d3-7f45-4e17-a8ec-7f19741d1796/download>`_.

The Boyce carbon-storage infrastructure inventory also buys generic
high-density polyethylene, bitumen sealing, delivered normal-strength
concrete and refined copper. The six regional successors of its polyethylene
purchase all use the existing European resin at the plant gate. BrightPath
keeps their combined mass and preserves the bitumen mass with the native
sealing inventory. The existing Swiss ready-mix helper keeps the concrete
volume and accounts for delivery. The copper
purchase uses global primary copper at the refinery gate. The source
electrorefinery includes primary anode supply. UVEK uses its own ore mix,
refining routes and co-product allocation. The copper comparison found
lower climate impacts and differences in several other categories. The
conversion preserves the separate construction freight and recorded
infrastructure reference. The infrastructure and two dependent injection
inventories pass with their complete foreground chains. Two dependent
ammonia inventories still have other open supplier links.
`Boyce et al., original infrastructure inventory, rows 97–121 <https://github.com/premise-community-scenarios/ammonia-prospective-scenarios/blob/main/inventories/lci-ammonia_39.csv>`_,
`UVEK ICT inventories, primary copper supply <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_,
`Swiss Federal Roads Office, standard transport distances <https://www.astra.admin.ch/dam/astra/fr/dokumente/standards_fuer_nationalstrassen/astra_8b001_anwendung_der_oekobilanz.pdf.download.pdf/8B001d.pdf#page=27>`_.

The strontium carbonate process now uses the same native sodium carbonate
for its dissolved soda ash input. The scoped mapping keeps the dry reagent
mass. The native factory-gate production model uses European inputs and
omits final densification and delivery. The audit confirmed that this leaves
five CLIC inventories and their dependencies with a single open link. The
native catalog has no matching sodium sulfide supply for the process's
avoided-production credit.
`RAWCLIC strontium workbook, sheet PR1_SrCO3_GLO, rows 32–33 <https://zenodo.org/records/15075067/files/Sr_LCIs_BW_Final_v1.xlsx>`_,
`SCRREEN strontium factsheet, processing section <https://scrreen.eu/wp-content/uploads/2023/12/SCRREEN2_factsheets_STRONTIUM-update.pdf>`_.

The workbook identifies the negative sodium sulfide demand as a credit for
substituting the co-product. Its magnitude is close to the theoretical
yield on a dry sodium sulfide basis. The original row gives no assay.
UNIDO's commercial reduction example reports material and fuel use per
tonne of 60–62% product. The Ningxia operator separates carbon used in the
reaction from kiln fuel and reports monitored stack emissions in its
2024 environmental assessment. The active-mass basis also fits the
stoichiometry of the reference producer. The Qinghai expansion design
uses recovered industrial sulfate and shares waste-heat recovery with
thiosulfate production. Its reported carbon dioxide covers only part of
the carbon entering with fuel and reductant. The remaining carbon
requires a defensible split among gases and residues before the data can
support a production credit.

The Chongqing Liyuan relocation assessment cites the operating site's
verified 2024 greenhouse gas totals by fuel, process and purchased
electricity. It gives nameplate capacity, but the public tables give no
matching annual output by sodium sulfide grade. The site also recovers a
thiosulfate coproduct from flue-gas treatment and uses chromium-bearing
waste sulfate as its main feed. Both affect the allocation and the choice
of upstream sulfate supplier. The projected relocation inventory applies
its combustion factor to the full stated coal reductant and then adds
separate process CO₂. Together those two entries are 44% above the CO₂
implied by applying the report's factor to the stated coal input alone.
The published figures do not establish independent carbon streams for
these entries. The Ningxia acceptance summary also identifies unreacted
carbon leaving in solid residues. A production credit still needs
grade-specific throughput and a material and carbon balance that tracks
the reductant and coproducts. This link remains the sole observed gap for
the soda-ash strontium carbonate inventory and four dependent inventories
(4948, 4949, 4951, 4952 and 4953).
`UNIDO inorganic chemicals report, sodium sulphide section <https://www.unido.org/publications/ot/9637308/pdf>`_,
`Ningxia Aos Chemical environmental assessment, sections 2.4.1 and 2.5.1 <https://www.nxzw.gov.cn/zwgk/bmxxgkml/ssthjj/fdzdgknr_49584/jsxmhjyxpj_49608/202410/P020241010601816325541.pdf>`_,
`Qinghai Leqing expansion assessment, Tables 4-10 to 4-12 and 4-15 to 4-18 <https://zhengxin-pub.cdn.bcebos.com/tender/b661fd462de3d952772985783d05044e/1.%E6%8A%A5%E5%91%8A%E4%B9%A6%EF%BC%88%E7%82%B9%E5%87%BB%E9%98%85%E8%AF%BB%EF%BC%89.pdf>`_,
`Chongqing Liyuan relocation assessment, sections 2.2.1 and 3.1.3–3.1.4 and Tables 11.5-1 and 11.6.2-1 <https://sthjj.cq.gov.cn/zwgk_249/zfxxgkzl/fdzdgknr/hjyxpj/pzgcxx/sljsxmhpxxgg/202609/P020260903615569637938.pdf>`_,
`Ningxia Aos Chemical acceptance summary, existing sodium sulfide line, solid waste <https://www.nxzw.gov.cn/zwgk/bmxxgkml/ssthjj/fdzdgknr_49584/jsxmhjyxpj_49608/202007/P020200708620520291685.pdf>`_.

The paraformaldehyde inventory now buys active formaldehyde from the
European UVEK chemical dataset, which allocates part of production to
exported steam. The LPG bus uses native service-station autogas with a
Swiss and European refinery mix. It keeps its recorded fuel mass and exhaust.
The solid-sorbent capture system uses the native copper incineration service
for its whole-plant retirement. The methanol route uses generic liquid-cargo
tanker freight and keeps its separate evaporation exchange. The forest
residue inventory reuses the four native dry-mass wood chips, weighted
using public forestry statistics. The original carbon correction stays
in place. The resulting uptake agrees with the published foreground
carbon balance within the rounding of the native wood inventories.
`European chemicals inventory, section 39.6 <https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals>`_,
`Swiss fuel-supply inventory, section 3.4 <https://pubdbtest.bfe.admin.ch/de/publication/download/11459>`_,
`CLIC solid-sorbent plant retirement <https://clic.psi.ch/datasets/treatment-of-direct-air-capture-system-sorbent-based-100ktco2/versions/1.0.0/>`_,
`CLIC methanol shipment <https://clic.psi.ch/datasets/transport-freight-sea-methanol-100-km-route/versions/1.0.0/>`_,
`Krogh et al. forest residue model <https://doi.org/10.1016/j.scitotenv.2024.173660>`_.

The CLIC audit records the original exchange positions of fixed zero
technosphere and substitution demands. It excludes those demands from the
supplier census and dry-run copies. The published inputs stay intact.
Exchanges carrying formulas, uncertainty distributions or unrecognised
fields still go through the link checks. The full run recorded 721 inactive
supplier exchanges. The change cleared 18 incineration inventories and one
biochar inventory.

The spruce biochar inventory buys process heat for pyrolysis and models wood
drying separately. Native UVEK includes a Swiss implementation of the same
biochar model with the same purchased heat demand per kilogram. It uses an
industrial gas furnace. The conversion adopts that supplier for this
inventory and preserves the recorded useful heat, separate drying and
cut-off treatment of the by-products. The native furnace replaces the
European non-gas market, so fuel and geography can affect heating impacts.
Tisserant et al. model heat recovery from co-products, while the published
CLIC inventory accounts for purchased heat.
`Tisserant et al., sections 2.1 and 2.4 <https://doi.org/10.1016/j.resconrec.2021.106030>`_,
`Hoeskuldsdottir, spruce biochar model <https://www.psi.ch/en/media/77183/download?attachment=>`_,
`CLIC spruce-biochar pyrolysis <https://clic.psi.ch/datasets/biochar-from-spruce-wood-pyrolysis/>`_.

The biochar application inventory models a five-kilometre tractor haul
from farm to field after a separate 100-kilometre lorry trip. The helper
keeps the original tonne-kilometres and uses one UVEK agricultural diesel
input. That input already covers diesel supply, exhaust, tractor, trailer
and shed. The fuel rate averages two measured cycles with a 50 kW tractor,
a 5.8-tonne load and an empty return. The study measured uphill and downhill
delivery on a short paved rural road. The CLIC inventory gives no payload,
gradient or vehicle model. The helper uses the test cycle as a proxy for
this trip and retains the separate lorry leg and biochar supply. The
application and both foreground dependencies pass the targeted audit.
`CLIC biochar application inventory, version 1.0.2 <https://clic.psi.ch/datasets/carbon-dioxide-captured-and-stored-by-biochar-application-on-mineral-soil/versions/1.0.2/>`_,
`Hoeskuldsdottir, farm-to-field haul, section 3.3.8 <https://www.psi.ch/en/media/77183/download?attachment=>`_,
`Jílek et al., measured short-haul fuel consumption, figure 4 <https://www.agriculturejournals.cz/pdfs/rae/2008/01/01.pdf>`_,
`FOEN LCI data quality requirements, table 4.5 <https://www.bafu.admin.ch/dam/it/sd-web/t4ePrWF0xz9r/BAFU20XY%20LCI%20Data%20Quality%20Requirements%20DQRv2.1%20.pdf>`_.

Matching archived activity codes against the full identities of current
publications recovered 36 foreground links. One used an export-specific
database label. The full identity also distinguished suppliers where
an older activity key had more than one archived match.
Four reviewed exchanges still carry old supplier names. The audit checks the
consumer publication and exchange position, the archived supplier key, the
current publication and its positive reference unit. Where the key also
changed, it verifies that the current supplier directly revises the archived
publication. These checks reconnect the HFC-152a input to vinyl fluoride
production, the 5 kW flow-battery inverter, and the two version-specific
carbon dioxide storage services. This recovers the dependencies without
editing the archive or changing exchange quantities. The vinyl fluoride and
polyvinyl fluoride inventories pass. The inverter still needs background
review.
`CLIC HFC-152a inventory <https://clic.psi.ch/datasets/11-difluoroethane-production-hfc-152a/>`_,
`CLIC 5 kW inverter revisions <https://clic.psi.ch/datasets/inverter-production-5kw/>`_,
`CLIC carbon storage inventory for ecoinvent 3.8 <https://clic.psi.ch/datasets/curated-20261109-storage-3-8/>`_,
`CLIC carbon storage inventory for ecoinvent 3.12 <https://clic.psi.ch/datasets/curated-20261109-storage-3-12/>`_.

The archive review traced 40 more foreground exchanges in 21 published
inventories. Six synthetic kerosene, diesel and LPG inventories retain the
older supplier label for wood-derived methanol. Its successor supplies the
same kilogram of purified methanol and models partial geological storage
alongside reuse of recovered biogenic carbon dioxide. The link follows the
recorded supplier revision and keeps each fuel inventory's demand and
allocation.

The two lithium-ion battery imports reuse some activity codes. For 28
exchanges, the archived workbook accession on the predecessor of each
consumer and supplier identified the matching component in the same
workbook. The review also matched the lithium–oxygen pack's revised
whole-unit control assembly and both home-storage designs' module sets by
chemistry and capacity. Each home-storage module set supplies the same
lifetime cell mass that the parent uses for retirement. The vanadium
electrolyte revision retains its original Weber study's South African
vanadium pentoxide supplier. For the LTO cell's separator and container,
the two archived copies have identical exchange lists. The audit follows
the copies from ecoinvent 3.8, the source release of the LTO workbook.
`CLIC archive and publication history <https://zenodo.org/records/24278693>`_,
`Premise battery inventory documentation <https://premise.readthedocs.io/en/latest/methodology/battery-mobile.html>`_,
`Crenna et al. battery study <https://doi.org/10.1016/j.resconrec.2021.105619>`_,
`Weber et al. inventory deposit <https://zenodo.org/records/10589869>`_.

Both carbon storage inventories now use scoped UVEK suppliers for bitumen
sealing, unalloyed steel and LDPE granulate. The existing native compression,
pipeline and storage inventory uses these same materials. Its factory-gate
supplies omit the source markets' generic distribution. The CLIC inventories
retain their separate construction freight. Where the ecoinvent release
migration splits the LDPE across regional suppliers, the UVEK mapping
preserves their total mass. The native concrete landfill keeps the separate
reinforcement recycling exchange. Copper uses the native incineration route
for copper in discarded equipment. UVEK handles the ash and leaching and
has no separate recovered scrap output. Polyethylene uses the native
plant-gate incinerator with its own flue-gas treatment and residue handling.
All three treatment links preserve the physical waste mass and convert the
source convention to a positive UVEK disposal demand. The two storage
inventories, the natural-gas syngas inventory and its five synthetic-fuel
inventories pass. The forest-biomass kerosene inventory now resolves its
storage dependency and still has other supplier gaps.
`Koornneef et al., sections 3.4–3.6 and appendices D–F <https://doi.org/10.1016/j.ijggc.2008.06.008>`_,
`Doka building-material disposal inventories <https://www.doka.ch/13_V_building_material_disposal.pdf>`_.

Another 153 unkeyed links matched a unique archived foreground with the
same name, product, location, unit and original study DOI. These links
carried workbook database labels and were absent from the declared
background catalog. The affected inventories still have other blockers in
their dependency chains.

The original vehicle workbooks resolve 365 more references across 59 CLIC
inventories. The glider references use the activity code shared by the
workbooks and CLIC. Seven bus component suppliers use matching signed
inventories from published or superseded CLIC versions. The audit checks
each published identity and the archived activity code or inventory
checksum before it uses the workbook references. The affected inventories
still have other blockers in their dependency chains. The workbooks also
identify five components used by 47 bus inventories. The lorry assembly
match preserves the one-kilogram assembly reference, all five supplier
identities and their signed quantities at seven significant digits. It
resolves one link per bus. The original bus workbook supplies the other
four components, which account for 188 references across 47 buses. With
the workbook present, the audit checks the file checksum, exact component
identity and one-kilogram production reference. It then follows those
components' background links from ecoinvent 3.8 through the normal route.
The components appear as workbook dependencies in the report.
`Original PSI car, bus and truck workbooks <https://zenodo.org/records/7769251>`_,
`Earlier CLIC public inventory archive <https://zenodo.org/records/23935622>`_

Three of those workbook components have medium-confidence native UVEK 2025
counterparts from the same vehicle study. The hybrid lorry components, power
electronics, and tires and wheels each supply the original one-kilogram
reference. The native models retain the modeled materials and operation
stages with documented changes to copper sourcing, freight or gold demand.
The audit runs the original workbook dependencies through ecoinvent 3.12,
checks the companion file and the exact UVEK target catalogs, and verifies
the original signed demand when binding each native counterpart. The engine
uses one native one-kilogram lorry engine and a single air exchange from the
public UVEK companion. The helper restores the published direct hydrogen
chloride release as hydrochloric acid in the target biosphere catalog.
The other eleven direct emissions and resource flows match the companion.
`Original vehicle inventory release <https://zenodo.org/records/7769251>`_,
`Original heavy-duty vehicle component study <https://doi.org/10.3390/su12135396>`_.

Four published lorry components needed additional supplier reviews. The
gearbox and suspension use a cast-iron helper that combines native plant
stock with published European road, rail and inland-waterway delivery
distances. The transmission and suspension use the same plant-gate EPDM
rubber as the original UVEK workbook. The plant-gate link retains the
foreground kilogram demand and leaves out finished-rubber delivery from
the ecoinvent market. The exhaust uses the original UVEK workbook's ceramic
tile and platinum suppliers. The ceramic is a bulk material proxy for the
original oxidic ceramic. The platinum covers comparable supply origins,
with a difference in transport modes. The gearbox also uses the existing
one-for-one stainless steel mapping. The current source suppliers and the
UVEK target all include hot rolling, so strict migration now accepts it.
A targeted run verified all 47 buses with their dependencies and all four
published lorry components against UVEK 2025.
`Original UVEK vehicle workbook <https://zenodo.org/records/7769251>`_.

The UVEK engine from the same Wolff study specifies European factory-gate
cast iron and technical EPDM. It uses the same material masses as the CLIC
lorry engine and its locomotive adaptation. Both links preserve the
recorded masses, the separate metalworking services and the milling and
assembly electricity. The native plants model inbound freight. The
ecoinvent markets also include delivery of finished materials, which
the original UVEK engine model omits.
`Wolff et al., section 4 and Table 4 <https://doi.org/10.3390/su12135396>`_,
`CLIC lorry engine <https://clic.psi.ch/datasets/internal-combustion-engine-for-lorry/versions/1.0.1/>`_,
`CLIC locomotive engine adaptation <https://clic.psi.ch/datasets/internal-combustion-engine-for-lorry-adapted-to-locomotives/versions/1.0.0/>`_.

Restoring the original UVEK Wolff material and wastewater choices and
matching the Swiss fuel supply resolve the remaining links for lorry
tyres and wheels. The conversion keeps the separate rubber and
acrylonitrile masses. It uses
acetylene from Swiss regional storage and liquid carbon dioxide and
Sohio acrylonitrile at their factory gates. The native suppliers model
their own manufacturing inputs, freight and co-product allocation.
They omit the finished-liquid-carbon-dioxide and monomer delivery
represented by the ecoinvent markets. The fuel link uses the Swiss
high-pressure gas network. The negative wastewater flow becomes a
positive demand for the native class 2 treatment, with no change in
volume. The common suppliers also resolve five links in the lorry cabin.
`Wolff et al., Appendix A, tables A2 and A4 <https://doi.org/10.3390/su12135396>`_,
`CLIC lorry tyres and wheels <https://clic.psi.ch/datasets/tires-and-wheels-for-lorry/versions/1.0.1/>`_,
`CLIC lorry cabin <https://clic.psi.ch/datasets/cabin-for-lorry/versions/1.0.1/>`_.

The cabin's original European polypropylene supply replaces the seven
regional successors of its global granulate market, preserving the total
resin mass. The coated glazing comes from the same Interpane sputtering
study used by the ecoinvent producer. The native glass and resin links end
at the factory gate. The cabin also uses native AlMg3 as the original
study's bulk automotive alloy proxy and keeps the separate metalworking.
The zinc demand uses refined metallic zinc in European regional storage,
consistent with the bill of materials. The original UVEK cabin links its
zinc to beneficiation, which supplies a concentrate. The published bill
of materials also lists bulk magnesium by mass. For this cabin, the
conversion restores the original native magnesium supplier and keeps the
mass. The native model uses an unspecified production mix and includes
freight for imported magnesium and charcoal. The ecoinvent link represents
a specific carnallite electrolysis plant. The exact UVEK cabin uses an
aqueous white alkyd paint for the same kilogram of cabin from the Wolff
study. Its paint mass matches the CLIC electrostatic-paint demand at the
native inventory's reported precision. The direct link uses that existing
material proxy and keeps the archived dose and separate manufacturing
demands. The paint's binder, diluent and delivery boundary differ. The
cabin passes with its dependencies.
`Wolff et al., Appendix A, table A2 <https://doi.org/10.3390/su12135396>`_,
`PSI vehicle inventory methodology, Annex A <https://downloads.ctfassets.net/4y40wxcxzkmz/5p6HLqNvy0A1ri6P2wiEl3/f4d26e0191c19967ddf5420968203be7/vehiclelca_psi_2023.pdf>`_,
`FOEN, e-conseg report, Appendix 5.1 <https://www.aramis.admin.ch/?DocumentID=73117>`_,
`CLIC lorry cabin <https://clic.psi.ch/datasets/cabin-for-lorry/versions/1.0.1/>`_.

The lorry starter battery (2978) uses the same diesel purchase as its
exact UVEK counterpart. The European regional supply includes distribution
and blending under UVEK assumptions. The conversion retains the recorded
fuel mass. The archived recycled HDPE purchase still needs a secondary-
resin supplier. The native battery uses primary HDPE in that position.
`Published CLIC archive, record 2978 <https://zenodo.org/records/24278693>`_.

The electric and hybrid lorry auxiliary components use the same native
coolant and lubricating oil suppliers as the original UVEK inventories.
The conversion keeps the two fluid masses. The global coolant market
splits into European and rest-of-world supply on the way to ecoinvent
3.12. In these two components, both portions go to the same European
ethylene glycol plant. The native oil and glycol models use their own
feedstocks and omit finished-fluid delivery. Other uses of the European
glycol market keep the existing delivered supply.
`Wolff et al., Appendix A, table A5 <https://doi.org/10.3390/su12135396>`_,
`CLIC hybrid lorry auxiliary components <https://clic.psi.ch/datasets/other-components-for-hybrid-electric-lorry/>`_,
`CLIC electric lorry auxiliary components <https://clic.psi.ch/datasets/other-components-for-electric-lorry/>`_.

The electric pellet preheating inventory buys cold iron ore pellets by
mass. The native global pellet plant supplies the same agglomerated
product and shares its underlying historical model with one of the two
ecoinvent producers. The ecoinvent market has no delivery exchange and
also includes Quebec pellet production. The UVEK plant uses different
ore concentrate, fuel and electricity models. The conversion keeps the
cold pellet mass and the separate preheating electricity. The approval
applies only to the published preheating inventory, which specifies no
purchased pellet grade or mine.
`Harpprecht et al., section 2.2.1 <https://pubs.rsc.org/en/content/articlehtml/2025/ee/d5ee01356a>`_,
`CLIC iron ore pellet preheating <https://clic.psi.ch/datasets/preheating-of-iron-ore-pellets/versions/1.0.0/>`_.

Three direct supplier approvals apply only to their reviewed CLIC inventories.
The flow-battery additive uses industrial-grade phosphoric acid from the
native European plant. Both databases measure kilograms of active acid in
85% solution, and both model purification of wet-process acid. The native
link uses different upstream inputs and ends at the factory gate.
`Zhang et al., flow-battery inventory <https://doi.org/10.1039/D4EB00027G>`_,
`Althaus et al., Life Cycle Inventories of Chemicals, section 63.1 <https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals>`_.

The Chaerhan lithium brine inventory uses the native ammonium chloride
from modified Solvay production. That route supplies the same salt and
is used in China. The conversion keeps the reagent mass. The native
supplier uses different co-product allocation and upstream inputs and
ends at the factory gate.
`Schenker et al., regionalized lithium inventories <https://doi.org/10.1016/j.resconrec.2022.106611>`_,
`CLIC lithium brine from selective adsorption <https://clic.psi.ch/datasets/lithium-brine-production-from-li-ion-selective-adsorption/>`_.

The electric-road transformer inventory uses the same electronics
transformer production model as the original UVEK model. It keeps the
published transformer material mass per kilometre. This model is a
material proxy for the specified distribution transformers. The factory
link omits the finished-transformer transport represented by the
ecoinvent market.
`Schulte and Ny, table 6 <https://doi.org/10.3390/su10041148>`_,
`CLIC electric-road transformers <https://clic.psi.ch/datasets/transformers/versions/1.0.1/>`_.

The same study specifies 363 kg of aluminium, 121 kg of copper and
216 kg of polyethylene for an AXQJ power cable per kilometre of road.
The CLIC component buys that total from a generic cable supplier. The
UVEK inventory named ``Cables`` covers copper wire drawing, and its
three-conductor cable uses a different material mix. The scoped helper
uses the study's material split with native aluminium, copper and
polyethylene. Prysmian's declaration confirms the cable construction.
The model uses the road study's mass per kilometre of infrastructure.
`Schulte and Ny, electric-road cable specification <https://www.mdpi.com/2071-1050/10/4/1148>`_,
`Prysmian AXQJ product declaration <https://www.epd-global.com/getfile.php/13177346-1741651770/EPDer/Byggevarer/NEPD-9150-8703_AXQJ-Pure-3x70-21.pdf>`_,
`CLIC electric-road cable <https://clic.psi.ch/datasets/cables/versions/1.0.2/>`_.

The manufacturing estimate follows the Danish distribution-network
study, which draws on Southwire data for metal preparation, drawing and
stranding, and extrusion. The helper supplies about 0.326 kWh of
European grid electricity and 0.835 MJ of Swiss industrial natural-gas
combustion per kilogram of cable. The furnace uses the gas's net calorific
value. The factory-stage estimate uses net finished-cable materials and
an LDPE proxy for the insulation and sheath. In the UVEK calculation, the
two manufacturing energy inputs account for about 2.9% of the climate
score. Increasing electricity to the 0.36 kWh per kilogram reported by
Ascable changed that score by 0.19%. The medium-confidence
approval applies to the published cable component. The targeted audit
also verified the catenary inventory and checked the other consumers
identified in the archive.
`Turconi et al., section 3.1 <https://doi.org/10.1007/s11367-013-0632-y>`_,
`UCSB cable inventory, Appendix 3 <https://bren.ucsb.edu/sites/default/files/2020-10/Cable_FinalReport.pdf>`_,
`University of Catalonia cable study, section 4.3 <https://www.pvcforum.it/pvc_library/18-LCA%20-%20EPD/UPC%20-%20Cables%20final%20report.pdf>`_,
`US EPA, stationary combustion guidance, section 3.3 <https://www.epa.gov/sites/default/files/2016-03/documents/stationaryemissions_3_2016.pdf>`_.

The crude-oil extraction inventory measures the generator input in
megajoules of diesel consumed. The published graphite study reports that
energy as a fuel demand. The conversion reuses the native diesel supply
and combustion model and keeps the reported fuel energy. The native
generator size and exhaust assumptions differ. The site-specific native
variant leaves some exhaust flows for the caller to record, and the CLIC
foreground has no separate exhaust inventory.
`Surovtseva et al., table 3 <https://doi.org/10.1111/JIEC.13234>`_,
`CLIC crude-oil extraction <https://clic.psi.ch/datasets/crude-oil-extraction/>`_.

The lithium–sulfur cell and module sorters keep the outgoing aluminium
mass. They use BrightPath's existing allocated stock, which has no
processing or freight inputs. The published study ends at sorting and
places recycling downstream. The original negative exchange to the
delivered aluminium market would subtract freight; the allocation
stock removes that credit. The archived copper provider leads to
municipal incineration, while the paper treats the separated copper as
recyclable material leaving the system. The copper link stays blocked
until its intended treatment is established.
`Wickerts et al., Prospective Modeling of End-of-Life <https://doi.org/10.1021/acssuschemeng.3c00141>`_,
`CLIC cell sorting inventory <https://clic.psi.ch/datasets/shredding-and-sorting-cell-for-lis-battery/>`_,
`Doka, guidance on selecting a waste treatment <https://www.doka.ch/InventoryGuidanceWasteOutputDoka2023.pdf>`_.

Two RAWCLIC electricity links still need regional suppliers. Mountain
Pass bastnaesite concentration uses medium-voltage supply from the western
United States grid. The UVEK national supply has a different hydro and
nuclear mix. Chaerhan water treatment uses the northwest China
high-voltage production mix. The regional coal share differs from the
UVEK national production model, and the nationwide model would lose
the geographic distinction in a foreground whose only purchased input
is electricity.
`RAWCLIC published inventories <https://zenodo.org/records/15075067>`_,
`US EPA eGRID 2023 resource mix <https://www.epa.gov/system/files/documents/2025-06/summary_tables_rev2.pdf>`_,
`FOEN UVEK 2025 electricity inventories <https://www.bafu.admin.ch/dam/en/sd-web/sk1lTsVsPFP8/report_update_lci_electricity_mixes.pdf>`_.

The SHIFT6m antenna cable borrows a generic data-cable model. The
original inventory locates assembly in Shenzhen and records European
location annotations for its copper drawing and HDPE inputs. BrightPath
uses European native suppliers for those two proxies and preserves the
separate copper and extrusion inputs and the cable transport inventory.
The native drawing service uses its own electricity and
replacement copper for process losses. The native HDPE plant uses a
different production mix and omits the resin delivery in the Korean
market selected in the CLIC adaptation.
`Schomberg et al., inventory analysis <https://www.hos.pub/articles/hsustain4010003>`_,
`SHIFT6m original inventory archive <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_.

The SHIFT6m polarisation-filter supply buys a combined model of
polariser manufacture, colour-filter patterning and liquid-crystal
manufacture. The native UVEK panel-components supplier represents those
three stages on the same kilogram basis using the same historical
Japanese desktop-display study. Its chemical sourcing, heat and waste
treatment differ. The conversion preserves the original combined
component demand and the separate road and sea freight. The dry run
verified both the supply and freight inventories with their dependencies.
`Original SHIFT6m inventory <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_,
`US EPA display inventory, Table 2-55 <https://19january2021snapshot.epa.gov/sites/static/files/2015-04/documents/ch2.pdf>`_,
`FOEN ICT inventory, section 8.5.14 <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_.

The SHIFT6m SD-card socket's original bill of materials estimates the gold
and nickel masses in its plating and identifies Jiangsu as the assembly
location. The conversion uses the native gold supply at European regional
storage and the native historical 99.5% nickel plant. Both provide bulk
refined metal by kilogram. The UVEK gold model combines worldwide mine
supply with European recycling and uses its own recycled share and
freight. The nickel model uses a historical production mix and stops at
the plant gate. The conversion preserves the two estimated plating masses
and the separate socket freight inventory. The different mining and
recycling models can affect metal-related impacts. The approval covers
the reported bill of materials for this socket.
`SHIFT6m original inventory, LP:SD-card sockets <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_,
`World Gold Council, 2022 gold supply <https://www.gold.org/goldhub/research/gold-demand-trends/gold-demand-trends-full-year-2022/supply>`_.

The original SHIFT6m component inventories also confirm 28 generic
refined-nickel purchases, 28 silver purchases, 17 gold purchases and 15
zinc purchases. The conversion keeps the recorded mass of each input,
including the zinc purchases expressed in grams in the source. The four
links supply bulk metallic stock. The nickel model ends at the plant gate
and uses a different purity label, production mix and allocation. The silver
and gold supplies combine global primary and European recycled metal with
native regional delivery. The zinc model uses global concentrate, European
primary smelting and regional delivery. The foregrounds retain the original
component output basis, processing, waste, emissions and separate freight.
`Schomberg et al., section 2.6 <https://doi.org/10.54175/hsustain4010003>`_,
`Original SHIFT6m openLCA inventories <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_.

The original SHIFT6m openLCA inventories identify six logic-chip and three
memory-chip products and record positive square metres of fabricated wafer
for each. The conversion links each group to the corresponding native
UVEK wafer fabrication inventory and preserves the wafer area and separate
packaging exchanges. UVEK uses its own fabrication inputs and residue
treatments and ends at the plant gate. In the source-market screening,
finished-wafer delivery contributed less than 1% in each of the 16 EF 3.1
midpoints. The mainboard's shared wafer exchange remains open because the
inventory combines logic and memory without specifying how that area splits.
`Original SHIFT6m openLCA inventories <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_.

Eight CLIC package inventories for Texas Instruments digital and mixed-signal
chips use the same native logic-wafer supplier. The manufacturer's material
reports confirm the doped-silicon die totals, including two packages with
two dies each. Those totals reproduce the archived wafer areas on CLIC's
assumed geometry. The mapping preserves package materials, assembly and
the recorded wafer area. UVEK supplies a generic fabrication proxy with its
own process technology. The individual fab processes and isolation features
are unspecified in the material reports.
`TI material declaration for the TXU0204 level translator <https://www.ti.com/quality-reliability-packaging-download/de-de/report?opn=TXU0204QPWRQ1>`_,
`TI material declaration for the ISO7741 isolator <https://www.ti.com/quality-reliability-packaging-download/de-de/report?opn=ISO7741FQDWRQ1>`_,
`TI material declaration for the UCC21710 gate driver <https://www.ti.com/quality-reliability-packaging-download/de-de/report?opn=UCC21710QDWRQ1>`_.

The public PELCA power-device inventory provides a manufacturing model per
square centimetre of good IGBT die. Its reference design is 750 V and
includes substrate, fabrication, yield, probing, dicing and cleanroom
operations. The CLIC Infineon half-bridge represents a 1200 V part.
Using PELCA for that link requires evidence for the die area and grade
assumptions, a compatible manufacturing boundary, and UVEK matches for
the applicable materials and utilities.
`PELCA IGBT manufacturing paper <https://doi.org/10.3390/su18052663>`_,
`PELCA manufacturing workbook and inputs <https://github.com/merce-fra/PELCA/tree/9b2811baa1868f7f8396a5b536c59fb30c4c677a/Plugins/PELCA_ManufacturingEvaluator>`_,
`Infineon FF300R12KT4 specification <https://www.infineon.com/part/FF300R12KT4>`_.

The CLIC references for LFP manufacture and delivered NMC622 cells
use native UVEK cells of the stated chemistries. Both links preserve
the purchased cell mass. The LFP cell represents Chinese assembly
using older electrode, separator and manufacturing-energy assumptions.
The published UVEK model's supporting inventory assumes a lower cell
specific energy. The conversion keeps the separate CLIC sizing
assumption and approves the LFP match only for the manufacturing link
measured in kilograms.

The NMC622 cell includes assembly in China and finished-cell road and
ocean freight. Its delivery scenario uses a route from China to Europe.
The ecoinvent market includes additional producers, rail and air
delivery. The approval applies to the delivered-cell reference by mass.
The separate Chinese NMC622 factory reference uses a focused helper based
on the same native cell. The helper omits the separately listed road and
ocean delivery of the finished cell. It preserves the native components,
upstream freight, Chinese assembly electricity, utilities and elementary
flow. The native pouch structure and manufacturing assumptions differ
from the source's prismatic cell. The approval covers the archived factory
reference (1266) by kilogram and its original sign. The phone battery
application and the NMC532 cell remain open.
`FOEN review of UVEK battery inventories <https://www.bafu.admin.ch/dam/en/sd-web/Tydpxykf0LdS/report_mobitool_integration_project.pdf>`_,
`Schmidt et al., supporting LFP workbook <https://acs.figshare.com/articles/dataset/Additional_Emissions_and_Cost_from_Storing_Electricity_in_Stationary_Battery_Systems/7868624>`_,
`Schmidt et al., native NMC622 cell inventory source <https://doi.org/10.1021/acs.est.8b05313>`_,
`CLIC NMC622 factory reference <https://clic.psi.ch/datasets/battery-cell-production-li-ion-nmc622/versions/1.0.2/>`_,
`CLIC NMC622 delivered-cell reference <https://clic.psi.ch/datasets/market-for-battery-cell-li-ion-nmc622/versions/1.0.2/>`_,
`CLIC LFP cell manufacturing reference <https://clic.psi.ch/datasets/battery-cell-production-li-ion-lfp/versions/1.0.2/>`_.

The CLIC NCA oxide supply uses the Chinese market for finished lithiated
active material. The native UVEK plant supplies the same 80:15:5 ratio of
nickel, cobalt and aluminium, with its own precursor, electricity and
heat assumptions. The direct mapping retains the original positive
kilogram and omits finished-product delivery. A read-only check found
that delivery contributed less than 5% across all 16 headline EF 3.1
categories in the source market. In the UVEK model, substituting Chinese
medium-voltage production electricity for global electricity changed
the climate result by about 2% and water use by about 88%. The direct
link uses the existing factory-gate process as a regional proxy for
this one inventory. The inventory passes. NCA hydroxide is an earlier
stage and still needs its own supplier.
`CLIC NCA oxide, version 1.0.1 <https://clic.psi.ch/datasets/nca-oxide/versions/1.0.1/>`_,
`Crenna et al., modular battery inventory <https://doi.org/10.1016/j.resconrec.2021.105619>`_,
`Schmidt et al., UVEK active-material model source <https://doi.org/10.1021/acs.est.8b05317>`_.

The two CLIC NCA hydroxide wrappers (1234 and 1312, both v1.0.2) purchase
one kilogram each from the Chinese market. The market includes road and rail
delivery. A read-only EF 3.1 screen put the combined delivery contribution
below 5% in all 16 headline categories. The target catalog has no native
NCA hydroxide. The native Japanese NCA oxide bundles the precursor with
lithiation and finishing, so it supplies a different stage.

Argonne's 2016 memo gives a separate recipe for the 80:15:5 precursor.
The 2018 update estimates the precursor's heat and water requirements
using data from a Chinese precursor plant. It includes steam for ammonia
recovery and sulfate removal and assigns these burdens to the precursor.
The Enping assessment covers a higher-nickel grade and reports design
totals across several product lines. Its proposed sulfate recovery was
shared across those lines, and the company relocated the project.

The remaining question is how to source battery-grade nickel and cobalt
sulfates in UVEK. The target catalog includes aluminium sulfate but has
no nickel sulfate. Published data are available for individual nickel
routes, including a model using Class I nickel and an industrial route
from Indonesian laterite to Chinese refining. The native UVEK cobalt
sulfate credits heat, hydrogen, carbon monoxide and blasting. Its
documentation does not explain those credits or establish the hydrate
basis. A precursor helper still needs defensible inputs for both sulfates
and a documented treatment of the sulfate residue. The two wrappers
remain blocked on this one mapping.
`Benavides et al., Argonne NCA memo, section 3 and Table 3 <https://greet.anl.gov/files/NCA-Cathode-2016>`_,
`Dai et al., Argonne cathode materials update, section 2.2 and Table 7 <https://greet.anl.gov/files/update_bom_cm>`_,
`Dai and Winjobi, battery-grade nickel sulfate model, section 2.1 <https://downloads.regulations.gov/NHTSA-2022-0075-0024/attachment_7.pdf>`_,
`Enping precursor project assessment, sections 4.1.5–4.2 and 4.4 <https://www.enping.gov.cn/attachment/0/122/122461/1952298.pdf>`_,
`Dowstone, March 2022 notice on relocation to Longnan <https://static.cninfo.com.cn/finalpage/2022-03-02/1212493037.PDF>`_,
`Bartzas and Komnitsas, nickel sulfate production, sections 2.2.2–2.2.3 <https://doi.org/10.1016/j.scitotenv.2024.175902>`_,
`Published CLIC archive <https://zenodo.org/records/24278693>`_.

The Pelamis sand-blasting inventory uses a dried silica abrasive and a
local compressed-air supply. The native German silica sand meets the
abrasive description and models quarrying and drying. It uses one plant
in place of the global mix and omits finished-sand delivery. The native
European air installation supplies the same 8 bar gauge pressure from
the same compressor class and includes its distribution network.
BrightPath preserves the abrasive mass, supplied air volume and separate
particulate emission. The compressed-air approval is specific to this
inventory.
`Thomson et al., supplementary Table S1.5 and notes 9–10 <https://static-content.springer.com/esm/art%3A10.1007%2Fs11367-018-1504-2/MediaObjects/11367_2018_1504_MOESM1_ESM.pdf>`_,
`CLIC sand blasting <https://clic.psi.ch/datasets/sand-blasting/versions/1.0.0/>`_.

The Pelamis coating base uses existing UVEK supplies for five ingredients.
The conversion keeps each published mass. It uses the native European
liquid epoxy for the same three demands that share a generic resin model
in the study, including both molecular-weight grades and the unspecified
balance. Native mixed xylene and ethylbenzene stay separate, and the
normal butanol uses a European propylene-hydroformylation model. These
four native links end at the factory gate and omit finished-product
distribution. The UVEK naphtha inventory includes European distribution
and keeps the study's generic petroleum-naphtha proxy for the light
aromatic solvent.
`Thomson et al., supplementary Table S1.6 <https://www.research.ed.ac.uk/files/65126131/IJLCA_Postprint_Supplementary_Info.pdf>`_,
`European oil product distribution, Table 9.4 <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2018%20LCI%20of%20storage%20and%20distribution%20for%20oil%20products.pdf>`_,
`CLIC coating base <https://clic.psi.ch/datasets/base-35858-chemical-production/>`_.

The same study specifies xylene, normal butanol and ethylbenzene for the
Pelamis curing agent and uses generic epoxy for the unidentified balance.
Those four links reuse the coating-base suppliers. Native phenol and
ethylenediamine retain the proxies published for three other ingredients.
The native ethanol shares the ethylene hydration route and 99.7% grade,
with the demand expressed per kilogram of active ethanol. All seven
suppliers end at the factory gate and omit finished-product distribution.
Two links remain open. The exact UVEK catalog lacks o-aminophenol and the
meta-phenylenediamine proxy used in the study. The migration to ecoinvent
3.12 replaces the latter with resorcinol, which supplies a different
chemical. The approvals keep the curing-agent formulation and masses.
`Thomson et al., curing agent in Table S1.6 <https://www.research.ed.ac.uk/files/65126131/IJLCA_Postprint_Supplementary_Info.pdf>`_,
`Sutter, petrochemical solvents, section 26 <https://www.scribd.com/document/1070781198/2007-LCI-Petrochemical-Solvents-Sutter>`_,
`ecoinvent v2 methodology, section 4.5.8 <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/overview_methodology_ecoinvent%20version%202.pdf>`_.

The Pelamis cubicle, circuit breaker and two painting inventories reuse
six approved UVEK suppliers. The glass and liquid epoxy links retain the
study's material proxies, including uncoated glass for flakes and generic
epoxy for iron-filled resin. The cubicle's polyester and zinc keep the
recorded masses. The native liquid sulphur hexafluoride supplies both
switchgear components at the plant gate, omitting market delivery. The
painting air comes from the native industrial compressor at the same
700 kPa gauge pressure. The native model uses its own electricity and
leakage assumptions. The conversion keeps the original cubic metres.
`Thomson et al., Tables S1.5, S1.7 and S1.8 <https://www.pure.ed.ac.uk/ws/portalfiles/portal/65126131/IJLCA_Postprint_Supplementary_Info.pdf>`_.

The Pelamis 315 kVA transformer retains the study's three material
proxies. The native European mixed methyl ester supplies the fluid
proxy before any diesel blending or combustion. Its feedstock shares,
sourcing and distribution differ from those of the ecoinvent market.
The unbleached kraft paper supplies the insulation proxy at the mill
gate, omitting finished-paper delivery. The native sanitary ceramics
supply retains the study's proxy for porcelain and uses a shorter
distribution boundary. The three links preserve the recorded masses.
`Thomson et al., transformer materials in Table S1.8 <https://www.pure.ed.ac.uk/ws/portalfiles/portal/65126131/IJLCA_Postprint_Supplementary_Info.pdf>`_,
`Jungbluth et al., European oil products distribution <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2018%20LCI%20of%20storage%20and%20distribution%20for%20oil%20products.pdf>`_.

The Pelamis cubicle and breaker retain the published bulk brass, bronze,
alumina and polymer inputs. The European polycarbonate and PA6 supplies
retain the study's proxies for filled polycarbonate and PA11. The European
part of the split polycarbonate purchase retains its existing delivered
recipe. The other part uses the same granulate at the factory gate. The
cubicle's global polypropylene purchase splits into seven regional
markets on the way to ecoinvent 3.12. Their combined mass links to the
native European granulate. Native technical EPDM supplies the separate
rubber input. These factory-gate models omit finished-product delivery.
The selected native white alkyd paint includes its carrier water.
Dividing the original active paint mass by the published 60% solids
fraction preserves the solids in the cubicle.
`Thomson et al., switchgear materials in Tables S1.7 and S1.8 <https://www.pure.ed.ac.uk/ws/portalfiles/portal/65126131/IJLCA_Postprint_Supplementary_Info.pdf>`_,
`Althaus et al., water-reducible alkyd paint formulation in Table 8.7 <https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals>`_,
`ecoinvent water-reducible alkyd paint reference <https://ecoquery.ecoinvent.org/3.11/EN15804/dataset/18598>`_.

The Pelamis platform uses bulk sand as ballast and buys steel wire
drawing separately from the steel stock. Native Swiss quarry sand at
regional storage preserves the ballast mass and uses Swiss production and
distribution. The native European wire-drawing service keeps the processed
mass and uses its own electricity and waste-treatment assumptions.
The original transport inventory specifies two Euro III lorry classes.
The native 7.5 and 26 tonne long-haul services keep the cargo
tonne-kilometres, with different load factors and fuel use. The
published correction confirms the small-lorry cargo masses are tonnes.
The ship link remains open because the platform uses the same ship
market both for cargo and as a fuel-consumption proxy for specialist
vessels.
`Thomson et al., Pelamis design and transport Table 2 <https://pmc.ncbi.nlm.nih.gov/articles/PMC6383585/>`_,
`Thomson et al., corrected Tables S1.1 and S1.3 <https://link.springer.com/article/10.1007/s11367-021-02011-y>`_,
`Treeze, Swiss construction materials <https://www.dflca.ch/inventories/Baumaterial/treeze_2017-Hintergrundbericht_Baumaterialien_v1.0.pdf>`_,
`FOEN, e-conseg transport inventories <https://www.aramis.admin.ch/?DocumentID=73117>`_.

The Pelamis platform and circuit breaker use the same native suspension
PVC. Five regional markets succeed each older global PVC purchase.
Their combined mass links to the native European resin at the plant
gate. The platform keeps a separate pipe-extrusion service. For these
two records, the European portion also links directly to the resin,
without generating the older delivery helper.

The breaker uses the published tetrafluoroethylene proxy for its PTFE
input. The native inventory retains the fluorochemical supply by mass.
Its original report uses site emissions and stoichiometry to estimate
PTFE production under a tetrafluoroethylene name. It has no distinct
polymerisation or forming stage. Both polymer links use the native
production estimates and omit finished-product delivery.

The platform also uses a finished glass-filled polyamide composite as a
proxy for its glass-reinforced plastic. The native European inventory
combines glass-filled polyamide and injection moulding. It preserves the
mass of the completed composite and ends at the factory gate.
`Thomson et al., corrected Table S1.1 <https://link.springer.com/article/10.1007/s11367-021-02011-y>`_,
`Thomson et al., circuit breaker in Table S1.8 <https://www.pure.ed.ac.uk/ws/portalfiles/portal/65126131/IJLCA_Postprint_Supplementary_Info.pdf>`_,
`European suspension-PVC eco-profile <https://pvc.org/sustainability/eco-profiles-epds/>`_,
`Jungbluth et al., fluoropolymer inventory, section 15.4.11 <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2012-LCI-Photovoltaics.pdf#page=183>`_.

Five CLIC Fischer–Tropsch diesel and kerosene inventories also buy silica
sand and dolomite separately. Comparable VTT biomass gasification tests
use the two minerals together as bed material. The existing German plant
supplies dried silica sand on the recorded kilogram basis. The CLIC records
specify no sand grade, particle size or delivery route. The UVEK link ends
at the plant gate. The separate dolomite demand links to the native European
quarry and mill. This supplies raw dolomite, which preserves the carbonate
mineral used for the gasification bed. Both dolomite production models use
limestone quarrying as an approximation. The UVEK dolomite link also ends
at the plant gate. The conversion retains both recorded mineral quantities.
`Cavalett and Cherubini 2022 <https://doi.org/10.1002/bbb.2395>`_,
`REDIFUEL gasification pilot, section 3.2.1 <https://redifuel.eu/wp-content/uploads/2020/05/REDIFUEL_D4.3_Report-on-the-results-of-the-validation-test-runs_FINAL_webversion.pdf>`_,
`Nordkalk dolomite specification <https://www.nordkalk.com/wp-content/uploads/2025/02/Nordkalk-Myanit-2025.pdf>`_.

The same five inventories use a fraction of a plant unit for wood
gasification infrastructure. Both ecoinvent market suppliers and the
native Swiss plant use the same reference gasifier design and lifetime.
The UVEK inventory covers construction and end of life with its own
material supply, freight and disposal routes. The conversion keeps the
recorded plant share and the separate operating inputs.
`Jungbluth et al., Life Cycle Inventories of Bioenergy, section 18.4.5 <https://pubdb.bfe.admin.ch/en/publication/download/2616>`_.

These inventories also buy caustic soda by active mass in a 50% solution.
The ecoinvent version upgrades split the generic market into three regional
supplies. All three use BrightPath's existing European delivered supply
model for these five cases. It represents membrane-cell production and
road and rail freight for the full solution. The conversion preserves the
combined active mass, including the capture variant's stated reagent make-up.
The published inventories give no particular supplier or delivery route.
`CLIC Fischer–Tropsch kerosene with capture <https://clic.psi.ch/datasets/kerosene-production-via-fischer-tropsch-from-forest-product-non-residual-with-carbon-capture-and-storage-energy-allocation/versions/1.0.2/>`_,
`Joint Research Centre transport assumptions <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC141275/JRC141275_01.pdf>`_.

The five inventories also record the fraction of an industrial gas
furnace used for each kilogram of fuel. The historical furnace dataset
describes a lower nominal rating and models the equipment using oil
furnace construction. FOEN identifies the native gas furnace as the
corresponding update. It models gas-furnace manufacture at a nominal
1 MW and includes its own freight and end of life. Gas burned within
the construction inventory represents manufacturing energy. The CLIC
records give no furnace rating, and the conversion keeps the recorded
equipment share. The forest-residue diesel and kerosene inventories pass
with all their identified dependencies.
`FOEN heating inventories, section 2.1.1.1 and table 7 <https://www.bafu.admin.ch/dam/en/sd-web/nvfAUu7H1nBr/life-cycle-inventories-of-heating.pdf>`_.

The three non-residual wood variants use the existing UVEK supply of
chipped and dried spruce. The native input is German forestry timber
measured by dry mass. The Swiss preprocessing model includes chipping,
drying and rail delivery. This represents timber grown for use as
feedstock in place of the original market for dry wood-processing
co-products. Forestry allocation and delivery differ. The native timber
records uptake of 1.81 kg CO₂ per kilogram of dry wood. The CLIC carbon
calculation uses 1.86 kg CO₂ per kilogram and its recorded flows are
retained. The non-residual diesel and kerosene inventories without
capture pass with all their identified dependencies.
`Hoeskuldsdottir 2022, section 3.3.4 <https://www.psi.ch/en/media/77183/download?attachment=>`_,
`CLIC spruce chip drying <https://clic.psi.ch/datasets/spruce-wood-chips-drying/versions/1.0.1/>`_.

The kerosene variant with capture uses purchased steam for solvent
regeneration and active monoethanolamine as make-up solvent. The native
chemical-industry steam inventory and the existing delivered European
solvent model preserve both quantities. The inventory still requires an
activated-carbon supply at the documented adsorbent use.
`CLIC kerosene with capture <https://clic.psi.ch/datasets/kerosene-production-via-fischer-tropsch-from-forest-product-non-residual-with-carbon-capture-and-storage-energy-allocation/versions/1.0.2/>`_,
`Bisinella et al., post-combustion capture <https://doi.org/10.1016/j.wasman.2021.04.046>`_.

Nine CLIC container-ship fuel variants use the same whole-port
infrastructure demand per tonne-kilometre. Both branches in the original
port market use a Rotterdam-based port model. The existing European UVEK
port covers the same civil infrastructure and uses its own construction
freight, material sourcing and disposal. The approved direct link
preserves the recorded port share and uncertainty. Ship construction,
overhaul and fuel are separate demands. The CLIC fuel scenarios inherit the
container ship inventory's construction and retirement boundary. The exact
UVEK 2025 transport model draws separately on freight ship construction and
container ship wrecking. The FOEN inventory scales construction by carrying
capacity and relates wrecking inputs to light displacement, the weight of the
empty ship. A vessel-unit helper combining the two services needs a documented
size basis for each. The CLIC lifetime overhaul also covers steel replacement,
abrasive blasting and waste. The exact UVEK maintenance process supplies
repainting and paint delivery. Published dry-dock inventory methods require
vessel-specific renewal quantities and coating areas. Both links remain open.
`Published CLIC archive <https://zenodo.org/records/24278693>`_,
`CLIC synthetic-diesel vessel inventory <https://clic.psi.ch/datasets/transport-freight-sea-container-ship-powered-with-synthetic-diesel/>`_,
`TU Delft, container-ship maintenance and retirement boundaries, sections 8.2.3–8.2.4 <https://repository.tudelft.nl/file/File_dd69688f-8d8b-4da4-b557-dfa161020933>`_,
`Life Cycle Inventories of Water Transport Services, tables 3.7–3.8 and 3.12–3.13 <https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Mobility/544-LCI-Water-Transport-Services-v2.0.pdf>`_,
`University of Strathclyde, container-ship dry-dock inventory method, sections 8.8.9 and 9.6.2 <https://stax.strath.ac.uk/downloads/xg94hq09s?locale=en>`_.

The five Fischer–Tropsch inventories and one Brazilian sugarcane-straw
ethanol inventory use generic dry zeolite powder. The ethanol inventory
uses its manufacture as a proxy for replacement adsorbent. The producers
in the ecoinvent market and the native UVEK plant use the same historical
EMPA model for European Zeolite A powder. The plant-gate link keeps the
recorded powder mass and omits market delivery. The approval covers the
generic powder and gives no assurance of a particular adsorbent grade,
shaping or service life.
`Cavalett and Cherubini 2022 <https://doi.org/10.1002/bbb.2395>`_,
`CLIC sugarcane-straw ethanol <https://clic.psi.ch/datasets/ethanol-production-via-fermentation-from-sugarcane-straw-system-expansion/versions/1.0.2/>`_,
`EMPA Zeolite A production inventory <https://www.dora.lib4ri.ch/empa/islandora/object/empa%3A16431/datastream/PDF/Fawer-1996-Life_cycle_inventory_for_the-%28published_version%29.pdf>`_.

The milling-ball inventory uses the native European single-stroke cold
impact extrusion process. The original workbook specifies one stroke by
kilogram of steel processed. The native process includes surface
preparation, tempering, compressed air and factory services. Stainless
steel and wire drawing remain separate inputs.

The stir-bar inventory uses native hot-rolled chromium steel 18/8 and a
European warm impact extrusion process with exactly two deformation
strokes. The forming process includes one warming step, compressed air,
equipment and factory operation. It uses legacy estimates and its own
European utilities. The conversion keeps the separately recorded steel,
forming and coating quantities. The workbook's numerical steel and
coating masses reconcile to the reported part mass. Its written 90/10
split differs from those numerical rows.
`Francini et al., LCI_equipment Table A10 <https://doi.org/10.5281/zenodo.17348137>`_.

The milling-ball inventory passes with the shared steel recycling
treatment described below. The laboratory PVC pipe's end-of-life link
remains open. The original workbook uses a modified polypropylene
recycling process with separately allocated treatment. The published CLIC
inventory uses positive recycled polyethylene as its impact proxy. The
native empty cut-off process for mixed plastics would drop the documented
recycling burden.
`Francini et al., workbook LCI_equipment tables A1 and A15 <https://doi.org/10.5281/zenodo.17348137>`_.

The flow-battery rods, screws and nuts inventory uses a native European
hot forming service for the archived kilogram of forging. Fastener
manufacturers document hot press forming of stainless-steel screws, bolts
and nut blanks. The UVEK model represents one hot stroke as a forming
proxy, with warming, heat treatment and shop services. Machining,
inspection and material losses in the original open-die service fall
outside this model. The conversion keeps the recorded stainless-steel
stock and section rolling.
`Zhang et al., flow-battery inventory <https://doi.org/10.1039/D4EB00027G>`_,
`RS Randack hot-forming process <https://www.rs-randack.de/en/production/forging/>`_,
`M.F. INOX stainless-steel fastener production <https://mfinox.com/competenze/>`_,
`Published CLIC rods, screws and nuts <https://clic.psi.ch/datasets/rods-screws-and-nuts-production-for-rfb/>`_.

The bus high-voltage power distribution unit uses existing UVEK suppliers
for European nylon 6, refined silver at regional storage and a populated
lead-free through-hole circuit board. The links keep the published material
masses and the separate manufacturing inputs. The native silver mix uses its
own shares of primary and recycled metal and European distribution. The
nylon and board links end at the factory gate. FOEN documents updated
component suppliers and standard freight within the board inventory. A
read-only comparison put finished-board delivery below five percent in all
16 EF 3.1 midpoint categories for the source board. The board and nylon
delivery legs combined also screened below five percent in all 16 categories
for the complete distribution unit. Three other published inventories use
the same finished-board link for battery control and interface systems and
for a rail traction converter.
`Published CLIC archive, records 1145, 1146, 3713 and 3756 <https://zenodo.org/records/24278693>`_,
`FOEN ICT inventories, section 8.3.9 and table 8.3-17 <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_.

The buffer-tank construction inventory uses a Euro III diesel lorry for
its recorded freight. The release migration splits that demand into two
markets. Both use the existing European 26-tonne regional-delivery lorry
and preserve the combined tonne-kilometres. The archive specifies no
route. The native lorry uses its own loading, road and fuel assumptions.
The inventory retains the separate steel, rolling and welding inputs.

The 8 × 8 mm DFN package inventory buys gold and generic liquid epoxy by
mass. The published material table gives the gold and epoxy retained in
the package. UVEK regional-storage gold and European plant-gate liquid
epoxy preserve those masses and the existing proxy for the unspecified
moulding epoxy. The gold sourcing and delivery mix differ. The plant-gate
resin omits finished-resin delivery, which was flagged for land use in the
source-market impact check. The reviewed inventory covers the retained
materials. Package manufacturing falls outside that boundary.

The European tungsten carbide inventory uses bulk carbon black and
gaseous merchant hydrogen. The mapping preserves the published
stoichiometric carbon demand and the separate hydrogen mass. Native
furnace black supplies generic bulk reagent at the plant gate. The
existing European hydrogen helper supplies hydrogen at 200 bar and
models steam reforming, compression and road delivery. The archived
reduction and carburisation process retains its own assumptions. The
source-market impact check flagged finished carbon black delivery for
land use, eutrophication and cancer toxicity.
`Published CLIC archive, records 2257, 4246 and 4992 <https://zenodo.org/records/24278693>`_,
`Vauche et al., package material quantities in Table 5 <https://doi.org/10.3390/su16020901>`_.

Five SHIFT6m component inventories record oxide inputs for components made
in Suzhou. The published process files confirm the neodymium and
praseodymium oxide inputs and their masses. The native Chinese separated
oxides preserve the specified material proxies. They use the Chinese
bastnasite route and plant-gate boundary, with their own process and
allocation assumptions. The files give no actual oxide supplier or route.
`SHIFT6m process files <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_.

The perovskite tandem-cell study specifies industrial city tap water.
Four German inventories use native treated tap water supplied to the user.
It models German electricity and a regionalised water balance, with
European water treatment and Swiss network infrastructure assumptions.
The mapping includes distribution, which is outside the selected ecoinvent
plant-gate proxy. It keeps the kilograms of tap water and the separately
recorded electricity. Three inventories also use the existing class 4
municipal wastewater treatment recipe. It converts each outgoing volume
into an equal positive treatment demand, with Swiss treatment and sludge
assumptions and a plant boundary. The separate in-house treatment stays
in the foreground where recorded.
`Roffeis et al., tandem-cell manufacture and industrial city water <https://doi.org/10.1039/D2SE00096B>`_,
`Published CLIC archive, records 354–357 <https://zenodo.org/records/24278693>`_.

The tandem-cell ultrapure-water inventory also uses the native Swiss
two-bed deionisation plant. It keeps the recorded fraction of a plant and
the separate water, electricity and wastewater exchanges. The native
equipment includes both resin beds, the steel and polypropylene vessel
materials, and spent-resin and lining disposal. Its boundary omits spent
steel treatment. A read-only comparison found that steel treatment
contributed less than five percent in all 16 EF 3.1 midpoint categories for
the source plant. Both equipment models use historical design assumptions.
`Published CLIC ultrapure-water inventory, record 355 <https://zenodo.org/records/24278693>`_.

The battery-grade lithium hydroxide inventory keeps the study's
monohydrate basis and recorded calcium oxide mass. The native Swiss
packed quicklime supply includes milling and packing and ends at the
plant gate. The study's transport scenario anonymises procurement, and
the combined CLIC record identifies no supplier specific to its lime.
The native generic diesel generating set keeps the fuel energy in
megajoules and includes combustion, equipment and lubricants. It models
a larger generator with different operation and emissions than the
original CLIC proxy. Grid electricity, gas heat and direct process releases
retain their separate foreground entries.
`Kelly et al., Table 3 and section 2.4 <https://doi.org/10.1016/j.resconrec.2021.105762>`_,
`Published CLIC lithium hydroxide inventory, record 2149 <https://zenodo.org/records/24278693>`_.

The Malaysian rare-earth chloride inventory keeps its separate road
freight using the European 26-tonne Euro III diesel lorry as a vehicle
proxy. The workbook leaves the route and cargo unspecified. A later
operator briefing identifies the SPCI sulfuric acid plant across the
road and describes local supply without tanker use. The environmental
assessment specifies diluted acid for leaching the filter cake.
The European UVEK plant represents acid production at the gate, with
its own inputs, utilities and allocation. The conversion keeps the
recorded active acid mass, water and separate road freight. It omits the
original generic market's finished-acid distribution.
`RAWCLIC rare-earth workbook, Malaysia leaching rows 118–125 <https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx>`_,
`Lynas briefing to the Malaysian parliamentary select committee, pp. 8–9 <https://www.parlimen.gov.my/images/webuser/jkuasa%20lamp/Laporan%20Prosiding/JPKLy%20-%20Taklimat%20di%20LAMP%2010052012.pdf>`_,
`Lynas Gebeng environmental assessment, sections 2.4.2.2 and 2.4.3 <https://parlimen.gov.my/images/webuser/jkuasa%20lamp/Memorandum/Laporan%20Preliminary%20Environmental%20Impact%20Assessment%20%28PEIA%29/Preliminary%20Environmental%20Impact%20Assessment%20and%20Quantitative%20Risk%20Assessment.pdf>`_,
`Chemical Industries Council of Malaysia, SPCI HELM product listing <https://www.cicm.org.my/membership/cicm-directory/154-south-pacific-chemical-industries-sdn-bhd>`_,
`Malaysia Ministry of Health, Gebeng acid supplier licence MCB0035/2025 <https://pharmacy.moh.gov.my/sites/default/files/document-upload/daftar-lesen-b-2025-portal-16-data-sehingga-26062025.pdf>`_.

The US tungsten carbide powder inventory uses the native carbon black
plant for the separately recorded reagent. Its merchant hydrogen now
uses a 200-bar delivery model with the same three stages as the European
helper. It combines Swiss steam methane reforming, US grid electricity
for compression, and a regional tube-trailer trip modelled with a
European truck. It preserves the recorded hydrogen mass. The actual
supplier, delivery distance and transport modes are unspecified. The
proxy uses a single reforming route and road delivery.
`Published CLIC archive, record 4988 <https://zenodo.org/records/24278693>`_,
`US Department of Energy, natural gas reforming <https://www.energy.gov/cmei/fuels/hydrogen-production-natural-gas-reforming>`_,
`US Department of Energy, hydrogen tube trailers <https://www.energy.gov/cmei/fuels/hydrogen-tube-trailers>`_,
`Schmid and Deden, 200-bar delivery scenario, Appendix A.1 <https://link.springer.com/article/10.1007/s11573-025-01229-8>`_.

Five tungsten, rare-earth and titanium dioxide inventories buy solid
sodium silicate. The native European furnace pieces supply the same dry
material by kilogram, with a comparable silica-to-alkali ratio. Preserve
the recorded purchases, including separately reported rows. The plant
uses its own energy and upstream supplies and ends at the factory gate.
The silica-gel inventory retains its separate liquor conversion.
`Published CLIC archive, mineral and pigment production inventories <https://zenodo.org/records/24278693>`_.

The aluminium sulphate link remains open. The native powder names the
anhydrous compound, and its reactant inputs are consistent with a
hydrated grade. The amount of active salt per kilogram needs confirmation
before using it for the archived doses.
`PubChem aluminium sulfate reference <https://pubchem.ncbi.nlm.nih.gov/compound/24850>`_.

The four solar thermochemical plant construction inventories use the
existing European aluminium sheet-rolling service and PVC supply at
regional storage. The conversion keeps the rolling workload and the
separate wrought aluminium stock. The mill uses its own energy and
metal-loss model. The PVC supply keeps the combined resin mass across
the two regional successor markets and applies UVEK's polymerisation
mix and freight assumptions. The power-generation and hydrogen-production
subsystems pass with their identified dependencies. The solar tower and
whole-plant assembly still have separate material gaps.
`Sadeghi and Ghandehariun, solar water-splitting systems <https://doi.org/10.1016/j.ijhydene.2023.01.234>`_,
`Published CLIC power-generation subsystem <https://clic.psi.ch/datasets/power-generation-subsystem-for-thermochemical-water-splitting/versions/1.0.0/>`_,
`Published CLIC hydrogen-production subsystem <https://clic.psi.ch/datasets/hydrogen-production-subsystem-for-thermochemical-water-splitting/versions/1.0.0/>`_.

For 274 published passenger-car and bus inventories and 52 European
lorry inventories, the road link supplies construction, renewal and
removal per metre-year. The UVEK helper combines
the native road and road removal inventories on that basis. Each foreground
keeps its separate road maintenance exchange and the amount it originally
requested. The native road uses the Swiss network and accounts for road
materials and recovery differently. The native removal includes excavation
and freight and excludes recycling of the excavated material. The lorry
model scales road provision by driving mass and computes maintenance
separately. The conversion retains both amounts.
`PSI road transport inventory documentation, section C.2 <https://zenodo.org/records/7788737>`_,
`Carculator Utilities, road construction and maintenance <https://github.com/romainsacchi/carculator_utils/blob/d5479554cbb27ee0be6d11858c9d80697f55a4d6/carculator_utils/inventory.py#L1895>`_.

The CLIC sawing slurry uses delivered European diethylene glycol. The UVEK
plant supplies the same co-product of ethylene oxide hydration. A helper
keeps the kilogram of glycol and adds European road, rail and inland-waterway
delivery from the Product Environmental Footprint guidance. The sawing slurry
and the raw gallium arsenide wafer that uses it pass with their dependencies.
`Published CLIC slurry inventory <https://clic.psi.ch/datasets/sawing-slurry-production/versions/1.0.0/>`_,
`European glycol production, section 7.2.1.2.1 <https://publications.jrc.ec.europa.eu/repository/handle/JRC109279>`_,
`European Product Environmental Footprint guidance <https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng>`_.

The global low-alloy and 18/8 stainless steel markets deliver cast steel
before hot rolling. Of the 249 inventories using low-alloy steel directly,
53 already include a separate hot rolling exchange. Both helpers use native
UVEK steelmaking at the pre-rolling gate, with electric and converter
production for low-alloy steel and electric production for 18/8. The
low-alloy route mix uses worldsteel's crude steel statistics as a proxy.
Both helpers use public European road, rail and barge scenarios. The ocean
leg uses worldsteel's semi-finished export share and the Joint Research
Centre's import distances for hot-rolled coil and stainless steel as
proxies. The scenario uses European production inventories and delivery
distances. The export statistics cover several grades and include overland
trade. The recipes carry no hot rolling service.
Fifteen newly complete dependency chains use one or both of these helpers.
`World Steel in Figures 2026 <https://worldsteel.org/data/world-steel-in-figures/world-steel-in-figures-2026/>`_,
`European Environmental Footprint freight scenarios <https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng>`_,
`Joint Research Centre steel analysis, Annex 4 <https://susproc.jrc.ec.europa.eu/product-bureau/sites/default/files/2026-03/Task%204%20LCA%20analysis_0.pdf>`_

The CLIC ammonium hydroxide inventory needed two medium-confidence direct
matches. The Swiss delivered liquid ammonia uses European production and a
different delivery mix. Native European tap water includes treatment, pumping
and distribution. The change replaces the older tap-water helper for the
exact 3.12 source profile. The finished inventory passed strict link validation
with the same signed quantities and units for both inputs.

The next CLIC review approved five links at medium confidence. The European
low- and medium-voltage electricity helpers each combine two native grids at
the needed voltage. They use UVEK's own consumption weights for Great Britain
and the remaining ENTSO-E mix after excluding the direct Russian contribution.
This retains a delivered kilowatt hour and allows differences in generation
vintage, network losses and national coverage.
`ENTSO-E statistics <https://www.entsoe.eu/publications/statistics-and-data/>`_

The electronic-waste market uses native Swiss collection and shredding.
A separate plant-gate helper serves foregrounds that already account for
incoming waste transport. It keeps the native electricity, infrastructure,
direct emissions and uncertainty fields and removes the two incoming
collection exchanges. The agricultural-diesel link uses the native machine
combustion inventory directly. The IPCC net calorific value converts fuel
energy to fuel mass.
`Swiss electronic-waste study <https://doi.org/10.1016/j.eiar.2005.04.003>`_,
`IPCC fuel conversion table <https://www.ipcc-nggip.iges.or.jp/public/2006gl/pdf/2_Volume2/V2_1_Ch1_Introduction.pdf>`_

Six earlier direct approvals still raised information-loss errors even
though the native providers supplied the same service on the same
reference basis. The exact 3.12 decisions now record the documented model
differences for Chinese low-voltage electricity, bulk copper, tap water,
two road-freight services and rail freight. This review preserves the
selected suppliers, signed quantities and units.

The five new approvals enabled nine additional inventories with all their
identified dependencies. The six corrected decisions enabled eleven more
such inventories. The comparison uses the same archive and strict link
policy before and after the changes.

A later review approved five more direct links at medium confidence. The
US rail link uses the native diesel freight service. The global reinforcing
steel market uses delivered Swiss reinforcing steel, with Swiss and European
steelmaking and rolling and with road and rail delivery. The Swiss market
serves as a proxy for global supply with a different freight mix. The Swedish
medium-voltage and UK low-voltage grids include the generation sources
flagged in the earlier review and model their entry into the grid differently.
The Australian medium-voltage link now has evidence for the exact ecoinvent
3.12 source. The five verified replacements cleared ten complete dependency
chains. Four use the reinforcing-steel supply, two use US rail, two use
Swedish electricity, one uses UK electricity and one uses Australian
electricity.

Three more direct matches supply Swiss quarried sand delivered to storage,
petroleum kerosene delivered from European refineries and 40-tonne Euro III
diesel road freight. The freight link uses a European long-haul model for the
rest-of-world vehicle class. The sand and kerosene links use the full native
distribution models, with their own regional routes and fleets. These
decisions cleared seven more complete dependency chains. Three use the
freight service, two use sand and two use kerosene.

Three passing chains use the European polycarbonate market. Its helper now
combines one kilogram of native polycarbonate granulate with the European
Commission's supplier-to-factory scenario for polymer granulate. The freight
uses native lorry, rail and inland barge datasets. The public scenario replaces
the earlier freight quantities while preserving the delivered kilogram.
`Plastics Europe polycarbonate inventory <https://plasticseurope.lca-data.com/datasetdetail/process.xhtml?uuid=c4161063-3fde-4540-ad1c-f2da1828bf7b&version=00.00.000>`_,
`Joint Research Centre Plastics LCA method, section 4.4.7.4 <https://publications.jrc.ec.europa.eu/repository/handle/JRC125046>`_

Eight further direct links cover two outputs of a 1 MWe lean-burn natural gas
cogeneration plant, light fuel oil, injection moulding, liquid epoxy resin,
delivered lead, Euro IV lorry freight and diesel rail. The cogeneration
links retain the distinct heat and electricity references and use exergy
allocation. The regional lead inventory includes primary and secondary
production and ocean freight. The European lorry and diesel rail models
use their own vehicles, operating conditions and regional infrastructure.
`ecoinvent product properties and allocation <https://support.ecoinvent.org/properties>`_,
`Plastics Europe liquid epoxy resin profile <https://plasticseurope.org/sustainability/circularity/life-cycle-thinking/eco-profiles-set/>`_

The asynchronous rail traction motor uses generic liquid epoxy for
electrical insulation. Its European market buys the same factory resin
covered by the existing direct producer link. The conversion keeps the
reference kilograms of insulation and reuses the native European resin.
The native chemical identifier differs from the documented precursor
family. This approval applies to the motor's generic insulation input.
The native profile ends at the factory gate and omits finished-resin
distribution. The motor also retains its reference to the separately
modelled electrical steel.
`CLIC asynchronous traction motor <https://clic.psi.ch/datasets/electric-motor-production-asynchronous-traction/versions/1.0.0/>`_,
`Hsieh et al., traction induction machines <https://doi.org/10.1007/s11367-026-02610-7>`_,
`Danish plastics inventory, Table 4.1 <https://lca-net.com/files/Plastindustrien_LCAreport_20121008.pdf>`_.

The separate global hot rolling helper starts with the native rolling
inventory. It swaps its one European medium-voltage electricity input for the
native global medium-voltage consumption mix, keeping the same electricity
requirement and uncertainty. The European rolling plant, fuels, maintenance,
packaging, material losses and direct releases stay in the model. Foregrounds
continue to supply the main steel input separately. This change cleared 20
dependency chains.

The Swiss rail freight link now uses the native SBB-based average directly.
It includes electric line haul, diesel shunting, rolling stock, track and
maintenance per cargo tonne-kilometre. Three further direct links supply
European scrap-based electric-arc furnace steel before rolling, heavy Euro VI
diesel freight, and heat at a modulating gas condensing boiler above 100 kW.
Each uses the native operating assumptions for the same delivered product or
service.
`European Union Agency for Railways, Swiss rail factsheet <https://www.era.europa.eu/assets/factsheets/switzerland/ERA_factsheet_CH.html>`_

The Swiss normal-strength ready-mix market needs a delivery stage. Its helper
combines one cubic metre of native concrete at the plant with a Swiss heavy
lorry trip of 20 km, the Swiss Federal Roads Office's standard distance for
concrete. The freight uses the native mix's density of 2.38 tonnes per cubic
metre. The native Portland-cement mix represents the source's range of normal
strength grades.
`Swiss Federal Roads Office, ASTRA 8B001, table 4.1 <https://www.astra.admin.ch/dam/astra/fr/dokumente/standards_fuer_nationalstrassen/astra_8b001_anwendung_der_oekobilanz.pdf.download.pdf/8B001d.pdf>`_

These five changes cleared 25 more dependency chains. Of the new passing
chains, 16 use Swiss rail, eight use electric-furnace steel, four use the
concrete helper and two use heavy lorry freight. Some chains use more than
one revised link. The boiler match cleared one inventory's own links, and
its dependencies still have open gaps.

Two further helpers supply delivered wrought aluminium alloy and primary
aluminium ingot. Each combines one kilogram of the appropriate native
material with road and sea freight. The wrought-alloy helper uses Hydro's
European extrusion-ingot delivery scenario as a proxy for global deliveries.
The primary-ingot helper uses published supplier-to-plant routes for a
European extrusion plant. The scenarios use their own freight modes, and
the native production inventories use their own regional sourcing and
recycling assumptions.
`Hydro Aluminium Extrusion Ingot Europe, table 3 <https://epd-global.no/getfile.php/13232627-1754392724/EPDer/Byggevarer/St%C3%A5lkonstruksjoner/NEPD-11950-11864_Hydro-Aluminium-Extrusion-Ingot-Europe.pdf>`_,
`apt EcoVerde EPD, table 4 <https://www.apt-alu-products.com/wp-content/uploads/EPD_IES-0024021.003_apt_EcoVerde_AL.pdf>`_

The native Swiss vehicle-gas station supplies compressed natural gas by
kilogram, with gas supply, station infrastructure, compression and losses.
It serves as a Swiss proxy for the global service. The European
medium-voltage supply outside Switzerland reuses the existing helper
that combines the native ENTSO-E and British grids. The helper's direct
Swiss contribution is about two percent and its generation mix and
grid losses reflect the native models.

These decisions cleared 14 complete chains. Seven use wrought aluminium,
three use primary aluminium ingot, two use compressed natural gas and two
use medium-voltage electricity outside Switzerland.

The LFP and LTO cathode current collectors buy primary aluminium ingot
from Asia outside China and the Gulf Cooperation Council. They model foil
rolling separately. A single ingot helper uses the UVEK smelting and
casting inventories and retains their metal basis. The International
Aluminium Institute's 2019 survey reports 97% coal and 3% hydropower for
smelting electricity in its Other Asia region. The helper uses native
Indian hard-coal power and European reservoir hydropower for those shares,
with the existing network and voltage losses. Casting electricity, heat,
raw materials, freight and most releases retain UVEK's European assumptions.
The smelter's freshwater intake and returns use cubic metres per kilogram.
The inert-waste amount uses the published global smelter scenario for the
same landfill service. The regional power model raises the EF 3.1 climate
score from 8.9 to 24.1 kg CO₂-equivalent per kilogram of ingot in the UVEK
comparison. The water-basis correction and regional power change reduce
the water-use score. The climate result is above the estimate for average
Indian production and near the upper end of published producer estimates.
The approval is limited to the two archived current collectors. An
installed-wheel replay checked 141 inventories using the ingot supplier or
related foregrounds and verified both collectors with their dependencies.
`Published CLIC archive <https://zenodo.org/records/24278693>`_,
`International Aluminium Institute, 2019 inventory, Tables 1–2 and Appendix A <https://international-aluminium.org/resources/2019-life-cycle-inventory-lci-data-and-environmental-metrics/>`_,
`Stolz and Frischknecht, smelter and cast house, Tables 3.5–3.6 <https://www.dflca.ch/inventories/Hintergrund/Stolz_Frischknecht_2016-Oekobilanz-Aluminium-Bauprodukte_v1.0-Web.pdf>`_,
`IEA PVPS, global smelter waste, Table 5.36 <https://nachhaltigwirtschaften.at/resources/iea_pdf/reports/iea_pvps_task12_report_2015_lca_of_future_pv_electricity_production.pdf>`_,
`NITI Aayog, India aluminium sector roadmap, Figures 10–11 <https://www.niti.gov.in/sites/default/files/2026-01/Roadmap_for_Aluminium_Sector_Decarbonisation.pdf>`_,
`Vedanta offering circular, Chart 16 <https://links.sgx.com/FileOpen/Vedanta%20Resources%20Finance%20II%20plc%20Tap%20Issuer%20of%20US%24300mn%2010.875percent%20Guaranteed%20Senior%20Bonds%20due%202029_OC%20dtd%2021%20Oct%202024.ashx?App=Prospectus&FileID=64177>`_.

The passenger-car engine manufacturing helper starts from the native
Golf-based engine inventory. It removes whole-engine disposal, which CLIC
models separately, and the stand-alone hot rolling link, which the steel
input already includes. It retains the native materials and production waste,
uses the native lorry-engine assembly electricity as a proxy, and adds
native metalworking fuel use scaled to the engine's metal inputs. Related
passenger-car inventories still need a used-engine shredding supplier and
an aluminium-lithium alloy supplier.
`Empa passenger-car life-cycle inventory study <https://www.empa.ch/documents/56122/458579/LCA-Mobilitaetsvergleich_Bericht.pdf>`_

The delivered sulfuric acid and caustic soda helpers each supply one
kilogram of active chemical. They use the Joint Research Centre's road
and rail distances and include the solution's water in the shipped mass.
The caustic soda helper uses native membrane-cell production, the dominant
technology in the European chlor-alkali industry. Three more chains now
pass with delivered sulfuric acid and two with delivered caustic soda.
`JRC delivery scenarios, table 5 <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC141275/JRC141275_01.pdf>`_,
`Euro Chlor industry review <https://www.eurochlor.org/wp-content/uploads/2024/08/Chlor_Alkali_Industry_Review_2023_2024.pdf>`_

Three published European scenarios use the same delivered caustic soda helper
across the regional markets introduced by the ecoinvent release migration.
They originally specify a global caustic soda market. The scoped approvals
preserve the total active chemical mass and represent European industrial
procurement for EDTA disodium salt, forest-residue ethanol and incinerator
carbon capture. The EDTA input and output remain on the published reaction
batch basis. For forest-residue ethanol, the native milled dolomite supplies
the mineral at the plant gate. The native ocean tanker model supplies the
published tonne-kilometres, and the foreground keeps its inland freight.
Incinerator carbon capture also uses the reviewed chemical-plant steam for
indirect solvent regeneration. Activated carbon still blocks that inventory.
EDTA disodium salt and forest-residue ethanol production pass with this
review. The ethanol fuelling-station inventory uses the verified production
inventory and still has five supplier gaps of its own.
`Zhang et al., European flow-battery study and supplements <https://doi.org/10.1039/D4EB00027G>`_,
`CLIC forest-residue ethanol inventory <https://clic.psi.ch/datasets/ethanol-production-via-fermentation-from-forest-residue-energy-allocation-2/>`_,
`Bisinella et al., carbon capture in waste incineration <https://doi.org/10.1016/j.wasman.2021.04.046>`_.

Nineteen additional CLIC inventories reuse the delivered European caustic
soda supply. Fifteen use a historical global market whose regional
successors all map to that supply. Four BAT4EVER records already identify
the rest-of-world market as their adapted supplier. The conversion keeps
the combined kilograms of active sodium hydroxide and uses the existing
membrane-cell production and delivery assumptions. For four generic
chemical and desulfurisation inventories, the archived mass basis is
supported by the recipe notes or the reaction balance.
`Published CLIC archive <https://zenodo.org/records/24278693>`_.

For a geographically specific United States supply, the public USLCI
membrane-cell inventory provides measurements from three plants. Its
reference unit is one kilogram of 50% solution. The linked brine flow has
no stated concentration. The report's upstream brine and part of its acid
model are adaptations of ecoinvent data. An independent UVEK or public
substitute would need a verified quantity basis for those inputs, treatment
of cogenerated electricity and evidence for finished-solution delivery.
`USLCI membrane-cell inventory <https://lcacommons.gov/lca-collaboration/National_Renewable_Energy_Laboratory/USLCI_Database_Public/dataset/PROCESS/344a7ac0-8c18-4869-bb63-3e44e811a1d9?commitId=c53aed355741a068d615f1a7674a2c6218ce98dd>`_,
`American Chemistry Council primary-data report, tables 13 and 17 <https://www.americanchemistry.com/content/download/10045/file/Cradle-to-Gate-Life-Cycle-Analysis-of-Polyvinyl-PVC-Resin.pdf>`_.

The native regional-storage inventories supply delivered European heavy fuel
oil, kerosene, light fuel oil and methanol. They include storage and freight.
The methanol match uses the Swiss stockist and a natural-gas reforming inventory.
The native semiconductor-grade gallium stockist adds European air and road
freight to the reviewed 6N producer. The geographic sourcing, transport modes
and operating assumptions differ from the source markets.
`USGS gallium mineral yearbook <https://pubs.usgs.gov/myb/vol1/2022/myb1-2022-gallium.pdf>`_

The 5N indium production link uses a factory-gate helper based on the native
European inventory. The helper keeps recovery and refining from zinc leaching
residues and removes the outbound air and road freight for the finished metal.
The native yield, allocation and process inputs represent the UVEK model.
`ecoinvent indium production documentation <https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/7894/documentation>`_

The kerosene match cleared the direct links in eight more inventories.
Their dependencies still have other unresolved links.

Five further matches use native European natural-gas heat and two regional
diesel lorry classes, plus Swiss mixed-plastic incineration and inert
construction-waste landfilling at the treatment gate. The heat uses the
native power-grid region as its geographic proxy. The freight supplies
cargo tonne-kilometres for the appropriate weight class and Euro standard.
The waste links preserve the signed kilogram entering treatment and use the
native moisture, residue-handling and operating assumptions.
`ecoinvent mixed-plastic treatment documentation <https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/28390/documentation>`_,
`ecoinvent Swiss inert-waste landfill documentation <https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/6879>`_

Two collection helpers add only transport to the native treatment. Inert
mineral waste uses native inert landfill with a published 40 km collection
scenario for mineral construction waste. Hazardous waste uses native
dedicated incineration with a 100 km scenario from a public European
waste-oil inventory. These distances serve as proxies for the corresponding
waste markets. Both helpers retain treatment of one kilogram of collected
waste, and the native facilities use their own treatment and residue models.
`Construction-waste transport scenario <https://doi.org/10.1111/jiec.70043>`_,
`European hazardous-waste collection inventory <https://esu-services.ch/fileadmin/download/publicLCI/bussa-2021-LCI%20for%20the%20gas%20distribution.pdf>`_

These decisions cleared 15 more dependency chains. Five needed both
mixed-plastic incineration and Euro IV lorry freight, and three needed both
inert landfill and Euro VI lorry freight. Four use the inert-waste
collection helper and three use the natural-gas heat match. For each of
the seven decisions, withholding its approval caused a passing inventory
that uses it to fail. The hazardous-waste collection helper enabled an
individual inventory to pass, and its dependencies still have open gaps.

Three further direct matches cover European PVC resin delivered from
regional storage, useful natural-gas heat and Chinese medium-voltage
electricity. Both PVC supplies combine suspension and emulsion resin.
The heat uses the European native mix as a proxy for rest-of-world heat
from dedicated plants and cogeneration. The national Chinese electricity
mix represents the State Grid aggregate and includes the other Chinese
grid regions.
`European PVC eco-profiles <https://pvc.org/sustainability/eco-profiles-epds/>`_,
`State Grid service area <https://obor.nea.gov.cn/v_country/getData.html?id=1094&status=2&webSiteId=2>`_

Three delivery helpers add freight to native production. The liquid
oxygen route uses a documented Polish bulk delivery as a regional proxy.
Packed quicklime uses a road distance from observed central European
lime deliveries. Glass fibre uses a documented European composite
producer's road and sea route, with native ocean freight representing the
short sea leg.
`Polish oxygen supply study, table 2 <https://doi.org/10.1016/j.scitotenv.2021.147401>`_,
`European Commission lime market decision, paragraphs 24–25 <https://eur-lex.europa.eu/legal-content/EN/TXT/PDF/?uri=CELEX%3A32017M8626>`_,
`Inpipe composite supplier routes, section 4.6 <https://www.inpipe.se/wp-content/uploads/LCA-report-1043-Inpipe_MW5.pdf>`_

Together these six decisions cleared 14 additional dependency chains.
Of the 1,007 complete chains in that full run, 517 use direct links throughout.
The other 490 use reviewed helpers whose quantities come from UVEK 2025 or
public scenarios. A total of 177 chains also use at least one existing
input-free cut-off stock helper.

All 128 archived inventories that directly use the engine shredding supplier
are European passenger-car inventories. The native treatment represents the
same reference engine and shredding stage, with Swiss incineration for the
separated plastics and residue. The source uses a global residue-treatment
mix that includes landfill and unmanaged routes. The approval covers only
the documented European foreground activities. Each signed kilogram of waste
becomes one kilogram of native treatment service.

The original passenger-car workbook and the published CLIC glider
lightweighting inventory share the same activity code. The PSI study
models lightweighting using bulk automotive aluminium and maps the
aluminium-lithium supplier to native aluminium-magnesium alloy in its
original UVEK correspondence. This preserves the kilogram of lightweighting
alloy stock in the foreground model. The alloy chemistry, production mix
and factory-gate delivery boundary differ. The archive also uses the
aluminium-lithium supplier in a tank liner and a lorry cabin. Both uses
remain blocked pending their own evidence.
`PSI vehicle inventory methodology, sections I.C.8 and III.B.2, and Annex A <https://downloads.ctfassets.net/4y40wxcxzkmz/5p6HLqNvy0A1ri6P2wiEl3/f4d26e0191c19967ddf5420968203be7/vehiclelca_psi_2023.pdf>`_

BrightPath checks each scoped approval against the foreground activity code,
name, reference product, location and unit before applying the supplier
rule. The checks also run when an older ecoinvent release reaches the 3.12
conversion step. Unreviewed uses produce a blocked supplier-quality finding.
These two approvals cleared the glider inventory and 92 passenger-car chains.

The next two approvals cover 81 published European passenger-car inventories
from the same PSI study. Each buys complete NMC622 traction batteries by
mass and sends the corresponding spent mass to treatment. The vehicle
inventories account for pack freight through the supplier. The pack helper
combines 60% native NMC622 cells with 40% native balance of plant, which includes
enclosure, electronics, cooling and assembly. The native cell has a pouch
container, and the source uses a rigid prismatic case. For these vehicles,
both represent the complete pack by mass. The helper treats the matching
road and container freight on the two native modules as part of PSI's
published China-to-Europe route and adds the balance once. Freight further
upstream in the material supply stays with its native suppliers. The physical
pack mass stays the same, while sourcing, factory utilities and delivery
reflect the UVEK inventories and PSI scenario.

The spent-battery demand links directly to the native mixed-treatment
inventory named in the study. Its two treatment branches include road
collection and charge the vehicle for the treatment service. The native
process hands off recoverable nonferrous material where the ecoinvent
process includes separate further refining. The scoped link preserves
one kilogram of collection and treatment demand using UVEK's positive
service convention. Both decisions were necessary for each of the 32
additional dependency chains verified in the full audit.
`PSI vehicle inventory methodology, sections I.C.6, I.C.10, III.D.1 and Annex A <https://downloads.ctfassets.net/4y40wxcxzkmz/5p6HLqNvy0A1ri6P2wiEl3/f4d26e0191c19967ddf5420968203be7/vehiclelca_psi_2023.pdf>`_,
`UVEK 2025 MobiTool integration, battery datasets <https://www.bafu.admin.ch/dam/en/sd-web/Tydpxykf0LdS/report_mobitool_integration_project.pdf>`_.

Twenty-eight European lorry production inventories already select a
complete NMC622 pack as a proxy for their original battery mix. The
conversion reuses the supplied passenger-car pack model and its European
delivery scenario. Its enclosure, controls and cooling are a passenger-car
design proxy. Each lorry retains the published battery mass and purchase
and retirement amounts, which already include replacements. The native
mixed-technology battery treatment accepts the same spent pack mass.
BrightPath changes the sign once to express the positive treatment demand
and uses UVEK's collection, recovery and residue assumptions.
The wheel audit cleared both links in all 28 lorry inventories and
rechecked 30 downstream records. Other foreground dependencies remain open.
`Published CLIC archive, European lorry battery and retirement exchanges <https://zenodo.org/records/24278693>`_.

The conventional stationary and mobile battery inventories use the same
native mixed treatment for the recorded pack mass or, where the inventory
specifies it, the cell mass alone. The LTO capacity inventory assigns
retirement separately to the cells and fixed noncell hardware. The two
UVEK treatment demands add up to the original retired material mass, with
controls handled separately. Each signed waste input becomes an equal
positive treatment demand. The UVEK service uses representative battery
composition, collection, treatment shares and residue routes.
Chemistry-specific recovery and a separate disposal route for the pack
hardware remain unverified.
`Published CLIC archive <https://zenodo.org/records/24278693>`_,
`CLIC LTO battery-capacity inventory <https://clic.psi.ch/datasets/market-for-battery-capacity-li-ion-lto/>`_.

The LFP and LTO electrolyte inventories (1241 and 1308) use the same
Chinese plant-gate lithium hexafluorophosphate as their exact native UVEK
counterparts. The native recipes use the same salt and solvent fractions.
The older ecoinvent route splits the salt purchase into two regional
branches. Both use the native salt and preserve their combined mass.
The native supplier uses its own production model and ends before finished
salt distribution. The conversion keeps the separately recorded solvent.
`Published CLIC archive, records 1241 and 1308 <https://zenodo.org/records/24278693>`_,
`Schmidt et al., stationary battery inventories <https://doi.org/10.1021/acs.est.8b05313>`_.

The LFP cathode paste (1240) uses the same N-methyl-2-pyrrolidone and
polyvinylfluoride as the corresponding native paste recipe. Both matches
preserve the recorded mass and the original binding-polymer proxy.
The European solvent and US polymer inventories end at their plant gates.
Their production models use native upstream inputs. The paste and its
identified dependencies pass validation.
`CLIC LFP cathode paste <https://clic.psi.ch/datasets/cathode-paste-lfp/versions/1.0.0/>`_.

The LTO electrode material foreground (1309) buys one kilogram of finished
lithium titanate spinel. The native supplier and the foreground share
the same identity, which would make a direct replacement link back to
the foreground in Brightway export. One distinctly named helper carries
the exact UVEK inventory. It preserves the five native inputs, fossil
carbon dioxide emission and exchange uncertainty. The native inventory
uses the carbonate production route, global electricity and European
freight assumptions. The foreground passes with the helper, and the
Brightway export keeps the supplier distinct.
`Published CLIC archive, record 1309 <https://zenodo.org/records/24278693>`_.

The revised LTO anode paste (1306) buys battery-grade graphite as a raw
ingredient, with carbon black and the binders recorded separately. Use the
Chinese plant-gate graphite supply. Its legacy coke and electricity model
uses a different starting inventory and omits finished-product delivery.
The polyvinylfluoride and carboxymethyl cellulose purchases use the native
suppliers in the exact paste counterpart. The CMC link also covers the LFP
paste and graphite-anode inventories' recorded dry binder mass. The LTO
paste passes with all its identified dependencies.
`CLIC LTO anode paste <https://clic.psi.ch/datasets/anode-paste-lto/versions/1.0.2/>`_,
`JRC battery-grade graphite inventory <https://eplca.jrc.ec.europa.eu/EUFRP/showProcess.xhtml?stock=SASLAB&uuid=6af6a4f9-80ed-409a-84de-3c60484175b3>`_.

The sodium-ion hardware inventory sends its casings and busbars for
treatment after separation from cells and controls. Its helper uses
native collection and shredding for the full hardware mass. It sends the
recorded polypropylene share, about 44 percent, to the low-moisture
polyethylene incinerator used in UVEK's combined PE/PP product route.
The remaining steel, copper and aluminium are handed off as scrap.
The model ends at that handoff and uses Swiss freight, treatment and
residue assumptions. The actual recovery yield, transport route and
additives are unspecified. The approval applies only to this hardware
inventory.
`Published CLIC archive, module hardware record 3798 <https://zenodo.org/records/24278693>`_,
`FOEN ICT inventory, section 8.8.4 <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_,
`Battery Pass rulebook, page 40, separated passive battery components <https://en.acatech.de/wp-content/uploads/sites/6/2023/04/2_202304_Battery-Pass_Rules-for-calculating-the-Carbon-Footprint_upd.pdf>`_.

The four reviewed copper-tab and current-collector inventories use the
source anode-copper market as conductive stock and model sheet rolling
separately. The corresponding UVEK battery components use refined copper
for the same input. The scoped mapping uses native regional copper stock,
which includes refined copper and freight. The UVEK stock mix changes the
refining, secondary content and shipping assumptions. Copper-refining
activities require unrefined feedstock and remain outside this approval.
`Crenna et al., modular battery inventories <https://doi.org/10.1016/j.resconrec.2021.105619>`_,
`Schmidt et al., stationary battery inventories <https://doi.org/10.1021/acs.est.8b05313>`_.

Eighteen more battery and aircraft inventories reuse the regional
copper stock. The archive uses the anode-copper market as fabrication
stock for battery components, aircraft electrical conductors, motors
and pumps. The conversion keeps each positive kilogram and the separate
rolling and drawing services. Two cathode-production inventories still
require actual refining feedstock.

Fifteen cable, electrolyzer, smartphone and aircraft inventories use the
European wire-drawing service. Their copper stock and drawing work remain
separate. The native drawing operation includes its own make-up copper for
process losses and uses European electricity and freight assumptions.

Seventeen power electronics and battery inventories use the existing
UVEK surface-mount resistor plant. They preserve the published component
mass, including the two separate purchases in each of the road-equipment
inventories. UVEK uses its own substrate and metal inputs and ends at the
factory gate. Finished-component freight represented at most 10% of
each screened EF 3.1 category. The supplier models showed larger
differences in several categories, including climate change. The GPU
purchase specifies RoHS parts, and the lithium–sulfur board has an
ambiguous gram conversion. Both require separate review.
`Published CLIC archive, copper and resistor purchases <https://zenodo.org/records/24278693>`_.

The global tin market links directly to native metallic tin at regional
storage, the same correspondence used in the PSI vehicle study. The UVEK
inventory includes mine and smelter inputs and road and ocean freight. It
uses older production estimates and a European delivery boundary. The
approval applies to generic metallic tin by mass.
`PSI vehicle inventory methodology, Annex A <https://downloads.ctfassets.net/4y40wxcxzkmz/5p6HLqNvy0A1ri6P2wiEl3/f4d26e0191c19967ddf5420968203be7/vehiclelca_psi_2023.pdf>`_,
`UVEK inventories for electronic components <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_.

The German home-battery cabinet uses vulcanised EPDM for a seal and already
models road and rail freight at cabinet level. The scoped mapping uses the
European UVEK EPDM plant inventory and retains that foreground freight.
The delivered cast-aluminium helper uses one kilogram of native foundry
alloy and adds the road and sea legs from Hydro's published European
delivery scenario. This provides delivered casting stock before the
customer's forming step. Sourcing and recycling shares differ between models.
`Jasper et al., battery cabinet inventory <https://doi.org/10.1016/j.jclepro.2022.132899>`_,
`Hydro foundry alloy declaration, table 1 <https://epd-global.no/getfile.php/13225701-1743172395/EPDer/Byggevarer/St%C3%A5lkonstruksjoner/NEPD-9500-9155_Hydro-REDUXA-4.0--Foundry-Alloy-with-more-than-8-Si%281%29.pdf>`_.

The cement-capture inventories buy fresh monoethanolamine to replace
solvent losses. Their scoped delivery helper combines UVEK production with
the European Commission's organic-solvent freight scenario and calculates
the carried mass using the published assay for technical monoethanolamine.
Thirty Northern European incineration inventories also use active
monoethanolamine for solvent makeup. The same helper serves their positive
solvent demands and preserves the archived quantities. The 55 fixed zero
solvent rows are recorded as inactive in the CLIC audit.
For the cement-capture inventories that use steam as indirect heat for
solvent regeneration, the reviewed local steam market and plant links use
native chemical-plant heat directly, preserving each megajoule of demand.
UVEK uses a closed steam system with a different energy mix and water
balance. The cement foregrounds keep their documented process water supply
or reuse. The direct heat approvals apply to those reviewed activities.
`European Commission transport scenario, table 5 <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC141275/JRC141275_01.pdf>`_,
`Meunier et al., cement carbon capture <https://doi.org/10.1016/j.renene.2019.07.010>`_,
`Bisinella et al., waste-incineration carbon capture, section 2.3 and table 2 <https://doi.org/10.1016/j.wasman.2021.04.046>`_,
`Gallego Dávila et al., cement capture heat supply <https://doi.org/10.1016/j.jclepro.2023.138935>`_.

The 32 reviewed wet-scrubbing incineration inventories report ferric chloride
by active mass. The native Swiss process includes the carrier water but also
reports each kilogram on an active basis. One delivery helper preserves the
foreground amounts and transports the full 40% solution under the same
European road and rail scenario. The native manufacturing model represents
the historical Swiss production mix.
`Althaus et al., chemical inventories, tables 45.2 and 45.7 <https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals>`_,
`Bisinella et al., wet-scrubbing consumables, table 2 <https://doi.org/10.1016/j.wasman.2021.04.046>`_,
`European Commission transport scenario, table 5 <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC141275/JRC141275_01.pdf>`_.

The cobalt and tungsten effluent-treatment inventories reuse the same
ferric chloride delivery helper. Their source workbooks specify active
ferric chloride in a 40% solution and loose milled limestone, which the
older ecoinvent release labelled lime. The native Swiss mill supplies the
same ground mineral at the plant. The source market includes distribution.
The foregrounds retain neutralisation, metal precipitation and inert
residue disposal. After pretreatment, they send the same cubic metres
to the native average Swiss sewage treatment service. This service
includes a sewer network, plant operation and sludge handling with
Swiss assumptions for infrastructure and releases. Both treatment
inventories and their dependent metal production inventories pass.
`Aromaa et al., hardmetal recycling, table 1 <https://doi.org/10.1021/acssuschemeng.2c01969>`_,
`Hardmetal recycling supplement, sections S1.5 and S4 <https://doi.org/10.1021/acssuschemeng.2c01969.s001>`_,
`Lai et al., cobalt and tungsten source workbooks <https://zenodo.org/records/15075067>`_,
`Doka, wastewater treatment, part IV <https://www.doka.ch/13_IV_WastewaterTreatment.pdf>`_.

The tungsten purification workbook specifies magnesium chloride recovered
from titanium sponge production. The source market merely passes
through the allocated stock. BrightPath links the recorded positive
kilogram demand directly to the existing input-free cut-off stock.
The source market adds no transport or further treatment. This preserves
the workbook's recovered-material boundary, the other purification inputs
and the two downstream reference bases.
`Lai et al., tungsten workbook, PR4 APT Europe Recycling, row 40 <https://zenodo.org/records/15075067>`_,
`Aromaa et al., hardmetal recycling, table 1 <https://doi.org/10.1021/acssuschemeng.2c01969>`_.

Thirty-four semi-dry incineration inventories use packed hydrated lime. The
helper keeps the active calcium hydroxide from each kilogram of the study's
91% commercial reagent. It uses the Swiss packed product with the
manufacturer's 97.8% grade as a proxy and calculates delivery on the supplied
mass. Thirty-two wet-scrubbing inventories use a commercial 95% calcium
carbonate reagent. The helper uses the Swiss mill's fine ground limestone,
with a published 94.6% calcium carbonate grade, at the same commercial mass.
The study uses a precipitated carbonate supplier to represent this reagent.
The ground mineral is a wet-scrubbing substitute with a different
manufacturing route. The foregrounds retain their original consumptions,
scrubber operations and residues.
`Bisinella et al., incineration consumables, table 2 <https://doi.org/10.1016/j.wasman.2021.04.046>`_,
`EU waste incineration reference, section 2.5.4.1 <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC118637/jrc118637_wi_bref_2019_published.pdf>`_,
`Manufacturer hydrated lime specification <https://www.kfn.ch/fileadmin/Dateiliste/7_Downloads/Technische_Merkblaetter/nekapur2_F.pdf>`_,
`Manufacturer ground limestone specification <https://www.kfn.ch/fileadmin/Dateiliste/7_Downloads/Technische_Merkblaetter/nekafill15_E.pdf>`_,
`European Commission lime supply decision, paragraphs 24–25 <https://eur-lex.europa.eu/legal-content/EN/TXT/PDF/?uri=CELEX%3A32017M8626>`_.

The delivered low-sulfur diesel mapping also covers 66 reviewed Northern
European incineration inventories with a positive fuel demand. The native
regional-storage supply covers the fuel stage. The archive check preserved
fuel quantities, uncertainty and the original air emissions. This scope uses
the same native supply and preserves any differences in how the foregrounds
record fuel use and emissions.
`Bisinella et al., incineration consumables, table 2 <https://doi.org/10.1016/j.wasman.2021.04.046>`_,
`EU fuel-quality directive, Article 4 <https://eur-lex.europa.eu/eli/dir/1998/70/2023-11-20/eng>`_.

Seven published waste-incineration variants credit exported heat against
natural-gas heat production. The conversion preserves each negative
megajoule and its separate electricity credit. Both backgrounds use
gas-fired boilers and cogeneration. UVEK uses its own European shares,
plant efficiencies and co-product allocation. The gas link covers the
archived displacement scenario from the study. The 2020–2030 Nordic mix
used as the paper's baseline is a different scenario. After this change,
activated carbon is the only observed supplier gap in the seven variants.
`Bisinella et al., sections 2.6 and 3.3 and Figure 6 <https://doi.org/10.1016/j.wasman.2021.04.046>`_,
`Published CLIC archive <https://zenodo.org/records/24278693>`_.

The full audit through the capacitor changes found 60 inventories from the
Bisinella et al. incineration study with activated carbon as their only
observed mapping blocker. UVEK 2025 lacks a corresponding
activated carbon production dataset. An independently documented supply
model needs to cover the activation stage, the functional adsorbent grade
and delivery before these inventories can pass. The USLCI coal-based
proxy covers only the material input. Neova reports combined energy use
for its peat-based activated-carbon plant and the Ilomantsi power plant.
The European Environment Agency's 2024 entry for the site
(``0100303527.ProductionFacility``, report ``7028221``) lists operating
hours and has no pollutant-release records. These records leave the
activated-carbon plant's own utilities and direct emissions unresolved.
Li et al. supply independent factory inputs and selected stack pollutants
for five Chinese activated-carbon routes. The coal inventories need further
evidence for their direct fossil carbon balance and for the grade supplied
for mercury and dioxin control in these incinerators. The supplements carry a
noncommercial licence.
`USLCI granular activated carbon production proxy <https://www.lcacommons.gov/lca-collaboration/National_Renewable_Energy_Laboratory/USLCI_Database_Public/dataset/PROCESS/b0d4a167-e4f4-3ecd-8ce0-76caf610a6ff>`_,
`Neova 2025 annual report, energy consumption <https://www.neova-group.com/wp-content/uploads/2026/03/neova_reports_2025_24032026-1.pdf>`_,
`European Environment Agency Industrial Emissions Portal data service <https://discodata.eea.europa.eu/Help.html>`_,
`Li et al., factory inventory tables <https://doi.org/10.1021/acssuschemeng.5c04447.s002>`_,
`EU waste incineration reference, section 4.5.6.2 <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC118637/jrc118637_wi_bref_2019_published.pdf>`_.

Pulverised HOK activated lignite is an industrial candidate for the
incinerators' flue-gas injection. Its manufacturer documents mercury and
dioxin capture by the injected grades. The Schweinfurt plant reports using
hearth-furnace coke in its municipal waste incinerators. A technical study
for the North Rhine-Westphalia parliament identifies dried local lignite as
the feedstock and distinguishes the powdered HOK products from the coarser
grades. Germany's 2026 greenhouse gas
inventory reports 2.9455 kg of fossil CO2 per kg of lignite coke from the
Fortuna-Nord hearth furnaces under solid-fuel processing. The national air
pollutant inventory also reports particulate factors for lignite coke.
The plant also processes other lignite products. The German Environment
Agency describes steam recovered from the two hearth furnaces and used in
the site's lignite drying. The operator reports combined heat and power.
The greenhouse-gas factors alone leave the carbon and energy split between
the adsorbent, the shared drying circuit and the other outputs unresolved.
A supplier inventory still needs the raw-lignite input and purchased
utilities attributable to the adsorbent.
The supplier link remains open.
`Bisinella et al., wet and semi-dry flue-gas control <https://orbit.dtu.dk/en/publications/environmental-assessment-of-carbon-capture-and-storage-ccs-as-a-p/>`_,
`Rheinbraun HOK waste gas treatment manual <https://cdn.zummit.com/002/12/106/4701A7DA383680-HOKProduct-information-and-use-in-Waste-gas-treatment.pdf>`_,
`GKS Schweinfurt environmental declaration, table 5-3 <https://www.gks-sw.de/images/nachhaltigkeit/Umwelterklaerung.pdf#page=47>`_,
`TU Freiberg technical study for the NRW parliament, section 3.3.2 <https://www.landtag.nrw.de/files/live/sites/landtag-r20/files/Internet/I.A.1/EK/16.WP/EK_II/EK_II_-_Info_16-402-TU_Freiberg.pdf>`_,
`RWE Fortuna-Nord factory description <https://www.rwe.com/der-konzern/laender-und-standorte/fabrik-fortuna-nord/>`_,
`Rheinbraun production process <https://www.rheinbraun-brennstoff.de/unternehmen/produktion/>`_,
`Germany's 2026 UNFCCC inventory, section 3.3.1.3 and table 113 <https://unfccc.int/sites/default/files/resource/NID2026_Germany.pdf>`_,
`German Environment Agency, industrial mercury sources, section 2.7.1 <https://www.umweltbundesamt.de/sites/default/files/medien/5750/publikationen/2021-04-26_texte_67-2021_quecksilberemissionen_0.pdf>`_,
`German Informative Inventory Report, lignite coke production <https://iir.umweltbundesamt.de/2025/sector/energy/fugitive/solid_fuels/start>`_.

Rheinbraun reports operating examples with powdered activated lignite in
semi-dry waste gas cleaning and upstream of a wet scrubber. Its comparison
includes matched doses of activated carbon and lignite powder for dioxin
and furan removal. This supports testing the powder for both Bisinella
uses without changing the recorded sorbent mass. Germany recorded 149,000
tonnes of lignite coke in 2024 and Fortuna-Nord was its sole producer.
The EU Union Registry
reports 415,965 tonnes of verified CO₂ for the Fortuna-Nord hearth-furnace
installation (DE 4100), about 2.79 kg per kilogram of coke. The German
pollutant register reports the same rounded CO₂ for the facility and
separate nitrogen oxides, sulfur oxides, mercury and dust releases. Its
facility also includes coal mills. The registers give an annual check on
plant emissions. They give no split for the lignite feed, shared drying
energy or pollutants attributable to the adsorbent grade.
`Rheinbraun operating examples and comparison, figures 12–15 <https://www.rheinbraun-brennstoff.de/fileadmin/user_upload/implementation_of_process-integrated_waste_gas_cleaning_using_activated_lignite.pdf>`_,
`German Environment Agency, 2026 inventory, table 112 <https://www.umweltbundesamt.de/system/files/medien/11850/publikationen/2026-05/30_2026_CC.pdf>`_,
`European Commission, verified emissions, DE 4100, 2024 <https://climate.ec.europa.eu/document/download/53018483-62b3-499e-9ab9-b4a831cc44f4_en?filename=verified_emissions_2025_en.xlsx>`_,
`German pollutant register, 2024, facility arb-2017-362008-800-0197043 <https://thru.de/downloads/>`_.

Rheinbraun's historical process documents describe a dried lignite feed
and a steam circuit serving activation, electricity generation and lignite
drying. The production example gives a coke output rate but no matching
lignite input rate. A Dutch waste-incinerator assessment estimates about
38 MJ of cumulative energy per kilogram of powdered HOK for two scrubber
designs. The estimate gives a check on total energy demand. The quantity
of lignite and the shares of purchased and recovered utilities attributable
to the adsorbent still need product-specific evidence.
`Rheinbraun steam-recovery design <https://patents.google.com/patent/DE2808995A1/en>`_,
`Rheinbraun hearth-furnace production example <https://patents.google.com/patent/DE2741075A1/en>`_,
`Delfzijl flue-gas treatment assessment, table 4 <https://pas.commissiemer.nl/files/nl/3064/3064-bijlage-1-9-onderzoek-rookgasreiniging.pdf>`_.

A historical furnace example for calcium carbide gives a feed-to-coke
comparison of about 6 kg of raw lignite or 2.83 kg of dried lignite per
kilogram of hot coke. Its wet and dried feed figures agree to within one
percent on dry solids. The example ends at hot coke for carbide production.
The flue-gas adsorbent still needs its own verified feed rate, activation
and finishing inputs, and allocation of recovered steam.
`Hearth-furnace calcium carbide patent, process example <https://patents.google.com/patent/DE2925897A1/en>`_.

A Polish operating study gives a second candidate for the powdered carbon.
It reports coal use, purchased electricity by production stage and pyrolysis
gas composition for an industrial steam-activated sorbent. A power
plant trial used it for mercury control upstream of wet desulfurisation.
A co-author is affiliated with Grand Activated. That company later won a
powdered carbon contract for a Warsaw waste incinerator with semi-dry
treatment and carbon injection. The award gives no product grade, so the
link between the studied recipe and the contracted product still needs
confirmation.
The study covers the pyrolysis gas but leaves the full carbon balance,
solid byproducts and other emissions open for a supplier inventory.
`Gazda-Grzywacz et al., sections 2.4.3 and 4.3 and supplementary tables S2–S5 <https://doi.org/10.3390/en14133844>`_,
`Warsaw powdered carbon award, lot 1 <https://ted.europa.eu/en/notice/618477-2026/xml>`_,
`Warsaw waste incinerator, flue-gas cleaning system <https://www.mpo.com.pl/wwe/najczestsze-pytania>`_.

Bisinella et al. describe activated-carbon injection in both the wet scrubbers
and semi-dry bag-filter systems. This supports reviewing a powdered
flue-gas adsorbent rather than relying on the generic granular market name.
Norit documents GL 50 as a steam-activated powder for incinerator mercury
and dioxin control. The safety data sheet names its Klazienaveen entity.
The Dutch PBL/TNO study estimates a carbon balance for the predominantly
peat-fed Klazienaveen plant from site-wide greenhouse gas emissions and
estimated output. PBL/TNO describe lignite as the usual feedstock for the
site's gas- and water-purification products. The GL 50 production route,
its share of site output and its process electricity and direct non-CO2
emissions still need evidence.
The Ningxia Henghui assessment reports materials, utilities and selected
air pollutants for a mix of coal-based pellets and crushed and treated
grades. It gives no complete fossil carbon balance for an injectable grade.
The DWA survey gives physical inventory ranges for water-treatment carbons.
Those ranges cannot fill the grade-specific emissions gap in either plant.
`Bisinella et al., section 2.2 and table 2 <https://orbit.dtu.dk/files/256804010/Bisinella_at_al._2021_CCS_Orbit_1_.pdf>`_,
`Norit incinerator adsorbent grades <https://norit.com/applications/gas-and-air/waste-flue-gas>`_,
`Norit GL 50 safety data sheet <https://www.reunion.gouv.fr/contenu/telechargement/24207/191084/file/piece_60_fiche_securite_charbon_actif.pdf>`_,
`PBL/TNO Dutch activated carbon study, section 3.5 <https://www.pbl.nl/uploads/default/downloads/pbl-2021-decarbonisation-options-for-the-dutch-activated-carbon-industry-3885.pdf>`_,
`Ningxia Henghui environmental assessment <https://www.shizuishan.gov.cn/zwgk/zdlyxxgk/zdxmjs/swbcrur/202501/P020250122478619110421.pdf>`_,
`DWA activated-carbon survey, pp. 1064–1065 <https://micropoll.ch/wp-content/uploads/2020/06/2016_DWA_FB_Aktivkohleeinsatz-auf-kommunal_d.pdf>`_.

Amager Bakke's procurement notice confirms the carbon's function in
removing both mercury and dioxins. It includes classifications for new
and regenerated activated carbon. A search of all 395 EU notices under
the plant's two buyer names on 24 November 2026 found that planning
notice as the sole match for activated-carbon titles or classification
codes. The notice leaves the awarded grade, production route and
delivery inventory unresolved.
`Amager Bakke procurement notice 568815-2025 <https://ted.europa.eu/en/notice/568815-2025/xml>`_,
`TED public notice search documentation <https://docs.ted.europa.eu/ODS/latest/reuse/search-api.html>`_.

Arq's Louisiana plant is a further candidate for a lignite-based powder.
Public filings give its pre-expansion powder production and identify the
dedicated lignite mine. The U.S. Department of Energy assessment gives a
single-line design inventory for materials, energy, water and waste, with a
carbon balance that includes fossil CO2 from activation. Its air permit
estimates and the company's reported operating data use different bases.
The 2024 EIA filings for plant 57938 confirm waste-heat generation and
report electricity purchases and sales separately. The EPA toxic-release
inventory identifies stack and water releases for the same facility
under registry ID 110040089604. These filings establish the electricity
and release boundaries. Arq's product information distinguishes
untreated and brominated powders for different flue-gas conditions.
The selected grade's output, additive demand and direct fossil carbon
balance still need to be reconciled before the supplier can be approved.
`U.S. Department of Energy assessment, tables 3.9, 3.15 and 3.20 <https://www.energy.gov/sites/prod/files/nepapub/nepa_documents/RedDont/EA-1692-FEA-2010.pdf>`_,
`Arq production and facility disclosures <https://www.sec.gov/Archives/edgar/data/1515156/000151515626000020/a991pressrelease3926.htm>`_,
`Arq sustainability report, pp. 23–25 <https://www.arq.com/wp-content/uploads/2025/09/arq-2024-annual-sustainability-report-_final-9-24-2025.pdf>`_,
`Arq flue-gas adsorbent grades <https://www.arq.com/products/powerpac/>`_,
`EIA 2024 Form 923 <https://www.eia.gov/electricity/data/eia923/>`_,
`EPA 2024 Louisiana toxic-release inventory <https://data.epa.gov/efservice/downloads/tri/mv_tri_basic_download/2024_la/csv>`_,
`U.S. Energy Information Administration 2024 mine production <https://www.eia.gov/coal/annual/pdf/table1.pdf>`_.

The 2023 U.S. EPA facility inventory gives additional Red River air
emissions under EIS facility ``15080311`` and Louisiana agency interest
``152139``. The 77 records include nitrogen oxides, sulfur dioxide,
particulate fractions and hazardous air pollutants. EPA's separate
greenhouse-gas register links the same site to facility ``1003752`` and
reports 292,341 metric tonnes of CO₂ in 2023, with continuous emissions
monitoring. EIA plant ``57938`` reports 47.7 GWh used on site, 3.0 GWh
purchased and 58.5 GWh sold in the same year. The electricity made on
site from recovered heat needs to be accounted for once. Under EPA water
permit ``LA0124567``, the monthly average flows at outfall 001 total about
121,000 m³ in 2023 and 110,000 m³ in 2024. The 2024 discharge works out
to about 2.2 litres per kilogram on Arq's published 2024 powder
production basis. The permit reports discharge and the plant draws water
from two sources. The U.S. Mine Safety and Health Administration reports
264,374 short tons of lignite mined in 2024 at Five Forks, which supplies
Red River. That is about 4.8 kg of mine output per kilogram of powder
before any adjustment for stock changes. UVEK 2025 has a European
mine-gate lignite supplier by kilogram. A proxy using it would need to
check the two moisture bases before applying the mine output ratio.
The original EPA public series ends in 2023.
`EPA 2023 facility-level emissions by pollutant <https://www.epa.gov/air-emissions-inventories/2023-nei-supporting-data-and-summaries>`_,
`EPA greenhouse-gas records, Red River facility 1003752 <https://data.epa.gov/efservice/PUB_FACTS_SUBP_GHG_EMISSION/FACILITY_ID/1003752/ROWS/0:200/JSON>`_,
`EIA Form 923, 2023 schedules 6 and 7 <https://www.eia.gov/electricity/data/eia923/index.php>`_,
`EPA discharge monitoring, LA0124567 <https://echodata.epa.gov/echo/eff_rest_services.get_effluent_chart?p_id=LA0124567&start_date=01%2F01%2F2023&end_date=12%2F31%2F2024&output=JSON>`_,
`MSHA annual production, mine 1601499 <https://arlweb.msha.gov/OpenGovernmentData/DataSets/MinesProdYearly.zip>`_,
`Arq 2024 sustainability report, pp. 23–24 <https://www.arq.com/wp-content/uploads/2025/09/arq-2024-annual-sustainability-report-_final-9-24-2025.pdf>`_,
`Arq 2025 sustainability report, Red River water management <https://www.arq.com/2025-sustainability-report/>`_.

The Environmental Investigation Agency publishes the 2024 plant filing
obtained through a public records request. Facility ``1003752`` reports
249,686 metric tonnes of CO₂. Arq reports 111 million lb of powdered
activated carbon production for 2024. The granular line reached mechanical
completion in January 2025. Dividing the facility total by the powder
output gives about 4.96 kg of direct CO₂ per kg of powder across the
site's 2024 grade mix. This leaves the share attributable to co-produced
electricity open. The 2024 electricity return for plant ``57938`` reports
1,969 MWh purchased, 49,331 MWh used on site and 56,367 MWh sold for
resale. Purchased electricity corresponds to 0.039 kWh per kg of powder.
Arq's own electricity return gives a similar purchase total and a lower
on-site consumption figure. The generation schedule identifies recovered
process heat. Arq also reports plant water use of 225.4 million US gallons,
about 17 litres per kg of powder. Its diagram shows river water and
captured stormwater entering the same system. The reported total needs to
be split by source before assigning freshwater withdrawal. The plant's
natural gas use, the selected grade's additives and the delivery boundary
also need evidence for a helper.
`2024 Red River greenhouse-gas filing, facility 1003752 <https://emissions.eia.org/flight/details/1003752/2024/E>`_,
`Arq powder output, full-year operating metrics <https://www.sec.gov/Archives/edgar/data/1515156/000151515626000020/a991pressrelease3926.htm>`_,
`Arq 2024 annual report, granular plant completion <https://www.sec.gov/Archives/edgar/data/1515156/000151515625000014/arq-20241231.htm>`_,
`U.S. Energy Information Administration Form 923, 2024 schedules 3 and 6–7 <https://www.eia.gov/electricity/data/eia923/index.php>`_,
`Arq 2024 sustainability report, pp. 24–27 <https://www.arq.com/wp-content/uploads/2025/09/arq-2024-annual-sustainability-report-_final-9-24-2025.pdf>`_.

Of the 70 CLIC inventories with activated carbon as their only observed
gap, 67 use the Bisinella incineration model. These include 34 semi-dry
variants, 32 wet variants and one capture inventory whose title does not
specify the cleaning route. The semi-dry process injects the carbon ahead
of a bag filter. The wet process injects it in the scrubber system. A
read-only check of the ecoinvent market found virgin and reactivated
hard-coal granules, with delivery by road, rail and ship. Delivery
accounts for at least 5% of the result in seven of the 16 headline
EF 3.1 categories. An injectable-powder supplier model needs evidence
for its own production route and delivery. Arq's PowerPAC Premium
technical sheet lists mercury, dioxin and furan capture
from waste flue gases and bulk delivery. A 2024 municipal contract
identifies Red River as the supplier of this grade to a power plant.
One historical test reports about 4.5% bromide salt by mass for that
grade. Arq's March 2024 safety data sheet confirms the Red River
manufacturing site. It gives a composition range for the entire product
family, including both powder and granules, and leaves the identity and
share of the additives in Premium unspecified. UVEK 2025 has elemental
bromine, so the salt would also need a verified supply model. The manufacturer
documents mercury capture for the separate wet-scrubber grade. Its sheet
gives no dioxin performance or additive inventory. The 34 semi-dry cases
can be reviewed as a distinct candidate group while the wet cases remain
open for evidence specific to their cleaning process.
`Bisinella et al., section 2.2 <https://backend.orbit.dtu.dk/ws/portalfiles/portal/256804010/Bisinella_at_al._2021_CCS_Orbit_1_.pdf>`_,
`Arq PowerPAC Premium technical data sheet <https://www.arq.com/wp-content/uploads/2024/10/powerpac-premium-technical-sheet.pdf>`_,
`Arq Air Emissions Series safety data sheet, sections 1 and 3 <https://www.arq.com/wp-content/uploads/2024/06/arq-air-emissions-series-powerpac-fastpac.pdf>`_,
`Fremont City Council, powdered carbon contract, October 8, 2024 <https://www.fremontne.gov/AgendaCenter/ViewFile/ArchivedAgenda/_10082024-2038>`_,
`Historical PowerPAC Premium test, comparative sample C <https://patents.google.com/patent/US9539538B2/en>`_,
`Arq PowerPAC WS technical data sheet <https://www.arq.com/wp-content/uploads/2025/09/powerpac-ws-tds.pdf>`_.

An industrial bamboo-carbon study publishes feedstock, electricity,
activation steam, packaging and inbound freight for a powdered product.
The line shares recovered process gas and steam with other products.
The paper reports climate results and leaves the direct-emission inventory
and adsorption performance for the two incinerator applications open.
`Bamboo activated-carbon study, sections 2.3–2.4 and table 1 <https://doi.org/10.3390/f17050612>`_.

Norit markets DARCO FGD for mercury and dioxin removal. Its product
information describes steam-activated powder for wet or dry injection.
Published testing identifies it as an unmodified grade historically made
in Marshall, Texas. Cabot's 2020 filing says it idled Marshall's activation
kilns and contracted Red River to produce its lignite-carbon portfolio.
Marshall retained washing, packing and warehousing. The 2024 supply
amendment confirms Red River supplies several powder grades. It also
describes blends that use granular-line by-products and externally sourced
carbon. It omits grade quantities and additive details. Texas received a
separate kiln renewal application for Marshall in January 2026. The permit
documents a permitted process. The filings leave open the operating route,
blend and finishing inventory for the specific grade sold to incinerators.
`Norit flue-gas carbon grades <https://norit.com/applications/gas-and-air/waste-flue-gas>`_,
`Norit DARCO FGD product sheet <https://d3pcsg2wjq9izr.cloudfront.net/files/41307/download/574167/Cabot_Darco_FGD.pdf>`_,
`Published comparison using unmodified DARCO FGD <https://patents.google.com/patent/US9295984B2/en>`_,
`Cabot 2020 Form 8-K, item 2.06 <https://www.sec.gov/Archives/edgar/data/16040/000119312520259921/d939582d8k.htm>`_,
`Arq and Norit 2024 supply amendment, sections 2 and 4 and Exhibit B-1 <https://www.sec.gov/Archives/edgar/data/1515156/000151515624000029/ex101-noritmsaamendment_20.htm>`_,
`Texas permit renewal file 5725A <https://www.tceq.texas.gov/assets/public/permitting/air/reports/applications/403347-ac.pdf>`_.

Gazda-Grzywacz et al. report plant-balance data for a Polish hard-coal
powder tested for flue-gas mercury removal. The study gives coal yield,
coal and powder transport, electricity by stage, and the volume and
composition of the process gas. The electricity table includes steam
generation. Its per-tonne-of-powder column agrees with the reported
electricity emissions. The per-tonne-of-coal column scales in the opposite
direction from the stated coal-to-powder yield. Grand Activated, a
co-author's affiliation, documents steam activation in Hajnówka
and its flue-gas applications. An inventory for the
CLIC incinerators still needs a plant water and carbon balance, packaging
inputs, other emissions, and evidence that the selected powder captures
both mercury and dioxins. The process gas volume also needs a reference
temperature and pressure before it can be converted to individual gas
masses.
`Polish powdered carbon study, sections 2.4 and 4.3 <https://doi.org/10.3390/en14133844>`_,
`Polish powdered carbon supplementary tables S2, S3 and S5 <https://mdpi-res.com/d_attachment/energies/energies-14-03844/article_deploy/energies-14-03844-s001.zip>`_,
`Grand Activated production description <https://grand-activated.pl/index.php/en/produkcja-en/>`_.

Grand Activated won a public supply contract for bulk activated carbon
for the Bydgoszcz waste incinerator. The buyer's published specifications
for this application require a powder that adsorbs dioxins, furans and
heavy metals. This supports the intended service and bulk delivery.
The contract award and the mercury study leave the commercial grade and
manufacturing route unspecified. The municipality records changes to the
factory's afterburner and waste heat recovery as planned in 2020.
A 2025 site decision approves liquid propane-butane storage for process
heating and temperature maintenance. It covers the storage installation.
A supplier inventory still needs the process fuel consumption, water use
and current stack emissions for the selected grade.
`Bydgoszcz award notice 2026/BZP 00157633 <https://ezamowienia.gov.pl/mo-client-board/bzp/notice-details/id/08de83fd-0595-a3c4-056e-e500011b658c>`_,
`ProNatura incinerator specifications, section 1 <https://bip.pronatura.bydgoszcz.pl/attachments/download/619>`_,
`Hajnówka factory emissions response <https://fs.siteor.com/hajnowka-bip/article_attachments/attachments/226239/original/Odpowied%C5%BA_na_pi%C5%9Bmie_Nr_45.1b.pdf?1595852954=>`_,
`Hajnówka decision GKM.6220.1.2025 <https://fs.siteor.com/hajnowka-bip/article_attachments/attachments/304374/original/decyzja.pdf?1744626143=>`_.

Novactor's Ilomantsi plant is another European candidate. The producer
offers powdered and granular carbon based on peat and wood. The Finnish
regulator identifies carbon monoxide, nitrogen oxides, sulfur oxides
and particulates as relevant afterburner emissions. The EU registry's
October 2026 compliance export records 28,501 tonnes of verified
emissions for the plant's named 2023 installation, 217940. That account
closed in December 2025. The plant's 2025 report confirms increased
production across product fractions. The 2023 emissions entry has no
matching product throughput, and later company emissions cover the
broader Novactor and new businesses group. Neither figure establishes
emissions per kilogram of powder. The reported product range gives no
grade-specific evidence for the CLIC incinerators' mercury and dioxin
removal. The Finnish regulator's expansion review gives proposed
capacities for pellets and activated carbon. Vilén reports a producer
estimate for material yield and explains that dividing the permit
capacities would give a substantially lower yield. The published peat
carbon model uses a coal-based electricity estimate and adapted
peat-combustion emissions. An independent supplier model could use the
producer yield as a starting point. It still needs site-specific power
and emissions and evidence of the flue-gas grade.
`Novactor product range <https://www.novactor.com/>`_,
`Finnish permit review, POKELY/1114/2015 <https://www.ymparisto.fi/sites/default/files/documents/BAT_Neova_Oy_WGC_POKELY-1114-2015_19.12.2023.Saavutettava.pdf>`_,
`Finnish regulator expansion review, POKELY/1134/2020 <https://www.sll.fi/wp-content/uploads/sites/140/2021/12/liite1_sll_p-k.pdf>`_,
`Vilén, peat activated carbon, section 6.3 and Appendix 5 <https://aaltodoc.aalto.fi/server/api/core/bitstreams/03f19b92-e217-41a6-8738-d5eb41db0d5f/content>`_,
`EU ETS compliance export, installation 217940 <https://climate.ec.europa.eu/document/download/f7de3320-ca3d-43d1-afd4-bf0b5d3d355f_en?filename=compliance_2025_code_en.xlsx>`_,
`Neova 2025 financial statements <https://www.neova-group.com/wp-content/uploads/2026/02/neova-group-financial-statements-release-2025-final.pdf>`_,
`Neova 2025 annual report, greenhouse gas emissions <https://www.neova-group.com/wp-content/uploads/2026/03/neova_reports_2025_24032026-1.pdf>`_.

For the reviewed GaAs wafer inventories, UVEK supplies one kilogram of
hydrogen fluoride at the plant on the same active-mass basis and one
kilogram of ultrapure water for rinsing or preparing polishing slurry.
The UVEK semiconductor inventory uses this same ultrapure water supply.
Its treatment process and electricity demand differ from the source
background. The foreground specifies the water grade and accounts for
equipment electricity separately. These direct approvals cover the
reviewed applications and preserve the archived input quantities.
`Pallas et al., wafer manufacturing inventories, supplement S6 <https://doi.org/10.1007/s11367-020-01791-z>`_,
`Jungbluth et al., photovoltaic inventory reference, section 15.1 <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2012-LCI-Photovoltaics.pdf>`_,
`Federal Office for the Environment, UVEK semiconductor inventory report <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_.

The GaAs optical lithography and epitaxial lift-off inventories use the
native European plant-gate liquid acetone. The study specified European
acetone production for cleaning. The archived copies use a European
market, so restoring the original production boundary removes generic
finished-solvent freight. The optical lithography inventory also uses
the native generic organic chemicals basket for the study's unspecified
photoresist proxy. The links preserve the recorded masses and keep the
separate solvents and rinse water. Optical lithography passes with its
dependencies.
`Pallas et al., optical lithography and lift-off, supplement S4 <https://doi.org/10.1007/s11367-020-01791-z>`_,
`Published CLIC archive <https://zenodo.org/records/24278693>`_.

The Pallas lift-off model uses the native plant-gate hydrogen fluoride
on the same active-HF mass basis. The published inventory buys HF as a
chemical and gives no concentration for the etching bath. MOVPE uses the
European cracking-derived hydrogen named in the study. It reuses the
existing native hydrogen sulphide helper and keeps the published generic
organic chemicals proxy for diethyl zinc. The European xylene plant
restores the specified solvent supply for trimethylaluminium synthesis.
The tandem installation keeps the study's monocrystalline-cell proxy
by square metre and uses the native factory-gate supply. The installation
still depends on open precursor links for metallic sodium, aluminium
chloride, methyl chloride and liquid primary aluminium.
`Pallas et al., supplements S1, S4 and S7 <https://doi.org/10.1007/s11367-020-01791-z>`_,
`Smith, dissertation and source inventory <https://repository.rit.edu/theses/9877/>`_,
`Jungbluth et al., HF production, section 15.1 <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2012-LCI-Photovoltaics.pdf>`_.

The trimethylaluminium inventory (329) and the polymer-electrolyte membrane
inventory (1952) both buy kilograms of metallic sodium from European
molten-salt electrolysis. Their 3.10 cut-off links resolve to the same
supplier in 3.12. UVEK has the salt feedstock and some other inputs, and lacks
a metallic sodium output. The historical sodium helper uses ecoinvent
coefficients and has no approval for these CLIC conversions. The French
inspection confirms the industrial process, sodium purification and chlorine
co-production at Saint-Marcel. A US Bureau of Mines study gives industry-
reviewed inputs for 1973 US production. Its energy assignment gives sodium
nearly twice the burden it would receive under mass allocation. The French
site's 2024 assessment describes its scope from raw materials to factory gate.
Its public summary leaves the product-level inventory and co-product split
unspecified. The sodium link is the last observed blocker for the membrane
inventory and its dependent PEM fuel-cell stack (1950). The
trimethylaluminium inventory has other open links.
`Saint-Marcel inspection, process scope <https://www.georisques.gouv.fr/webappReport/ws/installations/inspection/aqbt9LOs2C60hrwYRt1a1DwbvY9lVnyB>`_,
`US Bureau of Mines, pp. 154–159 <https://stacks.cdc.gov/view/cdc/206934/cdc_206934_DS1.pdf>`_,
`SOCOTEC, MSSA factory-gate study <https://www.socotec.fr/media/client-projects/empreinte-carbone-des-produits-mssa>`_.

The French operating documents identify purchased refined salt delivered
mainly by rail and additional drying at the sodium plant. The historical
U.S. model includes refining the salt. A helper using UVEK's refined salt
should account for plant drying separately to avoid counting upstream
refining twice. The French bath includes barium chloride, for which the
exact UVEK 2025 catalog has no supplier. The U.S. trade investigation reports
the French producer's electricity estimate of roughly 10,000 kWh per ton.
This supports the order of magnitude of the historical electrolysis demand.
The producer's estimate leaves the ton basis and the electricity used in
other site operations unspecified.

The French pollutant register records 42,000 kg in 2023 and 36,100 kg in
2024 of chlorine and inorganic chlorine compounds in air, both as HCl
equivalents, for establishment ``0006104473``. The register also records
water withdrawals and reported discharges for the whole site. The inspection
identifies cooling-water returns outside the wastewater treatment outlet.
Taken together, the records leave the net water balance incomplete. The air
emissions combine several compounds and production lines. The sodium link
remains open pending an independently documented product inventory with
electrolyte make-up, direct emissions and co-product allocation.
`Saint-Marcel operating description <https://www.pombliere-saint-marcel.fr/wp-content/uploads/2022/05/1.-Note-pre%CC%81sentation.pdf>`_,
`U.S. International Trade Commission, Sodium Metal from France, note 26 <https://www.usitc.gov/publications/701_731/pub4045.pdf>`_,
`French pollutant register, 2023 release <https://files.georisques.fr/irep/2023.zip>`_,
`French pollutant register, 2024 release <https://files.georisques.fr/irep/2024.zip>`_,
`Saint-Marcel water inspection, findings 3–5 <https://www.georisques.gouv.fr/webappReport/ws/installations/inspection/NuHAJHqj2JI1HuciIDM03jSknHZoJB6e>`_.

The Nafion study's supplementary inventory explicitly calls for sodium
from chloride electrolysis in its potassium-amide modelling approximation.
The native membrane's sodium chloride input supplies a different substance.
A 2025 French investigation confirms that the current plant treats
production residues and sends the resulting effluent to its treatment
plant. The U.S. EPA's historical sodium inventory describes waste streams
at one Downs-cell facility, including loads routed to another production
line for treatment. Neither gives the current French plant's residue
and utility quantities per kilogram of saleable sodium.
`Notter et al., supplementary membrane inventory <https://www.rsc.org/suppdata/c5/ee/c5ee01082a/c5ee01082a1.pdf>`_,
`French BEA-RI report, section III.4 <https://www.igedd.developpement-durable.gouv.fr/IMG/pdf/bea-ri_rapport_mssa_vdiff_cle2162d1.pdf>`_,
`U.S. EPA inorganic chemicals development document, sodium metal <https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=91022TYE.TXT>`_.

The electroplating inventory uses the refined gold from UVEK's combined
Peruvian gold and silver production. The original study names the joint
mine and refinery. Its rest-of-world supplier is based on the same historic
Peruvian open-pit model. The direct link keeps the recorded refined gold
mass and uses UVEK's electricity, inputs, tailings and co-product accounting.
Electroplating and the downstream wet etching inventory pass with all
identified dependencies.
`Pallas et al., electroplating inventory, supplement S4 <https://doi.org/10.1007/s11367-020-01791-z>`_,
`ecoinvent change report, section 8.3 <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/change_report_v3_6_20190912.pdf>`_.

The reviewed European zinc chloride synthesis uses refined zinc as a reagent
and accounts for rail and lorry freight separately. UVEK supplies primary zinc
at European regional storage on the same kilogram basis. The global source
market has different producer and refining mixes and includes ocean freight.
The foreground specifies neither an overseas origin nor a particular zinc
grade. The scoped direct approval retains the original zinc and freight
quantities.
`CLIC published inventory archive <https://zenodo.org/records/24278693>`_,
`Zhang et al., prospective assessment of redox flow batteries <https://doi.org/10.1039/D4EB00027G>`_.

The hybrid flow-battery foil uses the native European primary zinc and
plant-gate lubricant. The revised CLIC inventory buys net metallic zinc
and accounts for internal trimmings in the foil operation. It uses a
generic lubricating-oil proxy for the industrial reference's rolling
emulsion. The conversion preserves that approximation, the zinc and
lubricant masses, and the separate electricity input. The UVEK suppliers
use different refining and allocation assumptions. The lubricant ends
at the plant gate, and the zinc uses European regional storage.
`CLIC zinc-foil revision <https://clic.psi.ch/datasets/zinc-felt-production-electrode-for-rfb/versions/1.0.1/>`_,
`RHEINZINK environmental product declaration, sections 2.5–2.6 <https://epd-online.com/Epd/PdfDownload?id=19830&stat=true>`_.

The home-storage inductor uses the existing European delivery scenario for
cast iron and the native European copper wire-drawing service. Jasper
et al. provide the material and service quantities separately from the
cathode copper and assembly energy. The study models a storage system
assembled in Germany with generic global upstream links. The European
proxies preserve the material mass and drawing work. The foundry and mill
use their own scrap, utilities and freight. The drawing service includes
replacement copper for its own processing losses.
`Jasper et al., section 2.1.1 and supplementary Table 3 <https://doi.org/10.1016/j.jclepro.2022.132899>`_,
`CLIC home-storage inductor <https://clic.psi.ch/datasets/inductor-other-production/versions/1.0.0/>`_.

The two EPR transformer inventories now validate through the ecoinvent
3.8 to 3.12 release migrations and the direct UVEK 2025 rule set. Their
original SimaPro labels identify the native lubricant, finished PVC and
ceramics. The structural timber link supplies processed timber by volume
at the plant. The native timber mix differs from the historical hardwood
proxy. The two ecoinvent PVC links produced during release migration both
map to finished PVC and preserve the combined mass. The native microturbine
supplies useful heat in megajoules with exergy allocation, as in the
current ecoinvent activity. The reviewed material and original freight
quantities are retained. The lubricant approval covers four EPR inventories with
an explicitly specified plant-gate lubricant.
`CLIC published inventory archive <https://zenodo.org/records/24278693>`_,
`Simons and Bauer, EPR life cycle assessment <https://doi.org/10.1177/0957650912440549>`_,
`RHEINZINK product declaration, sections 2.5 to 2.6 <https://www.rheinzink.us/fileadmin/redaktion/RHEINZINK_GLOBAL/Downloads/Technical-Documents/epd_rheinzink-classic_bright-rolled_2024-2029.pdf>`_.

Six related EPR control cabinet and switchgear inventories retain their
specified factory-gate rubber, polycarbonate, and unsaturated polyester.
The cabinet and medium-voltage inventories also retain the specified HDPE
granulate, PMMA beads and finished PVC. The ecoinvent release migrations
split the polycarbonate, HDPE and PVC inputs into several supplier links.
The reviewed UVEK links preserve each material's total mass. The two
high-voltage inventories retain their silica-filled epoxy insulators,
liquid sulphur hexafluoride supply and separate sulphur hexafluoride releases
to air. All six retain their listed road and rail freight. The production
mix, freight within background supply, and inventory vintage differ by
database. The approvals cover these archived equipment designs.
`CLIC published inventory archive <https://zenodo.org/records/24278693>`_,
`Simons and Bauer, EPR life cycle assessment <https://doi.org/10.1177/0957650912440549>`_,
`PlasticsEurope polycarbonate inventory <https://plasticseurope.lca-data.com/datasetdetail/process.xhtml?uuid=c4161063-3fde-4540-ad1c-f2da1828bf7b&version=00.00.000>`_,
`EPA, sulphur hexafluoride in switchgear <https://www.epa.gov/eps-partnership/sulfur-hexafluoride-sf6-basics>`_.

The low-voltage switchgear and 50 kW battery inventories carry the same
factory-gate labels for unsaturated polyester and HDPE granulate. The
batteries and chargers also specify factory-gate polypropylene. The
reviewed European plants supply those materials by kilogram. When an
ecoinvent version change splits a purchase across regional markets, each
branch uses the same native resin and the combined mass is preserved.
Native production and finished-resin delivery differ from the migrated
markets. The European construction inventory also uses the current
ENTSO-E medium-voltage supply as the counterpart for the archived
continental UCTE grid. The current grid includes additional countries
and uses a different generation year and trade mix.
`CLIC low-voltage switchgear <https://clic.psi.ch/datasets/switchgear-lv-2/>`_,
`CLIC EPR battery <https://clic.psi.ch/datasets/battery-50kw/>`_,
`CLIC EPR battery charger <https://clic.psi.ch/datasets/battery-charger/>`_,
`CLIC European EPR construction <https://clic.psi.ch/datasets/epr-construction-3/>`_.

The reviewed all-solid-state battery, vehicle battery pack, separator,
flow-battery and electrolyzer inventories reuse the European plant-gate
polypropylene and HDPE supplies where their bills of materials specify
those resins. The conversion preserves the positive total kilograms
when older ecoinvent inventories split the same purchase across regional
suppliers. In the Toyota and Mercedes battery packs, the same polypropylene
supplier covers the resin fraction of glass-filled polypropylene. The
glass fibre remains a separate input. The approval also preserves separately
identified recycled material and fabrication services. The native resin
processes use European production mixes and end at the plant gate.
`Published CLIC inventory archive <https://zenodo.org/records/24278693>`_,
`BAT4EVER source workbook, sheet 5.Separator <https://zenodo.org/records/12724732>`_.

Twenty-one CLIC battery, photovoltaic and equipment inventories now
use the native European polypropylene plant for generic granulate.
The conversion preserves the combined resin mass across the seven
historical market branches and keeps separate film extrusion, moulding
and other process inputs. The UVEK plant ends at the factory gate.
Finished-resin delivery represented more than 10% of at least one
screened EF 3.1 category in four source markets. Production and
procurement also use a different geographic mix.
`Published CLIC archive, polypropylene purchases <https://zenodo.org/records/24278693>`_.

An additional 28 CLIC inventories reuse the European HDPE plant for bulk
granulate purchases in battery, electric-bicycle, charging, hydrogen-storage,
photovoltaic and historical vehicle equipment. The two legacy separator
records use the same resin for their general polyethylene feed and retain
the separate film extrusion. The native plant represents the polymer
supply on a European production basis and ends at the factory gate.
Finished-resin delivery accounted for more than 10% of at least one
screened EF 3.1 category in five of the six source markets. Land use and
water use also differ across the production models. The conversion
preserves the total resin mass across migration branches and keeps the
foreground forming, freight and retirement exchanges. Purchases identified
as recycled HDPE require a recycled-resin supplier.
`Published CLIC archive, bulk HDPE purchases <https://zenodo.org/records/24278693>`_.

Twenty-one additional battery, aircraft and electrical-equipment
inventories use the native amorphous PET granulate. They retain the
purchased mass and any separately specified forming or film extrusion.
The BYD Tang pack explicitly lists PET. The pack records that also map
PBT or glass-filled PBT to the same generic market need a separate
material review.

Twenty legacy battery and electrical-equipment inventories reuse the
European PA6 plant for nylon 6 material purchases. These cover bulk resin,
modelled board-material allowances and protective stock. The resin ends
at the factory gate and uses UVEK's feedstock and energy assumptions.
The conversion retains the amounts across European and rest-of-world
suppliers where both appear in the original recipes.
`Published CLIC archive, PET and nylon 6 purchases <https://zenodo.org/records/24278693>`_.

The BAT4EVER polypropylene–polyethylene–polypropylene separator buys LDPE
and polypropylene as separate materials. UVEK supplies both resins at the
plant gate. The European rail mix covers the specified rail freight and
the native plastics processing factory covers the allocated facility
fraction. The conversion keeps the published resin masses, factory
fraction, separate moulding and all three freight legs.
The separator passes against UVEK 2025. This clears a dependency for 26
downstream battery inventories, which still have other open links.
`CLIC separator inventory, version 1.0.0 <https://clic.psi.ch/datasets/battery-separator-production-polypropylene-polyethylene-polypropylene/versions/1.0.0/>`_.

BAT4EVER synthesis and electrolyte inventories use the native Swiss
hazardous-waste incinerator for spent solvent mixture. The conversion turns
negative kilograms of wet waste into positive kilograms of treatment. The
native service includes flue-gas cleaning and residue disposal and starts at
the incinerator gate. The source market includes road and rail collection.
A check across the 16 EF 3.1 midpoint categories flagged land use as the only
category where source collection accounted for at least five percent of the
absolute market score. The archived rows specify no collection route. The
metal-bearing cathode slurry, graphite slurry and aircraft solder paste
rows need separate treatment decisions.

The same service covers 21 additional BAT4EVER inventories that use the
wet spent-solvent row for synthesis waste or record solvent use in the
workbook. The conversion keeps the separate hazardous-waste exchanges.
The native treatment uses a generic solvent mix with its own emissions
and energy accounting.

The dioxolane inventory (1164) uses the European formaldehyde supplier
named in the original study. The archived active formaldehyde mass and
separate water agree with the published table. UVEK uses its own
European production mix and shares burdens with exported steam. The
same table lists the waste in litres, while the CLIC inventory records
a substantially different waste amount in kilograms. The CLIC mass
is consistent with allocating the combined mass of feed and water left
after subtracting the product to one waste stream. The table does not
reconcile that stream with its listed waste and emissions. Waste
treatment is the remaining supplier gap for this record.
`Deng et al., supplementary Table S14 <https://ars.els-cdn.com/content/image/1-s2.0-S0378775317300368-mmc1.docx>`_,
`Published CLIC archive, record 1164 <https://zenodo.org/records/24278693>`_.

The Pluronic P123 inventory (1166) records the same mass and treatment
route for organic process waste as its published inventory table.
The native Swiss hazardous incinerator takes that mass as a positive
treatment demand. It uses a generic wet-solvent composition and Swiss
emissions and energy accounting. The link starts at the plant gate.
The actual composition, receiving plant and collection route remain
unspecified.
`Wickerts et al., section S3.5.1 and Table S14 <https://acs.figshare.com/articles/journal_contribution/23531017>`_,
`Published CLIC archive, record 1166 <https://zenodo.org/records/24278693>`_.

Eight acetate synthesis inventories count acetic acid by active
kilogram. The UVEK plant likewise counts the active acid supplied in a
98% solution, so the recorded quantities carry over directly. The native
European plant has its own production model and ends before delivery.
Finished acid freight accounts for more than 10% of the absolute
market score for marine eutrophication, terrestrial eutrophication and
land use in an EF 3.1 supplier comparison.

The high lithium acetate scenario uses the same recorded ultrapure
water dose as the baseline and low scenarios. Its water link and four
more process-water purchases reuse the native UVEK plant. The native
model uses simpler purification and lower electricity demand. The
high scenario's own links pass, and its upstream ore and lithium
hydroxide inventories still have open issues.

The spodumene concentration workbook represents a combined soda ash
and dispersant input with sodium bicarbonate. The study gives one mass
for both ingredients, so the purchase remains open. Its lithium carbonate
inventory (3875) records the study's commercial mass of 98.8% soda ash.
The scoped link replaces the bicarbonate proxy with dry UVEK sodium
carbonate at the same product mass. The native plant uses the Hou
process and allocates production with ammonium chloride. Its reference
leaves the exact assay unspecified and ends at the factory gate.
The lithium hydroxide inventory (3871) records 0.025 kg per kilogram of
product where the study gives 2.05 kg. This purchase still needs its
intended dose confirmed. Both inventories' caustic soda rows retain the
mass of 96% commercial reagent while linking a supplier expressed in
kilograms of active NaOH in 50% solution. That basis remains open.
`Commercial Hou-process soda ash specification <https://ppinds.com.au/product/sodium-carbonate/>`_.

The reported spodumene concentration balance also needs review. The
published 4.5 kg of ore at 0.8–0.9% lithium oxide contains at most
0.0405 kg of lithium oxide. One kilogram of the stated concentrate at
about 5% requires about 0.05 kg, even before recovery losses. Both
Chinese refinery recipes use quantities from a table that assumes
6% concentrate. Confirm the ore basis and concentrate grade before
using a supplier replacement to close this chain.
`Kelly et al., lithium from spodumene, tables 4 and 5 <https://doi.org/10.1016/j.resconrec.2021.105762>`_,
`BAT4EVER workbook, 0.Li and 0.Precursors <https://zenodo.org/records/12724733>`_.

Four sodium and cobalt acetate inventories still credit formic acid as
a proxy for a carbonic acid by-product. The workbook specifies that
proxy explicitly. A matching formic acid supplier would still leave
the avoided product unverified. The baseline and low nickel acetate
scenarios credit dry sodium sulfate. The native European powder mix
combines natural extraction and the Mannheim process. The conversion
keeps the negative kilograms. The plant-gate mix has its own allocation
and ends before finished-product delivery. That delivery affects some
categories in the supplier comparison. The high scenario uses a
different regional market and remains open. The manganese acetate row
uses manganese dioxide as a proxy for manganese hydroxide and needs a
separate reagent review.
`BAT4EVER workbook, 0.Precursors, 3.Anode materials and 6.Electrolyte <https://zenodo.org/records/12724733>`_.

The N-vinylpyrrolidone inventory uses native acetylene at regional storage.
The polyvinylpyrrolidone and peroxydisulfuric acid inventories retain their
recorded active hydrogen peroxide masses using the native 50% aqueous supply.
These links use existing UVEK datasets. The workbook rows and approved
foreground identities are recorded in the supplier quality review.
`Published CLIC archive, record 24278693 <https://zenodo.org/records/24278693>`_.

The BAT4EVER polyvinyl acetate inventory uses European factory-gate vinyl
acetate and Swiss regional methanol storage. It retains the recorded methyl
acetate credit as a negative kilogram demand for the European plant supply.
The native vinyl acetate uses older production data with limited emissions
coverage and leaves out the source market's final delivery. The workbook
specifies no supplier or delivery route. The downstream polyvinyl alcohol
inventory uses Brazilian fermented ethanol in 99.7% aqueous solution. Its
kilogram measures the active ethanol, as in the workbook. The native supply
uses sugarcane and molasses and ends at the distillation plant. The
source market also draws on other regions and feedstocks. Both foregrounds
pass validation with their dependencies against UVEK 2025.
`Published CLIC archive, records 3910 and 3911 <https://zenodo.org/records/24278693>`_,
`Jungbluth et al. (2007), section 15.4.1 <https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf>`_.

The BAT4EVER multilayer pouch uses native primary aluminium ingot,
amorphous PET, nylon 6, polypropylene and finished LDPE film. The
conversion also retains the plastics factory fraction and the separate
sheet rolling, injection moulding and casting facility exchanges. The
native material models use European production. Their boundary omits
finished-product delivery of ingot and film. The source freight screen
flagged five EF 3.1 categories for the film. The workbook specifies no
delivery route. The pouch passes validation against UVEK 2025 with the
recorded mass of each material and its processing and facility inputs.
`Published CLIC archive, record 3934 <https://zenodo.org/records/24278693>`_.

Both CLIC versions of the Schmidt multilayer pouch use native primary
aluminium ingot, finished LDPE film and a fraction of a plastics factory.
The conversion preserves the distinct sheet rolling, casting facility and
injection moulding inputs. The UVEK film covers extrusion and internal
feedstock transport through the European factory gate. The source market
also covers final delivery. The archive specifies no particular delivery
route. The same film supply is approved for the GENESIS battery casing
and perovskite wafer packaging. Six GENESIS charging and power electronics
inventories use the native primary ingot for their separately modelled
casing work.
`Published CLIC archive, records 336, 1246, 1276 and 4276–4317 <https://zenodo.org/records/24278693>`_.

The battery, PEM electrolyser, SHIFT6m camera and aircraft casing records
buy aluminium sheet rolling by kilogram. The existing European rolling
process supplies that operation with its own energy, scrap and make-up
metal assumptions. The conversion keeps the rolling quantity and the
separately listed metal and forming inputs. Selected battery management,
power electronics, vehicle hydrogen tank and aircraft charging records
use native Swiss brass for generic bulk alloy. The plant has its own
metal supply and ends before final market delivery. Six remaining records
buy brass from two regions and need a separate sourcing review.
`Published CLIC archive, sheet rolling and brass purchases <https://zenodo.org/records/24278693>`_.

Twelve ethanol, vegetable oil and biodiesel inventories use the native
transoceanic tanker for the sea leg. The older petroleum tanker market
reaches the heavy-fuel-oil tanker market through the ecoinvent release
migrations. The UVEK link retains the recorded tonne-kilometres and any
separate truck, rail and barge legs. UVEK uses its own vessel, fuel and
port models.
`Published CLIC archive, records 1572–1602 <https://zenodo.org/records/24278693>`_.

Seven of these ethanol and oil inventories also buy European process
steam in units of useful heat. The native chemical-plant heat supplies
the recorded megajoules with a closed steam system and its own fuel mix
and water handling. The conversion keeps the separately modelled
process inputs, freight and carbon capture.
`Published CLIC archive, records 1572, 1574, 1580, 1583, 1584, 1590 and 1595 <https://zenodo.org/records/24278693>`_.

Eight additional inventories buy process steam as useful heat. They
cover chemical production, cathode production, oil refining and
biodiesel conversion. The native European chemical-plant heat supplies
the recorded megajoules using its own fuels and closed steam circuit.
The conversion keeps the separate water, utilities and fuel-specific
heat inputs. The trimethylchlorosilane inventory keeps both of its
steam purchases.
`Published CLIC archive, records 1159, 1244, 1601, 1602, 3878–3880 and 4736 <https://zenodo.org/records/24278693>`_.

The Japanese lithium iron phosphate inventory and the palm oil refinery
use the native industrial phosphoric acid on the active-mass basis.
The cathode inventory's phosphorus and iron balances are consistent
with active acid and dry ferrous sulfate. Its ferrous sulfate helper
uses one kilogram of native European steel coproduct and adds a 500 km
interprefectural road haul using UVEK's European fleet. The published
record gives no specific supplier or route. Final delivery was material
in the source-market screen. The helper keeps a delivery stage and uses
the stated Japanese road scenario as a proxy for the original multimode
market. It applies to the reviewed cathode inventory.
`CLIC lithium iron phosphate inventory <https://clic.psi.ch/datasets/lithium-iron-phosphate-lifepo4/>`_,
`Chalmers wet cathode route, Table 7 <https://odr.chalmers.se/server/api/core/bitstreams/0c539af9-c04e-4714-a0a7-e90918f891b6/content>`_,
`Japan Ministry of the Environment, transport scenarios, slide 8 <https://www.env.go.jp/earth/ondanka/supply_chain/gvc/files/guide/CFP_jinzai_guide_3.pdf>`_.

The BAT4EVER positive aluminium current collector buys European primary
aluminium ingot and models sheet rolling, road freight and rail freight
separately. It uses native primary ingot from the casting plant and the
native European rail freight service. The UVEK models use their own
smelter, casting and traction mixes. The conversion keeps the published
ingot, rolling and freight quantities.
`BAT4EVER workbook, 1.Cathode materials rows 198–201 <https://zenodo.org/records/12724733>`_.

The Swiss and European EPR cable inventories use PVC resin by mass and
model drawing and freight separately. The historical bulk-polymerised
supplier includes delivery. Both PVC links produced by the release
migration use the native regional-storage supplier and retain the
combined resin mass, cable length and listed freight. UVEK supplies a
mix of suspension and emulsion resin with European road and rail
delivery. The historical supplier has a different polymerisation and
delivery mix. The linked cable inventories specify no compound grade.
`Swiss cable inventory <https://clic.psi.ch/datasets/cable-average-epr/>`_,
`European cable inventory <https://clic.psi.ch/datasets/cable-average-epr-2/>`_,
`PlasticsEurope PVC eco-profile <https://pvc.org/wp-content/uploads/2019/09/PlasticsEurope_Eco-profile_VCM_PVC_2015-05.pdf>`_.

The US copper and selenium inventories use hard coal briquettes as fuel.
Their published workbooks specify the energy in megajoules without a
particular supplier region or delivery route. Both inventories retain the
same fuel energy and their reported emissions. The UVEK dataset represents
European briquette production and uses a different coal supply, production
model and transport boundary.
`Lai et al., rare metal inventory workbooks <https://zenodo.org/records/15075067>`_.

The Kidd Creek cadmium and indium recovery inventories now pass with
their dependencies. Both workbooks distinguish briquette fuel energy
from useful natural-gas heat. The conversion retains the original
megajoules for each input. The existing European briquette plant uses its
own coal supply and omits finished-fuel delivery to Canada. The Swiss
industrial furnace represents gas-fired process heat and replaces the
Québec producer mix. The site operator confirms process use of natural
gas. The documented furnace model uses Swiss fuel sourcing and its own
efficiency and emissions assumptions. Fuel oil and electricity remain
separate inputs.
`RAWCLIC cadmium and indium workbooks, Kidd Creek sheets, rows 24–25 <https://zenodo.org/records/15075067>`_,
`Kidd Creek operator, Ontario committee testimony <https://www.ola.org/en/legislative-business/committees/resources-development/parliament-35/transcript/committee-transcript-1992-jan-15>`_.

The gas-to-liquid plant construction inventory specifies foundation concrete,
bulk iron sorted separately from reinforcement, and reinforced concrete
sent for final disposal. The UVEK matches keep the same concrete volume and
strength class and the same mass sent to each waste service. The two waste
demands use the UVEK positive treatment convention. The Swiss datasets
include regional trucking and use a different disposal mix for the steel
separated from reinforced concrete.
`CLIC plant construction inventory <https://clic.psi.ch/datasets/gas-to-liquid-plant-construction/versions/1.0.1/>`_,
`ecoinvent 3.9 change report <https://support.ecoinvent.org/hubfs/Change-Report-v3.9.pdf?hsLang=en>`_,
`ETH structural concrete reference <https://archiv.ibk.ethz.ch/emeritus/ma/education/bachelor/Stahlbeton/unterrichtsmaterialien/SBII_Merkblatt_Prufungsvorbereitung.pdf>`_.

The original electrolyzer study lists the waste-steel market and bulk-iron
sorting as separate services. The market after migration to ecoinvent 3.12
includes collection, landfill and municipal incineration. The native UVEK
bulk-iron sorting service sends steel to recycling, so it supplies a
different route from the reviewed landfill model for the steel exchange.
`CLIC electrolyzer stack treatment <https://clic.psi.ch/datasets/treatment-of-electrolyzer-stack-1mwe-soec/versions/1.0.1/>`_,
`Gerloff 2021, table 4 <https://doi.org/10.1016/j.est.2021.102759>`_,
`Doka 2003, part V, table 3.21 <https://www.doka.ch/13_V_building_material_disposal.pdf>`_.

Ten reviewed CLIC inventories use ordinary German medium-voltage grid
electricity. They retain their delivered kilowatt hours with UVEK's German
grid, based on 2023 consumption. UVEK models the medium-voltage supply
through the high-voltage grid. The ecoinvent model also includes generation
connected directly at medium voltage. Both include network infrastructure
and losses. This link resolves the vanadium electrolyte conditioning
inventory. The other nine still have independent mapping gaps.
`CLIC vanadium electrolyte conditioning inventory <https://clic.psi.ch/datasets/vanadium-electrolyte-conditioning/versions/1.0.1/>`_,
`FOEN UVEK electricity project <https://www.aramis.admin.ch/Texte/?ProjectID=60027&Sprache=en-US>`_.

The Indonesian nickel laterite inventory uses delivered industrial
compressed air at 800 kPa gauge. The native European installation supplies
air at the same pressure and on the same normal cubic metre basis. It
includes the distribution network. The native model uses European
electricity and an average large compressor installation. The published
foreground uses a market combining different equipment classes. The
approval retains the recorded air quantity and separate mine operations.
`Lai et al., nickel inventory workbook <https://zenodo.org/records/15075067>`_,
`Frischknecht and Steiner, compressed air supply, slides 7 and 28–36 <https://esu-services.ch/fileadmin/download/Frischknecht-2008_engineering_080314.pdf>`_.

The same network supply covers 27 additional RAWCLIC inventories in ore
processing, smelting, steelmaking and coke production. It supplies the
recorded air at 8 bar gauge per normal cubic metre. The European compressor
size, grid and network losses are a proxy for the local installations.
Each archived air purchase, including repeated rows, keeps its volume.
Separate oxygen and process inputs keep their own suppliers.

The native European supply of decarbonised water covers 22 additional
power, fuel fabrication, chemical and algae inventories. The approval
covers the Swiss market rows in those inventories and preserves the
recorded water mass. The native treatment removes carbonates and includes
the handling of the resulting residues. Other regional purchases and
used-water discharges remain separate exchanges.

The existing European plant-gate hydrochloric acid inventory covers 24
additional CLIC inventories in mineral refining, chemical synthesis,
electronics and treatment. The archived and native references both
measure active HCl supplied in 30% solution. Keep each positive acid
purchase and the separately recorded process inputs. The native
production mix and allocation apply, and the link omits generic
finished-acid delivery. The negative acid entry in the dichlorosulfonimide
inventory (3828) remains open while its credit is reviewed.
`Published CLIC archive and recorded supplier rows <https://zenodo.org/records/24278693>`_.

The two Cerro Matoso inventories use one helper for Colombian natural gas
delivered at high pressure. The ministry audit identifies the dedicated
onshore supply from Jobo. For each standard cubic metre, the helper uses
one cubic metre of native Colombian gas production and 0.061152 tonne-
kilometres of native Colombian pipeline transport. The calculation uses
the documented 83.2 km route and the public ESU reference density. The
pipeline inventory models compression, losses and infrastructure. The
native national production mix and average pipeline model approximate the
contracted fields and the dedicated line. The separate 800 kPa gauge
compressed-air demands use the existing European network-air supplier.
The conversion keeps each gas and air volume and the separately recorded
process exchanges.
`RAWCLIC nickel workbook, PR4_FeNi_CO_RKEF_Laterites rows 12–13, 25, 27 and 30 <https://zenodo.org/records/15075067/files/Ni_LCIs_BW_Final_v2.xlsx>`_,
`Colombian Ministry of Environment, Cerro Matoso compliance audit and dedicated gas route <https://www.minambiente.gov.co/wp-content/uploads/2022/02/Informe-Auditoria-de-Cumplimiento-T-733-de-2017-Cerro-Matoso.pdf>`_,
`ESU gas extraction inventory, section 5.2.1 <https://esu-services.ch/fileadmin/download/meili-2023-LCI%20for%20the%20oil%20and%20gas%20extraction.pdf>`_.

Thirty-nine inventories in the Lai mineral supply compilation and one
graphite inventory buy blasting material by kilogram. Their direct link
uses the existing Swiss UVEK Tovex plant. It keeps each recorded demand,
including separate rows in the borate workbooks. The plant includes
packaging and upstream freight and uses Swiss energy and waste-treatment
assumptions. It omits the original market's outbound delivery to mines.
A read-only sensitivity check isolated that freight and found a minor
contribution across the EF 3.1 midpoint categories. The graphite inventory
keeps the blasting-material proxy already chosen in the CLIC record.
`Lai et al., original mineral supply workbooks <https://zenodo.org/records/15075067>`_,
`Engels et al., graphite production <https://doi.org/10.1016/j.jclepro.2022.130474>`_,
`Swiss plant inventory, Part XVIII, section 4.1 <https://belglas.com/wp-content/uploads/2019/01/07_buildingproducts.pdf>`_.

The Chinese and Brazilian dolomite inventories use the existing UVEK
heavy-machinery dataset. Both backgrounds base this generic machinery on
a legacy rock crusher. UVEK keeps its own metal supply and upstream
freight. The read-only check found that outbound machinery freight makes
a minor contribution to the source market across the reviewed categories.
The conversion keeps each recorded equipment mass. The strontium sulfate
inventory uses the existing UVEK conveyor with the belt, supporting
structure and foundation on the original metre basis. UVEK routes used
conveyor steel to municipal incineration. The source uses a waste steel
market. The modelled steel treatment makes a minor contribution in
both backgrounds. The original market's outbound conveyor freight is also
minor. All three inventories pass with their identified dependencies.
`Lai et al., magnesium and strontium workbooks <https://zenodo.org/records/15075067>`_,
`Heavy machinery inventory model <https://link.springer.com/article/10.1007/s00170-026-18236-w>`_,
`Installed conveyor inventory, Part XVIII, section 2 <https://belglas.com/wp-content/uploads/2019/01/07_buildingproducts.pdf>`_.

The ocean-liming limestone inventories use the native Swiss Tovex
plant, European heavy machinery and installed conveyor. The Swiss
plant and the published input both end at the packed-product gate.
The machinery link keeps the equipment mass and omits delivery of
the finished machinery. That delivery had a minor contribution in
the EF 3.1 check of the European source market. The conveyor link
preserves the installed metre and uses the disposal assumptions
described above. Mining, crushing and washing, quicklime production
with carbon capture and storage, and the associated hydrated lime
production pass with their identified dependencies. The original storage
inventory reuses the approved UVEK LDPE, bitumen sealing and polyethylene
incineration. Those links keep the recorded material and waste masses
and the separate pipeline freight.
`Foteinis et al., ocean liming, section 2.2 and table 1 <https://doi.org/10.1016/j.jclepro.2022.133309>`_,
`Swiss plant inventory, Part XVIII, section 4.1 and packing inventory <https://belglas.com/wp-content/uploads/2019/01/07_buildingproducts.pdf>`_,
`Published CLIC storage inventory <https://clic.psi.ch/datasets/carbon-dioxide-compression-transport-and-storage/versions/1.0.1/>`_.

The ocean-liming inventory uses the existing European 26 tonne Euro IV
lorry for the trip to the port and the UVEK transoceanic dry-bulk ship
for the sea leg. Both links keep the recorded tonne-kilometres. The
native bulk model uses a larger vessel and its own utilization, fuel
and emissions assumptions. Six other reviewed inventories use the
same dry-bulk link for cargo transport.
`Foteinis et al., ocean liming, section 2.3 and table 1 <https://doi.org/10.1016/j.jclepro.2022.133309>`_,
`Water transport inventories, sections 2 and 3 <https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Mobility/544-LCI-Water-Transport-Services-v2.0.pdf>`_.

Foteinis et al. use the ship-loading energy estimate for onboard
spreading and model it as a separate diesel input. The helper preserves
that fuel demand by megajoule on a lower heating value basis. It uses
diesel at European regional storage and the exhaust of a representative
medium-speed marine auxiliary engine. The engine tier and marine distillate
sulfur content are assumptions because the study specifies neither.
The helper covers fuel supply to regional storage, greenhouse gases and
major air pollutants. The separate transport links carry the ship and
propulsion burdens. The medium-confidence approval applies to the published
ocean-liming inventory. The inventory and its five foreground dependencies
pass the UVEK 2025 checks.
`Foteinis et al., sections 2.3 and 2.5 and table 1 <https://doi.org/10.1016/j.jclepro.2022.133309>`_,
`Renforth et al., section 3.3, ship loading and propulsion estimates <https://doi.org/10.1016/j.energy.2013.08.006>`_,
`IMO marine fuel guidelines, appendix 2 <https://wwwcdn.imo.org/localresources/en/OurWork/Environment/Documents/MEPC.376%2880%29.pdf>`_,
`Fourth IMO Greenhouse Gas Study, table 22 <https://ghgsmart.imo.org/wp-content/uploads/2023/05/Fourth-IMO-GHG-Study-2020-Full-report-and-annexes_compressed.pdf>`_,
`US EPA Port Emissions Inventory Guidance, chapter 3 <https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=P1014J1S.TXT>`_.

The Salar de Atacama brine inventory credits displaced raw potash salt.
Its original workbook applies the credit at the mine gate. The UVEK
tailings inventory supplies waste disposal. The potassium chloride
inventory supplies finished fertilizer after refining and distribution.
Using that fertilizer would also credit stages beyond raw salt
production. The potash substitution remains open.
`Lai et al., lithium workbook, PR2_Li2CO3_CL_Atacama_Brines, row 12 <https://zenodo.org/records/15075067>`_,
`Salar de Atacama technical report, section 15.2 <https://www.sec.gov/Archives/edgar/data/909037/000090903726000020/exhibit961-technicalrepo.htm>`_.

The Spanish Muga mine design provides an independent low-grade sylvinite
reference at the mine gate. The Atacama operation also harvests sylvinite
and processes it on site. The archived exchange gives no grade or moisture
basis for the credited salt. The Muga reserve grade is 10.2% potassium oxide
equivalent. Its underground electricity estimate of 157 GWh per year and
6.2 million tonnes of steady-state raw ore imply about 25 kWh per tonne.
The same report gives a 15.34 MW base load, which would imply about
22 kWh per tonne if sustained for a full year. Those two estimates need
reconciliation before fixing the electricity input. The Muga assessment
identifies separate fresh and saline mine drainage and distinguishes
extracted structural halite from flotation tailings. Diesel is used by
ancillary equipment and the documents do not quantify its use at the
mine gate. A helper also needs the mine's share of water management and
structural salt handling. The German GEMIS totals include beneficiation
of saleable products. The one raw-salt credit remains the sole observed
blocker for the brine inventory and four dependent Atacama inventories.
`Salar de Atacama technical report, section 14.1.1.4 <https://www.sec.gov/Archives/edgar/data/909037/000090903726000020/exhibit961-technicalrepo.htm>`_,
`Muga independent specialist report, sections 2.5.2, 2.6.4 and 2.6.9–2.6.10 <https://company-announcements.afr.com/asx/hfr/8c0adf5c-ae0a-11ef-add7-5e8c782bb8ff.pdf>`_,
`Spanish environmental assessment decision for Muga, operating phase and saline waste management <https://boe.es/diario_boe/txt.php?id=BOE-A-2019-9402>`_,
`German Environment Agency GEMIS potash inventory <https://data.probas.umweltbundesamt.de/datasetdetail/process.xhtml?lang=de&uuid=0e0b2db5-9043-11d3-b2c8-0080c8941b49>`_.

The Zhangjiagang battery-grade lithium carbonate workbook buys carbon
dioxide as a reagent. The carbonate plant's emergency plan lists bulk
liquefied carbon dioxide storage. The approved link keeps the positive
kilograms of reagent and uses the native European recovery and
liquefaction process at the factory gate. The original market supplies
an ammonia coproduct. The workbook gives no delivery route for this
reagent. The approval applies to Zhangjiagang.
`Lai et al., lithium workbook, PR6_Li2CO3_CN_Zha, row 29 <https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx>`_,
`Tianqi Lithium Jiangsu emergency plan, section 3.1.2, page 31 <https://www.tianqilithium.com/Upload/File/202010/20201014171851_1793.pdf>`_.

The separate Schenker Salar de Atacama inventory uses heavy Euro III
diesel freight from the evaporation ponds to the processing plant. The
native European long-haul lorry represents the same vehicle and
emissions class. The mapping keeps the workbook's tonne-kilometres.
Driving cycle, payload, roads and fuel supply use the native model.
`Schenker et al., Salar de Atacama workbook, Transportation activity <https://zenodo.org/records/8228815>`_.

Two Atacama brine inventories and one Cauchari inventory buy dry soda
ash for lithium carbonate precipitation. The published process data
and operators' reports place the reagent in aqueous processing. The
existing UVEK sodium carbonate supply keeps the dry reagent mass and
the separate water and processing inputs. It uses the Hou process,
allocates production with ammonium chloride, and ends at the factory
gate. The archived Cauchari inventory gives no separate soda ash
transport exchange. The operating report describes delivery and
preparation of the solution at the site.
`Published CLIC archive, records 3873, 4637 and 4641 <https://zenodo.org/records/24278693>`_,
`Chordia et al., section 3.1.2 and Table 2B <https://diva-portal.org/smash/get/diva2%3A1920578/FULLTEXT01.pdf>`_,
`Atacama technical report, section 15.2 <https://www.sec.gov/Archives/edgar/data/909037/000090903726000020/exhibit961-technicalrepo.htm>`_,
`Cauchari-Olaroz technical report, section 14.5 <https://www.sec.gov/Archives/edgar/data/1440972/000106299326005797/exhibit99-1.htm>`_.

The aggregate Cauchari lithium carbonate inventory also buys dry quicklime,
caustic soda and sulfuric acid. The feasibility report specifies caustic
soda delivered in 50 percent solution and sulfuric acid delivered in
98 percent solution for cleaning and descaling. Both existing UVEK
delivery models keep the recorded active reagent mass and carry the
solution mass in freight. Their European road and rail distances are a
generic proxy for the Argentine deliveries. The quicklime mapping uses
the existing bulk delivery model for Cauchari. It keeps the dry calcium
oxide demand and uses the operator's documented 150 km road distance
with Swiss lime production and European freight. The installed-package
audit verified this aggregate Cauchari inventory with its dependencies.
`Published CLIC archive, record 4637 <https://zenodo.org/records/24278693>`_,
`RAWCLIC lithium workbook, Cauchari sheet, rows 32–35 <https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx>`_,
`Cauchari-Olaroz feasibility report, section 17.3 <https://www.sec.gov/Archives/edgar/data/1440972/000119312518012399/d478086dex9951.htm>`_,
`Cauchari-Olaroz operating report, sections 14.5 and 18.3.2 <https://www.sec.gov/Archives/edgar/data/1440972/000106299326005797/exhibit99-1.htm>`_.

Both Atacama carbonate inventories derive their allowance for other
chemicals from Kelly et al. The original study gives a combined mass
for the two acids, lime, solvent and alcohol. The BAT4EVER workbook
shows the assumed split into five equal masses. RAWCLIC combines the
solvent and alcohol into one exchange. The conversion preserves the
archive quantities and uses the existing UVEK unspecified solvent
blend for the organic inputs. The blend includes alcohols and other
solvents and serves as a proxy for the unpublished formulation. The
operator confirms that the plant buys quicklime and slakes it on site.
Both records reuse the same delivered quicklime and sulfuric acid models.
The BAT4EVER record also reuses the UVEK hydrochloric acid and useful
natural-gas heat supplies used by RAWCLIC. The acid and heat use
European production assumptions. Both inventories pass the installed
package's validation with their dependencies.
`Kelly et al., Table 2 and its note for other chemicals <https://doi.org/10.1016/j.resconrec.2021.105762>`_,
`BAT4EVER foreground workbook, sheet 0.Li, rows 85–92 <https://zenodo.org/records/12724732>`_,
`RAWCLIC lithium workbook, Atacama sheet, rows 29–35 <https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx>`_,
`Salar de Atacama technical report, section 14.1.2.1 <https://www.sec.gov/Archives/edgar/data/909037/000090903726000020/exhibit961-technicalrepo.htm>`_.

The two GREET-based cobalt sulfate inventories use the same dry sodium
carbonate reagent in aqueous refining. Their published doses match the
GREET refinery data after expressing the inputs per kilogram of cobalt
sulfate. Both use the existing UVEK sodium carbonate plant and keep
their respective upstream allocation and separate transport exchanges.
`Published CLIC archive, records 1825 and 1826 <https://zenodo.org/records/24278693>`_,
`Dai et al., GREET cobalt update, Table 10 <https://greet.anl.gov/files/update_cobalt>`_.

The Bayan Obo rare-earth sulfate and chloride inventories specify the
same generic Chinese freight train. Both list a separate lorry exchange.
The native European fleet-average rail service covers electric and
diesel traction, rolling stock and track. It preserves the rail
tonne-kilometres and uses European electricity, loading and traction
shares as a proxy. The sulfate workbook and the Argonne acid-roasting
table both assign the same waste mass to generic sulfidic tailings
disposal. The native global impoundment supplies that modelled service.
BrightPath converts the negative waste exchange to positive treatment
demand and preserves the mass. The native model has materially different
groundwater releases. The actual residue composition, including thorium,
and its receiving facility remain uncertain.
`Lai et al., rare-earth workbook, PR3_REO_CN_BayanObo_Bast-Mona, rows 106–108 and 123–124 <https://zenodo.org/records/15075067>`_,
`Argonne rare-earth inventory, acid roasting, Table 22 <https://publications.anl.gov/anlpubs/2022/12/178670.pdf>`_,
`Doka, generic sulfidic tailings impoundment, section 5.1 <https://www.doka.ch/InventoryGuidanceWasteOutputDoka2023.pdf>`_,
`Bayan Obo concentrate leaching and residue characterization <https://hrcak.srce.hr/file/293320>`_,
`Chinese railway energy and emissions by region <https://pmc.ncbi.nlm.nih.gov/articles/PMC13401036/>`_.

The Bayan Obo concentrate inventory separately buys useful steam heat,
Euro V truck freight and diesel rail. Native UVEK chemical-plant heat
keeps the megajoules and uses its own boiler-fuel and steam-water
assumptions. The published inventory retains its separate deionised water.
The native European 26-tonne Euro V long-haul lorry keeps the cargo
tonne-kilometres of the 28-tonne source model. The workbook does not give
a detailed road journey or load. The complete diesel rail inventory is
labelled US and based on European traction, rolling stock and track. It
serves as a proxy for the Chinese journey and preserves the separate
rail tonne-kilometres. Energy, water, emissions and vehicle loading can
change individual results. The approval covers only the concentrate.
`Lai et al., rare-earth workbook, PR3_REO_CN_BayanObo_Bast-Mona, rows 59–64 <https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx>`_.

Three Chaerhan salt lake inventories use the existing UVEK domestic
high-voltage production mix for China. The archived compilation specifies
Northwest China grid electricity for brine mining and concentration,
lithium carbonate production and reverse-osmosis water. The approval
preserves each kilowatt-hour and uses UVEK's 2023 national generation,
transmission and losses. China's government reports a national 2023
electricity CO2 factor about 4% below the Northwest regional factor.
The earlier Schenker study used the Qinghai provincial mix. The provincial
factor is considerably lower than either the Northwest or national factor.
The scoped mapping follows the later compilation's regional assumption.
The water treatment inventory passes with this mapping.
`RAWCLIC lithium workbook, sheet PR8_Li2CO3_CN_Chaerhan_Brines <https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx>`_,
`Schenker et al., section 3.1.6 <https://www.research-collection.ethz.ch/server/api/core/bitstreams/c86e1d74-0dbf-482d-bae1-bc87b44d77a2/content>`_,
`China's 2023 electricity CO2 factors, tables 1–3 <https://www.mee.gov.cn/xxgk2018/xxgk/xxgk01/202512/W020251231726284332528.pdf>`_.

The Chaerhan lithium carbonate production inventory also uses the native
European Solvay soda powder. The study calculates the dry sodium carbonate
mass for precipitation and accounts for mixing water separately. The
ecoinvent catalog calls the product a heptahydrate and gives the CAS number
for anhydrous sodium carbonate. The approval follows the dry mass from the
study workbook for this inventory. The UVEK dataset uses European inputs,
allocates production with calcium chloride and ends at the factory gate.
The study did not identify a soda ash supplier or delivery route. The
lithium carbonate inventory and its water treatment dependency both pass.
`RAWCLIC lithium workbook, Chaerhan sheet, row 46 <https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx>`_,
`Schenker, Table A.1, first lithium carbonate precipitation <https://www.research-collection.ethz.ch/server/api/core/bitstreams/e07754a3-4edc-4dd1-a75b-7b54caaa1d8b/content>`_,
`ecoinvent public soda ash metadata <https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/4718/documentation>`_.

The first Olaroz precipitation inventory reuses the same soda powder.
Schenker's calculation uses solid sodium carbonate and records the
reverse-osmosis water separately. The facility report describes making
the dosing solution on site from stored soda ash. The two migrated
links preserve the combined dry reagent mass. The native powder uses
European production and ends at the factory gate.
`Schenker et al., Olaroz workbook, rows 35–47 <https://zenodo.org/records/8228815>`_,
`Olaroz facility report, sections 14.2.4.1 and 14.2.4.2 <https://www.sec.gov/Archives/edgar/data/1977303/000114036123045414/ny20009544x7_ex96-2.htm>`_.

The second Olaroz precipitation inventory records the hydrochloric acid
and caustic soda used in its three ion exchangers. Summing their doses
and scaling by the ion exchange feed reproduces both published demands.
The conversion uses the same native European plant-gate acid blend and
membrane-cell caustic soda model already reviewed for the later Olaroz
inventory. The version migration yields three caustic soda market links.
Two use the scoped plant-gate model, and the European share retains its
existing supply with delivery. This preserves both recorded quantities
on an active-chemical basis, with process water and emissions separate.
The native production mix and utilities are European, and the source
workbook identifies no actual reagent supplier or route.
An installed-wheel replay verified the precipitation inventory, the Olaroz
carbonate production inventory and the market that uses it.
`Schenker et al., Olaroz workbook, rows 106–161 <https://zenodo.org/records/8228815>`_,
`Olaroz facility report, sections 1.4.1 and 14.4.4 <https://www.sec.gov/Archives/edgar/data/1977303/000114036123045414/ny20009544x7_ex96-2.htm>`_,
`Unipar, Argentine liquid caustic soda production <https://unipar.com/es/productos/soda-caustica-liquida>`_.

The original Atacama, Cauchari-Olaroz and Hombre Muerto workbooks identify
sodium hydroxide for boron removal even though the archive names a generic
neutralising agent. The study calculates the dose in kilograms of active
sodium hydroxide. These three inventories use the UVEK European factory-gate
supply in 50% solution, on the same active-mass basis. The reviewed magnesium
removal and first precipitation inventories use native soda powder on a dry
mass basis and retain the recorded process water. Cauchari's first
precipitation also includes acid and caustic soda used earlier in the
embedded ion exchanger. The caustic soda reuses the existing European
production and delivery helper. The original workbooks give no actual
supplier or delivery route for those purchases.
`Schenker et al., original workbooks <https://zenodo.org/records/8228815>`_,
`Schenker et al., study and supplementary material <https://doi.org/10.1016/j.resconrec.2022.106611>`_,
`Cauchari-Olaroz metallurgical test results <https://www.sec.gov/Archives/edgar/data/1440972/000156459018007027/lac-ex991_11.htm>`_.

The Chaerhan brine inventory uses the native hydrochloric acid mix,
membrane-cell caustic soda and modified Solvay ammonium chloride. The
original quantities of active acid and caustic soda are preserved. The
regional split in the ecoinvent route yields two caustic soda purchases.
Both use the same native plant and together keep the original quantity.
The native acid and caustic soda models use European production inputs and
end at the factory gate. Company disclosures document acid and caustic
exchange within the Chaerhan industrial park. The workbook gives no
specific supplier or delivery route. The native ammonium chloride
represents a production route used in China. The updated audit verifies
the brine inventory and both higher-level Chaerhan lithium carbonate
inventories with all their dependencies. The wider global lithium supply
mixes still contain other open routes.
`RAWCLIC lithium workbook, Chaerhan sheet, rows 14, 15 and 23 <https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx>`_,
`Qinghai Salt Lake Industry, affiliated transactions <https://epaper.cs.com.cn/zgzqb/images/2024-03/30/B201/zqB20130.pdf>`_,
`Chinese membrane-cell caustic soda production study <https://www.sciencedirect.com/science/article/pii/S0959652613006720>`_.

Twenty-five Chinese RAWCLIC mineral inventories buy caustic soda by
active sodium hydroxide mass in a 50% solution. The original workbooks
confirm the purchase rows, including the separate demands used to build
three combined-stage inventories. The release migrations split each
purchase into two regional links. Both use the existing UVEK membrane-cell
process, a technology used in China. The conversion retains the total
active mass and the foreground water, energy and releases. The UVEK
inventory uses European utilities and co-product allocation and ends at
the plant gate.
`Lai et al., original mineral workbooks <https://zenodo.org/records/15075067>`_,
`China Chlor-Alkali Industry Association, 2025 industry review <https://eurochlor2025.org/wp-content/uploads/2025/05/TSEM-25-561-The-Current-Situation-of-Sustainable-Development-in-China-Z.-Peichao.pdf>`_.

The lead-effluent inventory still needs treatment for its lead smelter
slag. The native residual-material landfill accepts dry slag by
kilogram at its gate. The source market also accounts for waste collection
and transport. A read-only check found this freight material to several
EF 3.1 midpoint results for the service. The published effluent inventory
provides no separate slag collection leg.
The Chifeng zinc smelter reports stabilising its lead-silver residue and
its wastewater gypsum before landfilling. It identifies those as separate
waste streams. The South China worksheet gives no moisture or composition
for its waste from effluent treatment. Confirm the residue type and
pretreatment along with the transport before choosing a landfill model.
`RAWCLIC lead workbook, PR2_Pb_CN_South, rows 46–59 <https://zenodo.org/records/15075067/files/Pb_LCIs_BW_Final_v2.xlsx>`_,
`Lead smelter slag market documentation <https://ecoquery.ecoinvent.org/3.10/EN15804/dataset/1934/documentation>`_,
`Chifeng zinc smelter waste and landfill disclosure <https://cfzsxy.cnmc.com.cn/cfzsxy/xxgkz/2026/4/I1493175689451405312.html>`_.

The earlier Chaerhan inventory divides the same process into ion exchange,
membrane separation and carbonate precipitation. Its original workbook
records active hydrochloric acid and sodium hydroxide for ion exchange and
dry soda ash for the first precipitation. Use the existing UVEK plant-gate
datasets for all three reagents. The release files split the caustic soda
and soda ash markets into regional links. The conversion preserves their
combined active or dry masses and keeps the separate water, energy and
emission exchanges. The native plants use European inputs and omit finished
reagent freight. The original workbook gives no specific supplier or route.
The installed-package audit verified all five linked stages through lithium
carbonate production. The Chaerhan chain now passes as a dependency for 36
other inventories, which still have other open checks.
`Schenker et al., original workbook, Chaerhan sheet, rows 28–37 and 60–64 <https://zenodo.org/records/8228815>`_,
`Schenker et al., Chaerhan process sequence, Table 1 <https://doi.org/10.1016/j.resconrec.2022.106611>`_.

Six published lithium-brine inventories record high-load diesel machine
hours for removing salt from evaporation ponds. The source study uses
Salar de Atacama as its fuel-use proxy for the other sites. SQM identifies
the conventional Cat 988 and its newer electric-drive version for salt
harvesting. The Caucharí-Olaroz technical report describes front loaders,
backhoes and dump trucks for the same operation. Convert the recorded
hours using the midpoint of Caterpillar's published high-load range for
the conventional 988K, 50 litres per hour. SQM's diesel density and the
UVEK net calorific value give 1,797.6 megajoules per hour. This is a
representative duty estimate across the reviewed models. The complete
native Swiss machine supplier includes fuel, capital equipment, lubricants,
used-oil treatment and exhaust. Its emissions and capital allocation
differ from the source. The comparison found higher climate impacts and
lower particulate-matter impacts for the machine input. The exact review
applies only to the six verified foregrounds and preserves separately
recorded exchanges. The installed-wheel audit confirmed nine newly complete
inventories, including downstream lithium carbonate production, after
checking 205 affected inventories and dependencies. Salar de Atacama and
other affected systems still have separate open links.
`Schenker et al., solar evaporation methodology and original workbook <https://zenodo.org/records/8228815>`_,
`Lai et al., lithium inventory sheets PR7 and PR9 <https://zenodo.org/records/15075067>`_,
`Caucharí-Olaroz technical report, sections 15.4 and 21.5.3.1 <https://www.sec.gov/Archives/edgar/data/1440972/000106299326005797/exhibit99-1.htm>`_,
`SQM 2024 report, salt harvesting loaders <https://sqmlitio.com/wp-content/uploads/2025/09/reporte-de-sostenibilidad-2024.pdf>`_,
`Caterpillar Performance Handbook 49, p. 25-39 <https://puckettmachinery.com/wp-content/uploads/2022/10/Cat-Performance-Handbook-2020.pdf>`_,
`SQM 2025 report, diesel density <https://ir.sqm.com/static-files/9a9cd2dd-5820-44da-a470-2a285913ce84>`_,
`Stolz et al., Swiss non-road transport inventories, Table 6.4 <https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Mobility/544-LCI-Road-NonRoad-Transport-Services-v2.0.pdf>`_.

The Olaroz and Hombre Muerto North lithium carbonate processing inventories
use the native active hydrochloric acid, membrane-cell sodium hydroxide and
dry Solvay soda powder. The plant reports identify these reagents for
purification and precipitation. The published quantities for acid and
caustic soda count active chemical. The ecoinvent release migration splits
Hombre Muerto North's neutralising agent purchase into two regional links.
Both supply sodium hydroxide, and the conversion keeps their combined
active mass. Both sites dissolve the soda ash as
part of their processing, and the conversion keeps the dry powder and the
separate process water. Argentina has commercial membrane-cell and Solvay
production. The native datasets use European inputs and end at the factory
gate. No plant-specific reagent supplier or delivery distance is given in
the archived workbook.

Four Olaroz inventories also use native heat from a lean-burn 1 MW
electrical gas cogenerator. The technical report describes on-site engine
heat recovery for hot water. The heat and electricity suppliers use the
same exergy allocation as the archived links. UVEK uses its own gas
supply and operating assumptions. Both Argentine carbonate processing
inventories pass with their recorded water suppliers. The complete
site models still depend on brine extraction inventories with open links.
`RAWCLIC lithium workbook, Olaroz and Hombre Muerto sheets <https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx>`_,
`Olaroz technical report, sections 14.2.4 and 14.4 <https://www.sec.gov/Archives/edgar/data/1977303/000114036123053422/ny20009544x11_ex96-2.htm>`_,
`Hombre Muerto North technical report, sections 13.2.2.3 and 17.3.3 <https://minedocs.com/20/Hombre_Muerto_North-PEA-06032019.pdf>`_,
`Argentine mining ministry, sodium carbonate production <https://www.argentina.gob.ar/sites/default/files/soda_ash_serie_de_estudios_para_el_desarrollo_minero_carbonato_de_sodio_soda_ash_caracteristicas_usos_y_demanda_2.pdf>`_,
`Unipar, Argentine liquid caustic soda production <https://unipar.com/es/productos/soda-caustica-liquida>`_.

The Shehong lithium carbonate and hydroxide inventories buy chemical-plant
steam, packed quicklime and dry soda ash. Native UVEK suppliers provide
European chemical-plant steam, Swiss milled and packed quicklime, and dry
sodium carbonate from the modified Solvay process. Their fuel, geography,
co-product allocation and finished-product delivery assumptions differ.
The published inventory quantities stay on the original energy and dry
mass bases, with plant coal heat and process water recorded separately.
The workbooks explicitly credit co-produced sodium sulfate. The link uses
native European production of anhydrous sodium sulfate from natural
sources and preserves the negative substitution amount. The review applies
to the two named Shehong activities and uses existing UVEK suppliers.
`Lai et al., original lithium workbook, Shehong activities in sheets PR4 and PR5 <https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx>`_,
`Tianqi Lithium, lithium chemical production routes <https://www.hkexnews.hk/listedco/listconews/sehk/2022/0929/2022092900874.pdf>`_,
`Sodium sulfate from natural sources, reference-product documentation <https://ecoquery.ecoinvent.org/3.11/cutoff/dataset/2090/documentation>`_.

Twenty-four mineral supply inventories buy generic lubricating oil by
kilogram. The existing European UVEK plant uses its own feedstock,
utilities, additive modelling and process emissions. It omits delivery
of the finished oil. A read-only check of the source market found that
outbound freight contributed little across the EF 3.1 midpoint categories.
The conversion keeps the separate quantities for each use recorded in the
original workbooks. Wastewater is now the sole supplier gap for the
Mountain Pass mining inventory. The original worksheet confirms an average
wastewater treatment demand by cubic metre. The site's permit describes
on-site treatment, recycling and evaporation. The worksheet gives no stream
description or route that supports the Swiss municipal treatment candidate.
`Lai et al., original mineral supply workbooks <https://zenodo.org/records/15075067>`_,
`Mountain Pass mine and mill waste discharge requirements <https://www.waterboards.ca.gov/lahontan/board_decisions/adopted_orders/2026/docs/r6v-2010-0047-a1-mp-mine-amended.pdf>`_.

Thirty-two other CLIC records use the European lubricating oil market for
positive purchases by kilogram. They include power plants, industrial
equipment, mining, packaging and aircraft parts. The exchanges specify no
lubricant grade. The conversion uses the existing European UVEK lubricant
plant, keeps each purchased mass and retains any separate freight or waste
treatment. The native plant uses its own refining, additive and utility
assumptions and ends at the factory gate. The flow-battery bipolar plate
is outside this approval because its material balance describes the input
only as oil and leaves its use unspecified.
`CLIC archive and exchange descriptions <https://zenodo.org/records/24278693>`_.

Three Mountain Pass concentration and separation inventories explicitly buy
Western U.S. medium-voltage grid power. The engineering study records a
12 kV Southern California Edison connection in 2010. The RAWCLIC worksheet
gives no grid reference year. One helper supplies a delivered kilowatt-hour
for the three reviewed activities. It combines the 2023 California ISO,
Northwest and Southwest consumption mixes by demand, including electricity
traded across regions. It uses existing UVEK generation models and applies
UVEK's U.S. high- and medium-voltage losses and network requirements once.
The original demands are preserved.

The main approximation is the generation technology used to represent
hydropower. U.S. plant classifications cover 84% of the region's conventional
hydropower output and set the split between UVEK storage and run-of-river
plants. In a sensitivity check, an alternative reservoir model changed the
helper's water-use indicator by about 42%. The helper represents the small
British Columbia import share with the UVEK Canadian generation mix.
It redistributes the 3.8% of generation with no suitable native technology
model across the modelled domestic technologies. These approximations
support medium confidence for the reviewed grid supply. The helper clears
the concentration of crushed bastnaesite ore with its dependencies. The
other two activities have additional supplier gaps.
`Lai et al., rare earth workbook, PR2_REO_US_Mt.Pass_Bastnaesite, rows 34, 50 and 74 <https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx>`_,
`SRK Consulting, Mountain Pass engineering study, section 2.4.3 <https://www.sec.gov/Archives/edgar/data/1489137/000095012310065239/d74323fwfwp.htm>`_,
`Federal LCA Commons, 2023 U.S. Electricity Baseline <https://www.lcacommons.gov/us-electricity-baseline-2023-released>`_,
`U.S. EPA, eGRID 2023 data <https://www.epa.gov/egrid/detailed-data>`_,
`Oak Ridge National Laboratory, existing hydropower plant attributes <https://hydrosource.ornl.gov/data/datasets/eha-plant-2025/>`_.

The Mountain Pass bastnaesite ore mining inventory (4801) sends a cubic-metre
wastewater flow to an average treatment market. Row 15 in the source
workbook leaves the stream and its destination unspecified. Technical reports
for the mine record the reuse of pit water for road dust control in 2023,
2024 and 2025. They also identify site-wide evaporation of excess water.
The published NETL evaporation inventory handles brine after downstream
solvent extraction. UVEK 2025's unpolluted and average sewage inventories
provide municipal treatment and sewer infrastructure. The available sources
do not establish a receiving process for the volume in the mining workbook.
This remains the only observed blocker for inventory 4801.
`Lai et al., rare earth workbook, PR2_REO_US_Mt.Pass_Bastnaesite, row 15 <https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx>`_,
`SRK Consulting, Mountain Pass 2025 technical report, table 13-4 and figure 15-2 <https://www.sec.gov/Archives/edgar/data/1801368/000180136826000008/mpmcexhibit961123125.htm>`_,
`SRK Consulting, 2024 technical report, table 13-4 <https://www.sec.gov/Archives/edgar/data/1801368/000180136825000009/mpmcexhibit961123124.htm>`_,
`SRK Consulting, 2023 technical report, table 13-4 <https://www.sec.gov/Archives/edgar/data/1801368/000180136824000014/d781499dex961.htm>`_,
`NETL, brine evaporation pond, goal and scope <https://www.netl.doe.gov/projects/files/DF_Stage1_O_brine_evaporation_2014-01.pdf>`_.

Five battery inventories send a nominal volume of assembly or anode-paste
water to treatment. The archived lithium-sulfur assembly and the graphite
anode, NMC111, NMC811 and NCA recipes each book the entire deionised water
input as a matching wastewater volume. The native Swiss class 3
unpolluted-water service supplies sewer collection and volume-dependent
treatment under Swiss assumptions. It replaces the source markets'
generic influent and untreated discharge shares. The approval represents
the recorded hydraulic load. Actual influent composition and disposal
routes are unspecified. For the four ecoinvent 3.8 inventories, the
Quebec and rest-of-world successors both map to the native service.
The conversion preserves their combined volume and converts the waste
sign into a positive service demand. Other battery operations such as
hydroxide precipitation require their own effluent review.
`Published CLIC archive, records 1177, 1215, 1219, 1225 and 1231 <https://zenodo.org/records/24278693>`_,
`CLIC NMC111 cell inventory, anode-paste water and disposal <https://clic.psi.ch/datasets/battery-cell-production-li-ion-nmc111/versions/1.0.2/>`_,
`Doka, wastewater treatment, part IV <https://www.doka.ch/13_IV_WastewaterTreatment.pdf>`_.

The cotton lab-coat workbook assigns the water and detergent from
lifetime washing to residential sewage treatment. The existing native
Swiss class 2 sewage model represents this treatment, with Swiss
infrastructure, influent and sludge assumptions. The conversion keeps
the wastewater volume and expresses it as a positive treatment demand.
Textile dyeing, finishing and disposal remain separate.
`Francini et al., equipment inventory, Table A4, rows 42–49 <https://zenodo.org/records/17348137>`_.

The original graphite study distinguishes two wastewater streams. Flotation
records tailings, water and losses of pine oil and diesel. The study assigns
most of both reagents to the tailings. The CLIC spheronization inventory
inherits this link through its concentrate input. Purification records
neutralized water after adding lime and sends the calcium sludge to landfill.
The RAWCLIC workbook uses the same generic wastewater market for both streams
and records positive discharged volumes as negative demands. The source tables
give the volumes and show where the waste is generated. They give no residual
composition or downstream treatment route for either stream. The native UVEK
municipal, ceramic and wafer-effluent datasets treat different influents.
Choosing one would also assume routing to a municipal plant. Both links
remain open pending evidence about the water sent to treatment.
`Engels et al., supplementary tables 5–7 <https://ars.els-cdn.com/content/image/1-s2.0-S0959652622001172-mmc1.docx>`_,
`Lai et al., graphite workbook, PR1_NaturalGraphite_CN, rows 38 and 77 <https://zenodo.org/records/15075067/files/Graphite_LCIs_BW_Final_v1.xlsx>`_.

The Qingdao Xintaihe acceptance report provides a comparable industrial
case for the purification stream. The plant uses hydrofluoric and
hydrochloric acids, with nitric acid for some feedstocks. After on-site
neutralization, settling and filtration, its high-salt outlet measured
about 21–22 g/L dissolved solids and 2.84–2.95 mg/L fluoride. The site
sends this water to the Xinhe industrial park's dedicated high-salt
network. The network settles and discharges it to the Ze River and
receives several graphite plants. Normal domestic wastewater goes to a
separate treatment plant. The operator's samples represent the combined
industrial network. The CLIC workbook does not identify this site or
its receiving water. A proxy for the neutralized stream still needs a
documented route and a discharge profile applicable to the archived
case. The fluoride load and dissolved salts differ from those represented
by the native PV cell effluent. For flotation, the Chinese environment
ministry also documents tailings-water discharges in the Luobei graphite
district in its 2021 inspection. This supports verifying the actual
tailings and water routes before assigning additional treatment.
`Qingdao Xintaihe acceptance monitoring, sections 3.5–3.6 and table 9-4 <https://qxb-img-osscache.qixin.com/qianlima/%E5%85%B3%E4%BA%8E%E9%9D%92%E5%B2%9B%E6%96%B0%E6%B3%B0%E5%92%8C%E8%83%BD%E6%BA%90%E6%9D%90%E6%96%99%E6%9C%89%E9%99%90%E5%85%AC%E5%8F%B8%E7%90%83%E5%BD%A2%E7%9F%B3%E5%A2%A8%E5%8F%8A%E9%94%82%E7%A6%BB%E5%AD%90%E7%94%B5%E6%B1%A0%E8%B4%9F%E6%9E%81%E6%9D%90%E6%96%99%E9%A1%B9%E7%9B%AE%EF%BC%88%E4%B8%80%E6%9C%9F%EF%BC%89%E7%AB%A3%E5%B7%A5%E9%AA%8C%E6%94%B6%E7%9A%84%E5%85%AC%E7%A4%BA-%E9%99%84%E4%BB%B6_220359302_134820696.pdf>`_,
`Xinhe high-salt network assessment, figure 6 and tables 11–12 <https://qxb-img-osscache.qixin.com/qianlima/%E5%85%B3%E4%BA%8E%E9%9D%92%E5%B2%9B%E6%96%B0%E6%B2%B3%E7%94%9F%E6%80%81%E5%8C%96%E5%B7%A5%E7%A7%91%E6%8A%80%E4%BA%A7%E4%B8%9A%E5%9F%BA%E5%9C%B0%E7%AE%A1%E7%90%86%E5%A7%94%E5%91%98%E4%BC%9A%E9%AB%98%E7%9B%90%E7%AE%A1%E7%BD%91%E6%8F%90%E5%8D%87%E6%94%B9%E9%80%A0%E9%A1%B9%E7%9B%AE%E7%9A%84%E5%85%AC%E7%A4%BA-%E9%99%84%E4%BB%B6_260706193_164744185.pdf>`_,
`Ministry of Ecology and Environment, Luobei graphite district inspection <https://www.mee.gov.cn/ywgz/zysthjbhdc/dcjl/202112/t20211216_964308.shtml>`_.

Several waste streams in the flow-battery retirement inventories use the
treatments specified by Weber et al. The stack, electrolyte tank and
peripheral equipment send their separated plastic waste to municipal
incineration. The stack also
sends separated polyvinylfluoride to its own incineration dataset and hands
off unsorted ferrous scrap at the cut-off. The two native incineration
datasets use Swiss operating and residue-handling assumptions. The scrap
handoff reuses the verified input-free stock and carries no avoided steel
production. The conversions preserve each material's mass, separate
foreground freight and dismantling energy. The peripheral equipment's
separate cable stream uses native mechanical separation and insulation
treatment. The electrolyte tank passes. The stack, peripheral equipment and
both parent retirement inventories still depend on the copper scrap link.
The study assigns copper recycling burdens to the battery and lists
electrolytic refining in its treatment tables. Its original openLCA
cut-off stack sends copper to the European waste market. The updated
ILCD deposit retains the outgoing waste exchange. Both deposits put
the avoided-copper credit in a separate substitution scenario.
The archived stack and peripheral equipment (1396 and 1399) link their
outgoing copper to the global market for sorted, pressed scrap. In
ecoinvent cut-off 3.9 and 3.12, that positive-reference market supplies
cut-off scrap stock and freight. The archived negative amounts therefore
credit that supply. The separate European waste market in those releases
routes to municipal incineration. The native UVEK secondary copper
dataset is measured per kilogram of cathode output. Its use as a
treatment proxy would require evidence for the conversion from incoming
scrap to cathode and the treatment being modelled. The audit records an
open foreground supplier-intent finding for each archived exchange.
Their two parent inventories (1404 and 3789) inherit the finding through
their dependencies.
`CLIC stack inventory <https://clic.psi.ch/datasets/treatment-of-stack-for-vrfb-system/versions/1.0.1/>`_,
`CLIC peripheral equipment inventory <https://clic.psi.ch/datasets/treatment-of-periphericals-for-vrfb-system/versions/1.0.1/>`_,
`Weber et al., original supplier links <https://zenodo.org/records/4575234>`_,
`Weber et al., updated study supplement, tables S33, S34 and S36 <https://zenodo.org/records/10589869>`_.

For the same vanadium flow battery, the pipe assembly uses
tetrafluoroethylene film as a proxy for its PTFE lining. The native
European film inventory uses the same production model as the European
producer in the source market. The conversion keeps the lining mass, pipe
forming and separate road and rail freight. The native film uses its own
upstream utilities and freight and omits delivery of the finished film
modelled by the global market. The approval is specific to these pipes.
`Weber et al., section 1.4.7 and Table S23 <https://doi.org/10.1021/acs.est.8b02073>`_,
`CLIC vanadium flow-battery pipes <https://clic.psi.ch/datasets/pipes-assembly-for-vrfb-system/versions/1.0.1/>`_.

The Wickerts lithium-sulfur study ends cell-metal sorting at the point
where recyclable scrap leaves the system. The latest CLIC cell inventory
(1204, v1.0.1) uses the corrected study's scenario shares for separated
aluminium and copper and retains the signed copper treatment exchange.
The latest module inventory (1205, v1.0.1) likewise retains its treatment
suppliers and excludes recovery credits. In both cases the ecoinvent
migration preserves the sign and kilogram basis and renames the supplier
from scrap copper to waste copper. The source route sends recovered copper
to sorted scrap. A read-only check of the original 3.9 market and the 3.12
successor found that both use municipal incineration with a recovered-copper
handoff. The native UVEK copper disposal inventory covers incineration and
ash handling. This supports a comparison of the disposal models if the
archived incineration demand is intentional. The published sorting boundary
ends at recyclable scrap, so the cell and module records still need
confirmation of the intended treatment service. This is the only observed
blocker for the cell inventory.
`Wickerts et al., section S3.13 and Table S34 <https://doi.org/10.1021/acssuschemeng.3c00141>`_,
`Wickerts et al., correction, Table S36 <https://doi.org/10.1021/acssuschemeng.4c01782>`_,
`CLIC lithium-sulfur cell sorting <https://clic.psi.ch/datasets/shredding-and-sorting-cell-for-lis-battery/>`_,
`CLIC lithium-sulfur module sorting <https://clic.psi.ch/datasets/shredding-and-sorting-module-for-lis-battery/>`_.

The same supplier appears in RAWCLIC's Chinese zinc-bearing residue treatment
(4428, v1.0.0). The inventory records an outgoing copper treatment demand
and documents substitution for co-produced sulfuric acid. Its aggregate
inventory leaves the copper stream's form and disposal route unspecified.
The battery study's cut-off boundary gives no basis for changing the distinct
RAWCLIC exchange. Both require their own treatment evidence.
`RAWCLIC zinc and copper waste treatment <https://clic.psi.ch/datasets/treatment-of-zinc-and-copper-waste/versions/1.0.0/>`_.

The EPR pressure-vessel and switchgear inventories name the native nickel
stock in their published SimaPro exchange metadata. The linked UVEK inventory
models refined nickel using a historical Class I supply mix. Its grade,
producer mix and factory boundary differ from the current global nickel
market. This approval applies to the documented bulk nickel model used by
those equipment inventories, which retain their separate freight. The
transformer and switchgear inventories also name the native unbleached kraft
paper, which the foregrounds use as a paper proxy for insulation. The
reviewed link keeps the paper grade and existing equipment freight and uses
the native European kraft mill's supply and energy model.
`CLIC pressure vessel <https://clic.psi.ch/datasets/pressure-vessel-with-internals-epr/versions/1.0.1/>`_,
`CLIC switchgear <https://clic.psi.ch/datasets/switchgear-hv-2/versions/1.0.1/>`_,
`CLIC transformer <https://clic.psi.ch/datasets/transformer-12kv/>`_.

The BAT4EVER workbook specifies 99.99% nickel in all three nickel-tab
inventories. The baseline and both sensitivity cases model the metal purchase
with a generic Class 1 nickel market and account for rolling separately.
The native UVEK stock is listed at 99.5%. The scope review withdrew the
three tab approvals after verifying the purity in the workbook. The tab
inventories need evidence for stock at the specified purity or for the
additional refining needed to reach it. A U.S. Bureau of Mines pilot
quantifies electrorefining, but its cathodes contained more than 100 ppm
oxygen alone, exceeding the total impurity limit for 99.99% nickel.
The pilot's subsequent degassing step would need its own inventory and a
final assay covering total impurities.
`BAT4EVER workbook, sheet 7.Cell container <https://zenodo.org/records/12724732>`_,
`Commercial high-purity electrolytic nickel specification <https://www.sibanyestillwater.com/wp-content/uploads/2022/07/Ni-cathode_SS-Update3.pdf>`_,
`U.S. Bureau of Mines pilot, Tables 1 and 2 <https://stacks.cdc.gov/view/cdc/237311/cdc_237311_DS1.pdf>`_.

Barium carbonate is the sole observed supplier gap for the barium titanate
inventory and four class 2 ceramic capacitor sizes. The CLIC titanate recipe
buys barium carbonate by mass and gives no manufacturer-specific grade.
Industrial suppliers specify high-purity barium carbonate for this use.
The original Gansu nickel workbook also buys barium carbonate by mass and
gives no grade. UVEK has a barite supplier for the mined barium sulfate
feedstock. It has no corresponding barium carbonate supplier.

The Guizhou Hongtai permit assessment shows separate powdered and granular
barium carbonate outputs, flue-gas treatment and a sulfur coproduct. The
assessment gives a process diagram. The later project record reports
the operating plant's acceptance checks and identifies a separate carbonate
dryer and a shared treated flue-gas outlet. A planned plant in Huaihua
explicitly specifies electronics-grade carbonate and lists sulfur as a
coproduct. The operating data still need to be tied to product grade,
actual throughput, purchased utilities and the split of burdens across
products before they can support the carbonate mapping.
`CLIC titanate recipe and data pedigree <https://clic.psi.ch/datasets/barium-titanate-production-for-capacitors/versions/1.0.0/>`_,
`Lai et al., nickel workbook, PR6_Ni_CN_GFEM, row 106 <https://zenodo.org/records/15075067>`_,
`Nippon Chemical Industrial, high-purity barium carbonate uses <https://www.nippon-chem.co.jp/en/products/barium_hydroxide/barium_carbonate/>`_,
`Guizhou Hongtai assessment, figure 2 <https://sthj.qdn.gov.cn/xxgk_0/fdzdgknr/xzsp_5819700/slgs_5819702/202111/P020211126422436716724.pdf>`_,
`Guizhou Hongtai operating plant acceptance summary, table 20 <https://sthj.qdn.gov.cn/xxgk_0/fdzdgknr/xzsp_5819700/spqgs_5819703/202204/P020220414593805428114.pdf>`_,
`Huaihua development commission, project filing <https://www.huaihua.gov.cn/fgw/c100594/202504/c3c9da69fe394c659369fbe5c1bbe3f3.shtml>`_.

Guizhou Redstar publishes a commercial capacitor-grade carbonate
specification with at least 99.5% BaCO₃ and grade-specific strontium limits.
Its 2025 annual report lists actual high-purity carbonate output and gives
barite, coal, electricity, steam and water use for the parent and
subsidiaries. These totals cover several production lines. The European
Commission verified the input types and sulfur coproduct for its trade
investigation, which defines the product by higher impurity thresholds
than some of Redstar's capacitor grades. The investigation table gives
input prices. Quantities per kilogram still have to come from the same
production line and period as the carbonate grade.
`Guizhou Redstar, barium carbonate product specification <https://www.redstarchem.com.cn/product/728.html>`_,
`Guizhou Redstar 2025 annual report, pp. 39–41 and 50 <https://static.cninfo.com.cn/finalpage/2026-04-25/1225185982.PDF>`_,
`Commission Implementing Regulation (EU) 2025/1724, Table 1 <https://eur-lex.europa.eu/eli/reg_impl/2025/1724/oj/eng>`_,
`Commission Implementing Regulation (EU) 2026/71, Article 1 <https://eur-lex.europa.eu/eli/reg_impl/2026/71/oj/eng>`_.

Two European transformer inventories use medium-voltage manufacturing
electricity from the former continental UCTE area. The scoped mapping uses
UVEK's current ENTSO-E grid at the same delivered voltage. It includes the
main continental suppliers and a broader set of European countries, with a
different consumption year, production mix and treatment of trade.
`CLIC European transformer <https://clic.psi.ch/datasets/transformer-12kv-2/versions/1.0.1/>`_,
`ENTSO-E electricity statistics <https://www.entsoe.eu/publications/statistics-and-data/>`_,
`FOEN UVEK electricity project <https://www.aramis.admin.ch/Texte/?ProjectID=60027&Sprache=en-US>`_.

The gallium-arsenide photovoltaic inventories use the same continental
grid at low voltage. Their scoped mapping retains low-voltage distribution
and network losses. The European high-voltage market uses a separate
two-input helper combining the UVEK ENTSO-E and Great Britain grids at
high voltage. It uses UVEK consumption weights and excludes direct Russian
national supply to preserve the European market's scope.
`Pallas et al., gallium-arsenide photovoltaics <https://doi.org/10.1007/s11367-020-01791-z>`_,
`CLIC high-voltage final-energy inventory <https://clic.psi.ch/datasets/electricity-high-voltage-used-as-final-energy/>`_.

The European carbon-fibre treatment and oxidised-scrap inventories use
compressed air delivered through an on-site network. Their direct links
preserve the reported volume and gauge pressure, including compression,
pipes and losses. The carbon-fibre treatment uses a small optimised
installation at 10 bar. The scrap process uses a large average installation
at 8 bar. The compressor mix, electricity and leakage assumptions differ.
`CLIC carbon-fibre exhaust treatment <https://clic.psi.ch/datasets/carbon-fiber-production-exhaust-gas-treatment-2/versions/1.0.0/>`_,
`Lai et al., metal supply inventories <https://doi.org/10.1016/j.resconrec.2025.108709>`_.

The transmission compressor assembly (2042) uses the compressed air,
metalworking machinery, replacement rubber and used-oil incineration
from its exact UVEK counterpart. The air is delivered at 7 bar gauge.
The conversion keeps each recorded quantity and expresses the used oil
as a positive treatment demand. The steel waste remains open. Its archived
supplier includes disposal, while the native supplier ends at a recycling
handoff. `Tsiklios et al., hydrogen transport inventories <https://doi.org/10.1016/j.apenergy.2022.120097>`_.

The distribution and transmission pipeline inventories send a specified
fraction of the removed high-density polyethylene to treatment. The scoped
link uses UVEK polyethylene incineration with delivery to the plant. It
retains the signed waste mass and reflects the thermal disposal branch of a
published polyethylene gas-pipe scenario. The German mixed-plastic market's
treatment mix and logistics differ from the native Swiss polyethylene route.
`CLIC distribution pipeline treatment <https://clic.psi.ch/datasets/treatment-of-hydrogen-distribution-pipeline/>`_,
`European polyethylene gas-pipe declaration, section 4.3 <https://www.teppfa.eu/wp-content/uploads/GD01_PE-gas-system_EPD_2019-DEC.pdf>`_.

The phone-shielding inventory buys tin-plated 18/8 steel sheet by area.
The scoped helper combines native rolled sheet and native tin plating.
It uses the declared 2 mm thickness and published density to calculate the
bare sheet mass, and adds a published delivery scenario for the sheet. The
separate CLIC transport step ships the finished shielding. Native steel
sourcing, recycling and freight differ from the global sheet market.
`Outokumpu stainless-steel datasheet, table 7 <https://otke-cdn.outokumpu.com/-/media/files/products/core/outokumpu-core-range-datasheet.pdf?modified=20221122121748&revision=f7b9e135-3cda-4a66-a99c-cf9de462e819>`_,
`Schomberg et al., SHIFT6m smartphone inventory <https://doi.org/10.54175/hsustain4010003>`_.

For the 7N arsenic and synthetic-diamond inventories, the original study
names European APME cracking hydrogen as the supplier. The CLIC exchanges
use a general low-pressure gas market and carry older comments about
liquid hydrogen. The scoped direct match restores the original supplier
choice and preserves the hydrogen mass. The native production vintage and
waste model differ from those in the mixed European market.
`Pallas et al., supplementary inventory S6 <https://doi.org/10.1007/s11367-020-01791-z>`_,
`CLIC 7N arsenic production <https://clic.psi.ch/datasets/7n-arsenic-production/versions/1.0.0/>`_.

The regional-aircraft liquefaction inventory uses the European low-pressure
hydrogen market as a separate, replaceable feed. The default CLIC link
uses the Swiss steam methane reformer as a proxy for the main supply
technology in that market. The conversion preserves the gaseous input,
the separate liquefaction electricity and the foreground hydrogen losses.
The GENESIS study also specifies alkaline electrolysis for a separate
supply scenario.
`GENESIS hydrogen production and supply workbook, Use sheet, tables 2 and 3 <https://zenodo.org/records/8155003>`_,
`CLIC regional-aircraft hydrogen liquefaction <https://clic.psi.ch/datasets/hydrogen-liquefaction-for-regional-aircraft/versions/1.0.0/>`_.

The CLIC marine hydrogen liquefaction plant and cryogenic storage tank
buy AlMg3 alloy by mass. The native European alloy supplies the same
stock at the factory gate. Table S30 gives a separate volume of 10 bar
gauge air for tank manufacture. The reviewed UVEK network supplies that
pressure and volume using its own compressor and distribution model.
The compiled tank's aluminium retirement input uses the native
municipal incineration service for dry scrap aluminium. The mapping retains
the mass as positive treatment demand. UVEK uses its own plant, residue
transport and energy accounting. Collection from the tank falls outside
this link. The native construction-waste landfill treats steel at its
gate and accounts for the landfill's own infrastructure. The source
market includes collection and transport and uses both landfill and
municipal incineration. The native bulk-iron service includes transport
and sends the metal to sorting, which changes the treatment route.
A read-only comparison found the incoming freight material across the
EF 3.1 indicators checked for this service. The tank and the reviewed
solid-oxide electrolyser stack retirement inventory are each one steel
treatment link away from passing. Both links stay open pending a
treatment and collection match.
The plant also uses the existing Swiss
delivered concrete helper for its ordinary ready-mix. This preserves the
concrete volume and includes local lorry delivery. The Swiss cement mix
and regional sourcing differ from those in the original global market.
The marine liquefaction inventory uses the existing Swiss natural-gas
steam reformer as a proxy for its European low-pressure market.
The native plant supplies hydrogen at 25 bar, within the original
25–30 bar specification. The conversion preserves the feed mass, separate
liquefaction electricity, plant allocation and hydrogen releases.
The single reformer replaces the source market's mix of suppliers.
Its gas supply, energy and co-product assumptions differ, with larger
differences in several resource-use and toxicity categories.
`Wei et al., supplementary Tables S30 and S38 <https://ars.els-cdn.com/content/image/1-s2.0-S0306261926003181-mmc1.docx>`_,
`Wei et al., supplementary Table S37 <https://doi.org/10.1016/j.apenergy.2026.127666>`_,
`Swiss Power-to-X inventories, natural gas reforming <https://www.aramis.admin.ch/Default?DocumentID=74171&Load=true>`_,
`Swiss Federal Roads Office, standard freight assumptions <https://www.astra.admin.ch/dam/astra/fr/dokumente/standards_fuer_nationalstrassen/astra_8b001_anwendung_der_oekobilanz.pdf.download.pdf/8B001d.pdf>`_,
`Dutch ready-mix supply chain, section 4.3 <https://mijn.co2-prestatieladder.nl/filestore/si/23181116/23496/23181122/Ketenanalyse%20beton%202025.pdf?etag=b2c78395e6a49e76c9865b053ffb53d6>`_.

The 2040 and 2050 GENESIS PEM fuel-cell plant inventories also purchase
generic European hydrogen for manufacturing, conditioning and factory
acceptance testing. Their Manufacturing worksheets specify the demand
by mass. The conversion uses the same Swiss steam reformer proxy and
preserves the separate factory energy, test allowances and aircraft fuel
supply.
`GENESIS PEMFC production workbooks, Manufacturing sheets <https://zenodo.org/records/8155003>`_.

Seventeen GENESIS regional-aircraft inventories also use bulk polypropylene
or high-density polyethylene granulate. The assembled worksheets reproduce
all nineteen recorded resin masses, including the component counts for
charging cables, fuel-cell components and battery dismantling supplies.
The conversion uses UVEK's existing European plant-gate resins and retains
the separate manufacturing, treatment and transport exchanges. UVEK uses
different production assumptions and ends before finished-resin delivery.
The solid-oxide fuel-cell plant's polyethylene link remains open because
the source worksheet identifies polyethylene glycol as the intended input.
`GENESIS assembled assessment inventories <https://zenodo.org/records/8250228>`_,
`GENESIS component inventories <https://zenodo.org/records/8155003>`_.

The lorry inverter, four regional-aircraft power-electronics inventories
and two aircraft charging installations buy polyphenylene sulfide resin
by mass. The aircraft records use it for terminal frames and lids. They
record the glass reinforcement separately, as does the lorry inverter.
The conversion uses the existing UVEK solid resin and preserves both
material quantities. The native resin model has limited data on process
emissions and ends at the plant gate. Four battery-pack inventories that
specify polyphenylene oxide in their material lists need a separate review.

Nine additional CLIC inventories use that solid resin supplier for
battery high-voltage components, a rail-converter power module, historical
vehicle equipment and the alkaline electrolyzer diaphragm. The diaphragm
models the mesh through its PPS material demand. The conversion keeps
the published resin mass and the separate forming, other material and
treatment demands. Finished-resin delivery represented at most 10%
in each screened EF 3.1 category. The two suppliers differ more in
ionising radiation and ozone depletion.
`Published CLIC archive, PPS resin purchases <https://zenodo.org/records/24278693>`_.
`CLIC archive and published material descriptions <https://zenodo.org/records/24278693>`_.

The European liquid epoxy reference covers the recorded bulk resin in
four aircraft motor and drive inventories, eight electronics inventories
and one battery-pack bill of materials. Keep the resin and separate filler
mass where specified. The UVEK model ends at the plant gate and uses
European production. Thermal paste and the two electronics scenarios
that explicitly compare regional epoxy sourcing need separate decisions.
The aircraft motor and drive inventories still have waste-oil and
electronics-scrap links to review.

Five aircraft furnishings, operative-equipment and battery-pack
inventories use the existing UVEK nylon 6 resin supply. The archived
notes identify the polymer and the equipment it goes into. The match
keeps the recorded kilograms. The native plant models European
production and omits finished-resin distribution. Electric vehicle
rows described only as plastic still need confirmation of polymer type.
`Published CLIC archive, materials and manufacturing exchange notes <https://zenodo.org/records/24278693>`_.

The three aircraft furnishing inventories still require flame-retardant
flexible polyurethane foam. The native general-purpose foam uses TDI
and polyols. The European foam eco-profile identifies a distinct
flame-retardant formulation, and the aircraft seat-foam specification
describes a graphite-filled grade. The public sources establish the
need for a purpose-specific formulation. A linked, independently
quantified production inventory for the grade used by these furnishings
is still needed. The same archived supplier serves different roles in
the aircraft charging and structural inventories, where the relevant
foam grade needs its own confirmation.
`EUROPUR flexible foam eco-profile <https://europur.org/wp-content/uploads/2025/02/2025-Eco-Profile-of-Flexible-PU-Foam.pdf>`_,
`Aerofoam aircraft seating foam specification <https://www.aerofoams.com/Users/Documents/Default/AF01010001%20Rev%20A.pdf>`_.

Seven GENESIS aircraft-system inventories use the same six scoped UVEK
suppliers. The assembled worksheets reproduce the positive demands for
AlMg3, technical synthetic rubber, control electronics, iron–nickel–chromium
alloy, and AZ91D casting alloy. They also reproduce the positive scrap
remelting demands, separately from the substitution credits excluded in
the published CLIC cut-off scenario. The remelting link keeps the source
model's kilogram of recovered aluminium. UVEK uses its own alloying,
electricity, residue treatment and scrap preparation. The control-electronics
market's finished-product freight contributed less than 1% in each screened
EF 3.1 midpoint.
`GENESIS assembled Systems worksheets <https://zenodo.org/records/8250228>`_,
`Donaldson hydraulic filtration product guide, filter media <https://www.donaldson.com/content/dam/donaldson/engine-hydraulics-bulk/catalogs/Hydraulic/emea/f116023/Hydraulic-Filtration-Product-Guide.pdf>`_.

Three battery high-voltage systems, seven vehicle battery packs, a PEM
electrolyzer stack gasket and a bus pantograph use the existing UVEK
technical rubber supply by kilogram. The conversion retains all 16 published
rubber purchases separately, including the pack records that list general
elastomer and EPDM on different lines. It keeps the gasket and pantograph
material proxies from the source inventories. The UVEK supply ends at the
factory gate. Finished-rubber delivery represented at most 10% in each
screened EF 3.1 category. The supplier models showed larger differences for
ionising radiation and water use. Fuel-line compounds, the graphite slurry
binder and the unspecified pack sealer still require their own reviews.
`Published CLIC archive, technical rubber purchases <https://zenodo.org/records/24278693>`_.

The same native technical rubber covers six additional inventories. The
historical electric and combustion powertrains keep the rubber purchases
modelled for their mechanical and cooling components. The flow-battery
pump scales the generic rubber from its reference pump. Two aircraft
fuel-cell systems use it as the specified bulk material proxy for hoses
and piping. The electrolyzer power-conversion system restores the native
rubber specified for the transformer gaskets, scaled with the original
transformer. These links preserve each material purchase and the
foreground's separate manufacturing and waste. The native EPDM supply
ends at the plant gate and uses European feedstock and energy assumptions.
The archived models give no site-specific rubber grades or hose ratings.
The Tesla Model S pack also retains its positive AlMg3 purchase using the
matching native alloy stock. Its sealer remains open.
`Published CLIC archive, records 1390, 3709, 3783, 3785, 3984, 4283 and 4301 <https://zenodo.org/records/24278693>`_,
`Notter et al., supplementary Tables S2 and S3 <https://doi.org/10.1021/es903729a>`_,
`Published oil-immersed transformer, IEA PVPS workbook row L25 <https://clic.psi.ch/datasets/transformer-production-oil-immersed-25-mw/versions/1.0.1/>`_.

Ten aircraft inventories use a market for loose recovered-paper insulation
as the mass proxy for their pneumatic, hydraulic or fuel filter material.
The UVEK regional stock uses the Isofloc production inventory and adds
import freight to Switzerland. The manufacturing inventory supplies loose
material before installation. The mapping preserves the bulk fibre mass,
with different sourcing, packaging and background processing. The largest
relative changes in the supplier comparison were in ionising radiation and
ozone depletion. The native link covers the same proxy used in the filter
recipes. The two charging-station transformer uses require a separate
review. The seven aircraft-system inventories are now one supplier link
away from verification. They still require a titanium metal supply.
`CLIC aircraft systems, reviewed filter input <https://clic.psi.ch/datasets/systems-production-for-regional-aircraft-conventional-turboprop-2030-technology/>`_,
`ecoinvent cellulose fibre production, supply boundary <https://ecoquery.ecoinvent.org/3.9.1/undefined/dataset/273809>`_,
`KBOB/ecobau building-material inventory, table A.1 <https://www.ecobau.ch/resources/uploads/Oekobilanzdaten/Hintergrundberichte/KBOB_BAFU_AHB_2022_Baumaterialien_v1_3.pdf>`_,
`Isofloc manufacturing scope, pp. 14–18 <https://www.schreinerzwei.ch/fileadmin/pdf/Daemmung/20150610-Broschuere-Oekologie-de-mail.pdf>`_.

The titanium market names sponge in its boundary text. Its actual producer
link includes vacuum arc remelting and supplies titanium metal. The CLIC
Chinese Kroll inventory ends at sponge and still has unresolved upstream
links. UVEK has titanium minerals and titanium dioxide. A metal supplier
needs to cover chlorination, reduction, magnesium and chlorine recovery,
and remelting. Argonne publishes stage-level material and energy data for
the sponge and ingot steps. Its newer GREET work includes a natural-rutile
route and uses United States trade weights. The reported material flows
give a basis for testing a helper with a clear metal boundary. Direct
releases, residue handling, native upstream endpoints and regional sourcing
still require evidence before that helper can be used. Toho describes an
aerospace supply with recovery of chlorine and magnesium and vacuum melting
of sponge and recycled titanium. Its plant-level air data cover some
pollutants, and its public energy and waste totals cover multiple products
and sites. Osaka's reporting also aggregates several sites. Matching
annual activity levels and emissions to the relevant production stages
would let a Japanese route be modelled without applying the U.S. trade mix.
`ecoinvent titanium production, remelting boundary <https://ecoquery.ecoinvent.org/3.9.1/cutoff/dataset/13572>`_,
`CLIC Chinese titanium sponge, version 1.0.0 <https://clic.psi.ch/datasets/titanium-sponge-production-through-kroll-process-from-ilmenite-ore-mining-in-china/versions/1.0.0/>`_,
`Argonne titanium inventory, section 4 and table 19 <https://publications.anl.gov/anlpubs/2022/12/178670.pdf>`_,
`Argonne 2025 GREET titanium update <https://greet.anl.gov/list.php>`_,
`EU Joint Research Centre, titanium supply chain <https://rmis.jrc.ec.europa.eu/titaniumreport>`_,
`Toho Titanium, production route <https://www.toho-titanium.co.jp/business/timetal/>`_,
`Toho Titanium, environmental data <https://www.toho-titanium.co.jp/en/csr/data/>`_,
`Osaka Titanium Technologies, monitoring scope <https://www.osaka-ti.co.jp/e/sustainability/environmental-protection/>`_.

The 2025 GREET memo gives its operating inputs per unit mass of sponge in
Table 7. Its accompanying text specifies 0.41 tonnes of 95% natural rutile
per tonne of titanium tetrachloride. Equation 2 requires about 0.443 tonnes
at that grade even with complete titanium recovery. The stated charge
would supply only about 92.5% of the titanium in the intermediate. The
older Argonne table also describes portions of the same inventory on
a per-intermediate basis. The chlorination charge and the normalization
of its energy and emissions need to be reconciled before those rows
can support a helper. UVEK has the Australian 95% rutile and Japanese
electricity references for a scenario that uses those inputs. The
Henderson permit specifies emission limits for chlorination and recovery,
and EPA describes the site's separate leach-liquor and residue handling.
These records identify flows that a titanium model needs to track. The
sponge line was idled in 2020, and the permit limits give maximum release
rates for that plant.
`Kim and Kelly, GREET titanium update, equation 2 and table 7 <https://greet.anl.gov/files/ti_update_2025>`_,
`Clark County, TIMET permit, tables III-B and III-E <https://www.clarkcountynv.gov/Environmental%20Sustainability/Permitting/Title_V/00019_20211215_PER.pdf>`_,
`EPA, titanium waste streams <https://archive.epa.gov/epawaste/nonhaz/industrial/special/web/pdf/id4-ti.pdf>`_,
`USGS, titanium industry in 2020 <https://pubs.usgs.gov/myb/vol1/2020/myb1-2020-titanium.pdf>`_.

The distribution and transmission pipe coating inventories use the same
conventional hydrogen supply for their protective nitrogen–hydrogen
atmosphere. The UVEK zinc and metallurgical-grade silicon links preserve
the alloy feed masses. The sodium phosphate inventory represents active
trisodium phosphate in ortho-liquor, so the conversion preserves the
cleaner's active mass and the separately modelled water. The
petrochemical AE7 plant provides the specified surfactant grade. It
represents the main source production route and omits outbound delivery
and the oil-derived fraction. The high-pressure gas link converts
standard cubic metres to megajoules of supplied gas using the native
net calorific value. Furnace combustion remains in the foreground.
For both coatings, the published inventories assign wastewater to average
treatment and the dry metal and oxide residue to underground disposal.
The native Swiss class 3 service preserves the water volume and the native
German repository treats the dry residue by mass. Their own sewer,
sludge and repository models apply. Collection freight excluded by the
repository link accounts for less than five percent in each of the 16 EF
3.1 categories screened across the coating's background inputs. Its
contribution can be larger within the treatment service itself. The links
represent the published scenarios. Actual effluent composition, waste
classification and treatment routes remain unspecified.
`CLIC distribution-pipe coating <https://clic.psi.ch/datasets/aluminium-zinc-silicon-coating-production-hot-dip-on-distribution-pipe/versions/1.0.0/>`_,
`European Commission ferrous metals processing BREF, chapter 5 <https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2022-12/FMP%20BREF_Final%20Version.pdf>`_,
`ESU gas distribution inventory, chapter 5 <https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf>`_.

The hydrogen distribution and transmission pipe construction inventories
use European multi-storey concrete building volume as a proxy for
manufacturing infrastructure. The native UVEK inventory represents the
same building design and retains both construction and end of life. It
routes concrete and mineral wool to final disposal where the source also
includes sorting and recycling. The source building's waste stages
contribute less than five percent in each of the 16 EF 3.1 categories
screened against the direct background inputs of both pipe construction
inventories. UVEK uses its own material supplies and disposal models. The
conversion preserves the published building volumes and the separate
steel hall, pipe-making and coating exchanges.
`Published CLIC archive, records 2035 and 2038 <https://zenodo.org/records/24278693>`_.

Seven GENESIS airframe inventories and three European aluminium inventories
use that same delivered gas supply. The airframe inventories already record
direct fossil carbon dioxide. The original aluminium workbook records the
purchased fuel and other direct releases. These aluminium inventories do
not list direct fossil carbon dioxide. The conversion preserves each
foreground's original emissions accounting. Four older power inventories
remain open pending confirmation of their original gas volume basis.
`GENESIS airport and aircraft inventories <https://zenodo.org/records/8155003>`_,
`RAWCLIC aluminium workbook, PR4_Al_EUR <https://zenodo.org/records/15075067/files/Al_LCIs_BW_Final_v2.xlsx>`_.

The five GENESIS airport inventories use the same positive gas volume as
the assembled assessment. The component worksheets describe the end use
as heating and express it in megajoules. The assembled study records a
purchase of delivered gas by volume. The conversion keeps that fuel-only
boundary and uses the volume conditions of the declared ecoinvent 3.12
supplier. Direct fossil carbon dioxide is absent in the original airport
inventories.

The same airport variants use delivered Swiss crushed gravel as a
foundation material. The UVEK regional-storage inventory includes
freight. Their multi-storey construction link uses the European inventory
derived from the same historic building models. The conversion retains
the original building volumes and replacement schedules. The runway,
apron and taxiway demolition link uses the type B mineral waste landfill
service, including lorry transport. The conversion preserves the
reported waste mass and represents disposal as positive demand.
`GENESIS assembled assessment, airport use, construction and decommission worksheets <https://zenodo.org/records/8250228>`_,
`GENESIS component airport inventories, use worksheet row 302 <https://zenodo.org/records/8155003>`_,
`FOEN, mineral demolition materials <https://www.bafu.admin.ch/fr/materiaux-mineraux-de-deconstruction>`_.

The airport parking and helipad use factory-made concrete slabs. The
standard precast UVEK inventory includes formwork, casting, curing and
reinforcement. The poured runway, apron and taxiway concrete uses the
native B 60/50 ready mix. The ecoinvent release documentation places the
corresponding C 45/55 grade in its medium-strength category. The native
mix uses Swiss materials and ends at the plant. The separate pavement
steel and the volumes and replacement schedules of both concrete inputs
stay as published. The 2030 airport model's operating diesel uses the
European fuel supply by kilogram. Its separate construction machinery
fuel remains in the foreground.
`GENESIS assembled construction and use worksheets <https://zenodo.org/records/8250228>`_,
`Tschümperlin and Frischknecht, standard precast concrete, sections 3.2–3.5 <https://www.dflca.ch/inventories/Baumaterial/treeze_2016-Oekobilanz_Betonfertigteile_v1.0.pdf>`_,
`Ecoinvent 3.6 release report, table 22 <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Fundamentals/change_report_v3_6_20190912.pdf>`_.

All five airport inventories combine terminal and aircraft waste into one
European municipal-waste link. The assembled workbooks record the two
streams separately and send each to the same market. The archived
kilograms match the combined workbook amounts in all five cases. The
component worksheets describe a separate treatment scenario with
specific recycling shares. The assembled workbooks and the CLIC inventories
use a generic mixed-waste disposal market for the whole mass. The helper
represents that service with the EU-27's recorded 2022 shares of residual
municipal waste sent to incineration (53.4%) and landfill and other disposal
(46.6%). It treats each kilogram using native Swiss municipal incineration,
sanitary landfill and a 10 km municipal collection journey. UVEK supplies
its own waste composition, facility, emissions and energy recovery models.
The historical mix represents all five airport scenarios. It uses controlled
treatment as a proxy for the original market's wider set of routes. The
medium-confidence approval preserves the wet waste mass as a positive
disposal demand. The three conventional cases pass with their dependencies.
Both hybrid cases pass their own checks and still have open aircraft
dependencies.
`GENESIS component airport inventories, use worksheet rows 294–295 <https://zenodo.org/records/8155003>`_,
`GENESIS assembled assessment, airport use worksheets <https://zenodo.org/records/8250228>`_,
`Thonemann et al., airport foreground, section 2.3.7 <https://doi.org/10.1016/j.jclepro.2023.140314>`_,
`European Environment Agency, residual municipal waste definition <https://www.eea.europa.eu/en/analysis/maps-and-charts/trend-in-residual-municipal-waste>`_,
`Eurostat, EU-27 municipal waste treatment in 2022 <https://ec.europa.eu/eurostat/api/dissemination/statistics/1.0/data/env_wasmun?lang=EN&unit=THS_T&geo=EU27_2020&time=2022>`_,
`Doka, municipal waste collection, section 5 and table 5.1 <https://www.doka.ch/13_I_WasteTreatmentGeneral.pdf>`_,
`Doka, matching municipal waste treatment inventories <https://www.doka.ch/InventoryGuidanceWasteOutputDoka2023.pdf>`_.

The three aluminium inventories also specify Swiss certified renewable
electricity at medium voltage. UVEK supplies certified electricity at the
Swiss medium-voltage grid, including network and transformation. The two
backgrounds use different generation years, shares and import assumptions.
The conversion retains the original kilowatt-hours of certified electricity
and the separate ordinary grid demand.
`RAWCLIC aluminium workbook, PR4_Al_EUR, rows 17, 49 and 138 <https://zenodo.org/records/15075067/files/Al_LCIs_BW_Final_v2.xlsx>`_.

In the synthetic-diamond inventory, methane is a feedstock. The other
direct match uses the native high-pressure delivered gas supply for the
rest of the world. The conversion adjusts the standard volume at 15 °C
to normal volume at 0 °C and uses UVEK's net calorific value of 36 MJ per
normal cubic metre. This expresses the gas quantity in the native unit.
Gas sourcing, leakage and compression follow the native model.
`Pallas et al., supplementary inventory S6 <https://doi.org/10.1007/s11367-020-01791-z>`_,
`Native gas distribution inventory <https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf>`_.

The 538 reviewed photovoltaic inventories cite the 2020 IEA PVPS report
and specify the ecoinvent 3.7 Swiss residential class 2 treatment as a
panel-cleaning wastewater proxy. The intermediate migrations merge that
service into generic Swiss wastewater treatment. The scoped direct
match restores the specified residential service in UVEK. Other uses of
the generic successor require their own review. A second direct match
for the solar-grade silicon models supplies Swiss run-of-river
electricity at the generator. The native mix uses its own plant,
water-use and infrastructure assumptions.
`IEA PVPS photovoltaic inventories <https://iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`Swiss hydropower inventories <https://esu-services.ch/fileadmin/download/publicLCI/flury-2012-hydroelectric-power-generation.pdf>`_.

The roadside-barrier inventory specifies concrete for de-icing salt
exposure, which migrates to Swiss 37 MPa concrete in ecoinvent 3.12.
UVEK's Swiss ready-mix for the same exposure supplies a comparable
structural grade. The scoped match retains the concrete volume and
separately listed steel. The native plant-gate model uses Portland
cement. The ecoinvent market includes more binder recipes and delivery.
`Roadside-barrier material inventory, Table 2 <https://doi.org/10.3390/su10041148>`_.

The lorry-assembly inventory uses the native model for Swiss municipal
treatment of lorry-factory effluent. The native model adds sewer
infrastructure to the plant treatment. The foreground has no separate
collection service. The perovskite air-compressor inventory retains its
12 bar gauge background proxy for the original 14 bar service. The
native small installation supplies air at the network and uses its own
compressor efficiency and leakage assumptions.
`Lorry-assembly model <https://doi.org/10.1021/acs.est.0c07773>`_,
`Perovskite manufacturing inventory, unit X06 <https://doi.org/10.1039/D2SE00096B>`_,
`Compressed-air supply models <https://esu-services.ch/fileadmin/download/Frischknecht-2008_engineering_080314.pdf>`_.

The general, acidic and caustic perovskite exhaust inventories use the
native European 600 cubic metre per hour filter. It preserves the filter
count, polyester fleece and coated steel construction. Used filters are still
treated separately. The native plant includes inbound material freight
and ends at the factory gate. The former global market also includes
delivery to the user.

Twenty battery-chemical and electrical-equipment inventories reuse the
native ultrapure-water plant for their generic process water. The
six aircraft records use it in alumina-substrate production. UVEK supplies
the water by kilogram with its own electrodeionisation model and lower
electricity demand than the source market. The conversion preserves the
recorded water mass and separate reagents and utilities. Wafer cleaning
and inventories with a separate water system require their own review.
`Published CLIC archive, ultrapure process-water purchases <https://zenodo.org/records/24278693>`_.

The acidic and caustic scrubbers also use the native ultrapure water plant.
The original study uses deionised water in exhaust treatment. The UVEK
model uses a simpler representation of pretreatment and electricity than
the European ecoinvent supplier. The scrubber inventories specify neither
a minimum resistivity nor a particular production system. The conversion
keeps their water mass and separate acid, alkali and ventilation inputs.
These approvals cover the three named exhaust inventories. Other uses of
the same background suppliers still require evidence.
`Perovskite manufacturing inventory, units X07–X10 and section 3.1 <https://doi.org/10.1039/D2SE00096B>`_,
`CLIC general exhaust <https://clic.psi.ch/datasets/process-exhaust-ventilators-general-for-perovskite-production/versions/1.0.0/>`_,
`CLIC acidic exhaust <https://clic.psi.ch/datasets/process-exhaust-ventilators-acidic-for-perovskite-production/versions/1.0.0/>`_,
`CLIC caustic exhaust <https://clic.psi.ch/datasets/process-exhaust-ventilators-caustic-for-perovskite-production/versions/1.0.0/>`_,
`Sutter, highly pure chemicals inventory, section 34 <https://www.scribd.com/document/1070780302/2007-LCI-Highly-Pure-Chemicals-Sutter>`_.

The X01 perovskite exhaust-abatement inventory uses three existing UVEK
suppliers. The German low-pressure gas supply converts the archived
0.232 cubic metres to 8.352 net megajoules using the supplier reference
of 36 megajoules per cubic metre. UVEK uses its own German supply mix
and Swiss-based network assumptions. European potassium hydroxide
supplies the recorded active reagent mass. The native electrodeionisation
plant supplies the separate purchased water by kilogram, alongside the
existing on-site water production link. The exhaust service keeps its
negative cubic-metre reference and separately recorded inputs and releases.
`Roffeis et al., section 2.2.1 <https://doi.org/10.1039/D2SE00096B>`_,
`Published CLIC exhaust-abatement inventory <https://clic.psi.ch/datasets/exhaust-abatement-for-perovskite/versions/1.0.0/>`_,
`ESU gas distribution inventory, chapter 6 <https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf>`_.

The German perovskite tray-cleaning inventory (354, X02) uses native
wet-process phosphoric acid by active mass, European lorry freight by
tonne-kilometre and Swiss photovoltaic wastewater treatment by cubic
metre. The treatment link converts the signed effluent volume to
positive service demand and includes municipal sewer collection. The
foreground keeps its separate water, freight and exhaust-treatment
inputs. The on-site wastewater treatment inventory (356, X04) uses
native calcium chloride, ferric chloride and powdered aluminium sulfate.
Both ferric chloride references count active FeCl3 by mass. UVEK uses
Swiss production and contains the water for the commercial solution.
The ferric chloride and aluminium sulfate links end at the plant gate,
while the source markets include final distribution.

The Chinese wafer-packaging inventory (336) maps both migrated
high-impact polystyrene market branches to the European HIPS plant
and preserves their total resin mass. The European supply is a proxy
for unspecified resin procurement in China and ends at the plant gate.
The separate wafer transport stays in its own stage.
`Published CLIC archive, records 336, 354 and 356 <https://zenodo.org/records/24278693>`_.

The Chinese wafer fabrication inventory (335) uses the same acrylic
binder, acetic acid, brass, detergent, glycol ether, wire-drawing service
and dry wafer-waste disposal as its native UVEK counterpart. The conversion
keeps the archived wafer area, steel stock and foreground emissions. It converts
each kilogram of the 54% acrylic dispersion to 0.54 kilograms of active
binder. Dry waste becomes positive demand for underground disposal. The
native deposit represents German treatment and excludes collection haul.

The fabrication inventory also uses native Chinese tap water, European
softened water, silicon carbide and triethylene glycol, and Swiss
glass-wool mat. The tap-water mix includes sources besides groundwater.
The softening plant uses its own regeneration and wastewater assumptions.
The glass-wool plant uses recycled glass to produce the same general-purpose
mat. The native plant-gate chemical and material supplies can omit final
market distribution. The wafer transport inventory (337) keeps the
recorded road, rail and container-ship legs. It uses European lorry and rail
services for the unspecified fleets and preserves each mode's
tonne-kilometres.
`Published CLIC archive, records 335 and 337 <https://zenodo.org/records/24278693>`_,
`Roffeis et al., Figure 4 and sections 2.2.1 and 3.2 <https://doi.org/10.1039/D2SE00096B>`_.

The wafer-cleaning inventory (338) uses existing UVEK ethylene-derived
ethanol, finished LDPE film and expanded polystyrene slabs. The film and
foam keep their original material demands. The separately recorded foam
waste goes to native Swiss municipal incineration on the same
as-discarded mass basis. UVEK uses its own moisture and residue treatment
assumptions. The acid remains open. The publication labels a commercial
solution, and the archived supplier refers to active chemical. Following
the CLIC foreground links gives a module dose well below either mass
basis implied by the publication. The original dose and its normalization
need confirmation.
`Published CLIC archive, record 338 <https://zenodo.org/records/24278693>`_,
`Roffeis et al., Table 2 <https://www.helmholtz-berlin.de/pubbin/oai_publication?ID=108040&VT=1>`_.

The module installation inventory (351) uses a native corrugated box
and a European flat pallet. The conversion keeps the archived box mass
and pallet fraction. The native packaging inputs end at the factory
gate. The module assembly remains a separate dependency.
`Published CLIC archive, record 351 <https://zenodo.org/records/24278693>`_.

The German thin-film deposition inventory (339) uses native European
lorry freight, Swiss packed hydrated lime, German silicon tetrachloride
and European liquid fluorine. The direct material links preserve the
archived kilograms. The native plants omit final market delivery and
use their own production and allocation assumptions. Swiss wafer-effluent
treatment preserves the recorded cubic metres and includes a sewer grid.
The foreground records no separate sewer input and keeps its exhaust
services. The hydrogen and diborane links remain open. The archive uses
one supplier for liquid and gaseous hydrogen, and the published
diborane carrier-gas volume leaves the active quantity uncertain.

The three indium tin oxide sputtering stages (340, 341 and 346) use
the European nanoscale powder for sputtering targets. The zinc oxide
stage (345) uses the native generic powder. These links preserve the
recorded material masses and the separate foreground deposition
operations. They use native plant-gate production and omit final
distribution. The underlying target grade and utilization assumptions
remain qualified.
`Published CLIC archive, records 339–346 <https://zenodo.org/records/24278693>`_,
`Roffeis et al., Figure 4 and Table 2 <https://www.helmholtz-berlin.de/pubbin/oai_publication?ID=108040&VT=1>`_.

The perovskite contact formation inventory (347) uses the native
generic organic auxiliary and the filled epoxy adhesive for metals.
Module assembly (350) uses native finished LDPE film, EVA resin,
glazing polysulfide sealant and the European low-iron solar glass
stock. The polysulfide remains the material proxy for the original
joint tape. The solar glass stock includes imports and uses flat-glass
production as its proxy. The native polymer and chemical suppliers
end at the plant gate. The review keeps the archived material masses
and leaves the polyurethane joint tape and the separate electronics
scrap and copper-intermediate links open.
`Published CLIC archive, records 347 and 350 <https://zenodo.org/records/24278693>`_.

The European-energy SHIFT6m logic chip (4108) restores the naphtha
fraction named in its source annotation. UVEK's native fraction 8
comes from molecular-sieve separation and carries its own European
refinery and utility inventories. The conversion keeps the archived
mass and restores the named intermediate. The chip and its transport
inventory (4164) pass with their dependencies.
`Published CLIC archive, records 4108 and 4164 <https://zenodo.org/records/24278693>`_,
`SHIFT6m inventory source <https://doi.org/10.17632/w3gyzc4x5s.1>`_.

The three EPR decommissioning inventories already model road freight
for discarded concrete and name the predecessor of the native concrete
landfill inventory. The scoped link uses that landfill directly and
preserves the separately specified freight. Signed waste quantities
become positive treatment demand on the same as-received mass basis.
The native inventory restores the 5% moisture assumption recorded in the
foreground's original supplier label. The ecoinvent substitute assumes
wetter waste. Landfill operation and emissions reflect the native model.
`CLIC EPR decommissioning inventory <https://clic.psi.ch/datasets/epr-decommissioning/>`_.

The Chilean lithium hydroxide model receives packed, milled quicklime.
The helper uses that native grade and the published 20-mile truck delivery
to the adjacent carbonate plant at Salar del Carmen. Schenker's original
Atacama workbook specifies the same quicklime for the magnesium removal
stage. It records the preparation water and electricity separately. That
stage reuses the helper on the original kilogram basis. The lime kiln
and truck inventories use Swiss and European data. The updated audit
verified the magnesium removal stage, both carbonate precipitation stages,
carbonate washing and the complete Atacama lithium carbonate inventory
with all identified dependencies.
`Schenker et al., Atacama workbook, rows 87–100 <https://zenodo.org/records/8228815>`_,
`Argonne lithium carbonate inventory, Table 7 <https://publications.anl.gov/anlpubs/2014/11/109509.pdf>`_,
`Salar del Carmen plant locations <https://www.sec.gov/Archives/edgar/data/909037/000110465923049091/tm2311827d1_ex96-1.htm>`_.

The battery fire-suppression inventory buys liquid carbon dioxide and
models the steel separately. A helper adds a published 200 km road scenario
to the native liquid product. Heavy freight represents tanker delivery.
The original market has other transport modes and recovery assumptions.
`Battery inventory <https://doi.org/10.1021/acssuschemeng.3c00141>`_,
`Liquid CO2 transport scenario, Figure 5 <https://doi.org/10.3389/fenrg.2021.639943>`_.

The two SHIFT6m camera semiconductor proxies use semiconductor-grade
cadmium. The native refinery supplies that grade. The helper uses the
European Product Environmental Footprint international road and container
scenario to represent delivery to an unspecified factory. The destination
and actual route are unreported. The separate CLIC freight for the finished
rear-camera semiconductor remains in the chain.
`SHIFT6m foreground inventories <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_,
`Product Environmental Footprint transport guidance, section 4.4.3.4 <https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng>`_.

The original SHIFT6m inventories identify Shenzhen as the manufacturing
location for both plastic frames and the USB cable. The UVEK tap-water
link retains the kilogram delivered to the factory and uses Chinese
electricity, abstraction and release flows with a European treatment and
network proxy. Both frames use unalloyed basic-oxygen-furnace steel. The
native link represents European plant-gate material in place of a global
market with distribution. Finished-component freight stays in the separate
transport inventories.
`SHIFT6m original process archive <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_,
`Shenzhen municipal water statistics <https://swj.sz.gov.cn/sjfb/swjcsj/content/post_12568133.html>`_,
`FOEN steel and iron inventories <https://www.bafu.admin.ch/dam/en/sd-web/jJ0hrb9-EBjK/life-cycle-inventories-of-steel-and-iron-processes.pdf>`_.

The global film-extrusion market now links directly to the native
extrusion service. All three regional suppliers already link to that same
service, and the market adds no freight or emissions. The conversion keeps
the processed-mass basis and finished yield without a helper. The frame
inventories use this service as recorded in their original models.
`ecoinvent film-extrusion market <https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/3550/documentation>`_,
`ecoinvent film-extrusion service <https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/5196/documentation>`_.

The two frames, USB cable, charger and headset also specify purchased
liquid carbon dioxide. They reuse the previously reviewed native
liquefaction and delivery helper. The 200 km road leg represents a longer
regional supply trip. A Guangdong producer documents tanker deliveries to
Shenzhen within its regional sales radius. The actual supplier and
distance are unspecified. The two frames, USB cable and both transport
inventories pass. The original charger and headset inventories also
buy ordinary piped water and give no factory location. The conversion
uses the native Chinese tap-water supply as a regional proxy for those two
water demands. China was the main manufacturing origin in the EU charger
surveillance sample and the largest source of EU headset and earphone
imports by value in 2022. The conversion preserves the original water
quantities and generic foreground locations. The native dataset uses
Chinese electricity and water withdrawals and European treatment and
distribution assumptions.
`Schomberg et al., SHIFT6m inventory <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_,
`EU charger market surveillance, country of origin <https://webgate.ec.europa.eu/circabc-ewpp/d/d/workspace/SpacesStore/919329f7-8976-4740-818e-0b39b1f6b6b9/download>`_,
`UN Comtrade, EU headset and earphone imports in 2022 <https://wits.worldbank.org/trade/comtrade/en/country/EUN/year/2022/tradeflow/Imports/partner/ALL/product/851830>`_,
`Guangdong liquid carbon dioxide deliveries, pp. 79–80 <https://pdf.dfcfw.com/pdf/H2_AN202511261788688936_1.pdf?1764171137000.pdf=>`_.

The deionised-water market for Europe outside Switzerland passes through
production by ion exchange. The native Swiss plant supplies the same water
grade by kilogram and uses European tap water. Its electricity demand,
regeneration chemicals and treatment assumptions differ. Both links cover
the production gate.
`European deionised-water inventory description <https://data.probas.umweltbundesamt.de/datasetdetail/process.xhtml?lang=de&uuid=b7ff4dbf-b686-5cc2-bd64-450576051cd9&version=02.00.000>`_.

The same Swiss plant supplies deionised process water for six lithium-sulfur
battery inventories and the European silica-gel inventory. The archived
rest-of-world market passes through ion-exchange water without a delivery
leg. The approval preserves the recorded kilograms and the separate
wastewater exchanges. The regional electricity supply, regeneration and
water balance follow UVEK's model.

The native plant also covers deionised process water in 16 RAWCLIC mineral
inventories. The original worksheets record positive kilograms of deionised
water with no extra purity requirement or water delivery. The Swiss model
includes transport of its regeneration chemicals and ends at the plant
gate. The mapping preserves water demand and separate foreground wastewater
and processing. Water supply and electricity follow the UVEK assumptions.
`RAWCLIC rare earth, titanium, tungsten and vanadium workbooks <https://zenodo.org/records/15075067>`_.

The silica-gel inventory uses the native European natural-gas heat mix
for the dryer's useful heat. The archive preserves the reported range.
The study specifies municipal treatment for the wastewater from washing
the gel. The native Swiss class 2 inventory represents that modelled
service, with its own sewer, treatment and sludge model. The conversion
keeps the wastewater volume and expresses it as a positive treatment
demand. The native proxy has no site-specific sulfate or salinity model.

The silica-gel inventory records both reagent solutions under dry-mass
supplier labels. The JRC table gives water glass with 27% silicon dioxide
and sulfuric acid with a 96% assay. For water glass, use the native
European furnace liquor as a representative grade. Its silica-to-sodium
oxide mass ratio is 3.3 and its inventory is expressed per kilogram of
dry silicate. Match the recorded silica content, which gives 1.37 kg of
dry silicate per kilogram of gel. This is within the published 1.33 to
1.58 kg range. Sodium oxide and carrier water follow the native grade.
The sulfuric-acid purchase uses the native European plant at 0.96 kg of
active acid per kilogram of recorded solution. The conversion report
records this foreground-specific factor and its evidence. The archived
source quantities stay intact.
`Wickerts et al., supporting information, Tables S6, S8, S15, S16, S21, S38 and S39 <https://doi.org/10.1021/acssuschemeng.3c00141.s001>`_,
`Deutz and Bardow, supplementary silica-gel inventory <https://doi.org/10.26434/chemrxiv.12833747.v1>`_,
`Roes et al., silica-gel inventory <https://dspace.library.uu.nl/bitstream/1874/191648/2/roes.pdf>`_,
`JRC inorganic chemicals reference, tables 5.10 and 5.11 <https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2019-11/lvic-s_bref_0907.pdf>`_,
`Fawer et al., 37% furnace liquor and its silica-to-sodium-oxide ratio <https://doc.rero.ch/record/321980/files/11367_2008_Article_BF02979498.pdf>`_,
`Later sodium silicate balance, supporting information section S1 <https://www.rsc.org/suppdata/d2/gc/d2gc01433e/d2gc01433e1.pdf>`_,
`Published CLIC silica-gel inventory <https://clic.psi.ch/datasets/silica-gel-production-for-sorbent-based-direct-air-capture-system/versions/1.0.0/>`_.

Six links in the polyethyleneimine inventory use existing UVEK
supplies. The published monoethanolamine and sulfuric-acid amounts
agree with the reaction's one-to-one molar basis, supporting their use
as active mass. Both links include the existing European delivery models.
The fresh solvents use native European ethanol from rye and diethyl ether
from ethylene hydration. These are plant-gate proxies. The ether model
uses its own allocation and excludes the source market's other production
route and finished-solvent freight. The native Swiss deionised water and
European gas-fired heat also supply the recorded process demands. The
conversion preserves the fresh solvent quantities after recovery,
the published input ranges and the separate solvent disposal. The first
caustic soda dose matches two moles of active sodium hydroxide per mole
of monoethanolamine. The polymerisation stage describes stoichiometric
acid neutralisation. The follow-on Qiu workbook cites the same polymer
recipe and explicitly records both chemicals on an active-mass basis.
Its acid quantity is close to the archived active dose after adjusting
for the share of polyethyleneimine in the composite. It reports caustic
soda as one total for both stages. The archived polymerisation doses
are close to a one-to-one molar ratio when read as active chemicals.
Together these checks support retaining the archived acid dose and both
caustic soda doses. The conversion uses the native European hydrochloric
acid plant and the existing delivered European caustic soda supply after
the version migration splits that market. The acid plant excludes
finished-product freight.
`Deutz and Bardow, supplementary polymer and silica-gel inventories <https://doi.org/10.26434/chemrxiv.12833747.v1>`_,
`Qiu et al., amine-sorbent workbook, rows 14 and 21–25 <https://github.com/yangqiu91/DACCS_LCA_study/blob/DAC_LCA_v1/Data_source/LCI_data/3_LCI_amine_based_sorbent.xlsx>`_,
`Published CLIC polyethyleneimine inventory <https://clic.psi.ch/datasets/polyethyleneimine-pei-production-for-sorbent-based-direct-air-capture-system/versions/1.0.0/>`_.

Six direct matches cover seven specific CLIC activities. The photovoltaic
electric installation keeps its 60 km Euro IV freight scenario and uses
the native European 26 tonne regional lorry. The Swiss photovoltaic facade
keeps its light-vehicle delivery to the construction site and uses the
native 3.5 tonne diesel fleet with Swiss weights. The native freight
datasets use their own loading and duty profiles.
`IEA PVPS photovoltaic inventories <https://iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_.

The reviewed PV laminates, panels, mounting systems and inverters use
mixed-fibre single-wall corrugated board as packaging. The native packaging
inventory converts that board into boxes at the plant. The ecoinvent
successor has a broader box mix and adds finished-box distribution. The
approval covers 29 inventories that specify the grade and keeps their
separate freight. The mounting inventories also return to the specified
Swiss cardboard incinerator and PE/PP disposal service. The native 3.5
tonne fleet supplies their light-vehicle journeys. Six mounting inventories
pass, including the Stade de Suisse case and the integrated slanted roof.
The integrated roof specifies generic flexible foam by mass. The route
restores the native plant-gate foam with its TDI and polyol formulation
after the ecoinvent migration splits the input by chemistry and density.

All four European PV inverter sizes from the IEA report pass. The review
restores the specified folding boxboard, regional tin stock, large
electrolytic capacitor and surface-mounted transistor. It uses the
European polycarbonate producer for the country links created during
ecoinvent version migration. The plastic and cardboard packaging still
go to Swiss municipal incineration. The specified class 3 wastewater
plant includes a sewer network in UVEK, and these inverters have no
separate sewer input. The direct links preserve the documented materials,
waste masses, water volumes and separately modelled freight.
`IEA PVPS mounting and inverter inventories, 2020, Tables 35 and 39 <https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`IEA PVPS original mounting table, including open ground and Stade de Suisse <https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Energy/IEA-PVPS_Task_12_LCI_LCA.pdf>`_,
`FOEN electronic-component inventories, section 8.4 <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_.

The reviewed photovoltaic panels and laminates return to the study's
regional low-iron solar glass proxy and, where specified, its regional tin
supply. UVEK uses an uncoated glass inventory with its own import and
delivery assumptions. The original generic diode inventory is restored
where the archive had linked an LED. The tandem study identifies this
part as a bypass diode. The native generic diode uses an average component
mix. Where specified, Swiss municipal incineration of the PVF backsheet
also returns to the named native supplier, with different ash handling
from the newer ecoinvent variant. All 16 crystalline silicon panel and
laminate inventories in this scope pass their own link checks. Their
silicon, wafer and cell suppliers still have open dependencies.

The PVF dispersion and film inventories pass with their dependencies.
The native acetic acid inventory specifies a 98% commercial grade and
counts active acid mass. The link preserves the combined demand when
ecoinvent version migration splits it between low- and high-pressure
production. For film pigmentation, the original inventory specifies a
European titanium dioxide mix at the plant and lists freight separately.
The scoped native link restores that mix and keeps the freight and pigment
mass. Other uses of the later titanium dioxide market still require review.
`IEA PVPS photovoltaic inventories, Tables 19–28 <https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`Jungbluth et al., photovoltaic fluoropolymers, Table 15.2 <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2012-LCI-Photovoltaics.pdf#page=183>`_,
`Swiss chemicals inventory, sections 2.4.1.1 and 2.4.1.2 <https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals>`_.

All four metallurgical-silicon inventories from the 2020 study pass. They
keep their regional electricity inputs and the original material charges.
Hard-coal coke and refinery-gate petroleum coke remain separate unburned
reductants. The native graphite inventory supplies the study's milled-graphite
proxy for the electrodes and omits an explicit graphite resource withdrawal.
The native European wood-chip mix includes forest and sawmill chips and
keeps the dry-mass basis. The four corresponding CLIC inventories
from the 2026 study use these same UVEK suppliers.
`IEA PVPS 2020 metallurgical silicon, Table 6 <https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`IEA PVPS 2026 inventories <https://doi.org/10.69766/WJTE1771>`_,
`CLIC native metallurgical-silicon example <https://clic.psi.ch/datasets/silicon-production-metallurgical-grade-photovoltaic-supply-chain/>`_.

The original photovoltaic manufacturing models specify plant-gate caustic
soda, with transport modelled separately. The three regional ecoinvent
successors use the same native European plant mix for those foregrounds.
Their combined active sodium hydroxide mass is preserved. Other approved
foregrounds can still use the delivered membrane-cell recipe. The original
polysilicon and silane foregrounds use the native plant-gate hydrogen proxy.
This mix retains historic production routes and has no separate
liquefaction step. The European polysilicon inventory restores electricity
from the named 1 MW lean-burn cogenerator and keeps its separate heat and
grid electricity inputs. The multicrystalline casting inventories restore
plant-gate helium.

Casting, Czochralski and wafer inventories use the native Swiss class 2
municipal sewage model, including the municipal sewer grid. The disposal
link keeps the stated cubic metres and changes negative waste quantities
into positive treatment demands. Panel-cleaning models continue to use the
residential class 2 service. The Czochralski, crystalline-cell and CIS
laminate inventories restore the original residual-material landfill for
solid inorganic wafer-production waste.
`IEA PVPS 2020, Tables 7, 9, 10, 12, 13, 16, 17, 26 and 27 <https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`Published CLIC silane counterpart <https://clic.psi.ch/datasets/silane-production/>`_,
`Swiss wastewater treatment inventory <https://www.doka.ch/13_IV_WastewaterTreatment.pdf>`_.

The 3.8-to-3.9 migration converts active acrylic binder to kilograms of
dispersion using the published 54 percent binder content. The UVEK 2025
link converts back to active binder at the European plant gate for the
eight original wafer-making inventories. Dry runs preserve the original
binder mass and verify all eight wafer inventories and six regional wafer
storage inventories with their dependencies.
`IEA PVPS 2020, Tables 12–13 <https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`ecoinvent 3.9 changes, section 5.6.2 <https://support.ecoinvent.org/hubfs/Change-Report-v3.9.pdf>`_,
`Wet binder reference product <https://ecoquery.ecoinvent.org/3.10/EN15804/dataset/6866>`_,
`Original active binder basis <https://belglas.com/wp-content/uploads/2019/01/07_buildingproducts.pdf>`_.

The original crystalline-cell models now use native phosphoryl chloride,
virgin R134a and Swiss class 3 treatment of photovoltaic cell effluent.
The plant-production links keep the original reagent masses and use the
native manufacturing estimates. The treatment link converts negative
wastewater volumes to positive treatment demand and includes the
municipal sewer network.
`IEA PVPS 2020, Tables 16–17 <https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`Swiss wastewater treatment inventory <https://www.doka.ch/13_IV_WastewaterTreatment.pdf>`_.

The three original metallization paste models restore the named native
proxy for unspecified organic carrier chemicals. The two silver pastes
use European regional silver supply, with its mix of primary and
secondary production and its own freight assumptions. The cell factory
uses European fired clay brick and Swiss reinforcement steel sorting.
The sorting supplier includes transport to the sorting plant and keeps
the waste mass as positive treatment demand. The factory inventory retains
its separate construction freight and its brick and concrete disposal
services. The published 2026 counterparts confirm these supplier choices.
The three paste inventories and factory pass with their dependencies,
as do the four single-crystal cell inventories and their reviewed
downstream inventories.
`Jungbluth et al. 2012, Tables 7.6–7.7 <https://treeze.ch/fileadmin/user_upload/downloads/PublicLCI/jungbluth-2012-LCI-Photovoltaics.pdf>`_,
`Published CLIC silver paste model <https://clic.psi.ch/datasets/metallization-paste-production-back-side-photovoltaic-supply-chain/>`_,
`Published CLIC factory model <https://clic.psi.ch/datasets/photovoltaic-cell-factory-construction-photovoltaic-supply-chain/>`_.

The four multicrystalline cell inventories use native calcium chloride
from Swiss regional storage and the native global dihydrate-process
phosphoric acid mix at the plant. The acid link preserves the mass of
active acid. The foreground keeps its separate freight.

The 2020 study measures the ammonium sulphate dose in kilograms of nitrogen.
The archive carries the same numeric dose under a supplier whose reference
is kilograms of the whole compound. The published UVEK counterparts confirm
the original nitrogen reference. BrightPath keeps that dose and links it to
the native supplier measured in kilograms of nitrogen for those four exact
foreground identities. The dry-run report records the archived quantity
basis, the source catalog basis and the supporting evidence. All four
cell inventories pass with their dependencies. Their cell storage,
laminate, panel and downstream regional storage inventories also pass.
`IEA PVPS 2020, Tables 16–17 <https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`Swiss chemicals inventory, section 63.5 <https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals>`_,
`ecoinvent 3.7 fertiliser modelling changes <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/change-report_v3-7_20200918.pdf>`_,
`Published CLIC multicrystalline cell counterpart <https://clic.psi.ch/datasets/photovoltaic-cell-production-multicrystalline-silicon/>`_.

The four original cadmium telluride laminate inventories use the same
native generic organic and inorganic chemical proxies named in the
study. These are modelling choices for unspecified auxiliaries. The
native baskets and their constituent mass conventions differ from the
later ecoinvent baskets. The two Series 4 models use the native US
semiconductor-grade cadmium sulphide separately from cadmium telluride.
The two US models that specify a European boiler proxy keep their
megajoules of useful heat and use the native modulating boiler above
100 kW. They also use the original Swiss class 3 treatment of unpolluted
wastewater in positive cubic metres. All four laminate inventories pass
with their dependencies.
`IEA PVPS 2020, Table 26a <https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`Published CLIC US Series 6 inventory <https://clic.psi.ch/datasets/photovoltaic-laminate-cdte-first-solar-series-6-at-plant/versions/1.0.2/>`_.

The solid-state battery polymer uses native ethylene oxide for its stated
one-kilogram monomer proxy. The foil inventory uses native lithium from
lithium chloride electrolysis and keeps rolling and internal scrap return
in the foreground. The antimony oxide inventory specifies concentrate at
70% stibnite and uses the native Chinese mine gate at that grade. The two
syngas cases preserve their documented 36 MJ per recorded cubic metre and
use native low-pressure gas at the consumer. The carbon-capture case still
has other blockers. These approvals use the exact CLIC activity code and
identity. When the archived snapshot has no code, the audit uses the
activity code published alongside it.
`CLIC archive <https://zenodo.org/records/24278693>`_,
`Lithium-sulfur battery inventory <https://doi.org/10.1021/acssuschemeng.3c00141>`_,
`CLIC antimony oxide inventory <https://clic.psi.ch/datasets/diantimony-trioxide-production-stibnite-oxidation-and-revolatilisation/versions/1.0.0/>`_,
`Natural gas distribution inventories <https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf>`_.

Three silicon-carbide device inventories and one lead-acid battery use
native Chinese refined antimony for elemental metal. The switch package
declarations identify antimony in solder and the half-bridge declaration
identifies it in the substrate metallisation. The CLIC battery uses the
same material and approximately the same mass as the native UVEK battery.
Eight ecoinvent 3.12 inventories use native European primary aluminium at
the plant. The two switches and a steel interconnect use native liquid
white phosphorus for their existing phosphorus precursor proxy. These
scoped links preserve the recorded material masses. The native suppliers
end at the refinery or plant, and finished-product delivery contributed
at most 10% in each screened EF 3.1 category. The GPU that declares
antimony trioxide and the older ingot purchases that split across
regional markets require separate mapping review.
`Infineon 650 V switch declaration <https://www.infineon.com/assets/row/public/documents/24/71/infineon-ma005400151-materialcontentsheet-en.pdf>`_,
`Infineon 1200 V switch declaration <https://www.infineon.com/assets/row/public/documents/60/71/infineon-ma001641882-materialcontentsheet-en.pdf>`_,
`Infineon half-bridge module declaration <https://www.infineon.com/assets/row/public/documents/60/75/infineon-ff1000uxtr23t2m1-materialcontentdatasheet-en.pdf>`_.

The sulfidic copper-tailings treatment passes through the ecoinvent 3.8
route with three linked supplies. The direct UVEK European gas-heat mix
supplies useful heat from cogeneration and dedicated heat plants. The
ecoinvent market supplies the same service at the heat-source gate. Country
coverage, generation shares and allocation differ. This replaces the
legacy heat recipe for the regional market. The audit checked the direct
heat link in all 18 CLIC inventories that use it.
`Tailings treatment study <https://doi.org/10.1016/j.resconrec.2022.106567>`_,
`UVEK natural gas and heat inventories <https://www.bafu.admin.ch/dam/de/sd-web/bioW32eljH3u/report_lci_electricity_from_natural_gas.pdf>`_.

Two reusable delivery helpers supply the tailings reagents. The nitrogen
helper adds native heavy road freight to liquid nitrogen from cryogenic air
separation. Its distance comes from a measured Polish bulk liquid oxygen
delivery. Both liquids travel in cryogenic tankers. The exact destination,
rail share and tanker inventory are unreported. The ammonium carbonate
helper uses the native anhydrous flakes and adds the European Product
Environmental Footprint road, rail and barge scenario. Both helpers preserve
the original quantity basis. Removing any of the three supplier approvals
blocks the tailings inventory.
`Polish bulk gas delivery study <https://doi.org/10.1016/j.scitotenv.2021.147401>`_,
`Industrial gas delivery evidence <https://public-inspection.federalregister.gov/2018-24206.pdf>`_,
`European supplier-to-factory freight scenario <https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng>`_.

The hydrochloric acid helper supplies one kilogram of active acid in a
30% aqueous solution. It buys one native active kilogram and transports
the full solution mass using the European road, rail and barge scenario.
The native Mannheim and direct synthesis mix represents the industrial
acid market. Its treatment of by-production and the routing assumptions
differ. The audit traced this exact supplier to 55 CLIC inventories. It
verified both positive and negative quantities across the original releases.
`UVEK steel inventory documentation <https://www.bafu.admin.ch/dam/en/sd-web/jJ0hrb9-EBjK/life-cycle-inventories-of-steel-and-iron-processes.pdf>`_,
`European bulk hydrochloric acid specification and delivery modes <https://solutions.covestro.com/fr/brands/hydrochloric-acid>`_.

The European phenolic resin and ethylene glycol markets use two focused
delivery helpers. Each combines a kilogram of native production with the
European supplier-to-factory road, rail and barge scenario. Phenolic resin
preserves the phenol-formaldehyde thermoset reference. The glycol helper
preserves the monoethylene glycol reference. Archived global glycol demands
that split into European and rest-of-world supplies still need a separate
decision for the rest-of-world part.
`European phenolic resin specification <https://epra.eu/en/phenolic-resin/background/>`_,
`European ethylene glycol production <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC109279/jrc109279_lvoc_bref2017%281%29.pdf>`_.

The lithium-sulfur battery foil, redox-flow battery end plate and
lithium–oxygen battery terminals use a generic sheet-rolling service and
model aluminium separately. The scoped link uses native hot and cold
aluminium rolling by kilogram. The European mill models energy, scrap and
replacement metal differently. The terminal retains its separate copper
rolling and component freight. The oxygen-tank inventory keeps its AlMg3
alloy grade and separate assembly electricity. The native European alloy
inventory supplies stock at the factory gate and omits market delivery.
`Wickerts et al., lithium-sulfur battery inventory <https://doi.org/10.1021/acssuschemeng.3c00141>`_,
`CLIC redox-flow battery end-plate inventory <https://clic.psi.ch/datasets/end-plate-production-for-rfb/>`_,
`Wang et al., lithium–oxygen battery inventory <https://doi.org/10.1016/j.jclepro.2020.121339>`_.

The BAT4EVER baseline copper collector keeps its separate rail and road
freight. The workbook gives a generic rail transport requirement in
tonne-kilometres. UVEK's European diesel and electric mix represents
commercial rail. Its traction shares differ, and it omits the global
market's steam component. The monitoring-board resistor cohort uses a
separate scoped match to the native surface-mount resistor factory. It
keeps the published cohort mass and the source's use of a representative
component. The native boundary ends at the factory gate.
`BAT4EVER workbook, sheet 3.Anode materials <https://zenodo.org/records/12724732>`_,
`UVEK rail freight inventory, table 4.10 <https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Mobility/544-LCI-Rail-Transport-Services-v2.0.pdf>`_,
`FOEN ICT inventories, section 8.4.16 <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_.

The reviewed CLIC battery and component inventories keep their separate
rail, heavy diesel lorry, light-commercial vehicle, inland barge and
air freight legs. They use the complete native UVEK services and retain
each recorded tonne-kilometre, including repeated rows. The air link uses
the European aircraft freight mix across haul lengths. The reviewed
records specify no route length or carrier. The UVEK fleets have their own
payloads, fuels, traction and infrastructure. In a supplier-only EF 3.1
comparison, each mode had categories that changed by more than a factor
of two. These included climate change for rail. The approval covers the
generic freight purchases in the reviewed records and retains their
separate sea freight and component supply links.
`Published CLIC archive, battery distribution records 1143–1338 and 3794–3798 <https://zenodo.org/records/24278693>`_.

The reviewed battery management, battery pack, equipment and display
inventories use the native populated lead-free surface-mount board for
their generic board purchases. The native assembly includes components,
soldering and production scrap. Its component mix and inbound supply
trail differ, and its boundary ends at the factory gate. The conversion
retains all recorded board quantities, including separate purchases of
through-hole or lead-containing boards.
`Published CLIC archive, generic lead-free board purchases <https://zenodo.org/records/24278693>`_.

The CLIC battery-management inventory based on Dai et al. retains its
tap water and ethylene glycol as separate inputs. The native U.S. water
network represents the reference study's U.S. production scenario. The
foreground keeps its global label. The water model supplies the recorded
kilograms with its own treatment, electricity and network losses. The
glycol purchase retains both branches of the ecoinvent release migration.
The European branch keeps its existing delivery model, while the other
branch uses the native European glycol at the factory gate. The latter
match also applies to the reviewed synthesis reagent and equipment inputs.
`Dai et al., section 3.2 and supplementary Figure S1 <https://doi.org/10.3390/batteries5020048>`_,
`Published CLIC archive, battery-management record 1208 <https://zenodo.org/records/24278693>`_.

The reviewed battery high-voltage systems purchase nylon 66 separately
from injection moulding and finished 20-pin ribbon cable. The native
European plant supplies the resin, and the native finished cable includes
the plugs and inbound freight. The conversion keeps each regional nylon
quantity and the complete cable mass. The plant-gate links omit final
delivery. In the two repeated lithium-ion high-voltage inventories,
that delivery contributed less than five percent in all 16 EF 3.1
categories for the selected purchases combined. Nylon delivery exceeded
five percent in some categories when screened separately. The same
finished cable supplies the reviewed charger, display and phone records.
`Published CLIC archive, high-voltage and finished cable purchases <https://zenodo.org/records/24278693>`_.

The two CLIC copies of the integrated battery interface use native
factory-gate clamp connectors, packaged logic chips, Swiss brass and
European ABS granulate. The original study names those materials and
components and records brass casting and injection moulding separately.
It specifies Swiss brass for the standoffs. The two CLIC brass rows keep
their own quantities and use that same native stock, with Swiss production
representing the rest-of-world branch. Final delivery for the five reviewed
purchases contributed less than five percent in all 16 EF 3.1 categories
when screened together at the recorded amounts. ABS delivery exceeded
five percent in several categories when screened separately. The source
study uses a through-hole board. The published CLIC versions specify a
populated surface-mount board, which the conversion preserves. Selected
CLIC power electronics and phone inventories use the same native connector
or logic-chip supply for their separate component purchases.
`Ellingsen et al., supporting information, Figure S9 and Table S35 <https://media.springernature.com/original/springer-static/esm/art%3A10.1111%2Fjiec.12072/MediaObjects/44498_2014_1801016_MOESM1_ESM.pdf>`_,
`Published CLIC archive, battery interface records 1213 and 1256 <https://zenodo.org/records/24278693>`_.

The BAT4EVER charger uses three scoped native supplier links. The UVEK
low-voltage three-conductor cable has the mass per metre assumed in the
workbook, so the published length represents the same cable mass. The
charger's mounted lead-free board uses the native global assembly, which
includes the board, components, soldering and manufacturing scrap. The
original workbook specifies generic polypropylene granulate. The CLIC link
uses the rest-of-world market for this material, and the native European
polypropylene plant supplies the same bulk resin per kilogram. Keep the
published material quantities and loss allowance. The native cable and resin
end at the factory gate, and the board uses its own component mix and inbound
logistics. These links clear the charger and its three charging scenarios.
The board link also covers the pantograph contact dome's control box.
`BAT4EVER workbook, sheet 9.Cell EU <https://zenodo.org/records/12724732>`_,
`FOEN ICT inventories, section 8.3.7 <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_,
`PlasticsEurope eco-profiles <https://plasticseurope.org/sustainability/circularity/life-cycle-thinking/eco-profiles-set/>`_.

The pantograph contact dome uses the native European hand-laid glass-fibre
polyester composite at the factory gate. It includes the fibre, resin and
production offcuts, and the conversion retains the published composite mass
per contact dome. The native plant models inbound freight. The original
global supplier also includes road and ocean delivery of the finished
composite. The foreground specifies no delivery route for this material.
`CLIC pantograph contact dome inventory <https://clic.psi.ch/datasets/pantograph-contact-dome-and-support-production-charging-station/versions/1.0.0/>`_,
`Sacchi and Bauer, table 70 <https://downloads.ctfassets.net/4y40wxcxzkmz/5p6HLqNvy0A1ri6P2wiEl3/f4d26e0191c19967ddf5420968203be7/vehiclelca_psi_2023.pdf>`_,
`Building products inventory, part XIII, table 6.3 <https://belglas.com/wp-content/uploads/2019/01/07_buildingproducts.pdf>`_.

Thirteen battery assembly and pack inventories also use the finished
hand-laid composite. Three all-solid-state variants specify it as their
insulation proxy. The native plant includes the same material and process
stages and preserves the composite mass. It ends at the factory gate,
with the source market's finished-material freight outside that boundary.
That freight represented at most 10% in each screened EF 3.1 category.
The approval covers composite purchases and retains the separate
forming, freight and end-of-life inputs.
`Published CLIC archive, battery assembly and pack inventories <https://zenodo.org/records/24278693>`_.

The bus-charger feeder cable keeps the pinned engineering workbook's
European HDPE granulate for insulation and jackets and copper drawing
as a separate service from conductor stock. The native resin supplies
the same polymer at the plant gate and omits finished-resin delivery.
The native drawing service uses its own electricity and freight and
accounts for replacement copper during processing. The separate control
cable uses the native complete 20-pin ribbon cable with plugs at the
plant. That link includes inbound freight and omits delivery of the
finished cable. The conversion preserves the material quantities and
drawing workload. The engineering reference specifies no resin grade,
drawing mill, strand count or control-cable delivery route.
`Premise engineering workbook, feeder cable, rows 5817–5831 <https://github.com/polca/premise/blob/850286212ca71e44ebbc0c90909640a5c5db62ae/premise/data/additional_inventories/lci-trucks.xlsx>`_,
`CLIC bus-charger feeder cable <https://clic.psi.ch/datasets/charging-feeder-cable-production-10-m/versions/1.0.0/>`_,
`FOEN ICT inventory, section 8.5.7 <https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_.

The Brazilian sugarcane straw supply uses the native European LDPE packaging
film at the factory gate. This preserves the published film mass, the
foreground's choice of LDPE as a proxy for HDPE, and the separately specified
road haulage of dry straw. The target's film extrusion includes inbound
freight for its materials. The global market also includes distribution of
the finished film, which the factory-gate link omits.
`CLIC sugarcane straw inventory <https://clic.psi.ch/datasets/farming-and-supply-of-sugarcane-straw/versions/1.0.0/>`_,
`IEA Bioenergy Task 39 biofuel assessment report <https://task39.sites.olt.ubc.ca/files/2019/04/Task-39-GHS-models-Final-Report-Phase-1.pdf>`_.

The existing Rest-of-World diesel lorry approval now runs with the documented
European fleet proxy. The exact 3.12 rule accepts the differences in fleet
composition, geography and delivery cycles and keeps the signed
tonne-kilometres. The collector's road leg and the forest-residue delivery
use this same approved supplier.
`UVEK road freight inventory, chapter 5 <https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Mobility/544-LCI-Road-NonRoad-Transport-Services-v2.0.pdf>`_.

The RAWCLIC concentrate route labelled Rest of World represents Canada,
Peru, Chile and the United States with a single zinc–lead tailings input. Both
disposal models cover surface impoundment of wet sulfidic tailings with
30% water, land occupation and groundwater leaching. The conversion
keeps the recorded wet mass and expresses disposal as positive demand.
The native model uses an older global mix of several sulfide ores,
including zinc and lead, and different hydrology and leaching
assumptions. The choice can materially affect lead and zinc toxicity
results. The approval applies only to the generic four-country
foreground, which supplies no mine-specific composition or leachate
data. Named Chinese mining cases still require a separate review.
The Guangdong lead workbook also gives the treatment exchange a
positive sign where the corresponding zinc workbook records a negative
waste quantity. Its intended sign remains open.
`RAWCLIC zinc workbook, Note and PR4_Zn_RoW <https://zenodo.org/records/15075067/files/Zn_LCIs_BW_Final_v2.xlsx>`_,
`Doka's generic tailings inventory, sections 2.1 and 5 <https://www.doka.ch/SulfidicTailingsDisposalDoka.pdf>`_,
`Turner et al., ore- and climate-specific impoundment models <https://www.doka.ch/SulfidicTailingsLCITurner2019.pdf>`_,
`RAWCLIC lead workbook, PR4_Pb_CN_Guangdong row 28 <https://zenodo.org/records/15075067/files/Pb_LCIs_BW_Final_v2.xlsx>`_.

The reviewed RAWCLIC calcined-coke inventory uses a generic refinery
petroleum coke as a material input. The scoped UVEK approval preserves the
unburned feedstock mass and the foreground calcination. It uses European
refinery production and allocation at the refinery gate. The original market
also includes coke distribution, and the foreground gives no delivery route.
The CLIC needle-coke inventory uses generic petroleum coke as a proxy for
the selected green coke in the study. Its calcination model still uses the
study's precursor composition. The native refinery inventory gives no
evidence of a grade suitable for this use, so the link remains open.
`RAWCLIC graphite workbook <https://zenodo.org/records/15075067/files/Graphite_LCIs_BW_Final_v1.xlsx>`_,
`UVEK refinery inventory, sections 2 and 3.10 <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2018-LCI%20for%20oil%20refinery%20processing%20and%20products.pdf>`_,
`CLIC archived needle-coke inventory <https://clic.psi.ch/datasets/needle-coke-production/versions/1.0.0/>`_,
`Surovtseva et al., graphite inventory and precursor specification <https://doi.org/10.1111/jiec.13234>`_.

Two RAWCLIC concentration inventories use crude iron ore at 46% Fe and
already include the energy and tailings from concentration. The native
mine-gate link preserves the ore grade and mass. It follows FOEN's model
of enrichment at the mine and uses native mine operation and dust estimates.
The original global market includes delivery. The two foregrounds identify no
specific incoming freight route. The approval covers the raw ore feed to
these two concentration inventories.
`RAWCLIC iron workbook <https://zenodo.org/records/15075067/files/Fe_LCIs_BW_Final_v1.xlsx>`_,
`FOEN steel and iron inventories, sections 3.1 and 5.1 <https://www.bafu.admin.ch/dam/en/sd-web/jJ0hrb9-EBjK/life-cycle-inventories-of-steel-and-iron-processes.pdf>`_.

The Chinese iron pellet inventory uses native Chinese hard coal and Swiss
fossil diesel supply. Both links preserve the fuel masses and keep the
plant's direct emissions in the foreground. The bentonite link uses the
German quarry model that underlies the original market. It represents
the mined binder by mass. The mine-gate link omits the market's outbound
freight and uses native assumptions for operations and land restoration.
`RAWCLIC iron workbook, PR4_CrudeSteel_CN, rows 10, 11 and 15 <https://zenodo.org/records/15075067/files/Fe_LCIs_BW_Final_v1.xlsx>`_,
`Zhangxuan pellet plant, process flow diagram <https://www.chinamet.cn/gt/cn/article/pdf/preview/10.13228/j.boyuan.issn0449-749x.20250121.pdf>`_,
`Kellenberger et al., bentonite quarry and processing inventories <https://belglas.com/wp-content/uploads/2019/01/07_buildingproducts.pdf>`_.

The Chinese steel production and refining inventory retains its three
separate crushed, washed limestone purchases through the native Swiss quarry.
Its high-pressure gas uses the native Chinese supply, with the reviewed
conversion from cubic metres to net energy. Figure A2 in the underlying
study identifies separate coal inputs for sintering, coke production, the
blast furnace, and hot and cold rolling. The first three RAWCLIC coal
masses match the original energy demands divided by Table A1's natural-gas
factor. The two rolling masses match the coal factor. The coke-production
row needs a coking-grade supplier, and the coal quantity basis needs review
for the first three rows. Both issues affect validation of this inventory
and its dependent advanced high-strength steel inventory.
`RAWCLIC steel workbook, PR2_SteelAHSS_CN, rows 29–46 <https://zenodo.org/records/15075067/files/Fe_LCIs_BW_Final_v1.xlsx>`_,
`RAWCLIC route supplement, ProductionRoutes_Details row 63 <https://ars.els-cdn.com/content/image/1-s2.0-S0921344925005865-mmc4.xlsx>`_,
`He et al., Table A1 and Figure A2 <https://ars.els-cdn.com/content/image/1-s2.0-S0921344919304033-mmc1.docx>`_,
`CLIC steel production and refining <https://clic.psi.ch/datasets/steel-production-and-refining-2/>`_.

Five Chinese graphite and borate inventories use hard coal for heat. The
approved UVEK supply includes Chinese production, imports, freight, handling
and losses. It preserves the coal demand and the combustion already modelled
by the foregrounds. Trade years, freight modes and loss assumptions differ.
FOEN describes the native supply mix as steam coal. The coking inventories
still need evidence for a suitable coking-coal supply.
`FOEN solid fossil fuel inventories, section 5.4 <https://www.bafu.admin.ch/dam/de/sd-web/XVkGRavfv4GQ/report_lci_solid_fossil_fuel.pdf>`_,
`Engels et al., natural graphite production <https://doi.org/10.1016/j.jclepro.2022.130474>`_,
`RAWCLIC boron workbook <https://zenodo.org/records/15075067/files/B_LCIs_BW_Final_v1.xlsx>`_.

The Chinese lime-soda Bayer alumina, Gansu nickel leach-electrowinning
and Sichuan bastnaesite separation inventories reuse the same native
steam-coal supply for their bulk fuel inputs. The migration keeps the
recorded coal mass and the foreground's direct emissions. The Gansu
grind-flotation route uses coal in two stages. The refining-stage
quantity still needs a separate check.
`RAWCLIC alumina, nickel and rare-earth workbooks <https://zenodo.org/records/15075067>`_,
`Yang et al., alumina extraction fuel inputs, figure 1 <https://doi.org/10.1016/S1003-6326(19)65086-7>`_,
`Bai et al., Gansu mining and beneficiation energy, table S1 <https://ars.els-cdn.com/content/image/1-s2.0-S0301479722005229-mmc1.docx>`_,
`Sichuan bastnaesite process survey, coal and natural gas comparison <https://doi.org/10.3390/su132313205>`_.

The Pangang coke inventory (5012) buys unburned coal by mass and records
the coking emissions separately. Its source workbook calls the input hard
coal. Pangang's plant assessment identifies a blend of purchased washed
coking coals with 9.5–10.5% ash and 24–26% volatile matter. The assessment's
material balances use dry coal. The workbook gives no moisture basis for
its coal input. UVEK's Chinese mine inventory includes
preparation and represents ungraded hard coal. Its delivered Chinese mix
models steam coal, with different supply regions and import routes. Pangang's
parent company identifies suppliers in southwest China, and Panjiang reports
a long-term sales relationship with Pangang. The Tengqing preparation plant
also identifies Pangang as a customer. Tengqing uses its own mine's coal
and some purchased coal, with dense-medium separation and fine flotation.
Its washed product has 16–18% volatile matter, below Pangang's specified
blend range. It is evidence for one potential blend component. The reported
share of low-density material in that product describes its composition.
A helper for the blend still needs a representative dry-product yield,
preparation inputs, and a mine supply that accounts for washing only once.
The Pangang coal link remains the only observed blocker for 5012. The
Shandong and integrated Chinese coke inventories use the same generic
market and have other open links.
`CLIC Pangang coke production <https://clic.psi.ch/datasets/coke-production-2/>`_,
`RAWCLIC vanadium workbook, PR3_V2O5_CN_PanSteel, rows 84–99 <https://zenodo.org/records/15075067/files/V_LCIs_BW_Final_v1.xlsx>`_,
`Pangang coke plant assessment, tables 3.1-11 and 3.2-13 to 3.2-14 <https://sthjt.sc.gov.cn/sthjt/c103939/2020/5/11/566e32368aad47439da04c09a71d5532/files/4c51cd9aee694384bc1fe9277cafa1fc.pdf>`_,
`Ansteel Group, 2024 bond prospectus, Pangang coal procurement <https://static.cninfo.com.cn/finalpage/2024-10-18/1221432225.PDF>`_,
`Guizhou Panjiang, 2026 interim report, coal production and customer relationships <https://static.cninfo.com.cn/finalpage/2026-08-22/1225490204.PDF>`_,
`Shi and Du, Tengqing coal-preparation plant and product quality <https://m.fx361.com/news/2016/0119/17756881.html>`_.

The Chinese graphite flotation and purification inventories that use a tap
water proxy retain it through the native Chinese supplier. The associated
RAWCLIC inventories account for direct withdrawals separately. Both
flotation variants use the native Swiss fossil diesel supply for their
unburned diesel input. The RAWCLIC mining inventory uses that supplier
for two separately recorded purchases and keeps its direct emissions and
freight. Its ammonium nitrate is recorded by product mass. The native
European supply is expressed as nitrogen mass, so the conversion applies
the public reference grade's nitrogen content and keeps the associated
upstream chemical supply. Refinery supply, nitrate production and
distribution follow the native inventories. The flotation and
purification wastewater links remain open pending compatible treatment
suppliers for the flotation effluent and the neutralized purification
stream. China's emissions inventory guidance distinguishes closed-loop
flotation water use from sites that discharge part of the water. The
published process volumes leave the receiving treatment unspecified.
`Engels et al., supplementary tables 4, 5 and 7 <https://ars.els-cdn.com/content/image/1-s2.0-S0959652622001172-mmc1.docx>`_,
`RAWCLIC graphite workbook, PR1_NaturalGraphite_CN <https://zenodo.org/records/15075067/files/Graphite_LCIs_BW_Final_v1.xlsx>`_,
`Chinese Ministry of Ecology and Environment, graphite beneficiation emissions factors <https://www.mee.gov.cn/xxgk2018/xxgk/xxgk01/202104/W020210430349811955644.pdf>`_,
`Yara industry handbook, ammonium nitrate reference grade <https://www.yara.com/siteassets/investors/057-reports-and-presentations/other/2022/yara-fertilizer-industry-handbook-2022-with-notes.pdf>`_.

Both graphite purification inventories preserve the active masses of
hydrochloric acid, hydrogen fluoride and nitric acid. The native plant-gate
suppliers use their own material and energy mixes. The European nitric
acid inventory represents weak acid made by ammonia oxidation and includes
nitrous oxide and nitrogen oxide emissions. Its ammonia sourcing and
emissions vintage differ from the Chinese supply. The separately recorded
acid freight stays in the foreground. The RAWCLIC version uses the native
Chinese high-pressure gas supply for drying and converts the archived
standard cubic metres to net megajoules at the catalogues' common
reference value. It also uses a European 40-tonne Euro V truck as a
proxy for the short sludge haul, preserving the recorded tonne-kilometres
and the separate disposal. Wastewater treatment remains the sole supplier
gap in the RAWCLIC version. The study describes the stream as neutralized
and records calcium sludge disposal separately. It gives neither the
receiving treatment nor the residual concentrations of fluoride, chloride
and nitrate needed to select a treatment model.
`Engels et al., supplementary table 7 <https://ars.els-cdn.com/content/image/1-s2.0-S0959652622001172-mmc1.docx>`_,
`RAWCLIC graphite workbook, PR1_NaturalGraphite_CN, rows 69–77 <https://zenodo.org/records/15075067/files/Graphite_LCIs_BW_Final_v1.xlsx>`_,
`Althaus et al., weak nitric acid production, sections 56.6 and 56.10 <https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals>`_,
`ESU natural gas supply, reference calorific value <https://esu-services.ch/fileadmin/download/bussa-2024-LCI%20of%20gas%20distribution.pdf>`_.

The same native hydrochloric acid supplier covers 31 additional RAWCLIC
inventories. The original workbooks show positive purchases of active
hydrochloric acid in 30% solution. The checked quantities include those
carried into combined processing inventories. The native European
factory-gate mix covers the same active mass and concentration and uses
its own direct-synthesis and Mannheim co-production shares. It ends before
finished-acid delivery. Preserve separately recorded freight, dilution
water and foreground chemistry. The native acid proxy showed lower climate
and acidification impacts in the comparison. The targeted audit checked
441 linked records and found one fewer supplier gap in 232 published
inventories, including 201 downstream of the approved set. Each still has
at least one open dependency. The rare earth chloride inventory's sole
remaining supplier gap is Chinese rail freight. The available Chinese
coal rail dataset has an uncertain tonne-kilometre basis, and rail
represents a material share of the published chloride results.
`Lai et al., original RAWCLIC inventories <https://zenodo.org/records/15075067>`_,
`ecoinvent Code of Practice, section 5.1.11, active chemical mass <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/code%20of%20practice_ecoinvent%20version%202.pdf>`_,
`CLIC rare earth chloride inventory <https://clic.psi.ch/datasets/rare-earth-chloride-production/versions/1.0.0/>`_.

The same European nitric acid supply covers the separately recorded
demands in the Chinese crude lead, two Gansu nickel and BAT4EVER nanotube
inventories. The nanotube inventory also uses native hydrochloric acid,
Chinese high-pressure natural gas and European chemical-plant steam heat.
The steam reference measures energy in kilograms. The conversion uses
2.75 megajoules of supplied heat per recorded kilogram and retains
the separate gas, electricity, freight and direct emissions.
`RAWCLIC lead workbook, PR2_Pb_CN_South row 15 <https://zenodo.org/records/15075067/files/Pb_LCIs_BW_Final_v2.xlsx>`_,
`RAWCLIC nickel workbook, PR6_Ni_CN_GFEM and PR7_Ni_CN_LEM <https://zenodo.org/records/15075067/files/Ni_LCIs_BW_Final_v2.xlsx>`_,
`BAT4EVER workbook, Cathode materials rows 53–57 <https://doi.org/10.5281/zenodo.12724732>`_,
`Steam reference energy basis <https://ecoquery.ecoinvent.org/3.9.1/cutoff/dataset/3394/impact_assessment>`_.

The two Liaoning boric-acid inventories share a helper for delivered sulfuric
acid. It uses one kilogram of active acid from the native European plant. The
Dandong environmental assessment documents purchased 92.5% acid arriving
by road. A Chinese fertilizer inventory supplies the 200 km delivery scenario.
UVEK heavy lorry freight represents a tanker carrying the full solution mass.
The actual CLIC suppliers and routes are unspecified. Production and allocation
follow the UVEK model. The helper leaves the foreground acid use unchanged.
`Dandong boric-acid plant assessment, table 3.2-6 <https://files.dandong.gov.cn/files/ueditor/DDHBJ/jsp/upload/file/20240723/1721700306561025842.pdf>`_,
`Chinese fertilizer transport inventory <https://www.sciengine.com/doi/pdf/DF17EAB126094F82B696216EA677F823>`_.

Another 27 Chinese RAWCLIC mineral inventories use this same delivery
scenario for documented sulfuric acid purchases. The original workbook
rows confirm positive kilograms of active acid. They identify no dedicated
acid freight, purchase concentration or specific supplier route. The
conversion retains their active-acid quantities and uses the existing
Liaoning scenario for industrial procurement. UVEK supplies the acid and
vehicle inventories. Four other foregrounds record an acid credit or
combine a purchase and credit, so the delivered-purchase approval excludes
those foregrounds.
`RAWCLIC source workbooks <https://zenodo.org/records/15075067>`_,
`Chinese fertilizer procurement scenario, table 2 <https://www.chinaagrisci.com/EN/abstract/abstract23805.shtml>`_.

Thirteen more sulfuric acid purchases use existing delivery models.
Six Chinese vanadium, cobalt and lithium inventories use the Liaoning
road-delivery scenario. Seven generic chemical and battery inventories,
including the European pouch-cell recycling process, use the European
road and rail scenario. Both keep the archived active acid mass. The
Chinese lead inventory with a purchase and a co-product credit still
needs a separate review of the acid it displaces.

Twenty-four additional chemical, battery and nickel inventories use
industrial steam for process heat. They reuse the native European
chemical-plant heat model at 2.75 megajoules per recorded kilogram of
steam. The conversion keeps the two steam demands in the Gansu GFEM
nickel inventory separate, as well as the separately recorded fuel,
electricity and water. UVEK uses its own boiler mix and closed steam
system. The approval covers the reviewed heat demands. Steam in the
alumina and steelmaking records still needs a check of its use.
`Published CLIC archive <https://zenodo.org/records/24278693>`_,
`Steam reference energy basis <https://ecoquery.ecoinvent.org/3.9.1/cutoff/dataset/3394/impact_assessment>`_.

The Liaoning borax inventory uses washed limestone as feed for calcination
and dissolves its soda ash in the carbon dioxide–soda process. Two scoped
UVEK links keep the original masses. One supplies Swiss crushed and washed
limestone suitable for kiln feed. The other supplies sodium carbonate from
the Hou process, which co-produces ammonium chloride and was used for
regional manufacture. The native soda inventory uses European inputs and
ends before any explicit dense finishing. Grain size and bulk density are
secondary once the reagent is dissolved. Both links use production-gate
suppliers in place of delivered markets. The CLIC inventory specifies no
individual supplier or trip, and the foreground processing stays intact.
`An and Xue, Liaoning borate production <https://doi.org/10.1016/j.jclepro.2013.10.020>`_,
`Fengcheng borax process <https://castjournals.cast.org.cn/joweb/yky/CN/1147999676000891435>`_,
`Dalian soda producer, 2013 annual report <https://img2.gtimg.com/finance/hs/pdf/2014/04/26/63923719.PDF>`_,
`KFN limestone preparation <https://www.kfn.ch/en/about-kfn/production/>`_.

The Argentine lithium-brine inventories use a high-load diesel machine
service in operating hours. The original study uses the amount of salt
removed to transfer a measured Atacama diesel-demand relationship to the
Argentine sites. The Cauchari report describes subcontracted salt removal
using bulldozers, front-end loaders and dump trucks. The study workbook
lists operating hours and diesel's contribution to impacts. These data
leave the hourly diesel demand uncertain. The Atacama permit gives a
combined fuel budget for salt harvesting and haulage. It lists the
equipment but gives no matching operating hours for that budget. UVEK's
Swiss fleet average uses
299 MJ of diesel per operating hour. Published high-load observations for
medium wheel loaders include rates appreciably above that average. The
site reports leave the equipment mix, load and hourly fuel use unresolved.
The diesel machinery link remains open.
`Schenker et al., supplementary material A and B <https://zenodo.org/records/8228815>`_,
`Atacama environmental permit 226/2006, sections 8.3.3 and 8.3.6 <https://www.sqmsenlinea.com/uploads/documentations/22/original%282%29.pdf>`_,
`Cauchari–Olaroz technical report, sections 15.4 and 21.5.3 <https://www.sec.gov/Archives/edgar/data/1440972/000106299326005797/exhibit99-1.htm>`_,
`FOEN non-road machinery report, table 46 <https://www.bafu.admin.ch/dam/en/sd-web/LmtZaISE9ObG/energieverbrauchundschadstoffemissionendesnon-road-sektors.pdf>`_,
`Caterpillar performance handbook, wheel loader fuel tables <https://puckettmachinery.com/wp-content/uploads/2022/10/Cat-Performance-Handbook-2020.pdf>`_.

Six Argentine brine inventories use milled loose calcium oxide for on-site
slaking. The archived inventories use a packed quicklime market as the
supplier proxy. Olaroz documents bulk truck delivery to silos, and the
Hombre Muerto North design specifies bulk solid quicklime. The scoped
Olaroz and Hombre Muerto links use the Swiss plant-gate inventory and omit
delivery. They preserve the quicklime mass and the separate on-site
preparation. The Chilean packed quicklime link uses its separately reviewed
delivery.
`Schenker et al., supplementary material B <https://zenodo.org/records/8228815>`_,
`RAWCLIC lithium workbook, Olaroz and Hombre Muerto sheets, row 13 <https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx>`_,
`Olaroz technical report, section 14.2.2 <https://www.sec.gov/Archives/edgar/data/1977303/000114036123053422/ny20009544x11_ex96-2.htm>`_,
`Hombre Muerto North technical report, sections 17.3.1 and 17.3.3 <https://minedocs.com/20/Hombre_Muerto_North-PEA-06032019.pdf>`_.

The Caucharí–Olaroz evaporation pond and magnesium removal inventories
share one helper. It delivers a kilogram of loose quicklime using Swiss
plant-gate lime and 0.15 tonne-kilometres of European regional road freight.
The operating report gives a local supplier distance of 150 km and describes
bulk unloading to silos. This represents the documented operating route
using UVEK kiln and vehicle models. The older feasibility study used a
Chilean supply assumption. The helper preserves the original reagent mass
and the separate on-site preparation. For this UVEK lime supply, the road
leg contributes about 3% of the climate score and about 46% of the metals
and minerals resource-use score. The magnesium removal inventory passes
with all identified dependencies. The wheel audit checked both lime
consumers and all 44 downstream inventories identified in the archive.
`Schenker et al., Caucharí–Olaroz workbook, rows 16 and 74 <https://zenodo.org/records/8228815>`_,
`Caucharí–Olaroz operating report, sections 15.5.1 and 18.3.2 <https://www.sec.gov/Archives/edgar/data/1440972/000106299326005797/exhibit99-1.htm>`_,
`Caucharí–Olaroz feasibility report, section 21.3.2 <https://www.sec.gov/Archives/edgar/data/1440972/000119312518012399/d478086dex9951.htm>`_.

The Caucharí–Olaroz sulfate-removal workbook buys calcium chloride by
kilogram and records the reverse-osmosis water required to make the
solution separately. The native UVEK supplier provides dry calcium
chloride at Swiss regional storage, with a European Solvay production
mix and its own road and rail distribution. The conversion preserves
the reagent mass and the separate water input. The operating report
confirms truck delivery and on-site preparation. It gives no
supplier-specific delivery route for this reagent. The strict audit
verified the sulfate-removal, both carbonate precipitation and final
carbonate production inventories with their dependencies.
`Schenker et al., Caucharí–Olaroz workbook, rows 97–100 <https://zenodo.org/records/8228815>`_,
`Caucharí–Olaroz study assumptions, Table A.10 <https://www.research-collection.ethz.ch/server/api/core/bitstreams/e07754a3-4edc-4dd1-a75b-7b54caaa1d8b/content>`_,
`Caucharí–Olaroz operating report, section 14.8 <https://www.sec.gov/Archives/edgar/data/1440972/000106299326005797/exhibit99-1.htm>`_.

The aggregate RAWCLIC Caucharí brine inventory reuses the existing bulk
quicklime delivery model and the UVEK calcium chloride supplier. Both
links preserve the reagent masses. The workbook identifies the salar
and leaves the operator, lime grade, calcium chloride concentration and
procurement year unspecified. The Caucharí–Olaroz report describes bulk
quicklime delivery and on-site preparation of calcium chloride solution
at a project in the same salar area. The conversion uses that documented
bulk route as a regional proxy for lime delivery and uses existing
European production and distribution as a proxy for dry calcium chloride.

The workbook also sends a liquid flow to generic wastewater treatment.
The project report describes separate routes for industrial process
liquors, sanitary wastewater and wash water, including reuse of some
industrial liquids. The workbook leaves the stream and receiving
treatment unspecified. This link still holds up the brine inventory and
its downstream Caucharí carbonate inventories.
`RAWCLIC lithium workbook, PR1_Li2CO3_AR_Cauchari_Brines rows 9–16 <https://zenodo.org/records/15075067/files/Li_LCIs_BW_Final_v1.xlsx>`_,
`Caucharí–Olaroz project report, sections 14.4–14.5 and 21.8.5 <https://www.sec.gov/Archives/edgar/data/1440972/000106299326005797/exhibit99-1.htm>`_.

The flow-battery periphery and organic cell stack name the copper cable and
graphite-composite bipolar plate published in the Weber flow-battery
collection. The CLIC exchanges carry the consumer's database label but no
supplier identifier. Their identities are unique in the archive, and the
positive kilogram demands agree with the rounded component masses in Zhang
et al. Table S2. The audit binds those two exchanges to the published
component versions. The coal-derived methane delivery inventory similarly
names the separate coal-derived methane production inventory. The audit
follows this link while retaining the delivery inventory's fuel make-up and
the production inventory's own background profile. These three references
point to existing CLIC inventories. Their chains still have background
supplier gaps.
`Zhang et al., supplementary Table S2 <https://www.rsc.org/suppdata/d4/eb/d4eb00027g/d4eb00027g3.pdf>`_,
`Weber et al., vanadium flow battery <https://doi.org/10.1021/acs.est.8b02073>`_,
`CLIC coal-derived methane delivery, methodology notes <https://clic.psi.ch/datasets/methane-synthetic-gaseous-5-bar-from-coal-based-hydrogen-at-fuelling-station/versions/1.0.0/>`_.

The lithium iron phosphate inventory buys battery-grade lithium hydroxide
from the global market linked in its public CLIC exchange table. Its archive
entry carries an older ecoinvent database label without a supplier code. The
audit follows the published market and keeps the archived reagent mass. The
market passes its own link check and brings 38 upstream foregrounds into the
cathode-material check. Some of those upstream inventories and the cathode
material still have background supplier gaps.
`CLIC lithium iron phosphate exchange table <https://clic.psi.ch/datasets/lithium-iron-phosphate-lifepo4/versions/1.0.0/>`_,
`CLIC battery-grade lithium hydroxide market <https://clic.psi.ch/datasets/market-for-lithium-hydroxide-battery-grade/versions/1.0.0/>`_.

The nitric acid purchases in the reviewed battery, catalyst, aircraft and
metal-processing inventories use the existing European weak-acid plant.
Both supplier references express the quantity as active nitric acid by
mass. The link keeps that mass and any separate water and freight.
UVEK uses its own ammonia supply and historical emissions. Both supplier
references end before the acid is used in the foreground process.

Five lithium hydroxide purchases use the existing UVEK plant. The
published lithium acetate and LiFSI formulas explicitly count dry
lithium hydroxide. The nitrate and two cathode recipes use masses
consistent with the same dry basis. The native carbonate-hydration model
counts dry lithium hydroxide and allocates burdens with calcium carbonate.
Its feedstocks and plant assumptions can substantially change impact
results. The mapping preserves reagent mass, and battery-grade purity
remains unverified.
`RAWCLIC metal inventories <https://zenodo.org/records/15075067>`_,
`BAT4EVER workbook <https://zenodo.org/records/12724732>`_,
`Wickerts et al., lithium-sulfur inventories <https://doi.org/10.1021/acssuschemeng.3c00141>`_,
`Sutter, report 19, section 14 <https://support.ecoinvent.org/ecoinvent-version-2>`_.

The lithium-nitrate inventory still needs a wastewater treatment supplier.
Deng et al. describe pH adjustment followed by evaporation. Their
inventory table lists carbon dioxide as the only release. The CLIC
inventory includes a separate wastewater volume. The composition and
destination of that stream remain open.
`Deng et al., supplementary section 2.6 and Table S15 <https://ars.els-cdn.com/content/image/1-s2.0-S0378775317300368-mmc1.docx>`_,
`CLIC lithium-nitrate inventory <https://clic.psi.ch/datasets/lino3-production-for-lis-battery/>`_.

The flow-battery current-collector housing and Swedish copper concentrate
inventories name electric rail freight. The approved European rail
dataset supplies the same tonne-kilometres and includes vehicles, track
and maintenance. It uses a different fleet, electricity supply and
regional mix. The source inventory also includes diesel, which accounted
for more than 10% of the supplier's ozone-depletion score in the screen.
The housing keeps its separately recorded road freight.
`CLIC flow-battery housing <https://clic.psi.ch/datasets/current-collector-housing-production-for-rfb/versions/1.0.0/>`_,
`CLIC Swedish copper concentrate <https://clic.psi.ch/datasets/mining-and-concentration-of-copper-concentrate/versions/1.0.0/>`_,
`UVEK European electric rail reference in the steel inventory, Table 22 <https://www.bafu.admin.ch/dam/en/sd-web/jJ0hrb9-EBjK/life-cycle-inventories-of-steel-and-iron-processes.pdf>`_.

Fifteen further inventories use the existing UVEK regional potassium
hydroxide supply. Their recorded kilograms count active reagent for uses
including wafer cleaning, used-oil transesterification, alkaline
electrolysis and electronics manufacture. UVEK models a European
production and delivery mix. Keep the archived doses and separate water.
The graphics-card exchange remains open because its note records a mass
of potassium oxide. The Chinese titanium dioxide supply remains open
pending evidence for the reagent source.

Nine further redox flow battery and Swedish metals inventories use the
existing European sodium chloride powder process. Keep the recorded
powder mass and the separate brine where specified. UVEK models a
European plant gate, with different salt sourcing and delivery scope
from the global market.
`Published CLIC archive, reagent exchange and manufacturing notes <https://zenodo.org/records/24278693>`_.

The lithium–oxygen battery pouch film inventory sends its recorded
manufacturing waste to European municipal solid waste treatment. The
conversion reuses the existing European residual waste model and
preserves the disposed mass. The model uses Swiss mixed waste
composition and a European mix of incineration and sanitary landfill.
The actual composition, recovery route and disposal site of the pouch
waste remain unverified.
`CLIC multilayer film inventory, version 1.0.1 <https://clic.psi.ch/datasets/multilayer-film-production-for-li-o2-battery/versions/1.0.1/>`_.

The sodium-ion cathode precursor inventory links to the South African
vanadium pentoxide process by Weber. The public exchange table and Zhang's
supplementary workbook identify this supplier. A separate RAWCLIC publication
has the same activity and product labels. The audit follows the Weber
publication and brings its four upstream foregrounds into the check.
Four EPR life-cycle inventories similarly link to their published common
hardware inventory. The audit preserves each demand and its uncertainty.
These links expose background gaps that still need review.
`CLIC sodium-ion precursor exchange table <https://clic.psi.ch/datasets/nmvp-production-na4mnvpo43/versions/1.0.0/>`_,
`Zhang et al., inventory workbook, inventory_chemical sheet, row 101 <https://ars.els-cdn.com/content/image/1-s2.0-S0921344923004962-mmc2.xlsx>`_,
`CLIC EPR hardware inventory <https://clic.psi.ch/datasets/fuel-assembly-component-production-epr-without-nuclear-fuel/versions/1.0.0/>`_.

The aluminium-lined truck tank explicitly names the canonical Premise
carbon-fibre recipe as its material proxy. Its CLIC supplier matches the
workbook and supplies finished wound fibre. The audit follows that recipe
and keeps the tank's recorded fibre mass. Evangelisti et al.'s supplementary
table S17 and the archive support reusing the existing European UVEK flexible
foam and aluminium sheet rolling suppliers for this tank. The foam is a
separate finished material. Rolling is a service billed by the mass of the
sheet, separate from the tank's aluminium stock purchase. Keep both amounts
on the archive's dry assembly basis. The foam formulation and mill model
follow UVEK. The archive combines the sheet and ingot as one positive
aluminium stock demand. Gerboni et al. used aluminium-magnesium
alloys from the 5xxx series to represent the sheet in the underlying LCA.
The existing UVEK AlMg3 plant supplies stock from that alloy family by
mass and leaves the foreground's rolling service separate. The alloy
recipe, source mix and plant-gate boundary follow the UVEK model.
`CLIC aluminium-lined truck tank <https://clic.psi.ch/datasets/fuel-tank-compressed-hydrogen-gas-700bar-with-aluminium-liner/versions/1.0.1/>`_,
`Evangelisti et al., supplementary table S17 <https://ars.els-cdn.com/content/image/1-s2.0-S0959652616320212-mmc1.docx>`_,
`Gerboni et al., Inventory Analysis and Table 5 <https://www.studio-maia.it/pdf/pubblicazioni/2004%20EcoBalance.pdf>`_.

Wulf's high-pressure storage tank
uses the same supplier as a proxy for the PAN-based carbon fibre in Table S6.
The original tank workbook and archive name the same kilogram input and
keep epoxy and processing separate. The supplier uses its own fibre grade,
utilities and geography. The tank also uses the existing UVEK sheet-rolling
and liquid-epoxy suppliers for the two separate demands stated in Table S6.
The native mill uses its own energy and scrap assumptions. The liquid epoxy
uses UVEK's formulation and ends at the plant gate. The tank now passes with
all of its identified dependencies. The refuelling station that uses the
tank still has other supplier gaps.
`CLIC hydrogen storage tank <https://clic.psi.ch/datasets/high-pressure-hydrogen-storage-tank/versions/1.0.1/>`_,
`Wulf et al., supplementary Table S6 <https://ars.els-cdn.com/content/image/1-s2.0-S095965261832170X-mmc1.docx>`_.

The historical Premise tank workbook and its companion fibre workbook match
the signed physical exchanges of the published Boureima truck assembly and
canonical CLIC fibre supplier. The audit follows the supplier selected in the
compiled tank inventory and preserves the archived fibre mass and separate
epoxy demand. The canonical supplier produces wound fibre and has no textile
weaving step. The original CLEVER study used an IDEMAT fibre model. The
reviewed UVEK mappings supply the separate uncured liquid resin and a volume
of 10 bar gauge air at the distribution network. The UVEK resin formulation,
compressor sizing and leakage model differ from the archived suppliers.
`CLIC Boureima truck tank <https://clic.psi.ch/datasets/fuel-tank-assembly-compressed-hydrogen-gas-700bar/versions/1.0.0/>`_,
`Historical Premise truck workbook <https://github.com/polca/premise/blob/1996e4f8351402988bfe1f6339a03622a6c26e85/premise/data/additional_inventories/lci-trucks.xlsx>`_,
`Historical Premise fibre workbook <https://github.com/polca/premise/blob/1996e4f8351402988bfe1f6339a03622a6c26e85/premise/data/additional_inventories/lci-carbon-fiber.xlsx>`_,
`CLEVER report, Tables 17 and 18 <https://www.belspo.be/belspo/ssd/science/reports/clever%20wp2.pdf>`_,
`CLIC carbon fibre, technology description <https://clic.psi.ch/datasets/carbon-fiber-production-weaved-at-factory/versions/1.0.0/>`_.

The reforming inventory with syngas and flue-gas capture uses the published
European cogeneration heat supplier with carbon capture and storage. Its
archive entry names the exact CLIC reference, and the supplier matches the
signed Premise workbook exchanges. The original Boyce workbook uses a
different heat module. The audit follows the heat proxy selected in CLIC
and preserves its recorded demand. Background links in the chain remain open.
`CLIC cogeneration heat with carbon capture <https://clic.psi.ch/datasets/heat-production-at-co-generation-natural-gas-fired-power-plant-post-pipeline-200km-storage-1000m/versions/1.0.0/>`_,
`Boyce et al., original ammonia inventories <https://github.com/premise-community-scenarios/ammonia-prospective-scenarios>`_.

To reproduce the audit, place the two Zenodo files ``manifest.json`` and
``inventory-archive.zip`` in one directory and run from the BrightPath checkout.
The report includes the archive, foreground rename evidence, workbook evidence
and migration manifest checksums, per-inventory findings and supplier
priorities. It records which inventories depend on a supplier and where
that supplier is the only mapping
gap observed so far. It also lists groups of two or three supplier links
that appear together as the only observed blockers in an inventory and
its identified dependencies. Further gaps can surface when a dry run can
proceed past those links. The previous run found 92 inventories that shared
two observed blockers, aluminium-lithium alloy supply and used passenger-car
engine shredding.

Before a dry run, the audit counts recorded mapping losses and unverified
helpers as supplier blockers. It checks helpers called by other helpers and
honours alternatives approved for the specific foreground. The dry run
validates the converted inventory and records the provenance of every helper
it generates. A chain passes the CLIC audit when every used helper matches a
reviewed UVEK or public recipe, or represents input-free cut-off stock. The
report lists helper identifiers and provenance without exporting their
exchange values.

`CLIC public inventory archive <https://zenodo.org/records/24278693>`_

.. code-block:: console

   python -m scripts.audit_clic_uvek_2025 path/to/archive-directory --dry-runs

To check specific published inventories while reviewing a mapping, pass
``--dataset-id`` once per record. The audit follows their dependencies
against the full archive and labels the report as a selection.

.. code-block:: console

   python -m scripts.audit_clic_uvek_2025 path/to/archive-directory --dry-runs --dataset-id 3758

To include the original bus component inventories, place
``buses_bw_ei_38.xlsx`` and ``passenger_cars_bw_ei_371.xlsx`` in one directory
and add ``--vehicle-workbooks path/to/workbook-directory``. The audit checks
the file checksums, original activity codes or signed inventory fingerprints,
and the production reference for each recorded supplier. Original workbook
dependencies use negative report IDs. The report lists them under
``workbook_dependencies`` and uses their validation results when checking
published inventories. Include ``buses_simapro_uvek.csv`` from the same
release to verify the reviewed native counterparts. Without the workbooks,
references to those components remain unresolved.
The compressed-natural-gas tank appears under a different reference label in
the bus and passenger-car workbooks. The audit verifies the same reference
unit and location and checks that the signed inventories match after renaming
that reference. This resolves 27 vehicle references to the published CLIC
tank assembly. Four passenger-car chains pass in full. The targeted vehicle
audit also verified the 23 bus chains that use these links.
`Original vehicle workbooks <https://zenodo.org/records/7769251>`_,
`Published CLIC tank assembly <https://clic.psi.ch/datasets/fuel-tank-assembly-compressed-natural-gas-200-bar/versions/1.0.1/>`_.

To trace the 61 links between published fuel and carbon capture inventories,
download the seventeen workbooks listed in
``brightpath/data/export/clic_24278693_premise_hydrogen.json`` and pass
``--premise-workbooks path/to/workbook-directory``. Use the individually
pinned revisions for the methanol and carbon capture workbooks listed
under ``workbook_revisions`` and the pinned release for the rest.
Include the original Fischer–Tropsch workbook pinned under
``supplier_corrections``. The audit checks two background supplier
corrections from that workbook in addition to the 61 foreground links.
The audit checks the workbook files, the original inventory and positive
supplier reference, and the position of each demand in the latest CLIC
inventory. Six revised fuel inventories retain their published corrected
demand amounts. Forty-four links refer to three CLIC hydrogen suppliers.
Six more refer to the published pre-combustion capture inventory used by
the wood, biomethane and natural-gas hydrogen routes. For those six, the
audit applies the recorded exchange label updates before comparing original
inventories and verifies the signed demands. Four more links resolve to
amine-scrubbing biomethane, one to methane-pyrolysis hydrogen and four to
the shared methanol construction inventory. Two methanol synthesis links
refer to the published solvent-based direct-air-capture inventory that
supplies a kilogram of captured carbon dioxide, without subsequent
compression, transport or geological storage. The pinned capture
workbook matches the published capture inventory including its revised
thermal demand. For the biomethane supplier,
the latest published version corrects the production label and preserves
the original exchanges. The fuel and capture chains still have open
dependencies.
`Premise v2.4.0 inventory workbooks <https://github.com/polca/premise/tree/8a4085813b2a821db3eb741561aa612ad819ff76/premise/data/additional_inventories>`_,
`Archived Premise methanol workbook <https://github.com/polca/premise/blob/850286212ca71e44ebbc0c90909640a5c5db62ae/premise/data/additional_inventories/lci-synfuels-from-methanol.xlsx>`_,
`Pinned Premise carbon capture workbook <https://github.com/polca/premise/blob/f02894b4e1ac01a76196f90662e9c91a59dde7b4/premise/data/additional_inventories/lci-carbon-capture.xlsx>`_,
`Published CLIC capture inventory <https://clic.psi.ch/datasets/carbon-dioxide-captured-with-a-solvent-based-direct-air-capture-system-1mtco2/versions/1.0.0/>`_.

Eight solvent-based capture inventories now use three direct UVEK links.
The European potassium hydroxide supply keeps the active reagent mass and
uses its own regional supply model. The Swiss crushed-limestone supplier
matches the rock used as calcium make-up. The Swiss landfill represents
disposal of the inert calcium-rich residue. It uses a wetter paper-industry
residue as the closest established proxy, on the original wet-waste mass
basis. The spent solvent retains its separate hazardous treatment.
The natural-gas and heat-pump capture variants, with and without storage,
pass their own supplier checks. Storage still has separate supplier gaps.
`Qiu et al., direct air capture inventories <https://doi.org/10.1038/s41467-022-31146-1>`_,
`National Academies, liquid-solvent capture <https://doi.org/10.17226/25259>`_,
`Kalkfabrik Netstal, crushed limestone production <https://www.kfn.ch/en/about-kfn/production/>`_,
`Doka, inert material landfills <https://www.doka.ch/13_III_Landfills.pdf>`_.

Two other solvent-capture inventories label their supplier industrial
steam and explicitly specify high-temperature process heat. Their heat
amount comes from the National Academies estimate for the complete
liquid-solvent process. Its calciner runs at about 900 °C. The existing
UVEK chemical-plant steam approval covers solvent regeneration and other
steam duties. These two variants need a documented split between calciner
heat and the duties that can use steam, or clarification of the published
scenario, before choosing a supplier.
`CLIC industrial-steam capture scenario <https://clic.psi.ch/datasets/carbon-dioxide-captured-with-a-solvent-based-direct-air-capture-system-1mtco2-with-industrial-steam-heat-and-grid-electricity/versions/1.0.0/>`_,
`Qiu et al., liquid-solvent capture technology <https://doi.org/10.1038/s41467-022-31146-1>`_,
`National Academies, chapter 5, table 5.2 and figure 5.3 <https://www.ncbi.nlm.nih.gov/books/NBK541435/>`_.

The audit flags the heat exchange in both publications (1771 and 1772).
A gas-fired or electric calciner would change the published energy
scenario. The foreground review needs to establish the intended calciner
heat source and how much of the recorded demand is for steam duties.
`CLIC capture and storage variant <https://clic.psi.ch/datasets/carbon-dioxide-captured-and-stored-with-a-solvent-based-direct-air-capture-system-1mtco2-with-industrial-steam-heat-and-grid-electricity/>`_,
`McQueen et al., thermal and electric calciner designs <https://www.frontiersin.org/journals/climate/articles/10.3389/fclim.2020.618644/full>`_.

The two solid-sorbent variants use low-temperature heat to release carbon
dioxide from the sorbent. The FOEN power-to-X study models that service
using European chemical-industry steam. The native steam-heat link
preserves the published CLIC thermal demand, with its own boiler mix.
The capture plant and sorbent supply still have open links.
`Qiu et al., solid-sorbent regeneration <https://www.nrel.gov/docs/fy22osti/79970.pdf>`_,
`FOEN power-to-X inventory, section 3.1.1 <https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf>`_.

Two solid-sorbent capture variants use recovered heat from municipal waste
incineration and buy grid electricity separately. The native Swiss supply
delivers the recorded useful heat at the incinerator and allocates the
plant's burdens to waste disposal. Deutz and Bardow apply this allocation
in their low-temperature waste-heat scenario. The conversion keeps the
archived heat demand, electricity and storage exchanges. The native
plant-gate scope covers the on-site use modelled in these inventories.
`Deutz and Bardow, waste-heat scenario <https://doi.org/10.1038/s41560-020-00771-9>`_,
`Climeworks, capture facility at the Hinwil incinerator <https://climeworks.com/plant-capricorn>`_.

The solvent-based capture plant's construction uses European
polypropylene granulate, flexible polyurethane foam and a regional
PVC supply mix. The polypropylene and foam are modelled at the UVEK
plant gate. The UVEK foam uses a TDI-based formulation and the
published foreground gives no specific grade or delivery route. The
ecoinvent version chain splits the original polypropylene and PVC
demands into regional supplies. The approved links preserve the total
mass of each material. The existing delivered-concrete helper covers
four purchases of normal-strength ready-mix. It preserves each
concrete volume and uses a published Swiss road delivery distance.
The calciner and slaker use native packed basic refractory by kilogram.
The link uses the German plant's product formulation and packing model
at the factory gate. The three stainless steel demands use European
18/8 steel that includes hot rolling.
The natural-gas and heat-pump variants that supply captured carbon dioxide
both pass with construction and retirement. The steam variant still
needs a heat supplier review. Its published heat demand combines drying
and high-temperature calcium regeneration. The ordinary UVEK chemical
steam process has no documented duty for high-temperature regeneration.
The natural-gas and heat-pump variants with storage also pass with the
original compression, transport and storage inventory. The same storage
link clears the cement direct-separation and biomass-fermentation variants.
`Qiu, construction inventory in Supplementary Table 6 <https://escholarship.org/content/qt9nx6z374/qt9nx6z374_noSplash_2efb45491d5b857a6f4bf1fddd2fd88b.pdf?t=rk5cb6#page=129>`_,
`National Academies, solvent capture energy, Figure 5.3 <https://www.nationalacademies.org/read/25259/chapter/7>`_,
`ecoinvent 3.11 change report, PVC markets <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf>`_,
`Swiss Federal Roads Office, standard transport distances <https://www.astra.admin.ch/dam/astra/fr/dokumente/standards_fuer_nationalstrassen/astra_8b001_anwendung_der_oekobilanz.pdf.download.pdf/8B001d.pdf#page=27>`_.

Both cement capture variants with monoethanolamine pass with their
identified dependencies. The direct water link uses treated European tap
water for the CEMCAP reference plant. It keeps the process make-up
water mass and the separate cooling-system electricity. UVEK uses Swiss
and German utility data with its own water withdrawal and return-water
assumptions. The flue gas scrubber uses the existing delivered
European caustic soda model. The conversion retains the active NaOH mass
supplied in 50% solution across both regional successor links.
`Müller et al., cement capture modelling <https://doi.org/10.1016/j.jclepro.2024.141884>`_,
`CEMCAP D4.6, reference plant, Table 5.1 and Appendix C <https://www.sintef.no/globalassets/project/cemcap/2018-11-14-deliverables/d4.6-cemcap-comparative-techno-economic-analysis-of-co2-capture-in-cement-plants.pdf>`_.

The cement oxyfuel inventory also passes with its dependencies. It
retains the published liquid-oxygen proxy for the on-site air separation
unit. All five regional successor links use the existing European UVEK
liquid-oxygen plant and preserve the combined oxygen mass. The plant
uses its own liquefaction assumptions and omits outbound freight, which
contributed little to the five source markets in the EF 3.1 check.
Cooling, purification and compression electricity stay separate.
`Müller et al., cement oxyfuel inventory <https://doi.org/10.1016/j.jclepro.2024.141884>`_,
`CEMCAP D4.6, oxyfuel design and Table 6.1 <https://www.sintef.no/globalassets/project/cemcap/2018-11-14-deliverables/d4.6-cemcap-comparative-techno-economic-analysis-of-co2-capture-in-cement-plants.pdf>`_.

The solid-sorbent plant construction inventory uses direct UVEK links
for packed rock wool, expanded polystyrene insulation board, unalloyed
steel, white alkyd coating and rigid polyurethane foam. The insulation
links retain the original material masses and use UVEK's own grade and
distribution assumptions. The coating link supplies enough wet paint at
60 percent solids to preserve the dry coating demand. The supplier audit
checks the factor against the documented mass fraction on both sides.
The native foam
supply uses the same main material inputs and ends at the factory gate.
This replaces the earlier helper that drew its finished-product freight
from ecoinvent. The steel link also covers the reviewed solvent-capture
and storage inventories. Solid-sorbent plant retirement and storage
remain separate validation blockers.
`Published CLIC solid-sorbent construction inventory <https://clic.psi.ch/datasets/direct-air-capture-system-sorbent-based-100ktco2/versions/1.0.0/>`_,
`Deutz and Bardow, industrial direct air capture <https://doi.org/10.1038/s41560-020-00771-9>`_,
`Althaus et al., coating inventory, section 8.4 <https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals>`_.

The solvent-based capture plant's retirement inventory uses direct native
services for waste concrete, refractory brick, polypropylene and
polyurethane. The two polymers use the municipal incineration specified
in the source study. The native processes use Swiss assumptions for haul,
moisture and ash treatment. The aluminium exchange stays negative
because it credits secondary aluminium produced from old scrap. The
landfill exchanges remain treatment demands and preserve the wet waste
mass. The concrete link also covers sorbent capture retirement and CO₂
storage, which report reinforcement recycling separately. The sorbent
retirement inventory uses a separate dry mineral-wool landfill service.
The copper incineration link remains open because the native inventory
lacks the sorted scrap recovery represented by the source.
`Qiu et al., capture inventories and supplementary data <https://doi.org/10.1038/s41467-022-31146-1>`_,
`Deutz and Bardow, end-of-life inventory <https://doi.org/10.1038/s41560-020-00771-9>`_,
`Doka, waste incineration <https://www.doka.ch/13_II_WasteIncineration.pdf>`_,
`Doka, disposal of building materials <https://www.doka.ch/13_V_building_material_disposal.pdf>`_.

The shared methanol construction inventory passes with direct European
UVEK links for uncoated float glass, generic organic-chemical plant
infrastructure and the 300 kW screw compressor. It also uses the same
European cast-iron supply and generic delivery scenario already reviewed
for the gearbox and suspension inventories. The published capital
allocation and other material demands are retained on the original
construction-unit basis. Plant capacity and annual output remain unspecified.
`Published CLIC construction inventory <https://clic.psi.ch/datasets/methanol-production-facility-construction/versions/1.0.0/>`_,
`Frischknecht, compressed-air equipment inventory <https://esu-services.ch/fileadmin/download/Frischknecht-2008_engineering_080314.pdf>`_.

Seventy-seven published CLIC inventories use fractions of a generic organic
chemical plant as a capital input. The global market passes through two
construction suppliers based on the same historical German plant model,
without separate freight or losses. The native European inventory covers
halls, buildings, facilities, land use and dismantling per plant. It uses
its own building supply and disposal assumptions. The scoped conversion
keeps each recorded plant fraction and retains separate foreground
equipment and utilities. The selected archive check confirms the plant
link for all 77 activities. They still have other supplier gaps.
`Published CLIC archive <https://zenodo.org/records/24278693>`_,
`Organic chemical plant inventory documentation <https://ecoquery.ecoinvent.org/3.11/cutoff/dataset/8400/documentation>`_,
`Althaus et al., Life Cycle Inventories of Chemicals, section 2 <https://support.ecoinvent.org/ecoinvent-version-2>`_.

Nine methanol-based fuel inventories use a delivered merchant-hydrogen
helper. The ecoinvent version chain replaces their historical liquid
hydrogen market label with the 200-bar gaseous merchant supply. The helper
uses native 25-bar hydrogen from steam methane reforming, European grid
electricity for compression and a regional tube-trailer delivery scenario.
The published scenario models compression from 20 bar and a 100 km
outbound road trip with an empty return. The helper converts those trips
to comparable UVEK freight on the basis of the two vehicle loads. It
preserves purchased kilograms and uses road delivery as a proxy for the
original road-and-rail market. The scope ends at delivery, before
customer-side unloading and conditioning.
`Hank et al., renewable methanol assessment <https://doi.org/10.1039/C9SE00658C>`_,
`ecoinvent 3.10 change report, hydrogen supply specifications <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/Change%20Report%20v3.10%20-%2020231214.pdf>`_,
`Schmid and Deden, hydrogen delivery, Appendix A.1 <https://doi.org/10.1007/s11573-025-01229-8>`_.

The original Fischer–Tropsch workbook specifies European low-pressure
hydrogen gas for the carbon monoxide and syngas inventories. The
archived label would select the compressed merchant supply. The audit
checks the original workbook and the published demand at each position.
It corrects the supplier in a working copy, using the existing ecoinvent
release rules to reach the 25-bar reforming producer. The approved
UVEK link uses Swiss steam methane reforming as a proxy for the European
low-pressure supply mix. It preserves the recorded hydrogen mass.
`Original Premise Fischer–Tropsch inventory workbook <https://github.com/polca/premise/blob/b333de75b47bd720f57203cd12a763c3dcbb1b8f/premise/data/additional_inventories/lci-synfuels-from-FT.xlsx>`_,
`International Energy Agency, Northwest European Hydrogen Monitor <https://www.iea.org/reports/northwest-european-hydrogen-monitor-2025/executive-summary>`_.

Eight passenger-vehicle and seven lorry inventories buy gaseous hydrogen
and separately record the electricity to fill their 700-bar and 350-bar
tanks. UVEK supplies reformer hydrogen by pipeline with Swiss natural gas,
upstream compression and geological storage. The native distribution line
is modelled at 19 bar. The CLIC terminal-compression estimates assume a
30-bar inlet and remain at their published quantities. The pressure
difference and its effect on terminal electricity remain modelling
uncertainties. This link represents a fixed conventional supply scenario.
The two CLIC gaseous-hydrogen aircraft use the native 25-bar plant instead.
Their electricity flows already cover compression from that pressure.
The original GENESIS project also describes a distinct supply chain with
electrolysis, liquefaction and truck delivery.
`Published CLIC archive, road vehicle and aircraft inventories <https://zenodo.org/records/24278693>`_,
`Sacchi and Bauer, hydrogen distribution, section 2.6 and table 30 <https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf>`_,
`Thonemann et al., GENESIS hydrogen scenarios <https://doi.org/10.1016/j.jclepro.2023.140314>`_.

The NMC955 cell-reject and SHIFT6m cell-production inventories both send
conventional lithium-ion cells to mixed treatment. UVEK uses its own
collection and residue handling. The conversion retains the treatment
mass and converts the waste sign once. The two industrial heat-pump
inventories and the electric tram reuse the existing delivered European
R134a supply. The refrigerant purchase and direct releases remain
separate exchanges.
`Published CLIC archive, records 1292, 2013, 2014, 3141 and 4066 <https://zenodo.org/records/24278693>`_,
`SHIFT6m original cell process files <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_,
`Zeilerbauer et al., industrial heat-pump inventory <https://doi.org/10.1016/j.spc.2023.06.016>`_.

The industrial heat-pump equipment inventory uses native finished
elastomer tube insulation, European PVC stock and finished lubricant.
UVEK uses emulsion and suspension polymerisation for PVC. The original
study specifies bulk polymerisation. Finished insulation delivery was
below five percent in all screened EF 3.1 categories for the supplier.
The original study specifies German natural-gas steam for manufacturing.
The archive links this demand to Québec heat. The native German gas
heat plant supplies the archived useful megajoules with its own heat
efficiency and plant model. The archived mixed-plastic disposal row
equals the PVC mass. The source study incinerates the PVC and records
the elastomer disposal separately. The conversion uses native PVC
incineration for the archived mass. The insulation disposal listed in
the study is absent from the archived equipment inventory.
`Zeilerbauer et al., Tables 4, 6 and 7 <https://doi.org/10.1016/j.spc.2023.06.016>`_,
`Published CLIC archive, industrial heat-pump equipment record 2012 <https://zenodo.org/records/24278693>`_.

Eleven synthesis, printing and electronics inventories buy European
isopropanol by mass. The native European plant supplies the same solvent
with its own propylene, heat and inbound freight. The source market also
includes final road, rail and barge delivery. In a screen of the source
market, final delivery reached five percent of the supplier result for
land use and stayed below five percent in the other 15 EF 3.1 midpoint
categories. The scoped link retains each solvent mass and the separate
production inputs. The solder-paste inventory's separate rest-of-world
isopropanol purchase still needs a delivery review.
`Published CLIC archive, European isopropanol purchases <https://zenodo.org/records/24278693>`_.

Seven Chinese refining and chemical-production inventories buy liquid
nitrogen by kilogram. The older market has five successors in the version
migrations. All five use the existing delivered liquid-nitrogen model,
preserving the combined purchase mass and separate site operations and
emissions. UVEK supplies liquid nitrogen from cryogenic air separation
with heavy road freight. The European plant and tanker distance are
proxies for the Chinese supply. The archived purchases give no named
producer, special purity or haul distance.
`Published CLIC archive, records 4386, 4557, 4582, 4583, 4828, 4970 and 4983 <https://zenodo.org/records/24278693>`_,
`Messer China, bulk liquid nitrogen and tanker delivery <https://www.messergroup.cn/en/supply/bulk>`_.

Five European process inventories use native plant-gate nitric acid. Both
datasets count active acid in a 50 percent solution, and the conversion
keeps the recorded mass, process water, separate freight and emissions.
The two EPR service packages retain the archived bookkeeping basis.
The native ammonia-oxidation model has different energy and emissions
assumptions. The acid mapping for silicon nanowires remains open because
one of its two acid inputs is a proxy for silver nitrate.
`Published CLIC archive, records 342, 1362, 2246, 2247, 2977 and 3914 <https://zenodo.org/records/24278693>`_.

Nine electrolyte and battery inventories use native ethylene carbonate.
The target models production using Chinese electricity and European
material inputs. It represents the global market with one factory-gate
supply for battery electrolyte and keeps each solvent mass. Specialist
purity is unspecified. The source markets include final delivery. In the
EF 3.1 screen, final freight contributed more than ten percent only for
land use in the nitric acid market and terrestrial eutrophication in the
ethylene carbonate market. All screened freight contributions were at
most 20 percent of the respective supplier results.
`Published CLIC archive, ethylene carbonate purchases <https://zenodo.org/records/24278693>`_.

The three industrial motor drives, planetary mill and lab safety goggles
use the native European polycarbonate resin at the factory gate. The
smallest drive's legacy supplier splits into eight regional factory
references. The conversion maps all eight to the same resin inventory
and keeps their combined mass. The European model uses aggregated
production data with different route and emissions assumptions. The
foreground still accounts for any separate shaping.

The goggles use a native 7.5-tonne Euro VI diesel lorry for the
published 100 km raw-material haul. The native regional service uses
its own loading, fuel and road assumptions. The goggles' end-of-life
exchange uses a two-input helper for municipal incineration. It combines
native low-moisture PET and polystyrene treatment in proportions that
match the fossil carbon content of polycarbonate by mass. The estimated
net heating value is 28.8 MJ/kg, compared with the JRC's 29.6 MJ/kg
polycarbonate reference. The native models supply plant operation, flue
gas treatment and residue handling. Their direct fossil carbon dioxide
is about nine percent below complete oxidation of ideal polycarbonate.
The helper keeps the archived treatment mass. Unknown additives and trace
emissions limit its use to the reviewed goggles.
`Published CLIC archive, records 3706–3708, 3992 and 3995 <https://zenodo.org/records/24278693>`_,
`Francini et al., inventory workbook, LCI_equipment rows 59–64 <https://zenodo.org/records/17348137>`_,
`European Commission JRC, annexes to the plastics LCA, polycarbonate incineration <https://eplca.jrc.ec.europa.eu/permalink/PLASTIC_LCI/Plastics%20LCA_Report%20II_Annexes_2020.06.03.pdf>`_.

The shared reverse water–gas shift reactor uses the European zeolite
powder supply and the Swiss sorting service for bulk steel. These links
restore the plant-gate sorbent and the sorting service named in the
original study. The audit keeps the recorded sorbent and catalyst
kilograms, plant lifetime and steel waste mass. The reactor and the
Fischer–Tropsch inventories based on wood-derived and market-average
hydrogen pass with their dependencies.
`van der Giesen et al., supporting information, Table S18 <https://doi.org/10.1021/es500191g.s001>`_,
`Published CLIC fixed-bed reactor <https://clic.psi.ch/datasets/fixed-bed-reactor-for-rwgs/versions/1.0.1/>`_.

Six methanol purification inventories use UVEK chemical-plant steam
heat for distillation. They all buy heat by megajoule and record crude
methanol and plant construction separately. The direct link preserves
the published heat demand and uses the native closed-loop steam system
with its own fuel mix and water balance. The approval covers the six
reviewed distillation duties. The synthesis and distillation of methanol
from captured carbon dioxide and merchant hydrogen pass with all their
dependencies, as do the two allocation variants each for diesel,
kerosene, gasoline and liquefied petroleum gas production.
`Hank et al., process heat in the methanol chain <https://doi.org/10.1039/C9SE00658C>`_,
`Methanol synthesis and distillation heat integration <https://doi.org/10.3390/pr10081535>`_.

Eight published inventories use zinc oxide, copper oxide and alumina as
separate bulk material inputs. Exact European UVEK plant datasets supply
each oxide on the original kilogram basis. The reviewed links use UVEK's
own sourcing and production assumptions and stop at the plant gate. These
three links clear the reverse water–gas shift catalyst inventory.
Five methanol inventories also use the existing class 4 wastewater
treatment helper because their supplier represents generic treatment
capacity. The helper's inputs are unchanged.
`Hank et al., renewable methanol assessment <https://doi.org/10.1039/C9SE00658C>`_,
`Meunier et al., renewable methanol assessment <https://doi.org/10.1016/j.renene.2019.07.010>`_,
`Van der Giesen et al., synthetic fuel assessment <https://doi.org/10.1021/es500191g>`_.

Eighty-three fuel-at-station inventories use the existing class 4 treatment
recipe for ordinary used water. The original distribution study reports
ordinary used water, oily rainwater, mixed station waste and oil-separator
sludge as separate streams. The conversion keeps the recorded wastewater
volume and uses the existing UVEK plant treatment on the archived capacity
basis. The mixed station waste uses native Swiss municipal incineration,
the dominant treatment in the archived Swiss market. The native model
uses its own ash handling and recovery and omits incoming market freight
and the other disposal routes. The earlier distribution study used
landfill for that stream.

Seventy-one of the 83 inventories send oil-separator sludge to treatment.
Both treatment suppliers in the archived market describe separator sludge,
although the market label mentions fly ash and scrubber sludge. The
conversion uses the native Swiss hazardous-waste incinerator for wet
separator sludge and keeps the treatment mass and separate station inputs.
The native model starts at waste receipt. Twelve Fischer–Tropsch variants
record the same sludge as a credit. The pinned Premise workbook confirms
the positive sludge exchanges in both market-average-hydrogen kerosene
variants. Its two diesel variants use the opposite direction for their
sludge. All twelve kerosene variants match the corresponding values in
the original European kerosene distribution model for tap water, ordinary
wastewater, contaminated runoff, mixed solid waste and wet separator
sludge. That model sends the sludge to hazardous-waste incineration and
records the other waste treatments as demands. This evidence points to an
exchange sign issue at the foreground, where interpreting the exchange
as a credit would subtract disposal. The review question for the CLIC
maintainers is whether the twelve published exchanges should be corrected
to indicate a demand for disposal at the recorded wet mass.
The trial changes this sign in a working copy and applies the existing
native incineration mapping. Six inventories pass with all their
dependencies in that trial (2793, 2795, 2807, 2809, 2821 and 2823).
The other six still have additional open links. Published coverage is
calculated from the archived inventories and their recorded signs. The
audit records a foreground supplier-intent finding for each of the twelve
signed exchanges, separately from the scope of the UVEK mapping.

Three aluminium inventories use the same supplier label for solid waste
from other operations. The original RAWCLIC workbook reproduces each
negative amount and places one in anode paste production and two in
electrolysis. European Aluminium reports scrubber sludge from the anode
and electrolysis stages separately. The Canadian reporting guide also
distinguishes wet scrubber sludge from pot lining, dross and wastewater
sludge. The RAWCLIC rows provide no composition, moisture or treatment
pathway for these three exchanges. The fuel-station treatment approval
applies only to the documented oil-separator sludge.
`RAWCLIC aluminium workbook, PR4_Al_EUR rows 54 and 99 and PR5_Al_ROE row 71 <https://zenodo.org/records/15075067/files/Al_LCIs_BW_Final_v2.xlsx>`_,
`European Aluminium Environmental Profile Report 2018, anode and electrolysis inventories <https://european-aluminium.eu/wp-content/uploads/2023/01/European-Aluminium_Environmental-Profile-Report-2018_full-version.pdf>`_,
`Environment and Climate Change Canada, primary aluminium reporting, section 9.1 <https://www.canada.ca/en/environment-climate-change/services/national-pollutant-release-inventory/report/sector-specific-tools-calculate-emissions/emission-estimation-guide-primary-aluminum-producers.html>`_.

The Swiss native 100 kW light-fuel-oil boiler supplies useful heat
on the recorded megajoule basis. The distribution model uses an oil boiler
for storage heat. The archived Swiss supplier uses a mix of oil, wood and
other sources. Oil supplies the largest share. The native link represents
the documented storage application. The supplier comparison showed
higher climate and nonrenewable-energy impacts and lower particulate
matter impacts for the oil boiler.

The same station inventories use native Swiss class 2 treatment for oily
runoff, as in the published distribution model. Swiss drainage guidance
separates clean roof runoff and routes oily forecourt water through an oil
separator to wastewater treatment. The conversion preserves the recorded
contaminated volume and the separate ordinary wastewater and sludge
exchanges. The native model includes sewers, treatment and effluent. The
archived European wastewater market also routes some of the volume
directly to surface water. Treating the contaminated volume with the
Swiss supplier raises climate impacts and lowers freshwater ecotoxicity
for this exchange in the supplier comparison. The approvals cover the
archived stations that follow this distribution model.

The installed-wheel audit checked 244 inventories and dependencies.
Fifteen fuel-at-station inventories gained full coverage. Six of the
Fischer–Tropsch kerosene inventories have only the sludge credit open.
`Published CLIC archive <https://zenodo.org/records/24278693>`_,
`Jungbluth and Meili, mineral-oil distribution, tables 9.3 and 9.4 <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2018%20LCI%20of%20storage%20and%20distribution%20for%20oil%20products.pdf>`_,
`Jungbluth et al., biofuel distribution, table 2.2 <https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf>`_,
`Jungbluth and Meili, oil boiler heat, section 3.3 and table 7.4 <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2018_LCI_of_oil_heating_systems.pdf>`_,
`Swiss inter-cantonal station drainage guide, variant 0 <https://so.ch/fileadmin/internet/bjd/bjd-afu/pdf/stoffe/536_mb_02.pdf>`_,
`Pinned Premise Fischer–Tropsch workbook, FT fuel - Diesel sheet, rows 14 and 58 <https://github.com/polca/premise/blob/b333de75b47bd720f57203cd12a763c3dcbb1b8f/premise/data/additional_inventories/lci-synfuels-from-FT.xlsx>`_,
`Doka, wastewater treatment capacities, table 2.1 <https://www.doka.ch/13_IV_WastewaterTreatment.pdf>`_.

Fifty-one ethanol station inventories use the same four waste-stream
quantities as the petrol and diesel distribution model. Ordinary used water
goes to native class 2 sewage treatment. Contaminated runoff goes to the
separate native oil-storage runoff treatment. Wet oil-separator sludge goes
to the native hazardous-waste incinerator. Mixed station waste goes to the
native sanitary landfill named in the petrol, diesel and ethanol distribution
tables. The version migration splits the mixed-waste demand into seven
regional markets. All seven shares use the landfill, keeping the combined
wet mass. The native landfill starts at waste receipt. The regional market
treatment shares and collection freight differ. The mapping preserves both
water volumes and the received waste masses as positive treatment demands.
The Swiss processes serve as treatment proxies for the archived US,
Brazilian and Spanish station inventories. The native water treatments include sewer
infrastructure, and the runoff treatment receives the entire recorded
volume. The native sludge treatment begins at receipt.

The same ethanol distribution study specifies useful heat from a 100 kW
light-fuel-oil boiler for storage and station operation. The native boiler
uses its own combustion and efficiency assumptions. The mapping retains
the archived useful megajoules, which differ from the source study's
quantity, and the separate electricity and transport inputs.
The installed-wheel audit verified both demands through the ecoinvent 3.8
migration for all 51 stations. Each station has eight fewer open supplier
links at the 3.12 step.
`Jungbluth and Meili, mineral-oil distribution, tables 9.3 and 9.4 <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2018%20LCI%20of%20storage%20and%20distribution%20for%20oil%20products.pdf>`_,
`Jungbluth et al., ethanol distribution, table 16.36 <https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf>`_,
`Published CLIC archive <https://zenodo.org/records/24278693>`_.

Forty-seven US ethanol station inventories use the same separate rail
freight link by tonne-kilometre. The native US diesel rail inventory
includes fuel, rolling stock and track. Its loading, operational and
infrastructure assumptions are adapted from European rail. The mapping
keeps the archived rail demand and the separately modelled road freight.
`Published CLIC archive <https://zenodo.org/records/24278693>`_,
`US Bureau of Transportation Statistics, Class I freight rail <https://www.bts.gov/content/class-i-rail-freight-fuel-consumption-and-travel>`_.

The three US forest-residue ethanol fermentation inventories buy liquid
ammonia, sodium hydroxide and sulfuric acid by mass. Native conventional
liquid ammonia at the regional storehouse preserves the delivered mass.
It uses European feedstock and delivery assumptions and includes some
oil-based production. A local supplier comparison found that finished
delivery mattered in several impact categories for sodium hydroxide and
sulfuric acid. Both use existing UVEK production and public transport
recipes. Sodium hydroxide is counted by active mass in a 50 percent
solution. The acid is counted by active mass and shipped as concentrated
solution. These recipes carry the solution mass in freight. The production
mix and delivery routes are European proxies for US supply. The first
review covered three forest-residue fermentations, including the economic
and energy allocation and system expansion variants.
`Wang et al., Argonne fuel-cycle report, section 3.8 <https://publications.anl.gov/anlpubs/2007/01/58217.pdf>`_,
`USGS ammonia supply <https://pubs.usgs.gov/periodicals/mcs2026/mcs2026.pdf>`_,
`US EPA chlor-alkali supply chain <https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=P1017BPA.TXT>`_,
`US EPA sulfuric acid supply chain <https://www.epa.gov/system/files/documents/2023-03/Sulfuric%20Acid%20Supply%20Chain%20Profile.pdf>`_.

An installed-wheel replay checked 109 published inventories including
dependencies. The three forest-residue fermentations and their three
station inventories gained full coverage. The audit can replay the complete
forest-residue routes from the three station record IDs, 1484, 1485 and 1486.

The same liquid ammonia and sulfuric acid suppliers cover 38 additional
reviewed US fermentation inventories for grain and lignocellulosic
feedstocks, including scenarios with carbon capture. Thirty-five of the
38 also buy sodium hydroxide on the same active-mass basis in 50 percent
solution. The caustic soda mapping uses the existing European delivery
helper for each successor of the original global market. The conversion
preserves their combined chemical mass. The three forage-sorghum
inventories list ammonia and sulfuric acid only. The approvals cover the
recorded reagent supplies, with the feedstock, allocation and any
separately modelled capture operations carried through as recorded.
The archive replay cleared 146 mapping gaps after the version migrations.
The US forest-residue fermentation with energy allocation and carbon
storage (1482) now passes with its dependencies.
`CLIC corn-stover fermentation inventory and data pedigree <https://clic.psi.ch/datasets/ethanol-production-via-fermentation-from-corn-stover-energy-allocation/>`_,
`CLIC forage-sorghum fermentation inventory <https://clic.psi.ch/datasets/ethanol-production-via-fermentation-from-forage-sorghum-energy-allocation/>`_,
`Humbird et al., US cellulosic ethanol, sections 3.2 and 3.3 <https://www.energy.gov/sites/prod/files/2014/03/f14/47764.pdf>`_.

Ten US feedstock inventories use generic mineral fertilisers. Corn stover
uses them to replace nutrients removed with the harvested residue. The
native nitrogen and potassium stocks keep the recorded kilograms of N and
K₂O equivalent. They use European carrier mixes and regional distribution.
The nitrogen inventory's carrier inputs sum to 0.973 per declared kilogram.
The conversion uses the declared reference quantity. For phosphorus,
the native average inventory counts 1.223 kg of P₂O₅ inputs per kg of
output. The direct mapping uses the native triple superphosphate on its
declared P₂O₅ basis. This is a documented US corn fertiliser and a
published corn-stover proxy. It represents a single carrier and keeps the
recorded phosphorus, separate nitrogen supply and field emissions. The
approvals cover purchases for farming. The sweet-sorghum fermentation's
vinasse credits require a separate assessment of nutrient substitution.
`CLIC corn-stover feedstock inventory <https://clic.psi.ch/datasets/farming-and-supply-of-corn-stover/versions/1.0.0/>`_,
`Argonne corn-stover nutrient replacement, Table 6 <https://publications.anl.gov/anlpubs/2014/02/77595.pdf>`_,
`US corn-stover LCA, supporting Table S22 <https://pstorage-acs-6854636.s3.amazonaws.com/3584319/es100186h_si_001.pdf>`_,
`University of Wisconsin, phosphorus sources for corn <https://corn.agronomy.wisc.edu/Management/pdfs/NCH13.pdf>`_,
`University of Minnesota, potassium sources and corn field trials <https://extension.umn.edu/agriculture/crop-production/nutrient-management-for-minnesota-crops/potassium-for-crop-production>`_.

Four European crop inventories buy unspecified pesticide on the archived
active-ingredient mass basis. UVEK's European regional stock supplies a
generic active ingredient and includes road and rail freight. In the
source-market screen, freight and the separate 1,3-dichloropropene branch
together contribute less than 5% to each of the 16 EF 3.1 midpoint
results. The full supplier results differ materially for several
categories, including human toxicity and water use. The conversion
keeps the recorded pesticide mass and the specific herbicide purchases
recorded separately for corn and rapeseed. The corn supply inventory
passes with all identified dependencies.
`Published CLIC archive, records 1571, 1579, 1582 and 1594 <https://zenodo.org/records/24278693>`_.

Eight US system-expansion inventories describe net electricity
co-production of 0.8 kWh per kilogram of ethanol. The six cellulosic
inventories record a 0.373 kWh credit, sugarcane records 0.974 kWh and
sweet sorghum records 2.833 kWh on that reference basis. The audit records
the conflict at each electricity exchange. The intended net export
quantity still requires confirmation for each scenario. The sorghum
literature uses different power export shares for different plant
configurations. The background electricity mapping covers the supplier,
while the conflict concerns the quantity in the foreground.
Four formerly passing fermentations and their dependent station
inventories are open again.
`Published CLIC archive, records 1454, 1468, 1475, 1483, 1490, 1503, 1510 and 1530 <https://zenodo.org/records/24278693>`_,
`Cai et al., treatment of sorghum ethanol co-products <https://doi.org/10.1186/1754-6834-6-141>`_.

The European wheat grain, maize, sugar beet and rapeseed inventories use
the same three nutrient bases. The conversion uses native regional mineral
nitrogen, triple superphosphate and the native mix of potassium chloride
and sulfate. Triple superphosphate represents the generic phosphate demand
with one carrier. The two native stocks use their own formulations and
distribution. The conversion keeps the recorded nutrient quantities and
separate field emissions. The maize notes name elemental P and K. The
recorded maize inputs instead follow the rounded JRC P₂O₅ and K₂O rows at
the same scale as its nitrogen and seed rows.

The published maize, sugar-beet and rapeseed pesticide amounts are about
one thousandth of the amounts implied by the cited JRC rows at the scales
used by the other crop exchanges. The intended pesticide dose needs
confirmation in all three inventories. These foreground quantity findings
remain open and the audit preserves the published amounts.
`Published CLIC archive, four European crop inventories <https://zenodo.org/records/24278693>`_,
`European Commission JRC, wheat, maize, sugar beet and rapeseed cultivation tables <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC104483/kj1a28349enn.pdf>`_.

The European wheat and sugar beet inventories buy planting seed by fresh
mass from global markets with one producer each. The native Swiss seed
storehouses use their own cultivation, dressing and road freight. The
native beet seed uses a historical preparation proxy for the recorded
coated seed. A separate dressing-package exchange in both source seed
producers contributes less than five percent in each of the 16 EF 3.1
categories screened for their seed supplies. The rapeseed inventory uses
the study's sowing-seed dose under a generic commodity market. The
version migrations split that market into seven suppliers. The native
Swiss planting-seed inventory takes their combined mass and uses its own
production and preparation model.
`European Commission JRC, cultivation tables 86, 130 and 147 <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC104483/kj1a28349enn.pdf>`_,
`Published CLIC archive, wheat, sugar beet and rapeseed seed exchanges <https://zenodo.org/records/24278693>`_.

The European wheat, sugar beet and rapeseed inventories (1571, 1582 and
1594) use the French irrigation market. The Swiss UVEK 2025 sprinkler
service is a medium-confidence proxy for these three purchases. French
equipment surveys show that sprinklers are common on arable land and
document their use on sugar beet. Both suppliers measure water delivered
to the plants in cubic metres and cover pumping and withdrawals. The
Swiss model uses sprinkler equipment, local water sources and its own
pumping energy and efficiency assumptions. The conversion carries over
the recorded irrigation volumes and keeps the separate field water
exchanges. The resulting water balance reflects that combination of
Swiss supply and published CLIC field releases. The equipment actually
used on those fields remains uncertain.
`Published CLIC archive, records 1571, 1582 and 1594 <https://zenodo.org/records/24278693>`_,
`INRAE, French irrigation equipment, Tables 2 and 3 <https://www.inrae.fr/sites/default/files/pdf/Rapport_Efficience_Version_d%C3%A9f_TEXTE%2BANNEXES.pdf>`_,
`Institut Technique de la Betterave, Agreste survey analysis, p. 16 <https://www.itbfr.org/fileadmin/user_upload/PDF/Cahier-central-du-Betteravier-Francais/BF1178-ITB.pdf>`_.

The wheat, sugar beet, rapeseed and Indonesian oil-palm inventories also
record separate fertiliser and pesticide packaging services. Their source
references measure the mass of product packed. One service covers solid
fertiliser sacks and the other covers containers for liquid pesticide.
Both include packaging production, distribution and end-of-life. UVEK's
LDPE packaging film is a factory-gate input for the sacks. The UVEK
blow-moulding process models conversion and requires a separate plastic
input. These supplier records use a kilogram of packaging material or
material processed. Public sack specifications give different tare
weights and construction for different capacities and uses. A helper
would need a representative packaging mass per kilogram of product
packed, a delivery scenario and a collection and treatment route for
the reviewed crops. The pesticide case also needs a defensible
connection between the formulated liquid and the mass recorded in CLIC.
`ecoinvent 3.6 change report, section 3.4 <https://forum.ecoinvent.org/files/change_report_v3_6_20190912.pdf>`_,
`Valipac, industrial packaging reference weights, pp. 8 and 17 <https://valipac.academy/wp-content/uploads/2023/02/panorama-des-poids-de-reference-des-emballages-industriels-fr.pdf>`_,
`YaraVita packaging examples, p. 8 <https://pre.yara.us/contentassets/d0478ec476584eb4af4e0c38b27b29bb/factory-to-field-properties-and-handling-of-yaravita-products.pdf>`_,
`CropLife Europe, collection and recycling of pesticide containers <https://croplifeeurope.eu/circular-economy/>`_.

Five feedstock inventories purchase finished LDPE packaging film. The
native European film includes inbound freight and extrusion. It ends at
the factory gate. Finished-film transport was a small contributor to the
source film's screened impacts. The scoped link keeps the film mass and
the separate field-to-plant haulage and losses. In the corn-stover
technosphere screen, the combined supplier changes had material effects
in several categories, including climate, freshwater ecotoxicity and
resource use. That screen covers background inputs. Field emissions are
recorded separately in the foreground. The installed-wheel audit verifies
the corn-stover feedstock, its three fermentation variants and their three
fuel-station inventories (1500–1506) with their dependencies.

The European wheat-straw inventory buys delivered low-voltage electricity
and diesel. The native European grid includes the main source countries,
including the United Kingdom, and keeps voltage transformation, losses and
distribution. Its mix also includes Switzerland and Russia and omits some
smaller countries from the source mix. The same link applies to five
other inventories that buy this generic grid service for hydrogen
compression, hydrometallurgical recycling or smartphone operation.
The native European diesel inventory includes biodiesel blending and
distribution. It preserves the published fuel mass and the boundary for
fuel supply. The straw inventory's field flows and lorry freight stay as
recorded. The installed-wheel audit verified the straw supply with all
its dependencies.
`Published CLIC archive, wheat-straw supply and European electricity exchanges <https://zenodo.org/records/24278693>`_.

The wheat-straw fermentation buys ammonium sulfate by compound mass.
Each kilogram maps to 0.212 kg of nitrogen in the native regional-stock
inventory for the same salt. The native stock uses its own allocation,
distribution and rounded commercial grade. The native European magnesium
sulfate, liquid sulfur dioxide and sodium chloride powder processes keep
the recorded chemical masses and end at the plant gate. Their combined
omitted delivery contributed less than five percent in each of the 16 EF
3.1 categories screened for the recorded direct background inputs.
The conversion also uses the existing calcium chloride supply and
transoceanic tanker, and the delivered European caustic soda helper for
all three regional successors. It preserves the active sodium hydroxide
mass and the separate sea, road, rail and inland waterway freight. The
fermentation and its fuelling-station inventory pass with their dependencies.
`Published CLIC archive, wheat-straw fermentation inventory <https://zenodo.org/records/24278693>`_,
`European Commission JRC, straw-to-ethanol inventory, Table 277 <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC104483/kj1a28349enn.pdf>`_,
`NIST, ammonium sulfate formula and molecular weight <https://webbook.nist.gov/cgi/cbook.cgi?ID=C7783202&Mask=1>`_.

Nineteen US fermentation inventories buy liquid urea-ammonium nitrate
by kilogram of solution. The source market describes the conventional
30-0-0 grade. One kilogram of that grade maps to 0.30 kg of nitrogen
from the existing UVEK regional stock. UVEK models a 32 percent solution
and uses European production and distribution. Its simplified inventory
uses ammonia and nitric acid and leaves the carbon dioxide handoff to
urea synthesis implicit. The link approximates the original liquid
product on its nitrogen basis. The local comparison showed differences in
water use and ionising radiation for the supplier. The change had a small
effect on the screened background inputs for the four representative
fermentation inventories.
`US International Trade Commission, UAN grades and production, pp. I-12–I-15 <https://www.usitc.gov/publications/701_731/pub5338.pdf>`_,
`Public source market product description <https://ecoquery.ecoinvent.org/3.11/undefined/dataset/106863>`_,
`Original agricultural supplier lineage <https://ecoquery.ecoinvent.org/3.3/cutoff/dataset/7528>`_.

Twenty-eight US bioethanol inventories use whey-derived fodder yeast as
a proxy for fermentation yeast. The underlying whey process describes
yeast paste, and its market supplies that paste by product mass. The 3.8
product properties apply a generic dried-protein assumption.
The original whey study documents the wet paste, and the later release
updated the whey co-product properties. The direct link uses the native
Swiss whey yeast paste at the fermentation plant and preserves the
positive kilograms. This keeps the foreground's existing proxy for an
unspecified yeast strain and activity. It uses Swiss supply and native
co-product allocation and leaves out the global market's final delivery.
The impact screen for the identifiable background inputs found supplier
differences across several categories.
`CLIC sweet-sorghum inventory <https://clic.psi.ch/datasets/ethanol-production-via-fermentation-from-sweet-sorghum-energy-allocation/>`_,
`Life Cycle Inventories of Bioenergy, sections 14.7.7–14.7.8 <https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf>`_,
`Ecoinvent 3.11 change report, section 3.2.4.3 <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf>`_.

The US grain-sorghum ethanol inventory credits the crude protein
displaced by its distillers grains. The workbook already records that
credit in kilograms of crude protein. The direct link keeps the negative
sign and uses 1 kg of native US soybean meal for every 0.44 kg of crude
protein credited. The UVEK dataset includes hulls. The 44 percent
as-sold value is a commercial grade assumption, and the proxy covers
the protein credit at the oil mill. The original market represents a
global mixture of feeds. The approval is scoped to the fermentation
inventory and the fuelling station inherits its result.
`Published CLIC archive <https://zenodo.org/records/24278693>`_,
`NOPA soybean meal specifications, rule 2, section 3 <https://www.nopa.org/wp-content/uploads/2020/10/NOPA-SBM-Trading-Rules_effective-October-1-2020.pdf>`_,
`US soybean processor's description of the 44 percent grade <https://www.sec.gov/Archives/edgar/data/1378684/000091205701544422/a2066153zs-4.htm>`_,
`Sorghum distillers grains feeding trial <https://agrocienciauruguay.uy/index.php/agrociencia/article/download/981/1684?inline=1>`_.

Three US corn-ethanol system-expansion inventories use the same crude
protein credit for distillers grains. The existing UVEK soybean meal
mapping preserves the negative sign and the positive protein content
represented by the credited mass. The same corn inventories also claim
a one-for-one credit for refined vegetable oil. A shared helper uses
UVEK US soybean oil from the mill and the public survey of 27 co-located
US refineries for the remaining refining stage. This models the
foreground's specified refined-oil credit with virgin soybean oil.
Distillers corn oil and soybean oil are both feedstocks for renewable
fuels. The survey includes both degummed and un-degummed crude oil, and
the UVEK mill supplies degummed oil. The helper assumes gross fuel units
in the survey and uses IPCC defaults for their net energy. European
furnace, bentonite and wastewater treatment datasets approximate
the refining operations. The proxy ends at the co-located refinery gate.
The corn ethanol inventory without capture and its fuelling station
pass the technical link checks with their dependencies. A separate
carbon-balance review covers the nine fermentation inventories
(1541–1549) and their nine downstream fuelling records. GREET 2020
Table 1 gives 0.72 kg of fermentation carbon dioxide per kg ethanol for
dry milling with oil extraction. At 97.5 percent capture the benchmark
is about 0.70 kg captured per kg ethanol. The published system-expansion
inventories use about 2.96 kg of gross fermentation carbon dioxide and
2.89 kg captured per declared kg ethanol. The other allocation variants
also imply higher gross amounts, and each capture pair uses the same
gross quantity as its corresponding uncaptured inventory.

The reuse scenario explicitly credits displaced liquid carbon dioxide.
Native UVEK liquid carbon dioxide supplies that product. Its approval
requires confirmation of the quantity basis for the credit. The storage
scenario has a separate storage service and records a positive chemical
industry carbon dioxide demand of 1.86 kg per kg ethanol, labelled as
co-production even though its description refers to a displacement
credit. Confirm the original normalization and the intended storage
exchange before changing either amount or approving the remaining
supplier links. Existing technical link results retain the published
inventory quantities.
`Published CLIC archive, records 1543, 1546 and 1549 <https://zenodo.org/records/24278693>`_,
`CLIC corn ethanol with carbon capture and reuse <https://clic.psi.ch/datasets/ethanol-production-via-fermentation-from-corn-with-carbon-capture-and-reuse-system-expansion/>`_,
`CLIC corn ethanol with carbon capture and storage <https://clic.psi.ch/datasets/ethanol-production-via-fermentation-from-corn-with-carbon-capture-and-storage-system-expansion/>`_,
`Argonne GREET 2020 carbon balance, Table 1 <https://publications.anl.gov/anlpubs/2020/10/163298.pdf>`_,
`NOPA and United Soybean Board refinery inventory, Table 7.1 <https://www.nopa.org/wp-content/uploads/2024/02/2024-US-Soy-LCA-Study_PEER-REVIEW-FINAL.pdf>`_,
`Argonne GREET refinery inventory and fuel pathways <https://publications.anl.gov/anlpubs/2025/02/193611.pdf>`_,
`USDA distillers grains substitution study <https://www.ers.usda.gov/media/9423/fds-11i01.pdf>`_.

Nineteen US and Brazilian fermentation inventories use the generic enzyme
supplier for cellulase. The source versions model kilograms of enzyme
material before dilution. Fourteen dose notes cite the rate for integrated
sugarcane ethanol. Their stored masses exceed the amounts implied by that
rate. Five system-expansion cases closely match the separate GREET dose in
the same report. The audit preserves the published amounts and flags the
notes for review.
`IEA Bioenergy Task 39, Tables 7 and 10 <https://www.ieabioenergy.com/wp-content/uploads/2020/11/Task-39-Phase-2.2-Ethanol-2G-Comparison-of-Biofuel-Life-Cycle-Analysis-Tools.pdf>`_.

Cellulase is the last observed mapping gap for 32 inventories. The public
USLCI Celluclast record encodes characterized impact equivalents in
its emissions exchanges. A UVEK helper needs a physical manufacturing
inventory. NREL documents an on-site process on a protein basis. A helper
based on that process still needs verified supplies for the glucose and
corn steep liquor and a documented heat and cooling boundary.
`USLCI Celluclast record <https://www.lcacommons.gov/lca-collaboration/National_Renewable_Energy_Laboratory/USLCI_Database_Public/dataset/PROCESS/3dd59224-ecba-3fb1-a2c9-9c01947b08b1>`_,
`NREL cellulase design, section 3.4 <https://www.energy.gov/sites/prod/files/2014/03/f14/47764.pdf>`_,
`FeedPrint corn steeping and concentration, Tables 27–28 <https://edepot.wur.nl/254098>`_.

The September 2026 Canadian Fuel LCA Model distinguishes one kilogram
of cellulase protein from one kilogram of commercial solution at about
20% protein. Its published cellulase, glucose and corn steep liquor
records contain greenhouse gas totals and describe the physical inputs
in prose. They can be used to compare climate results. Building a UVEK
helper requires the underlying exchanges to avoid counting the
upstream emissions twice.

UVEK 2025 has maize starch and US corn at the farm. It has no dedicated
glucose or corn steep liquor supplier. The Dunn glucose estimate leaves
purification and concentration utilities unquantified and gives a
starch-per-litre basis that needs verification. The newer US wet-mill
survey covers finished dextrose and includes amylases and filtering
carbon, for which exact UVEK links are still missing. Olofsson et al.
describe an alternative enzyme process using added molasses. The
study publishes whole-plant totals for that case. Its detailed
workbook covers the separate case using only pretreated wood liquor
as the main carbon source for the enzyme stage. The alternative
still needs a separately quantified supply on the protein basis.
`Canada Fuel LCA Model database and methodology, September 2026 <https://www.canada.ca/en/environment-climate-change/services/managing-pollution/fuel-life-cycle-assessment-model.html>`_,
`Dunn et al., glucose calculation in the supporting information <https://doi.org/10.1007/s10529-012-1057-6>`_,
`Do et al., US wet-mill survey, Table 1 <https://doi.org/10.1021/acssuschemeng.4c09569>`_,
`Olofsson et al., integrated cellulase cases and additional files 1–2 <https://doi.org/10.1186/s13068-017-0733-0>`_.

Eleven crop inventories buy soil-liming capacity by kilogram of calcium
carbonate equivalent. The native Netstal mill represents the supply of
ground agricultural limestone. Its agricultural-grade specification gives
about 94 percent calcium carbonate equivalent from the calcium and
magnesium carbonates. One nominal kilogram of carbonate equivalent
therefore maps to about 1.06 kg of milled product. The willow and
eucalyptus cases instead buy bulk limestone by product mass, which maps at
one-to-one. Their legacy ``lime`` exchange resolves to the milled limestone
market through the version migrations. The single mill uses Swiss
production and ends at the factory gate. The original liming market
includes other materials, recovery and delivery. The supplier comparison
shows significant differences for the liming input itself. In the checked
crop backgrounds, larger differences were concentrated in the resource
category for poplar and in resource use and ionising radiation for willow.
The foreground's liming amounts and separate field operations retain their
recorded basis.
`Netstal agricultural limestone specification <https://www.kfn.ch/fileadmin/Dateiliste/7_Downloads/Technische_Merkblaetter/nekafor15_E.pdf>`_,
`University of Wisconsin, choosing liming materials <https://corn.agronomy.wisc.edu/Management/pdfs/a3671.pdf>`_,
`European Commission, biofuel cultivation and liming, section 3.10 <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC104483/kj1a28349enn.pdf>`_,
`Embrapa, limestone in sugarcane cultivation <https://www.alice.cnptia.embrapa.br/alice/bitstream/doc/1151210/1/PC-Coeficientes-tecnicos-Mostra-2022.pdf>`_.

Six US sugarcane fermentation inventories (1508–1513) record about
0.80 kg of generic lime per tonne of cane. CA-GREET documents a comparable
dose of quicklime for adjusting the pH of the crushed cane juice after
hydrating the reagent at the mill. The exact source of the recorded dose
and the purchased grade are unconfirmed. The scoped mapping uses native
Swiss bulk milled quicklime by kilogram. This supplier ends at the factory
gate and represents Swiss production. The mapping keeps the recorded lime
mass, the separately recorded water and the cane supply.
`CLIC public inventory <https://clic.psi.ch/datasets/ethanol-production-via-fermentation-from-sugarcane-system-expansion/>`_,
`California Air Resources Board, CA-GREET 3.0, Table 26 <https://ww2.arb.ca.gov/sites/default/files/classic/fuels/lcfs/ca-greet/cagreet_supp_doc_clean.pdf>`_,
`Netstal quicklime for food processing <https://www.kfn.ch/en/markets-solutions/food-medicine/>`_.

Four of these CLIC records (1510–1513) contain water quantities that
differ from the rate in their common source note. The link audit
preserves the published quantities. Their intended water basis still
needs confirmation from the foreground publisher.
`Martinelli et al., water use in sugar and ethanol mills <https://doi.org/10.4236/jsbs.2013.32019>`_.

Seven US crop inventories record ground spraying by hectare treated.
Six also record mineral fertiliser spreading by hectare. The archive
traces these services to field operations in existing crop models and
records nutrient purchases and farm diesel separately. The UVEK field
sprayer and 500-litre broadcaster each include equipment, fuel and
exhaust. Their reference is one hectare of the recorded operation.
They exclude the materials being applied. The Swiss equipment and fuel
supply stand in for a wider mix of field machinery. The original
broadcast market includes a regional model that describes manure
loading. The approval covers the reviewed mineral crop fertilising
only. It keeps each area's positive demand and the original nutrient,
diesel and field exchanges. The conversion leaves any overlap between
reported farm diesel and fuel inside existing field services open for
review of the source foreground.

The midpoint comparison showed larger changes per hectare, especially
for the sprayer. At the archived areas, the combined change remained
under one fifth of the screened technosphere background in every
category for these seven crops. The screen used the suppliers it could
match by exact identity and excluded direct field emissions. These
approvals clear 13 field-service links. Each of the crop inventories
still has other open supplier checks.
`CLIC miscanthus inventory and field-work notes <https://clic.psi.ch/datasets/farming-and-supply-of-miscanthus/>`_,
`Iowa State University Extension farm operations survey, page 2 <https://www.extension.iastate.edu/dubuque/files/documents/2023%20Iowa%20Farm%20Custom%20Rate%20Survey.pdf>`_.

The archived poplar, willow and miscanthus inventories buy Swiss
integrated-production sugar beet seed. The underlying willow and
miscanthus inventories use that seed to stand in for oil radish sown
after plantation clearing to suppress regrowth. Both source and UVEK
declare one fresh kilogram of prepared sugar beet seed. The direct
mapping keeps that quantity, the original cover-crop proxy and the
separate operations. UVEK models its own crop supply, dressing and
regional haulage. The mapping applies only to the three reviewed
crop inventories.

The US corn supply inventory lists a separate 400-mile rail leg.
The recorded tonne-kilometres already reflect that distance.
It uses the same scoped UVEK diesel rail supplier as the reviewed US
fuel-station inventories. This supplier includes traction, rolling stock
and track and uses European assumptions for their operation and loading.
The native mapping also keeps the separate road and barge legs.
`CLIC corn supply inventory <https://clic.psi.ch/datasets/farming-and-supply-of-corn/>`_,
`US EPA SmartWay rail freight modelling, section 3.1 <https://www.epa.gov/sites/default/files/2018-06/documents/420b18030.pdf>`_.

The poplar, US corn and two sugarcane inventories buy pyrethroid
insecticide by kilogram of active ingredient. The native UVEK
inventory represents insecticide synthesis and regional distribution
with a wider mix of active ingredients. The AusAgLCI method uses
this class-level proxy for the production of several pyrethroids.
The scoped mapping keeps the active-ingredient mass, field operations
and separately reported emissions. In the local comparison, some
supplier-level midpoint scores differed considerably. At the archived
amounts, the difference remained below one fifth of the screened
technosphere background in every category for the four crops. The
screen uses the suppliers it can match by exact identity and excludes
direct field emissions. It supports a medium-confidence supply proxy.
`AusAgLCI agricultural methodology, Table 46, pp. 58–61 <https://auslci.com.au/Documents/AusLCI%20agriculture%20methodology%20report%20GRDCV1_9.pdf>`_.

Both US and European corn supply inventories buy conditioned maize
seed for sowing. The Swiss UVEK regional storehouse takes cultivated
seed and includes conditioning and distribution. The source and target
declare fresh mass with the same maximum moisture content, so the links
keep the recorded kilograms. Cultivation, seed treatment and freight
follow the Swiss model. The foregrounds keep their separate field
operations.
`CLIC European corn supply inventory <https://clic.psi.ch/datasets/farming-and-supply-of-corn-2/versions/1.0.0/>`_,
`Iowa State University Seed Laboratory, maize seed conditioning <https://seedlab.iastate.edu/event/2026/seed-corn-conditioning-august>`_.

Five US corn, sorghum and sugarcane inventories buy irrigation by
cubic metre supplied to the plants. They report evaporation and
returns to surface water and groundwater as separate field flows.
The native Swiss sprinkler service covers water withdrawal, pumping
and infrastructure. The conversion keeps the recorded irrigation
volume and field flows. The USDA survey reports that pressure
systems supply most irrigation water for US grain corn and grain
sorghum. The native sprinkler represents a single method in place
of the source market's mix of sprinkler, gravity and drip systems.

The local balance check found positive net water consumption with
both the original market and the Swiss sprinkler in all five
inventories. Four had broadly balanced withdrawals and listed
releases. The published forage-sorghum inventory had a residual
under both suppliers. The UVEK process labelled US includes its own
water return, which would overlap the foreground and produce
negative net consumption in four cases. The Swiss mapping carries
Swiss water sourcing, pumping and infrastructure. The midpoint
screen showed material water-use and ionising-radiation differences
in the background inputs of all five crops. US water-scarcity
interpretation still requires local sourcing and characterisation.
`USDA Irrigation and Water Management Survey, Table 39 <https://www.nass.usda.gov/Publications/AgCensus/2022/Online_Resources/Farm_and_Ranch_Irrigation_Survey/fris_2_039_039.pdf>`_,
`Source irrigation market and technology scope <https://support.ecoinvent.org/water-supply>`_,
`Carbotech modelling of irrigation for the Swiss federal inventory <https://carbotech.ch/en/projekte/oekobilanz-verschiedener-anbauarten/>`_.

Five US corn, sorghum and sugarcane inventories also record gasoline
burned in farm machinery. Their energy demand is measured on the fuel's
lower heating value. One shared helper supplies that function with
native Swiss fossil petrol at regional storage and US farm-equipment
air emissions. The IPCC motor gasoline heating value gives the fuel
mass for one megajoule. The helper covers combustion and fuel-related
operating emissions. The original link included a trailer-wear model.
The helper covers engine and fuel operation, with other operations
recorded in the foreground.

Sum the 2020 US National Emissions Inventory's annual nonroad records
whose source classification codes start with ``22600050`` or
``22650050``. Convert US short tons and pounds to kilograms before
taking each pollutant's mass relative to the reported carbon dioxide.
EPA's nonroad model deducts exhaust hydrocarbon carbon when reporting
carbon dioxide. Infer the fuel carbon per kilogram of reported carbon
dioxide using the reported methane and volatile organics as an
approximation for that deduction. Divide the IPCC fuel carbon per
megajoule by this value to scale the pollutant ratios. For direct
exhaust carbon dioxide, deduct the carbon in carbon monoxide, methane,
volatile organics and particulate carbon from the fuel carbon.
The residual volatile-organics mixture uses an assumed carbon mass
fraction of 85 percent.
The difference between reported PM10 and PM2.5 totals supplies the
coarse particle flow. Remove separately modelled volatile compounds
from the aggregate volatile-organics exchange. Use the EPA's
agricultural two- and four-stroke nitrous oxide factors, weighted by the
corresponding carbon dioxide totals.
The read-only comparison showed substantial differences for the fuel
service in particulate matter, human toxicity, ionising radiation and
water use. At the recorded fuel demand, the change stayed below one
fifth of the screened background inputs in all five crops. The screen
excludes foreground emissions and inputs with unresolved legacy names.
`US EPA 2020 nonroad emissions data <https://www.epa.gov/air-emissions-inventories/2020-nei-supporting-data-and-summaries>`_,
`US EPA nonroad methodology <https://www.epa.gov/system/files/documents/2023-01/NEI2020_TSD_Section4_Nonroad.pdf>`_,
`US EPA spark-ignition emission factors, pp. 16–17 <https://nepis.epa.gov/Exe/ZyPURL.cgi?Dockey=P10081YF.TXT>`_,
`US EPA greenhouse gas inventory annex, Table A-91 <https://www.epa.gov/system/files/documents/2022-04/us-ghg-inventory-2022-annex-3-additional-source-or-sink-categories-part-a.pdf>`_,
`IPCC motor gasoline energy and carbon defaults, Tables 1.2 and 1.3 <https://www.ipcc-nggip.iges.or.jp/public/2006gl/pdf/2_Volume2/V2_1_Ch1_Introduction.pdf>`_.

Six European post-combustion capture recipes (6, 8, 9, 12, 14 and 15)
cite RECCS 2007 for their sodium hydroxide dose. The source report gives
0.152 kg NaOH per tonne of captured carbon dioxide. The archive records
0.304 kg per tonne against a product named on an active-mass basis. At
50 percent concentration, that archive quantity would match the source
report if counted as solution mass. Confirm which quantity the foreground
author intended before using the active-mass delivery helper for those
recipes. The synthetic-natural-gas capture service (2951) cites the same
source and records the same dose. The revised wood-power capture service
(1796) also traces the same dose to RECCS via Volkart et al. Keep these
eight quantities pending that review.
`RECCS final report, chapter 10 <https://wupperinst.org/uploads/tx_wupperinst/RECCS_Endbericht_03_Kap9-13.pdf>`_,
`CLIC wood-power capture inventory, sodium hydroxide input <https://clic.psi.ch/datasets/carbon-dioxide-captured-at-wood-burning-power-plant-20-mw-post-pipeline-200km-storage-1000m/>`_.

Six European electricity-generation inventories form three matched pairs
for hard coal, lignite and natural gas, each with and without carbon
capture. Within each pair, the workbook records the same positive caustic
soda input to electricity generation. The scenarios with capture link
their capture services separately. The archived caustic soda product
counts active mass supplied in 50 percent solution. Reuse the existing
European delivery model for all three regional successors of the global
market and keep the total recorded active mass. The model uses European
membrane-cell production and road and rail delivery. The four
biomethane and synthetic-natural-gas generation inventories (1614, 2092,
2949 and 2950) use the same generation dose as the natural-gas pair.
They now reuse the delivered supply. Their decarbonised process-water
purchases use the native European plant. Each source market supplies the
output of one decarbonisation plant. UVEK uses its own lime, acid,
coagulant, freight and waste management model. The conversion keeps the
water mass and the separately modelled fuel and carbon capture services.
`Published CLIC archive, electricity-generation inventories <https://zenodo.org/records/24278693>`_.

The biomethane upgrading inventory reuses European delivered
monoethanolamine for solvent make-up. It retains the separately recorded
water and monoethanolamine releases. The linked potassium iodide
preparation uses native European iodine, active potassium hydroxide and
chemical production equipment stock. The source construction markets and
the native equipment stock share the same kilogram reference. The
native iodine inventory represents brine processing at the plant.
These links keep the archived reagent masses. The iodine and alkali
doses are consistent with an approximate two-to-one molar ratio. The
archived input totals and the stated 2% potassium iodide output still
need a separate formulation balance.
`Published CLIC biomethane upgrading inventory <https://clic.psi.ch/datasets/biomethane-production-from-biogas-upgrading-using-amine-scrubbing/versions/1.0.0/>`_,
`Published CLIC potassium iodide solution inventory <https://clic.psi.ch/datasets/production-of-2-wt-potassium-iodide-solution/versions/1.0.1/>`_.

The NMC111, NMC811, NMC622, NMC532 and NMC955 hydroxide recipes use
caustic soda for mixed-metal hydroxide precipitation. Their doses are
consistent with about two moles of active sodium hydroxide per mole of
hydroxide product. The approved European delivery helper counts the same
active mass and transports the full 50 percent solution. It uses European
membrane-cell production and freight as a proxy for the generic supply.
The conversion retains the combined amount across any regional branches
introduced by the ecoinvent release migrations. It also retains the
individual foreground doses and separately recorded chemical inputs and
releases in each precursor recipe.
`Published CLIC archive, records 1218, 1228, 1272, 1273 and 1295 <https://zenodo.org/records/24278693>`_,
`CLIC NMC811 hydroxide inventory <https://clic.psi.ch/datasets/nmc811-hydroxide/versions/1.0.2/>`_.

Two direct mappings apply to specific material inputs in the electrolysis
equipment chain. The physical-vapour-transport wafer inventory models its
powder input with generic Acheson silicon carbide. The European UVEK plant
is a proxy for that material by kilogram. The silicon nitride inventory
uses generic metallurgical-grade silicon to represent feedstock for idealised
nitridation. The Asia-Pacific UVEK plant supplies that grade by kilogram.
Both links use plant-gate inventories and omit the original market's delivery
to the user. The foregrounds retain their original material demands and
manufacturing assumptions.
`CLIC silicon carbide wafer <https://clic.psi.ch/datasets/silicon-carbide-wafer-production-physical-vapour-transport/>`_,
`Arvidsson and Molander <https://doi.org/10.1111/jiec.12526>`_,
`CLIC silicon nitride <https://clic.psi.ch/datasets/silicon-nitride-production-for-power-modules/>`_.

Thirty-five European capture, hydrogen and methanol inventories use the
same four-tank installation as a generic infrastructure input. The native
Swiss inventory preserves the physical installation and the original
allocated demand. It uses Swiss construction and freight assumptions and
sends decommissioned concrete to final disposal where ecoinvent uses sorting
or recycling. The biomass-methanol supply inventory also uses the Swiss
plant-gate process named in the original Power-to-X study. It preserves the
separately recorded storage and truck delivery. The supply inventory passes
against UVEK 2025 with both links in place. The other inventories with these
scoped approvals can still have additional open links.
`Volkart et al., European carbon capture study <https://doi.org/10.1016/j.ijggc.2013.03.003>`_,
`Antonini et al., wood gasification <https://doi.org/10.1039/D0SE01637C>`_,
`PSI residential Power-to-X report <https://www.aramis.admin.ch/Default?DocumentID=74171&Load=true>`_.

The methane-pyrolysis inventory uses three of the equipment inputs specified
in Table 22 of the original Power-to-X study. UVEK's regional palladium
supply provides the metal for the membrane. Its silicon carbide plant
provides the burner material. Its 4 kW screw compressor supplies the
equipment proxy, with compression electricity recorded separately.
The conversion preserves the two material masses and the fraction of one
equipment unit. UVEK uses older palladium sourcing and recycling, plant-gate
silicon carbide supply, and a compressor inventory with fewer metal-waste
and circuit-board treatment steps. The CLIC foreground retains its own
allocation between hydrogen and carbon.
`Sacchi and Bauer, Section 2.4.1 and Table 22 <https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf>`_,
`CLIC methane-pyrolysis inventory <https://clic.psi.ch/datasets/hydrogen-production-gaseous-100-bar-from-methane-pyrolysis/>`_.

The polyacrylonitrile inventory uses the acrylic acid, acrylonitrile
and methyl acrylate suppliers named in the original Power-to-X model.
They provide the same monomers by kilogram, use their own production
assumptions and stop at the plant gate. The existing ecoinvent release
migrations split methyl acrylate into two supplier branches. Both now
use the same native plant for the polymerisation and fibre-forming
inventories. The conversion preserves each branch and their combined
methyl acrylate mass.

Five carbon fibre stages use the native chemical plant heat service for
their steam link. The CLIC inventories express the steam utility in
megajoules. The UVEK counterpart records steam by mass. The mapping
keeps the CLIC energy demand and uses the native useful-heat model,
which has its own fuel mix and steam-system water balance.
`Sacchi and Bauer, Table 35 <https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf>`_,
`Benitez et al., section III.1 <https://juser.fz-juelich.de/record/878557/>`_,
`CLIC polyacrylonitrile inventory <https://clic.psi.ch/datasets/polyacrylonitrile-production-pan-by-polymerisation/>`_.

The Toray fibre stages use the bulk materials and utilities named in the
original Power-to-X inventory. The conversion keeps repeated air and glycol
demands separate. The fibre stages use the native 10 bar gauge compressor
at its outlet, while solvent recovery uses the model with the supply
network. The outlet model omits distribution and uses its own efficiency
and electricity assumptions. The conversion retains the existing delivery
model for the European glycol branch. The approved DMSO, permanganate,
silicone, ammonium bicarbonate and liquid epoxy plants preserve the
published material masses and use their own production and delivery
boundaries. Purchased DMSO remains a separate input to the solvent recovery
inventory.

The fibre preparation stage sends its residual wastewater to the Swiss
class 1 plant named in Table 35. It keeps the published volume and uses
positive treatment demand. The original study models solvent recovery
separately. The Swiss municipal model uses average influent, discharge
and sludge assumptions.
`Sacchi and Bauer, Table 35 <https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf>`_,
`Benitez et al., section III.1 <https://juser.fz-juelich.de/record/878557/>`_,
`Doka, wastewater treatment inventory <https://www.doka.ch/13_IV_WastewaterTreatment.pdf>`_.

The CLIC HDPE-lined truck hydrogen tank uses the existing European UVEK
flexible polyurethane foam plant. The published bill of materials gives a
foam mass without specifying a grade or density. The conversion keeps that
mass. UVEK models one TDI-polyol formulation and ends at the factory gate,
with finished-foam distribution outside its boundary. Approval applies to
this tank inventory.
`CLIC HDPE-lined hydrogen tank, inventory details <https://clic.psi.ch/datasets/fuel-tank-compressed-hydrogen-gas-700bar-with-hdpe-liner/versions/1.0.1/>`_.

The 350-bar truck cylinder and three legacy bicycle inventories now
use the same native flexible foam. The cylinder retains its separately
specified liner, reinforced composite and fittings. The flexible foam
plant supplies the recorded mass with its own formulation.

The battery-free electric-bicycle maintenance inventory (3147) uses
the synthetic-rubber purchase and municipal rubber incineration from its
exact UVEK counterpart. The technical EPDM stock carries the archived
generic rubber allowance. The Swiss treatment uses its own combustion
and residue assumptions. The conversion preserves the two masses and
changes the waste sign into a positive treatment demand. The maintenance
inventory passes with its identified dependencies.
`Published CLIC archive, record 3147 <https://zenodo.org/records/24278693>`_.

The CLIC road fuel-cell auxiliary inventory uses the European UVEK HDPE,
polypropylene and cast iron plants listed in the related PEM fuel-cell study.
The release migrations split the historical polymer purchases across regions.
All branches keep their mass and link to the corresponding European plant.
UVEK uses its own production mix and ends at the plant gate. The CLIC
material quantities and separately recorded manufacturing demands remain.
`CLIC road fuel-cell auxiliaries <https://clic.psi.ch/datasets/fuel-cell-balance-of-plant-production-road-vehicle/>`_,
`Sacchi and Bauer, Table 49 <https://www.psi.ch/en/media/97706/download?attachment=>`_.

The stationary 1 kWe PEM balance of plant buys the same cast iron and
polypropylene quantities as its exact UVEK counterpart. BrightPath uses
the same native foundry and resin plant and preserves the separately
recorded fabrication. Nine other plant and pump inventories use the
native foundry for their generic cast-iron purchases. UVEK uses its own
metallic charge and utilities and ends at the factory gate. The PEM
assembly still depends on the membrane's metallic-sodium supplier.
`Published CLIC archive, balance of plant and cast-iron purchases <https://zenodo.org/records/24278693>`_.

The fuel-cell adhesive film inventory uses the native amorphous PET plant and
the German adhesive-for-metals plant. The latter supplies a filled epoxy and
serves as the published generic bonding proxy. The conversion keeps the PET,
adhesive and film-forming demands separate. The native material inventories
end at the plant gate. Mori et al. identify PET film with glue, and the CLIC
inventory supplies its own engineering split between the two materials.
`CLIC PET adhesive film <https://clic.psi.ch/datasets/polyethylene-terephthalate-adhesive-film-production-for-fuel-cells/versions/1.0.0/>`_,
`Mori et al., Table 1 <https://doi.org/10.1016/j.ijhydene.2023.05.255>`_.

The CLIC PEM fuel-cell stack uses the carbon black plant and platinum stock
listed for the related UVEK PEM stack. The conversion retains the CLIC
quantities and uses the native supply mixes and delivery boundaries. It also
uses the native silicone production average for the archived sealing input,
refined copper for the archived copper proxy, and finished injection-moulded
glass-filled polyamide. The silicone represents a mix of products including
sealants, and copper supply ends before wire drawing. The stack's direct links
pass validation.
`CLIC PEM stack <https://clic.psi.ch/datasets/fuel-cell-stack-production-1-kwe-proton-exchange-membrane-pem/versions/1.0.1/>`_,
`Mori et al., stack material list <https://doi.org/10.1016/j.ijhydene.2023.05.255>`_,
`Sacchi and Bauer, UVEK stack in Table 49 <https://www.aramis.admin.ch/Default?DocumentID=74171&Load=true>`_.

The existing European silicone production average also supplies the
generic silicone in eleven power modules, converters, and aircraft
power-electronics and charging inventories. The conversion retains
the mass used for potting and other documented component manufacture.
The original market's finished-product freight accounted for at most
10% in each screened EF 3.1 category. The generic mixture represents
the CLIC material proxy and gives no basis for a specialised oil or
medical silicone formulation.

Further scoped approvals use three existing suppliers. The platinum
stock covers the recorded catalyst material in two hydrogen-carrier
auxiliaries, a PEM electrolyzer and two aircraft fuel-cell plants. It also
covers the separate platinum purchase in the dry combustion equipment
inventory. The native stock uses its own primary and recovered platinum
shares and delivery. The silicone production average covers the generic
material recorded for the solar field, road electronics and aircraft
oxygen masks. The lorry inverter keeps its potting materials and
thermal-interface oil as separate exchanges. The native blend represents
the foreground's generic proxy. Finally, native dry sodium carbonate
supplies two carbonate precipitation inventories and the Mountain Pass
aqueous flotation recipe. The native carbonate uses the modified Solvay
route and ends before densification and delivery.
`CLIC hydrogenation inventory <https://clic.psi.ch/datasets/hydrogenation-of-hydrogen/>`_,
`Original solar field material inventory <https://doi.org/10.1016/j.est.2022.105219>`_,
`Chalmers inverter inventory <https://cpmdatabase.cpm.chalmers.se/Scripts/sheet.asp?ActId=JT-2017-06-26-43>`_,
`CLIC nickel carbonate inventory <https://clic.psi.ch/datasets/nickel-carbonate-production/versions/1.0.0/>`_,
`RAWCLIC rare earth workbook <https://zenodo.org/records/15075067/files/RE_LCIs_BW_Final_v3.xlsx>`_.

Three legacy battery hardware records and two aircraft charging plugs
use the native moulded glass-filled polyamide. It includes moulding and
uses UVEK's glass loading and factory utilities. The source market's
delivery exceeded 10% of the carcinogenic human toxicity midpoint.
The native plant ends at the factory gate. The conversion preserves
the purchased mass and separate foreground processing.
`Published CLIC archive, silicone and glass-filled polyamide purchases <https://zenodo.org/records/24278693>`_.

The Nafion membrane inventory uses the native tetrafluoroethylene film,
ABS, SAN, EVA and sulfonylurea references named in the related UVEK
membrane model. It retains the CLIC polymer proxies and their masses, with
native production and distribution assumptions. The conversion keeps the
published useful heat demand in megajoules and the road and rail demands
separate. The native heavy lorry uses Euro IV and a long-haul duty cycle.
For potassium chloride, one kilogram of salt maps to 0.60 kilogram of
K2O equivalent on the UVEK commercial product basis. The native supply
has no reagent-specific purification. Elemental sodium is the remaining
open link. UVEK's membrane model uses sodium chloride, which supplies a
different compound.
`CLIC Nafion inventory <https://clic.psi.ch/datasets/polymer-electrolyte-membrane-nafion-production/versions/1.0.1/>`_,
`Notter et al., membrane model <https://pubs.rsc.org/en/content/getauthorversionpdf/c5ee01082a>`_,
`FAOSTAT fertilizer reporting basis <https://files-faostat.fao.org/production/RFN/RFN_EN_README.pdf>`_.

Five wood-gasification inventories use two scoped helpers. The chip helper
supplies one kilogram of dry forest chips from Germany and Sweden. It uses
four UVEK species inventories, with spruce and beech representing the
German groups and pine and birch representing the Swedish groups. The
weights follow Eurostat's 2019 under-bark fuelwood removals by country and
species group, converted to dry mass with FAO/IPCC densities. The mix is a
public proxy for the study's supply. Its boundary ends at the forest road,
and all four inputs include biogenic carbon uptake on the same dry-mass basis.
The silicon inventories use the native forest-and-sawmill mix for the
same ecoinvent supplier identity. The quality ledger binds the native
alternative to the four exact silicon activities and retains the reviewed
forest-chip recipe for the gasification activities.
The wastewater helper uses the UVEK municipal class 4 treatment service
and cancels the separately recorded deterministic sewer-grid infrastructure.
The native plant capacity is close to the original one-million-cubic-metre
annual assumption. Native treatment utilities, sludge pathways and releases
serve as an average proxy. The two hydrogen inventories without carbon
capture pass with both helpers. The capture variants still have open
dependencies.
`Antonini et al., section 4 <https://doi.org/10.1039/D0SE01637C>`_,
`Eurostat roundwood removals <https://ec.europa.eu/eurostat/databrowser/view/for_remov/default/table?lang=en>`_,
`FAO/IPCC basic wood densities <https://www.fao.org/4/j2132e/J2132e16.htm>`_,
`Doka, wastewater treatment capacities, table 2.1 <https://www.doka.ch/13_IV_WastewaterTreatment.pdf>`_.

The Volkart capture inventories allocate a fraction of the 160 kWe
Jakobsberg heat exchanger. The ecoinvent label says heat pump, but both
catalog inventories describe the same equipment and model the matching
steel inputs and production effluent. The UVEK heat exchanger uses its
own material sourcing, installation freight and water treatment. The
direct mapping is scoped to the sixteen documented capture inventories and
preserves their equipment demands. Eight of these inventories now pass
their own migration, with additional dependencies still open.
`Volkart et al., carbon capture inventories <https://doi.org/10.1016/j.ijggc.2013.03.003>`_,
`Dones et al., energy inventories, section 14.2 <https://www.ecolo.org/documents/documents_in_english/Life-cycle-analysis-PSI-05.pdf>`_.

The Volkart biomass and hard-coal gasification plant construction inventories
buy European low-alloy converter steel as a construction material. The
existing UVEK link supplies primary basic-oxygen-furnace steel on the same
kilogram basis. It preserves the steel quantities and separate construction
inputs, while using UVEK's own charge, alloying, utilities and waste treatment.
The link clears one gap in each construction inventory and in three
downstream inventories. Other supplier gaps keep all five open.
`CLIC biomass plant construction <https://clic.psi.ch/datasets/construction-bigcc-power-plant-450mw/>`_,
`CLIC hard-coal plant construction <https://clic.psi.ch/datasets/construction-hard-coal-igcc-power-plant-450mw/>`_,
`Federal Office for the Environment, steel and iron inventories <https://www.bafu.admin.ch/dam/en/sd-web/jJ0hrb9-EBjK/life-cycle-inventories-of-steel-and-iron-processes.pdf>`_.

Five Francini laboratory equipment inventories use a primary converter-steel
input as an impact proxy for end-of-life recycling. The original workbook
assigns half the recycling burden to treatment and half to secondary steel.
One shared helper restores the treatment service using native European
scrap-fed electric steelmaking. The native inventory uses 1.1341 kg of
prepared scrap per kilogram of steel. Divide the treatment share of 0.5
by that input to express the allocated burden per kilogram of scrap accepted.
Keep the foreground's recorded disposal mass and positive treatment demand.
UVEK accounts for scrap preparation, freight, and its own slag, dust and
inert-residue handling. The study specifies a slightly higher recovery and
separate landfill for remaining scraps. The helper uses the native yield and
residue handling without adding a second disposal exchange or a steel credit.

Seven equipment inventories in that study also record a 100 km haul by
16–32 tonne Euro VI diesel lorry. The direct link uses native UVEK European
regional delivery by a 26 tonne Euro VI lorry. It preserves all eight
tonne-kilometre inputs, including both journeys for the stir bar. UVEK
uses its own payload, driving and infrastructure assumptions. With this
freight link and the recycling helper, the silicone-oil container passes
with its dependencies.
`Francini et al., section 2.3.3 and LCI_equipment rows 33, 80, 92, 106, 115, 116, 123 and 162 <https://zenodo.org/records/17348137/files/LCI_data_NMs_recovery.xlsx>`_.

The same converter-steel label appears in the protective glove inventory.
That workbook row describes a plastic recycling service. The PVC pipe also
models end-of-life plastic recycling, using a modified polypropylene recipe
in the workbook and a recovered polyethylene proxy in the archive. Both
links remain open pending evidence for the appropriate polymer treatment.
`Francini et al., LCI_equipment rows 9, 34, 56, 93, 124, 149 and 163 <https://zenodo.org/records/17348137/files/LCI_data_NMs_recovery.xlsx>`_,
`European Commission iron and steel production reference, electric arc furnaces <https://bureau-industrial-transformation.jrc.ec.europa.eu/reference/iron-and-steel-production>`_.

The larger pending groups need evidence on reactor and spent-fuel
models, refinery product grades and delivery, and the composition of mixed
butenes. Some timber links still need evidence that the proposed forestry
and sawmill supply can represent the source region.

The steel-residue landfill helpers retain the waste-specific releases,
stabilisation and waste treatment. The construction sand quantity is
preserved using a Swiss quarry input with its own production and delivery
assumptions. The market helpers keep the original landfill and freight
quantities after an exact check of the recovery branch. In ecoinvent 3.12
that branch ends at a cut-off stock with a production exchange and no
inventory burden. The electric arc furnace slag market for Europe outside
Switzerland stays blocked because one of its landfill dependencies changes
the delivered electricity stage.

The transport review retains standard ocean container freight, diesel inland
freight by matching vessel type, European mixed-traction freight rail and
passenger services that preserve their specified vehicle class. Fleet mix,
occupancy, fuel use and maintenance assumptions can differ. Refrigerated
lorry and ship links remain blocked where the native service omits active
cooling. The native European rail average also drops steam traction from an
explicit global mix. Passenger tram links are rejected because the UVEK
vehicle and transport inventories together count over a million times less
dedicated track per passenger-kilometre. The separate road-disposal exchange
does not include track construction. Two country-specific lorry fleets remain
open while coverage of their unregulated diesel vehicles is checked.
`ecoinvent refrigerated road freight <https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/13491>`_,
`Treeze road and non-road inventory report <https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Mobility/544-LCI-Road-NonRoad-Transport-Services-v2.0.pdf>`_

The retained 21-tonne municipal waste collection vehicle includes chassis
disposal in both inventories. Ecoinvent accounts for disposal through the
chassis supply and UVEK links it directly. The standard lorry manufacturing
links remain blocked where the native candidate omits whole-vehicle
disposal. Road surface wear links preserve particle size fractions per
kilogram. The native direct brake wear links remain blocked because the
inventory uses the older emissions calculation that ecoinvent revised in 3.12.
The CLIC review approved a tyre wear helper for 128 European passenger-car
inventories. It keeps the UVEK particle, carbon and metal inventory and
models chromium as chromium(III) in the original air, soil and groundwater
compartments. This preserves the native chromium mass and uncertainty.
The reference study reports total chromium, so the oxidation state uses the
ecoinvent 3.12 modelling convention. The rest-of-world source treatment
uses a different arsenic estimate.

The same 128 inventories use one brake wear helper based on the public
EMEP/EEA particle-size distribution and composition per kilogram of airborne
brake wear. The three disjoint particle-size bins sum to one kilogram. Trace
constituents describe the composition of those same particles. The helper
uses the published sulfur dioxide estimate and models elemental chromium as
chromium(III). Brake materials vary across the fleet and the public guidebook
does not provide one uncertainty distribution. The archived demands for both
wear services retain their magnitude. The negative waste exchanges become
positive demands for the corresponding treatment services.
`Doka, waste collection services <https://www.doka.ch/13_I_WasteTreatmentGeneral.pdf>`_,
`Simons, road transport inventory, table 5 <https://doi.org/10.1007/s11367-013-0642-9>`_,
`EMEP/EEA guidebook, 2025 update, tables 3-7, 3-10 and 3-12 <https://copert.emisia.com/wp-content/uploads/2025/10/1.A.3.b.vi-vii-Road-tyre-and-brake-wear-2025.pdf>`_,
`ecoinvent v3.12 report of changes, §13.2 <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.12/Change%20Report%20v3.12.pdf?hsLang=en>`_,
`EMEP/EEA 2013 guidebook, table 3-10 <https://www.eea.europa.eu/en/analysis/publications/emep-eea-guidebook-2013/part-b-sectoral-guidance-chapters/1-energy/1-a-combustion/1-a-3-b-road-tyre>`_,
`ecoinvent v3.9 report of changes, table 3 <https://support.ecoinvent.org/hubfs/Change-Report-v3.9.pdf?hsLang=en>`_.

Two heavy-vehicle wear helpers cover 124 reviewed European bus and lorry
inventories. The tyre helper keeps the native UVEK lorry tyre profile and
reports chromium as chromium(III) in the original compartments. The brake
helper uses the public EMEP/EEA particle size and composition data and the
published sulfur dioxide estimate. It preserves the heavy-vehicle pollutant
set in general air. Both helpers preserve the amount of material worn. They
convert the negative waste exchanges to positive treatment demands. The
targeted audit verified the signed demands in all 124 reviewed inventories.

The R134a mapping covers 273 European passenger-car and bus inventories
and 52 European lorry inventories.
Per kilogram delivered, it uses 0.99 kilograms of native European R134a and
0.01 kilograms from the existing input-free recovered R134a stock recipe.
The share comes from the European Commission's 2019 all-use estimate. The
Commission notes that 2019 reporting was incomplete. The delivery scenario
moves the full kilogram. The ecoinvent cut-off model assigns the reclamation
burdens to waste treatment and gives the recovered product no processing
exchanges. The helper retains that allocation and keeps each foreground's
separately reported refrigerant release. The lorry records match the
vehicle model's refill and leakage relationship for cabin cooling. They
reuse the same delivered refrigerant model and preserve both archived
quantities. A targeted archive run verified 32 additional passenger-car
chains. Other supplier gaps remain in the 52 lorry chains.
`European Commission evaluation of the F-gas regulation, page 96 <https://climate.ec.europa.eu/system/files/2022-04/f-gas_evaluation_report_en.pdf#page=96>`_,
`European Product Environmental Footprint guidance <https://eur-lex.europa.eu/eli/reco/2021/2279/2021-12-30/eng>`_,
`Carculator Utilities, truck refrigerant demand and emissions <https://github.com/romainsacchi/carculator_utils/blob/d5479554cbb27ee0be6d11858c9d80697f55a4d6/carculator_utils/inventory.py#L1940>`_.

The low-sulfur fuel review approved direct links to native fossil fuel at
regional storage for 123 diesel and 79 petrol vehicle links. Both UVEK
suppliers cover refinery supply and final delivery. Swiss and EU road-fuel
grades have the same sulfur limit. Native Swiss stock uses Swiss and other
European refinery supply. The delivery routes, refinery allocation, and
petrol additive mix differ from the source European markets. Native petrol
uses fossil MTBE. The audit verifies that each link preserves its signed
kilograms and the foreground's separate fossil tailpipe emissions. A targeted
archive run with these fuel links verified 96 more passenger-car chains.
`Swiss road-fuel specifications <https://www.bafu.admin.ch/de/anforderungen-an-treibstoffe-und-brennstoffe>`_,
`EU road-fuel specifications, annexes I and II <https://eur-lex.europa.eu/legal-content/EN/TXT/PDF/?uri=CELEX%3A01998L0070-20231120>`_,
`Life cycle inventories of oil refinery processing and products, sections 3.3 and 3.4 <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2018-LCI%20for%20oil%20refinery%20processing%20and%20products.pdf>`_.

The electricity and heat component packages for the Ecopower mini
cogeneration unit retain the same equipment and proportions. The review
checked the heat exchanger against its actual materials and inputs because
ecoinvent calls it a heat pump. The natural gas furnace construction links
remain blocked because the native unit is rated at 1 MW and the source
specifies about 100 kW.

The retained solar absorber coating links preserve the coating method and
the metal surface treated per square metre. The underlying sheet is supplied
separately. The UVEK inventories explicitly model freight for process inputs
and use their own water, energy and waste-treatment assumptions.
`ecoinvent selective coating activity <https://ecoquery.ecoinvent.org/3.10/EN15804/dataset/2149>`_

The mineral review retains corresponding quarry civil works and restoration,
including packed and loose milled limestone as separate products. It rejects
market-to-mine links where final delivery is missing. The retained pairs for
the same grade can use different quarry fuel, wash water and residue treatment
assumptions. Two links for aggregate produced by blasting remain open while
the aggregate grade and extraction method are checked.
`ecoinvent v3.11 report of changes, building and construction <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf>`_

Concrete gravel demolition links retain the individual recycling, sorting and
final-disposal routes. Collection can be part of the treatment in UVEK or
linked through a waste market in ecoinvent. At-gate bauxite red mud landfilling
retains the native Swiss proxy, with differences in the leachate and site
models. Its ecoinvent market links remain blocked because they also include
collection haul.
`Doka building material disposal, §3.4 <https://www.doka.ch/13_V_building_material_disposal.pdf>`_,
`Doka residual landfill model <https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf>`_

The retained European AE7 helper preserves the coconut-oil, palm-kernel-oil
and petrochemical production shares and their delivery freight. UVEK also
models freight in the individual production inventories using generic
organic-chemical plant assumptions. The port helper retains the same
hundred-year civil works and disposal model for its two supplier branches.
UVEK bundles the construction and disposal freight and uses European material
and landfill proxies in both branches.
`Zah and Hischier, detergents inventory, §4.5 <https://www.scribd.com/document/1070780195/2007-LCI-Detergents-Zah>`_

The hydropower construction links are blocked because ecoinvent uses a
fleet-scale infrastructure reference and UVEK uses an average station. The
linked electricity inventories use different infrastructure amounts per
kilowatt-hour. This finding applies to construction links with a nominal
``unit`` as the reference. `Flury and Frischknecht, hydropower inventories,
§§2.7, 3.2–3.3 <https://esu-services.ch/fileadmin/download/publicLCI/flury-2012-hydroelectric-power-generation.pdf>`_

The ventilation links retain matching layouts for construction, routine
operation and energy savings. A ground heat exchanger, the duct material and
the distinction between one central and six decentralized units are explicit
design choices. The retained Swiss floor-heating link includes the hydronic
distribution equipment in both inventories. It provides delivered heat with
different heat-pump capacities, refrigerants and loss assumptions. The
other floor-heating candidates supply heat at the pump and omit that service.
`Swiss inventory report on heating systems <https://www.ecobau.ch/resources/uploads/Oekobilanzdaten/Hintergrundberichte/BAFU%20report%20heating%20systems%20v2_1%20incl_%20review.pdf>`_

Window-frame production matches require the same material, visible-area
basis and specified thermal transmittance. The retained Swiss wood and
wood-metal disposal links include municipal incineration and collection.
The rest-of-world cases use different treatment routes for most of the wood.
Window-frame markets also carry delivery or collection that the proposed
native targets omit. `ecoinvent v3.11 report of changes, Table 100
<https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf>`_

The textile links preserve the material and processing stage. Retained jute
and kenaf yarn links include fibre supply and spinning. Retained woven fabric
links include the yarn and weaving. The rejected cotton yarn links drop the
cotton input because the native candidate models spinning only. Standalone
bleaching, mercerizing and sanforizing calls also need their own treatment
service. The air-jet cotton fabric links remain open while the fabric and
loom specifications are checked. `ecoinvent textile sector overview
<https://support.ecoinvent.org/textiles>`_, `Renewable materials inventory,
§§2–4 <https://www.researchgate.net/publication/289532630_Life_Cycle_Inventories_of_Renewable_Materials>`_

The retained viscose links supply the same fibre with different co-product
allocation. The associated sodium sulfate link remains open while the native
hydration basis is checked. The fibre cement links distinguish large and
small facing tiles, packed roof slates, and demolition and incineration of
cement-fibre waste. `ecoinvent viscose production
<https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/1212/documentation>`_,
`Swiss building-material inventory report
<https://www.ecobau.ch/resources/uploads/Oekobilanzdaten/Hintergrundberichte/KBOB_BAFU_AHB_2022_Baumaterialien_v1_3.pdf>`_

The archived global silica sand helper is blocked. It replaces the silica
co-product of a cryolite plant with cryolite itself, reducing the supplied
silica mass. The direct dried-silica-sand links supply silica at the factory.

The retained ethanol links preserve the fermentation feedstock and the
product's water content and delivery stage. The reference is a kilogram of
pure ethanol in both inventories, whether the supplier delivers it at 95% or
99.7% concentration. Dried distillers grains from potatoes, rye and maize are
weighed with their residual moisture. The inventories assign drying energy
differently. The Swiss petrol blends include delivery to the service station.
The corresponding global market links remain blocked because they add
transport of the finished blend. The grass-fibre link remains open because
the native report uses dry fibre mass and the ecoinvent reference includes
residual water. `Jungbluth et al., Bioenergy inventories, §§2.8, 14.6–14.7
and 16.6–16.9 <https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf>`_,
`ecoinvent v3.11 report of changes, §3.2
<https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf>`_

Eighty-eight U.S. bioethanol inventories in the CLIC archive use the generic
tap-water market for plant water. Their ecoinvent 3.8 cut-off links pass
through the release migrations to 3.12 and use the existing U.S. UVEK 2025
tap-water supplier. The approval keeps all 89 delivered-water exchanges
in kilograms, including the two separate demands in one inventory. UVEK
includes withdrawal for the delivered water and supply losses, treatment,
pumping and distribution. It uses U.S. electricity and European treatment
and network assumptions. The ethanol foregrounds do not specify a full
water balance for plant evaporation, water carried in the product and
effluent. Separate effluent links retain their own review. The approval
covers only these published water purchases. The ethanol inventories
still have other supplier gaps.
`CLIC archive <https://zenodo.org/records/24278693>`_,
`Argonne bioethanol report <https://publications.anl.gov/anlpubs/2007/01/58217.pdf>`_,
`FOEN water-use guidance, sections 13.6.7–13.6.9 <https://www.bafu.admin.ch/en/publication?id=2lirKVJi6lvC>`_.

The retained methanol links use natural-gas reforming at the plant, with
different gas, electricity and catalyst supply. The reviewed coal-to-liquids
and coal-methanol olefin links remain blocked where the native data replace
the specified route with conventional chemical manufacture or refinery
supply. The steam co-product links remain open while the grade and delivery
of usable steam are checked.
`ecoinvent v3.12 report of changes
<https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.12/Change%20Report%20v3.12.pdf>`_

The deep-drawing links preserve press capacity, operating mode and the
service per kilogram of steel formed. The steel itself is supplied
separately. The retained service markets contain equivalent forming
operations and have no separate finished-part freight.
`Steiner and Frischknecht, Metal processing inventory, Chapter 7
<https://www.scribd.com/document/1070780615/2007-LCI-Metal-Proc-and-Comp-Air-Supply-Steiner>`_

The retained vehicle-grade biomethane links match the dispenser service
and the pressure of the incoming network. Differences in the upstream
gas and power supply remain. The original stand-alone upgrading candidates
omit the raw biogas already supplied in ecoinvent by anaerobic digestion.
The blocked high-pressure market links also omit network distribution.
`ecoinvent v3.7 report of changes
<https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/change-report_v3-7_20200918.pdf>`_

The reviewed fuel-cell links preserve the specified fuel, rated output and
equipment type. The equipment links distinguish a replacement stack from an
installed system. The native fossil gas processes cannot represent
biomethane-fired operation. A turbine alone also omits the fuel cell in the
combined installation. The retained cogeneration links can allocate shared
fuel and heat storage differently.
`Primas, New combined heat and power systems inventory
<https://www.scribd.com/document/1070781192/2007-LCI-New-CHP-Systems-Primas>`_

The bitumen and lightweight block links preserve the membrane grade or
aggregate and the kilogram of finished product at the factory. UVEK models
the wet aggregate before air drying in its pumice block inventory. The
global bitumen and stone wool markets also deliver the product to customers.
Their proposed native factory links omit that delivery leg.
`Kellenberger et al., Building products inventory, lightweight products
§§6.8–6.12 <https://forum.ecoinvent.org/files/uploads/8yXFmRYl10rI.pdf>`_,
`REBIBA report, membrane compositions
<https://d-nb.info/1384664491/34>`_

The retained suspension-PVC links include vinyl chloride supply and
polymerisation. The native European inventory uses an older industry
average. The manufacturer’s report confirms the suspension grade even
though a capacity note refers to emulsion. The proposed emulsion-PVC
links stop at conversion and omit the material being processed.
`PlasticsEurope and ECVM, vinyl chloride and PVC inventory
<https://pvc.org/wp-content/uploads/2019/09/PlasticsEurope_Eco-profile_VCM_PVC_2015-05.pdf>`_

The refinery sludge links distinguish hazardous-waste incineration,
landfarming and sanitary landfill. UVEK uses different leachate treatment
and models some freight inside the treatment. The original residue market
links remain blocked because the native candidate would spread raw sludge
instead of landfilling residues from incinerator wastewater treatment.
`Doka, Waste treatment services, §4.10.2
<https://www.doka.ch/13_I_WasteTreatmentGeneral.pdf>`_

The review retains treatment of aluminium dross, green liquor dregs and dry
brine sludge at the residual-landfill gate. It checks the moisture basis
and keeps mercury-cell sludge separate from mercury-free sludge. The
corresponding waste markets stay blocked because they also collect the
waste. UVEK's cement freight belongs to landfill operations. The review
also distinguishes inert from sanitary landfill for gypsum and keeps
unreinforced concrete sorting where both inventories send the same
fraction to the same landfill type. Gypsum plasterboard sorting stays open
where the placement of the UVEK truck trip needs confirmation.
`Doka, Residual and slag landfill models, section 7
<https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf>`_

The review keeps the matching incineration services for bilge oil at 90
percent water and mineral oil at 10 percent water. It blocks the link that
would substitute treatment of one for the other. Some ecoinvent fly ash and
scrubber sludge entries describe separator sludge in the actual inventory.
Links to the matching separator-sludge treatment remain open until the
intended source waste is confirmed. Refinery sludge is a different stream.
`Doka, Waste incineration, section 5
<https://www.doka.ch/13_II_WasteIncineration.pdf>`_

The retained mineral wool disposal links preserve collection, sorting or
transfer to recycling as specified. Their freight and landfill inventories
can differ. Several plastic waste links remain blocked where the proposed
target would add demolition or collection, or change the required disposal
route. The Swiss polyethylene and polypropylene collection link remains
open while the received mass and moisture basis are checked.
`Doka, Building material disposal, §§3.3–3.4
<https://www.doka.ch/13_V_building_material_disposal.pdf>`_

The retained fibreboard links match the finished, factory-gate product and
distinguish latex-bonded, adhesive-free and uncoated medium-density board.
The recorded wood inputs and energy can differ. For sawdust, the retained
sawmill links include collection into a silo on a dry-mass basis. The delivered
sawdust markets also include customer freight. Crude tall oil, recovered
pulp-mill methanol and pulp-mill heat carry the burden of their specified
co-production route. The blocked candidates would supply products from
different routes.
`Werner et al., Wood and wood-based materials, Chapter 12
<https://www.scribd.com/document/1070781682/2007-LCI-Wood-as-Fuel-and-Const-Mat-Werner>`_,
`ecoinvent v3.2 report of changes, sawmill products
<https://forum.ecoinvent.org/files/report_of_changes_v3_2.pdf>`_

The smelter links distinguish construction of the facility, the recovered
metal and treatment of the slag. The retained slag treatments take the
specified waste at the landfill gate. The corresponding markets carry
additional collection, and some also send slag to cement production.
The cobalt approval applies to the two reviewed magnet alloy charges.
`Doka, Residual and slag landfill models
<https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf>`_,
`Cobalt Institute, Refined cobalt inventory
<https://lca-data.cobaltinstitute.org/datasetdetail/process.xhtml?stock=default&uuid=071d5149-b91b-4f4d-b245-ad620f51e795&version=00.00.000>`_

The organic green manure links use the same field operations per hectare
and distinguish the month of incorporation. UVEK uses an
integrated-production seed proxy and a different land occupation label.
The integrated-production field links remain open because UVEK includes
mineral fertiliser and its application. Sprinkler irrigation supplies the
same volume of water to plants in both databases with different water
sources and pumping energy.
`Althaus et al., ecoinvent updates, §2.6.3
<https://www.scribd.com/document/1070783746/2010-Changes-in-Ecoinvent-v2-1-and-v2-2-Althaus>`_,
`Kägi et al., Swiss sprinkler irrigation inventory
<https://www.bafu.admin.ch/dam/bafu/en/dokumente/wirtschaft-konsum/externe-studien-berichte/report_tomatoes_and_beans.pdf.download.pdf/report_tomatoes_and_beans.pdf>`_

The freight helpers for bilge oil, refinery sludge, used capacitors and spent
antifreeze preserve the original collection and the treatment shares. The
native waste model separately carries incinerator supplies and residues. The
same distinction applies to the original collection and the cement delivery
inside selected residual landfill models. The tram-track helpers are rejected
because they send the entire concrete fraction to final disposal and drop
sorting and recycling.
`Doka waste incineration model, §2.2.2 <https://www.doka.ch/13_II_WasteIncineration.pdf#page=16>`_,
`Doka landfill model, §5.6 <https://www.lcaforum.ch/Portals/0/DF_Archive/DF22/LandfillModelDoka2003.pdf>`_

The approved road decommissioning helper preserves skid-steer excavation as
the sole operation. The Zurich airport helpers preserve excavation and inert
gravel disposal. The UVEK landfill uses its own road collection model.
The shipping container dismantling helpers are rejected where they turn
cut-off wood scrap into a credit for manufactured pellets.
The review rejects bottom-ash links that would repeat the treatment of the
original waste, for example by sending ash from waste rubber into a rubber
incinerator. Other rejected links substitute coal mining residues or building
deconstruction for slag disposal.

The review rejects ventilation-unit helpers where they replace mineral wool
recycling with landfill or send separated polystyrene through building
deconstruction. Five Swiss units remain pending while the freight in their
electronics treatment is checked. The venting helpers preserve the original
air releases and waste indicator. The recovered R134a stock retains the
source allocation. Refrigerant destruction and reclamation treatment remain
pending where hazardous-waste collection may be missing.

The sewage digestion helpers keep the treatment service and direct emissions
per cubic metre of sludge. The separate biogas references retain their
production-only allocation. The wire-plastic helpers keep municipal
incineration and the source collection freight. The native incinerator's own
freight moves plant supplies and residues. The sewer, wastewater and
chemical-plant dismantling links are blocked where they send concrete to
landfill that the source routes to sorting or recycling.

The used-cable treatment helper retains the manual dismantling site,
electricity and the two verified wire-plastic treatment branches. Its
market helper adds the original lorry and rail collection leg. Three
refrigeration and lorry decommissioning links stay blocked because a copper
waste branch would go to concrete disposal. The hazardous-waste collection
helper keeps its treatment shares and collection modes. The historical
packed stone wool and refractory brick helpers used separate delivery
modes. The reviewed solvent capture construction now uses the native
packed basic refractory plant. Other uses of the packed basic refractory
market need a scoped review.

The concrete review retains plant-gate 25 MPa slag-cement concrete with
primary aggregate where the native NPK B grade has the matching cylindrical
strength. It rejects drilled-pile links that replace specified primary
aggregate with recycled concrete and links that lose a specified binder or
strength. Differences in cement dose and regional supply can be compatible
with the same grade. The Swiss blended cement market helpers keep delivery
by road and rail.
`CRB concrete grades <https://www.crb.ch/_Resources/Persistent/e/6/e/1/e6e10efe753e1b596f80070419bc9af65f361819/Anhang_237D20.pdf>`_

The plastics review retains waste-specific incineration and sanitary landfill
at the facility gate. Transport for plant supplies and residues stays within
those facilities. The rejected glass and polyurethane building-waste links
add an incoming truck trip to a service that starts at the incinerator. Their
market helpers keep collection and use the native incinerator directly. The
mixed-plastic market helper uses an older recipe that changes the receiving
compartments of open-burning emissions and loses land transformation.
`Doka waste calculation manual <https://www.doka.ch/06_CalculationManualDoka2020.pdf>`_

The coking review retains selected plant-gate co-products from hard coal and
rejects solid coke linked to coke-oven gas. The rare-earth review retains
Sichuan lanthanum oxide from bastnasite with the same concentrate grade.
The proposed links for cerium oxide lose purity, and the clay-derived oxides
would switch to a bastnasite supply chain.
`EPA coke production documentation <https://www.epa.gov/sites/default/files/2020-11/documents/b12s02_may08.pdf>`_,
`Arshi, Vahidi and Zhao, supporting information <https://pstorage-acs-6854636.s3.amazonaws.com/10355184/sc7b03484_si_001.pdf>`_

The electricity review retains 3 kWp building generation where the modules,
installation and electrical connection match. It rejects candidates that
change the module technology or add public-grid distribution. Wood-log
furnace links remain pending where the native inventory lists discarded
mineral wool at the same mass as the steel input or leaves the fate of the
steel unclear. Residual
landfill links are rejected when they substitute unrelated industrial
residue or generic municipal incineration residue for a specified sludge ash.
`IEA PVPS inventories of photovoltaic systems <https://iea-pvps.org/key-topics/life-cycle-inventories-and-life-cycle-assessments-of-photovoltaic-systems/>`_,
`Doka's waste-specific incineration model <https://www.doka.ch/13_II_WasteIncineration.pdf>`_

The installed photovoltaic hardware links retain the cell type, inverter,
mounting and building geometry. The model may use a different module area
for the same installed capacity. For standalone mounting hardware, the
European source keeps delivery to the site outside the component inventory.
The rest-of-world source describes the mounting structure at the site, so
the native transport can be part of the same supplied service.
`IEA PVPS methodology guidelines <https://iea-pvps.org/key-topics/methodology-guidelines-on-life-cycle-assessment-of-photovoltaic-2020/>`_

Civilian reactor construction links are retained where the plant design and
construction scope match, including inert waste from dismantling. The Quebec
CANDU candidates are rejected because the native inventory uses a larger
pressurised light-water reactor. The delivered fuel and mill-product market
links are rejected where they omit freight or replace a finished fuel
element with an upstream input.
`Canadian Nuclear Safety Commission, Gentilly-2 <https://www.cnsc-ccsn.gc.ca/eng/reactors/power-plants/gentilly-2-nuclear-generating-station/>`_,
`Swiss Federal Nuclear Safety Inspectorate, Gösgen <https://ensi.admin.ch/en/topic/goesgen-nuclear-power-plant/>`_

The direct chemical review retains natural-gas reforming for liquid ammonia,
benzene alkylation for ethylbenzene, and cumene oxidation for phenol and
acetone. These share the output and manufacturing route across databases.
Energy, geographic representation and allocation can differ. The Chinese
ammonia helper is rejected because its main supplier changes feedstock from
coal to heavy fuel oil. The manganese sulfate helper is rejected because it
replaces sulfate from manganese dioxide manufacturing with a second copy of
dedicated sulfate production. The older aggregated native styrene inventory
leaves the technology-specific matches open. The peer review of the newer
industry inventory also records gaps in the documentation of the 2005 model.
`ecoinvent chemicals report 8, §§3.6 and 60.5 <https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals>`_,
`Plastics Europe styrene eco-profile, §4.2 <https://www.styrenics.info/wp-content/uploads/2022/12/220217_Eco-profile_Styrene_final-including-review-statement.pdf>`_.

The fertiliser review checks what the reported kilogram measures and which
material supplies the nutrient. For example, both databases supply nitrogen
and phosphorus from diammonium phosphate with 18% N and 46% P2O5. Those links
are retained with the different allocation and delivery assumptions recorded.
The one-to-one links from potassium nitrate by salt mass to potassium nitrate
by nitrogen mass are rejected. The proposed ammonium nitrate phosphate links
also change the ratio of the two nutrients. The ecoinvent model balances N
and P2O5, while the UVEK material is phosphorus-rich. The European nutrient market
links to a single fertiliser are rejected because they replace verified
mixtures of distinct carriers. Monoammonium phosphate stays pending while its
grade and paired nutrient supply are checked.
`ecoinvent 3.7 change report, §6.4.1 <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/change-report_v3-7_20200918.pdf#page=40>`_.

The crop review retains Brazilian soybeans at 11% moisture and Swiss cereal
straw at 15%. The Brazilian national soybean inventory uses a different
land-use model from the state inventories. The native Swiss straw mixes
include barley and rye alongside wheat. Hydrated cane ethanol is retained
where both references measure the ethanol content, and surplus bagasse is
retained where both references contain about 79% dry matter. The review
rejects substitutions of palm kernel meal with palm kernel oil, refined palm
oil with crude oil, and refinery soap stock with manufactured soap. Another
rejected link replaces cane-mill electricity with the national grid mix.
`Swiss Centre bioenergy inventory report, chapters 2, 9 and 16 <https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf>`_.

The rapeseed oil refining and biodiesel transesterification inventories use
the native European chemical-plant heat on the published megajoule basis.
The JRC describes natural-gas boiler steam for these steps. CLIC uses the
general European steam market, and the native inventory uses its own fuel
mix and closed steam system. Strict conversion verifies both individual
heat exchanges. The refinery also uses the native European phosphoric acid
and the existing delivered European caustic soda recipe. Both preserve the
published masses of active reagent. The acid inventory ends at the plant
gate. The caustic soda recipe replaces the regional successors with one
European supply and delivery scenario after migration from ecoinvent 3.8.
The refinery passes individually. The complete chain still has open links.

In the upstream oil extraction record, steam, hexane and electricity are
each about 1.77% of the corresponding cited demands when both are expressed
per kilogram of crude oil. For example, recorded steam is 0.02826 MJ per
kilogram and the cited source gives 1,600.6 MJ per tonne. The shared factor
suggests a common scaling step. The published record does not explain it.
The extraction record retains the published quantities and its steam and
hexane links still need review.
`JRC 2017, Tables 63, 154, 157 and 158 <https://publications.jrc.ec.europa.eu/repository/bitstream/JRC104483/kj1a28349enn.pdf>`_,
`CLIC rapeseed oil refining, refining input basis <https://clic.psi.ch/datasets/refining-of-crude-vegetable-oil-from-rapeseed/versions/1.0.3/>`_,
`CLIC rapeseed oil extraction <https://clic.psi.ch/datasets/extraction-of-vegetable-oil-from-rapeseed/>`_.

The review retains methyl ester links that use the same rapeseed, palm or
purified waste cooking oil at the plant. Glycerine remains pending where the
native inventory leaves the concentration and purification stage open. The
review rejects ethanol links that substitute whole sugar beets for refinery
molasses and freight links that substitute an average fleet for a specified
100% biodiesel lorry. The retained alcohol ethoxylates match the feedstock and
grade. A grade with more than 20 ethoxylation units stays disabled because its
proposed target is AE11.
`Swiss Centre bioenergy inventory report, chapter 17 <https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf>`_,
`ERASM surfactant inventory study <https://www.erasm.org/wp-content/uploads/2017/08/170727-SLE-Summary-Paper-IJLCA-1.pdf>`_.

Eight helpers preserve manufactured stock and its separate delivery. The
20-pin ribbon cable retains the original road and rail quantities. The Swiss
grass fibre helper retains both suppliers and their shares. The suspension
PVC helper uses the European suspension-grade inventory. The public profile
confirms the grade and matches the local UVEK release amounts even though its
capacity note refers to emulsion PVC.
`PlasticsEurope suspension PVC profile <https://plasticseurope.lca-data.com/datasetdetail/process.xhtml?uuid=0a149b76-27a3-4209-9b00-0207ca1a44a2&version=00.00.001>`_

The spent toner cartridge helpers and two construction-waste collection
helpers are rejected. The former substitute toner printed on paper. The
latter use an entire sorting facility to represent a collection container.
The Rest-of-World paperboard waste helper retains about one eighth of the
source treatment and is rejected.

Three unsorted-paper helpers retain the cut-off stock and the specified
municipal collection. The Swiss helper also preserves the separate road and
rail legs. The paperboard treatment helper that substitutes building cork
disposal is rejected. The heat-carrier-fluid ash helper is also rejected
because its generic slag compartment omits ash-specific water emissions.

The ventilation review keeps matching equipment production and filter
treatment. Global markets that specify separate ocean freight lose that
leg when mapped to an at-plant inventory. The heat review retains Swiss and
European borehole heat at the pump outlet. Floor-heating markets also include
hydronic distribution infrastructure, which the target does not supply.
The 15 kW pellet heat inventory falls in the documented 5 to 20 kW source
operating class when the reference is one megajoule. The equipment supply
for one 9 kW furnace requires that specific capacity and stays blocked.

The metalworking review retains machining services that match the alloy,
method and reference quantity. In several milling and turning records, the
source sends the removed metal to an already allocated scrap stock with no
treatment exchanges. The UVEK operation covers the removal service without
a separate scrap handover. A change from computer-controlled to conventional
turning, or from operating a machine to manufacturing it, blocks the link.

The glass and construction review keeps matching float glass, coated glass,
laminated double glazing and other production processes. Markets with separate
outbound transport can lose delivery when linked to an at-plant record.
Cullet-free insulation stays blocked when the target uses cullet. Swiss
packaging glass records with aggregated emissions and no visible cullet
share remain open, as do acrylic varnish and alkyd paint links with an
unclear reference mass for solids and solution.

The waste review retains matching construction sorting and disposal processes
for brick, glass and paint on specified surfaces. The Swiss brick market is
blocked because its target sends everything to recycling and drops the other
treatment shares and collection freight. For two types of paint remains,
ecoinvent's hazardous incineration variants with different energy-recovery
labels have identical exchanges within each reviewed geography. They supply
the same signed treatment service. The UVEK links use different fuels and
transport and omit the separate direct hydrochloric acid release.

The electronics review retains matching bare and mounted printed wiring
boards by finish, mounting technology and reference unit. Their market links
remain blocked while the scope of the native freight is unclear. A full
electronics factory includes buildings and both mounting technologies and
cannot map to one mounting line. The two individual line models match, as do
the photovoltaic inverter production links for 2.5 kW and 500 kW. The 0.5 kW
inverter link to 500 kW is rejected.

The review also retains matching production links for capacitors, inductors,
semiconductor-grade compounds and specified vehicle components. The matching
copper battery foil uses copper input and copper rolling despite an erroneous
mention of aluminium in the native description. Some component markets include
delivery that the corresponding at-plant links omit. The passenger-car engine
production link is blocked because the proposed target includes disposal of the
whole engine. The review keeps separate end-of-life links where the treatment
service matches, including pyrometallurgical treatment of NiMH batteries and
hazardous incineration of used capacitors.

The mining and steel review retains matching quarry products, mine and
furnace construction, and zinc coating services. It blocks recovered slag
stocks where the proposed target would add furnace production already outside
the source stock boundary. It also blocks run-of-mine coal links to prepared
coal and one-for-one links from phosphate rock or potassium chloride to
nutrient-equivalent mass. The two databases use kilograms in both cases, but
the quantities refer to different amounts of material.

The review retains matching copper concentrate from sulphide ores, rolled
reinforcing steel and surface-landfill treatment of coal mine spoil. It
blocks a link from refined lead to material that still requires refining.
The bauxite links remain open. The industry and Swiss inventory reports
confirm the supply stage and mass reference for prepared bauxite. The
moisture basis still needs confirmation against the wet-mass source records.
`European Aluminium industry report, §3.2.1 <https://european-aluminium.eu/wp-content/uploads/2022/10/environmental-profile-report-for-the-european-aluminium-industry.pdf#page=23>`_,
`Swiss aluminium inventory, Table 3.1 <https://www.dflca.ch/inventories/Hintergrund/Stolz_Frischknecht_2016-Oekobilanz-Aluminium-Bauprodukte_v1.0-Web.pdf>`_

The review checks what each foreground exchange receives. A direct link can
remain valid when UVEK uses different energy, emissions, infrastructure or
other modelling assumptions. The decision records those differences because
they can change impact results. A missing service or a stage that would be
counted twice needs separate review. The proposed long-haul lorry links for
agricultural tractor and trailer transport are rejected. The source specifies
a tractor and trailer for low-speed freight. The biochar application has its
own reviewed farm-to-field tractor service.

The forestry review retains matching roadside logs, pulpwood, split wood and
wet chips where the local inventories agree on the material and measurement
basis. It also retains matching sawmill chips, bark chips from several board
processes and European wood pellets. The pellet inventories use different heat
quantities. Roadside links are rejected when they would discard a specified
delivery leg or substitute a cubic metre including bark for one excluding bark.
The kiln-dried Paraná pine link remains pending because the source specifies
10% moisture and the target specifies 15% on a volume basis. The global bark
market helper is blocked because it would replace some unchipped bark with
processed bark chips.

The wood panel review retains matching Swiss glued laminated timber by
adhesive type and matching Swiss and European fibreboard grades. It blocks
the link from a market that includes outdoor plywood to an indoor-only panel.
It also retains the Swiss landfarming operation for pure wood ash. A market
that sends some ash to landfill and incineration cannot use that single
landfarming process.

The paper review retains matching European paper and pulp grades. It also
retains Swiss carton-box printing and converting services with board stock
supplied separately in both inventories. The laser-printing links are blocked
because the source includes a kilogram of paper and the target omits it.
Recycled fluting is kept distinct from semi-chemical fluting based on virgin
pulpwood. The links for bleached kraft pulp remain pending where the fibre
grade or bleaching mix needs confirmation. The Swiss waste newspaper and
packaging paper market helpers preserve both the allocated paper stock and
the separate road and rail freight.

Five regional European diesel lorry links retain the same weight class and
EURO standard. The UVEK long-haul models use different loads, roads and fuel
assumptions from ecoinvent's average journeys. The ecoinvent markets in this
group pass through one unit of the corresponding regional freight service.
Ordinary UVEK lorry freight does not provide the cargo cooling or freezing
included in the refrigerated road and barge links. A single lorry weight
class also does not supply the four-class fleet specified by the reviewed
ecoinvent mixes. The links from Brazilian and rest-of-world EURO V freight
to a Swiss 18-tonne lorry remain pending while the regional proxy is checked.

The chemical review retains the Chinese ethylene carbonate production link
and four European links for ethylene bromide, ethylene dichloride, ethylene
vinyl acetate and vinyl chloride. The review records differences in feedstock
suppliers, production models, energy and freight. It rejects links that would
substitute different reference substances, such as ethylene carbonate for
diethyl carbonate. Four ethylene glycol monoethyl ether links remain pending
because the UVEK label and process description name different chemicals.

The two CLIC inventories labelled vinyl carbonate (1229 and 1274)
purchase vinylene carbonate (CAS 872-36-6), an electrolyte additive.
The native Chinese ethylene carbonate supplier provides a feedstock
for a documented Chinese production route. The Yongtai acceptance
report gives plant evidence for the finishing stage and amine recovery.
The facility bought chlorinated carbonate during the monitored period.
The Suzhou Huayi disclosure reports finishing-stage material use and
annual production, and identifies off-site amine recovery. The Zhangjiagang
reapproval notice describes an integrated
plant with chlorination, product finishing and treatment of emissions.
UVEK 2025 has no matching finished product, chlorinated intermediate
or triethylamine supply. A helper would need an independently supported
source for the missing inputs or a complete integrated inventory,
including net fresh amine and shared utilities per kilogram of finished
additive. Both links remain open.
`CLIC vinyl carbonate inventory <https://clic.psi.ch/datasets/vinyl-carbonate-2/versions/1.0.2/>`_,
`ecoinvent public product metadata <https://ecoquery.ecoinvent.org/3.11/cutoff/dataset/24909/documentation>`_,
`PubChem vinylene carbonate <https://pubchem.ncbi.nlm.nih.gov/compound/13385>`_,
`Inner Mongolia Yongtai acceptance report, section 3.7.2 <https://www.yongtaitech.com/upload/202207/22/202207221035361743.pdf>`_,
`Suzhou Huayi stock exchange response, section on materials balance <https://reportdocs.static.szse.cn/UpFiles/rasinfodisc1/202303/RAS_202303_60DBAE1EEC174B3C8B4CE3BD334A9BCE.pdf>`_,
`Zhangjiagang project reapproval notice <https://www.zjg.gov.cn/zjgszwz/jsxmhp01/202412/f8933630bdcb4be3969494996c0d994b.shtml>`_.

The acid and salt review retains nitric acid, ferric chloride, phosphoric
acid and membrane-cell sodium hydroxide where the reference kilogram counts
the active chemical in both inventories. The labels also describe commercial
solution concentrations. The review records different precursor, allocation
and emissions models, including higher direct nitrous oxide in UVEK adipic
acid production. The remaining acetic acid links need confirmation of the
required grade and the basis of the recorded quantities. The historical
mercury-cell share remains an open question for the general caustic-soda
link.

The historical bromine and iodine inventories buy liquid chlorine at the
plant. One scoped helper uses the three native European chlor-alkali
technologies. It uses the 2016 installed capacities as a proxy for
production shares, normalised across membrane, diaphragm and mercury
cells. The remaining technologies account for about 3% of installed
capacity. The helper retains the native liquefaction electricity and
waste heat per kilogram. The published inventory also uses chemical-process
steam measured in megajoules. The direct link uses native plant steam heat
with a different fuel mix and a closed steam system. For ethylene bromide,
the older European ethylene link becomes two regional links on the way to
ecoinvent 3.12. The scoped approval uses the native European steam-cracker
inventory for the Russian leg and preserves the combined ethylene demand.
Bromine, ethylene bromide and iodine pass with all identified dependencies.
`IEA PVPS inventory report <https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_,
`Euro Chlor, installed capacity by process in 2016 <https://www.chlorineindustryreview.com/competitive-supplier/>`_,
`European Commission chlor-alkali reference, section 2.6 <https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2019-11/CAK_BREF_102014.pdf>`_,
`FOEN plastics inventory, Ethylene, average, at plant <https://esu-services.ch/fileadmin/download/ulrich-2026-FOEN-LCI%20of%20plastics.pdf>`_.

The gallium chloride inventory also uses the existing European liquid
chlorine model. The original study specifies liquid chlorine production
and European electricity for the gallium chloride reaction. The European
2016 capacity mix represents chlorine procurement for this foreground.
The two suppliers produced by the ecoinvent version migrations link to
the same UVEK model and retain the combined chlorine mass. The conversion
keeps reaction electricity separate from chlorine liquefaction. The
gallium chloride inventory passes with its identified dependencies.
`Pallas et al., supporting information S7 <https://doi.org/10.1007/s11367-020-01791-z>`_,
`Euro Chlor, chlor-alkali capacity by technology <https://eurochlor.org/app/uploads/2021/11/Euro-Chlor-Industry-Review-2020-2021.pdf>`_,
`Published CLIC gallium chloride inventory <https://clic.psi.ch/datasets/gallium-chloride-production/versions/1.0.0/>`_.

Twelve power generation, chemical and aluminium refining inventories
use the same European liquid chlorine model. It preserves the recorded
chlorine mass and includes liquefaction. It ends at the factory gate.
Finished chlorine delivery contributed at most 10% in each screened
EF 3.1 category. Production technology and allocation still affect
the results.
`Published CLIC archive <https://zenodo.org/records/24278693>`_.

The reverse-osmosis inventories still need two supplier decisions. The
Canadian report specifies a polyacrylic-acid antiscalant. The CLIC
acrylic dispersion is a paint-material proxy. Changing its solids
fraction would leave the required antiscalant unresolved. The report
also gives a generic chlorine dose. The cited Florida assessment uses
sodium hypochlorite at its seawater plant, leaving the supplied form and
active-chlorine basis open for the CLIC recipes.
`NRC hydrogen pathway assessment, Table 7-3 <https://publications.gc.ca/collections/collection_2022/cnrc-nrc/NR16-399-2022-eng.pdf#page=64>`_,
`Carollo, Florida desalination assessment, section 3.3.4 <https://www.sfwmd.gov/sites/default/files/documents/waterdesalinationconcentratemgmtpiloting-dec09-carollo.pdf>`_.

The tin(IV) chloride inventory buys gaseous chlorine as a reagent and
chemical-industry steam as useful heat. It uses the native European
membrane-cell supply for chlorine and existing European chemical-plant
steam heat. The source chlorine market includes several production
routes. Membrane cells are the predominant European technology. The
native suppliers use their own electricity, fuel and allocation
assumptions. The conversion keeps the reagent and heat quantities,
separate freight and the foreground chlorine release.
`Published CLIC tin(IV) chloride inventory <https://clic.psi.ch/datasets/tin-iv-chloride-production/versions/1.0.0/>`_,
`Euro Chlor, technology shares in 2023 <https://eurochlor.org/app/uploads/2024/08/Chlor_Alkali_Industry_Review_2023_2024.pdf>`_.

The steam and gas review retains European chemical-process steam and the
formaldehyde steam coproduct. It also retains the European 25-bar hydrogen
producer using the Swiss UVEK inventory from the same reforming study. The
source and target use different gas supplies, water inputs and direct
emissions. Merchant hydrogen requires additional compression and delivery.
The liquid oxygen and nitrogen links lose onward freight when they replace
a delivered market with an at-plant cryogenic process.
`Antonini et al. (2020) <https://doi.org/10.1039/D0SE00222D>`__.

The compressed-air links are blocked where the pressure differs or the
reference measures a different quantity. The source counts air delivered
after distribution losses. The reviewed UVEK references count air produced
at the compressor outlet, so equal cubic metres supply different amounts
of usable air.
`Frischknecht and Steiner (2008) <https://esu-services.ch/fileadmin/download/Frischknecht-2008_engineering_080314.pdf>`__.

The fuel review retains Swiss refinery diesel and kerosene and the Swiss
consumer supply of liquefied petroleum gas. It also retains reviewed petrol
blends when the constituent proportions agree and records differences in
fuel suppliers and freight. Markets that deliver fuel to the consumer cannot
use refinery outputs when that change would remove distribution. Low-sulfur
fuel links remain pending where the UVEK reference grade is unclear. Generator
links preserve the extraction-site convention for counting methane, nitrogen
oxides and sulfur dioxide in the extraction inventory.

The petrochemical review retains European ethylene, ethylene oxide, glycol,
acrylic acid, liquid toluene and toluene diisocyanate links where the reference
product and production stage agree. The European UVEK ethylene inventory is
based mainly on naphtha and condensates, making it a poor proxy for the
reviewed ethane-dominant steam crackers. The mixed-butene links still need
confirmation of the supplied mixture.

The plastics review retains matching European film and pipe extrusion,
injection moulding, calendering and fleece manufacturing energy. The retained
fabrication links supply processing separately from bulk resin. A generic
forming operation cannot replace a specified composite or multilayer process,
and primary resin cannot replace recovered pellets or recycling residues.
The market helper for recycled polyethylene and polypropylene flakes is also
blocked because its UVEK dependency supplies fleece manufacturing energy.
The reviewed European CLIC battery binder buys one kilogram of
emulsion-polymerised styrene-butadiene rubber. The native UVEK binder
provides the same type of polymer before electrode preparation. The native
exchange records 1.8 cubic metres of wastewater alongside 1.8 kilograms
of process water. Baars reports 1.8 litres of wastewater per kilogram of
binder in the battery model. The helper corrects this one exchange to
0.0018 cubic metres. It uses the existing Swiss treatment service for
the same low-load stream and preserves the separate cooling-water flows.
The native legacy volatile emissions are retained. They agree closely
with the battery model and exceed the European industrial benchmark.
The helper represents factory-gate supply. Finished-product freight
accounts for under 5 percent of each of the 16 EF 3.1 midpoint results
for the source market. The unit correction lowers climate change by
about 15 percent and water use by about 58 percent in the native binder
inventory. The approval is limited to the published battery binder.
`Schmidt et al., NMC battery workbook, refined sheet <https://acs.figshare.com/articles/dataset/Additional_Emissions_and_Cost_from_Storing_Electricity_in_Stationary_Battery_Systems/7868624>`_,
`Baars, Table B.33, battery binder inventory <https://theses.ncl.ac.uk/jspui/bitstream/10443/5954/1/BaarsJ2022.pdf>`_,
`European Commission, Production of Polymers, Table 7.3 <https://bureau-industrial-transformation.jrc.ec.europa.eu/index.php/reference/production-polymers>`_,
`CLIC styrene-butadiene rubber supply <https://clic.psi.ch/datasets/market-for-styrene-butadiene-rubber-sbr/versions/1.0.2/>`_.

The product review retains matching ammonium chloride and sulfuric acid from
viscose, documenting differences in inputs, allocation and geography. It
rejects mappings that substitute vegetables for coffee beans, preservative
production for wood-treatment operations, and bundled internet use for
laptop-only operation. The European potassium fertiliser proxy still needs
evidence for regional nutrient-carrier mixes. The deep geothermal drilling
links still need evidence that the UVEK borehole inventory from a carbon
storage study represents the depth and design of the source wells.
`Volkart, Bauer and Boulet (2013) <https://doi.org/10.1016/j.ijggc.2013.03.003>`__.

The review checks which activity carries treatment and production burdens.
Both databases have a reference for mercury recovered from fluorescent lamps.
Each puts the treatment inventory on the separate disposal activity, so the
recovered-mercury link is retained. The link from the ecoinvent electronics
treatment service to a UVEK reference for a separated metal fraction is
rejected because it would drop the treatment. A separate UVEK disposal
operation also cannot replace a clinker-production waste reference that
carries no separate treatment exchanges.

The reviewed direct links include country-specific delivered electricity and
gas, international LNG delivery from the same origin to the same destination,
and signed disposal of hard-coal and lignite ash. Seven European impact-extrusion
steps retain the same operation and low-voltage electricity per kilogram.
UVEK uses its 2023 ENTSO-E electricity mix and separately reports dissipated
heat. The corresponding rest-of-world steps are blocked where their electricity
comes from other regions. Primary aluminium and dedicated power links are
blocked where they substitute a European or global mix for a defined regional
supply. New manufacturing scrap cannot replace processed post-consumer scrap
or remelted alloy. Global market candidates are also blocked where a majority
of their original supply comes from producers with an incompatible geography
or production boundary. The Swiss rail freight helper retains the original
diesel and electric traction shares per tonne-kilometre. Its newer UVEK electric
rail inventory uses roughly half the source electricity per tonne-kilometre.
Swiss hydraulic lime retains its direct link. The clay and limestone inputs
match, and UVEK uses a different kiln-energy assumption with about half the
hard coal. The Swiss unpolluted wastewater market also retains its direct link.
Both models include sewers, with differences in the treated share and energy use.
Both Swiss sprinkler inventories supply one cubic metre with the same water
sources and irrigation efficiency. The UVEK authoring report confirms its
electricity requirement per cubic metre. The ecoinvent model represents
the same service with lower electricity demand at the pump.
`Life cycle assessment of tomatoes and green beans production, figures 13 and 14 <https://www.bafu.admin.ch/dam/en/sd-web/GVmLWCDjKVBI/report_tomatoes_and_beans.pdf>`__

The European landfill treatments for basic oxygen furnace waste and steel
rolling sludge retain direct links to the Swiss UVEK model. Both inventories
use the same dose of cement for solidification. UVEK's documented chromium VI
modelling revision can materially change toxicity results. Some market helpers
for these wastes still need review of the treatment geography or of the freight
already included in the UVEK landfill. The report distinguishes the documented
modelling difference from those open questions.
`Life Cycle Inventories of Steel and Iron Processes, sections 6.1 and 6.4 <https://www.bafu.admin.ch/dam/bafu/en/dokumente/wirtschaft-konsum/externe-studien-berichte/life-cycle-inventories-of-steel-and-iron-processes.pdf.download.pdf/Life_Cycle_Inventories_of_Steel_and_Iron_Processes_2021.pdf>`__

The review blocks substitutions
that change a pure voltage step into a delivered grid market, replace a
specified electricity origin with a grid mix, or assign an unrelated product to
a land-use change exchange. It also rejects substitutions that add grid delivery
to electricity generation or drop a separately modeled freight leg from a market.
Other verified mismatches include post-incineration residues sent to a different
waste-treatment stage, sludge with a different moisture basis, and lorry
services with incompatible emissions classes or gross weights. A single
incinerator cannot replace a municipal waste market that also uses landfill or
other treatment methods. Some UVEK incinerators include freight for outgoing
residues and plant supplies. The ecoinvent waste markets separately include
delivery of the waste to the plant. Building-waste entries with deconstruction
are excluded for waste that has already been generated. The retained coal-slurry
and generic non-sulfidic tailings links preserve their physical releases and
land occupation. UVEK omits the source's waste-disposal reporting indicators.
Sulfidic tailings reviews consider the ore, hydrology and release pathways
before approving a generic disposal proxy. The review retains two Swiss
municipal incinerator energy links for internal reuse. Both assign the impacts
to waste treatment. It rejects links that erase impacts carried by the source
energy or substitute general municipal incineration for a specified waste or
geographic origin. For cogeneration, the review checks fuel, plant design,
useful output and allocation between heat and electricity. It rejects the biogas
engine links where the fuel supply shifts from a mix with about half manure
digestion to a Swiss mix dominated by biowaste and sewage sludge. Wind turbine
towers and foundations cannot replace complete turbines or electrical connections.
Retained gas links record the approximate fuel-use difference
on a common energy basis. Reviewed passenger-car links preserve size, fuel type
and Euro class, with differences in fuel blends recorded.

For shared inventory models, the review checks the reference output, input
functions, signed amounts and elementary flows by compartment. The review
records geographic proxies in linked suppliers where these differ.
Unit reviews check what the quantity measures. For example, agricultural drying
per litre of water removed and gas processing per cubic metre measure different
things.

Fertiliser review distinguishes product mass from nutrient content. A valid
nutrient factor still needs the right carrier, blend and delivery. For example,
two urea links have the nitrogen conversion and lose the ocean freight in the
source delivery markets. Retained Swiss field services document the differences
in airborne chromium speciation and waste heat alongside the shared operating
inventory.

The chemical review retains specific European plant-gate resin and monomer
links, three extruded polystyrene grades and a primary metallurgical alumina
link. It documents differences in surveys, feedstock logistics, and process
emissions. Rejected substitutions include recycled feedstock mapped to virgin
resin, a finished textile mapped to granulate, and chemical markets whose
finished-product freight is missing from the native plant-gate inventory.

The water review distinguishes treatment at a plant from collection or delivery
through a network. It also checks the fraction of wastewater sent to treatment,
the reported electricity demand and the receiving compartments for releases.
The Swiss water-network construction link retains the materials and end-of-life
quantities per kilometre, with freight and waste-treatment differences recorded.
The Swiss sprinkler link records the documented difference in pump electricity.
The candidate for operating drip irrigation is a native installation that lacks
the source's water withdrawal and operating pump exchanges.

Sixteen collected Swiss wastewater links retain the native treatment models.
The ecoinvent market includes its sewer shares and the share reaching treatment.
The corresponding UVEK inventory includes a named capacity class of plant and its
sewer infrastructure. Both cover collection and treatment of the same wastewater.
Pollutant fate and operating energy can differ. The newer ecoinvent model uses
regional treatment shares and revised transfer and composition assumptions.
The separately linked ecoinvent treatment-only cases need review where the UVEK
inventory also contains sewers. A match can count collection infrastructure
twice when the foreground models it separately. The Swiss deionised-water link
retains ion exchange and the same feed-water quantity. The models source that
water differently and use different electricity and regeneration inputs.

Six Swiss sewer construction links retain the same service life, material and
excavation quantities per kilometre. The Swiss sewage-sludge digester link
also retains the same quantities and land use. UVEK names freight separately
and uses its own material suppliers. Entire treatment plants require matching
capacity and process design. The review blocks links that substitute a
conventional plant for an aerated lagoon or link one plant to a different
capacity class. The Swiss raw municipal sludge link retains incineration of
the same waste, with differences in residue handling and flue-gas cleaning.
Links that substitute raw municipal sludge for sludge produced by industrial
wastewater treatment or landfill leachate treatment are blocked. Heat outputs
that have only a reference in the source cannot take the operating burdens
of a UVEK heat supply.
`Doka's regionalised wastewater model, sections 2 and 18–20 <https://www.doka.ch/06_WastewaterDoka2021.pdf>`__

The retained Swiss polyethylene waste links include delivery to municipal
incineration. Ecoinvent sends nearly the entire stream to incineration. UVEK
models incineration for the full stream and uses road transport in place of the
source's road and rail mix. The target adds incoming freight to the plant-gate
treatment links, so those are blocked. The Swiss polypropylene market link is
also blocked because UVEK uses a polyethylene proxy with substantially less
moisture per kilogram of incoming waste.
`Swiss waste treatment report, section 2.9.11 <https://www.bafu.admin.ch/dam/de/sd-web/AZteNSLIvKfD/harmonisierte-oekobilanzen-der-entsorgung-von-baustoffen.pdf>`__

Swiss average municipal waste retains a direct link to Swiss incineration.
The two inventories represent the same waste stream at the plant gate, with
different estimates for composition and fly-ash treatment. Country-specific
municipal waste compositions and landfills with local infiltration and leachate
treatment assumptions cannot generally use the Swiss inventories.
`ecoinvent 3.11 change report, section 11.5 <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf>`__

The electricity review checks the grid area, voltage and delivery stage. It
also follows imports and voltage changes to document generation shares and
losses. The Brazilian low-voltage group traces more generation per delivered
kilowatt-hour in ecoinvent than in UVEK. Both serve the Brazilian low-voltage
grid and both mixes are dominated by hydropower. The Colombian
medium- and high-voltage links retain the same national grid service. UVEK
uses a documented 50:50 split for hydropower, with reservoir and run-of-river
plant models from other regions. Ecoinvent uses mostly Colombian tropical
reservoir generation. The ENTSO-E links retain the regional grid service and
record UVEK's different country membership, including its treatment of Great
Britain and Ukraine.
`UVEK electricity mixes report <https://www.aramis.admin.ch/Default?DocumentID=74471&Load=true>`__

Fuel-specific French and German electricity imports are blocked where UVEK
uses the exporting country's overall mix. Imports of specified hydropower
and wind generation also stay blocked where the target uses Swiss plants.
The review also blocks links that replace the European attribute mix or
Swiss renewable products with physical consumption, residual attributes or
total domestic production.

The infrastructure review retains the corresponding plant components and
start-up service for the documented 160 kWe Jakobsberg cogeneration unit.
Its market links combine regional versions of the same equipment or service
without an extra delivery leg. Differences in electricity, heat, material
freight and service travel are recorded. The separately modelled assembly
energy cannot use the generator and motor assembly. Lean-burn electricity
from 50 to 1,000 kWe plants also stays blocked against a 15 kW thermal unit.
`Original cogeneration inventory <https://www.scribd.com/document/1070780286/2007-LCI-Energy-Systems-Dones>`__

The factory and finished CIS and ribbon-silicon photovoltaic panel links
retain the specified production infrastructure or module type and physical
reference unit. UVEK uses different upstream supply and freight. Amorphous
silicon panel links remain open because the rated power differs for modules
with the same area and mass. The mono- and multicrystalline panel links need
confirmation of the frame and rated output per square metre.
`Original photovoltaic inventory, sections 8 and 9 <https://treeze.ch/fileadmin/user_upload/downloads/PublicLCI/jungbluth-2012-LCI-Photovoltaics.pdf>`__

The gas pipeline links retain one kilometre of the corresponding installation
by pressure class or long-distance capacity and placement. The Swiss
distribution links and long-distance gas and crude oil links preserve the
asset function with different material sourcing, maintenance and waste
assumptions. Two regional high-pressure configurations remain open because
their pipe mix and recorded decommissioning differ from the Swiss model.
`Natural gas pipeline inventory <https://esu-services.ch/fileadmin/download/publicLCI/bussa-2022-LCI%20for%20the%20gas%20distribution.pdf>`__

The review rejects the low- and medium-voltage European links labelled
``RER``. The Russian national grid directly contributes about a quarter of
the UVEK regional mix, and the ecoinvent group excludes it as a direct member.
The African regional links remain pending while the representativeness of
the eight-grid sample is checked. Icelandic links are rejected where the
native mix omits geothermal generation and the traced electricity supply
falls short of the reference output.

Twenty-one alpine reservoir links retain the same generation service. The
ecoinvent inventories already use Swiss dam data, and the underlying gravel,
cement and construction diesel quantities per generated kilowatt-hour are
similar. UVEK shares some burdens with pumped storage and uses different
reservoir emissions and water-throughput assumptions. The review blocks
links from non-Swiss pumped-storage generation where the target would change
the main pumping input to Swiss electricity. It also blocks the regional
1–3 MW onshore wind links that substitute both the Swiss wind resource and a
farm mix that includes 3.4 MW turbines.
`UVEK wind energy inventories, section 4 <https://www.aramis.admin.ch/Default?DocumentID=73552&Load=true>`__

Seven boiling-water reactor links retain a shared plant model and substantially
the same direct radioactive releases by isotope and compartment. The linked
UVEK spent-fuel inventories send a larger share to reprocessing. The
retained links record that difference along with the different fuel
and cooling-water assumptions. Pressure-water reactor links with unresolved
plant or fuel-cycle geography remain pending.

Seventeen hard-coal and lignite electricity links retain generation in the
same country and from the same fuel. The UVEK model combines power-only
generation with the share of cogeneration allocated to electricity. It keeps
the heat share in separate inventories. The review records differences in
fuel use, direct emissions and ash handling. Eleven same-country oil
cogeneration links retain electricity from the same fuel after the UVEK fuel
coefficients were traced to the published method for accounting for useful
heat. Denmark and Croatia remain pending because the stored factors do not
tie back to the country entries in that table.
The review blocks links that replace a small gas cogenerator on a low-pressure
network with a utility-scale power plant supplied by high-pressure gas.
`UVEK solid fossil fuel inventories, section 3.4 <https://www.bafu.admin.ch/dam/it/sd-web/XVkGRavfv4GQ/report_lci_solid_fossil_fuel.pdf>`__,
`ecoinvent energy systems report, section 4.3.7 and table 4.5 <https://ecolo.org/documents/documents_in_english/Life-cycle-analysis-PSI-05.pdf#page=28>`__

The construction-material review checks clinker content, binder type, recycled
aggregate content and delivery of the finished material. The retained Swiss
CEM II/A link preserves the plant-stage product and records the change in kiln
fuel. The Swiss CEM III/B link is rejected because the UVEK grinding route
excludes the raw blast-furnace slag supply included by ecoinvent. For construction
waste, the review checks deconstruction, collection, sorting and disposal as
separate stages. Six Swiss links retain preparation for recycling with matching
diesel use and dust flows, using a negative conversion factor to preserve waste
demand and avoided-treatment credits.
The review also blocks helpers that reuse a rejected dependency, including a
scrap-supply helper that uses concrete disposal in place of aluminium scrap and
four waste-treatment helpers with the rejected Australian low-voltage grid link.
Three more helpers repeat rejected substitutions. They use building-board
incineration for sewage sludge from board production, a reference for a
separated aluminium fraction for mechanical printer treatment, or the
low-moisture polyethylene proxy for wet polypropylene.

The battery review checks the active chemistry and distinguishes powder, finished
electrode, cell, pack and delivered market. Helpers that replace NCA, NMC532,
NMC622 or NMC811 cells with NMC111 cells are blocked. The scoped CLIC NMC622
pack helper uses the native NMC622 cell. The complete LFP pack helper remains
blocked because its UVEK cell uses substantially more direct electricity per
kilogram and the models give no common capacity or manufacturing basis to
explain the difference. The retained foil
links preserve the rolled metal and four freight coefficients, and record an
additional native air-freight input. The retained spent lead-battery market
contains one allocated scrap stock and no further treatment or transport.

The crop review distinguishes cultivation, conditioning for sowing, and finished
market delivery. It rejects farm links that drop irrigation even where reported
yield and moisture agree. The German maize and potato starch links match on
factory inputs but lose irrigation in the upstream crop supply. Bagasse and beet
pulp helpers are blocked where the native plant assigns different shares of
cultivation and processing to the coproducts. Retained potato planting,
grading, and other field operations preserve their equipment and operating
quantities and record changes in supply geography and chromium speciation.
The five starch wastewater bottom-ash helpers retain the direct releases, slag
compartment demand and any collection freight. They use reported Swiss proxies
for landfill operation and construction.

The review also retains matching Swiss planting seed, dry-matter grass
silage and milled feed. It blocks links that replace sweet corn with mature
grain or add milling to a raw crop. The Swiss maize link remains pending
because a kilogram at 16% moisture contains less grain dry matter than a
kilogram at 14% moisture. The Spanish unheated strawberry link is also
pending. The unusually large polyethylene disposal quantity in the local
UVEK inventory also appears in the
`published inventory report, Figure 18 <https://www.bafu.admin.ch/dam/de/sd-web/sVzjkodDvSwz/report_lca_strawberry_asparagus.pdf#page=48>`_.

The field operations review retains machinery by class, lifetime and repair
assumptions. It retains regional sowing, mowing and tillage links that supply
the same operation and records differences in fuel, equipment and suppliers.
It rejects planting links that drop a combined starter fertiliser application
and baling links that change the weight and wrapping of the reference bale.
The market for the two-row planting service is retained because its suppliers
perform the same operation and the market adds no transport or losses.

The aviation review retains passenger and belly-freight services where the
UVEK representative distance fits the ecoinvent class. In particular, UVEK
short haul corresponds to ecoinvent very short haul, which covers flights
below 800 km. The retained links document the different fleets, load and
emission assumptions, and the way UVEK represents aircraft maintenance
through additional manufacturing demand. Dedicated cargo links are rejected
because the UVEK freight model represents cargo carried on passenger flights.
Mixed freight markets are pending. The airport link is rejected because the
ecoinvent airport bundles lifetime operation and disposal, which UVEK models
in separate datasets. See the
`UVEK air transport inventory report, sections 2.2 and 5.2–5.5 <https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Mobility/735_aircraftTransport_2021_v1.2.pdf>`_
and the `ecoinvent air transport inventory report <https://sri-lci.ecoinvent.org/files/sectorial_report_sri_glo_air_transport_v2.pdf>`_.

The cogeneration review retains equipment packages with matching plant
ratings and component quantities. It also retains the 100 kW absorption
chiller that supplies chilled water from cogenerated heat. Cooling links that
specify a subzero temperature are rejected because the UVEK inventory
represents the chilled-water service. Low-voltage electricity from small
cogenerators cannot use the utility-plant busbar model. For the retained
German combined-cycle and Swedish cogeneration electricity links, the review
records differences in allocation, efficiency and fuel supply.

The gas supply review retains matching vehicle gas at the station, biomethane,
pipeline transport and turbine combustion. It also retains venting with the
same gas withdrawal and release quantities, and the signed conversion for
sweet-gas flaring at 36 MJ per cubic metre of the reviewed flare inventory.
It rejects liquefied natural gas links that switch the country of origin or
drop tanker freight. Imports that would move seasonal storage outside the
linked inventory remain pending. The Algerian tanker link to Europe is also
pending because the older UVEK reference uses different gas density and
heating-value assumptions per cubic metre. See the
`ecoinvent fuels documentation <https://support.ecoinvent.org/fuels>`_, the
`earlier UVEK gas transport report, Table 3.1 <https://esu-services.ch/fileadmin/download/publicLCI/bussa-2021-LCI%20for%20the%20gas%20distribution.pdf>`_,
and the `updated UVEK gas supply reports <https://www.bafu.admin.ch/dam/fr/sd-web/9dlKQYinQXmb/reports_lci_crude_oil_natural_gas_plastic.zip>`_.

The refinery review retains matching Swiss fuel at the refinery gate and
European light fuel oil with onward delivery. Markets mapped to refinery-gate
products are blocked when the link drops that delivery. The retained
unleaded petrol links supply a kilogram at the refinery gate. When a link
uses the Swiss model for another region, the review records the change in
crude sourcing, refinery configuration and allocation. The retained refinery
gas furnace links use the same megajoule of fuel energy. Different heating
values explain the difference in gas mass per megajoule. The two refinery
waste gas links retain the signed conversion from waste input to flare demand.
The review leaves lubricant formulation and some alternative refinery routes
pending where product grades or processing boundaries need verification.
See the `refinery inventory report, Table 3.10 <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2018-LCI%20for%20oil%20refinery%20processing%20and%20products.pdf>`_
and the `oil-products distribution report <https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2018%20LCI%20of%20storage%20and%20distribution%20for%20oil%20products.pdf>`_.

The metals review retains country-specific gold from mining through refining
in Australia, Canada, Tanzania and the United States. The same-country links
agree on several major process inputs. Their background suppliers can differ.
The primary mischmetal link supplies the same metallic alloy from bastnaesite.
The review rejects links that replace separate rare-earth oxides with that
alloy, and links that replace unrefined metal or a mixed gold-silver ingot
with a refined single metal.

Joint gold and silver production in Chile and Papua New Guinea, two Swedish
silver routes, and country-specific primary platinum-group metals retain
their supplied metal and refining stage. The Swedish ore-to-silver link
includes beneficiation through a separate UVEK input. Replacing a specified
catalyst or electronics-scrap recovery route with a mostly primary supply mix
changes the process purchased. Global market links to European storage remain
pending while the regional sourcing and air-freight assumptions are checked.

The uranium-enrichment review rejects 42 links from a service measured per
unit of separative work to construction of one facility. Five links keep the
same construction function and legacy design. Two diffusion-plant links
remain pending while the use of a US construction inventory for wider
geographies is checked.

The Swiss sawmill links retain the wood type, dimensions and moisture grade of
planed timber. Links to shavings, sawdust and slabs use the same dry-mass
basis. The sawnwood and green coproduct links include log delivery to the
mill. UVEK lists freight separately, while ecoinvent includes it in the log
market. Links between Swiss mills also retain air-dried and kiln-dried beams,
boards and laths at the specified moisture. Six Swiss production mixes retain
all three dimensions, with differences in some production weights and drying
shares. The planed hardwood mix is rejected because its proposed replacement
supplies boards only. The delivered market links are rejected where the
sawmill datasets leave out the finished timber haul. The follow-up approves
European suppliers that match the Swiss mill's processing and wood
specifications. Wider regional links still need evidence on the feedstock
and forestry models.

The impact extrusion links keep the metal, temperature regime, stroke count
and processing stage. The linked heat and electricity supply can differ.
The global processing markets have no linked delivery and use regional
variants of the same forming model. UVEK uses European background inputs.

The maintenance review retains the same equipment class and scope for lorries,
rail vehicles, bicycles, buses, barges and selected cogeneration equipment.
It rejects links that assign power-line maintenance to railway bridge
infrastructure or reduce the container-ship overhaul to repainting. The
operating links retain the appropriate housing and storage designs.
The review rejects solar-only links that add gas backup and standalone
computer modes that add internet service. The regional flat-plate solar
links remain pending while their heat-yield assumptions are checked.

The heat-production review retains matching oil, gas and coal equipment and
records differences in fuel supply, efficiency and emissions. It rejects a
heat-pump link that adds building distribution and solar backup links that
replace the actual fuel mix. Wood heat links remain pending where the
native combustion notes conflict with the stated equipment rating.

The chemical review checks the individual reference output of multi-product
processes. A shared description can carry the identifier of the main
product. The review rejects links that replace a xylene isomer with mixed
xylenes, or that keep a fertiliser's numeric quantity when the reference
changes from product mass to nitrogen mass. It retains European methyl
acetate from the same documented butane oxidation process and Swiss biomass
methanol with delivery. Other market links remain pending where the UVEK
plant's freight may represent incoming materials only.
`UVEK plastics inventory report, table 2.1 <https://esu-services.ch/fileadmin/download/ulrich-2026-FOEN-LCI%20of%20plastics.pdf>`_.

Formula, process inputs and the product name support the UVEK butyl acetate
and methyl formate identities despite conflicting identifiers in their notes.
Their market links still require evidence about customer delivery.
`NIST n-butyl acetate <https://webbook.nist.gov/cgi/cbook.cgi?ID=C123864>`_,
`NIST ethyl acetate <https://webbook.nist.gov/cgi/cbook.cgi?ID=C141786>`_,
`NIST methyl formate <https://webbook.nist.gov/cgi/cbook.cgi?ID=107313>`_,
and `NIST n-butyl formate <https://webbook.nist.gov/cgi/cbook.cgi?ID=C592847>`_.

The chemical review retains matching factory-gate production routes for
acetaldehyde, maleic anhydride and selected other chemicals. It blocks heat
from chemical recovery steam where the proposed link would use dedicated
heat generation. Hypochlorite links remain open while the mass of the
active ingredient is reconciled with the mass of the solution. Phosgene
links remain open because the UVEK name and description specify different
physical phases.
`ecoinvent chemical inventory, report 8
<https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals>`_

The review retains matching factory production of ethyl acetate from ethanol,
isopropanol from propylene, methyl ethyl ketone from mixed butene, methyl
formate from methanol and liquid propylene oxide by the chlorohydrin route.
The acetone process that specifies isopropanol requires a different route
from the native cumene process. Acrylate markets remain blocked where the
native supplier changes the ester or drops freight of the finished product.
Methyl methacrylate stays open until the native profile's treatment of the
two acid recovery routes is verified.

Swiss integrated fodder beets and Malaysian palm fruit bunches retain their
farm-gate links. The Malaysian inventories use different methods for
land-use-change emissions. The self-loading trailer retains the same
loading, transport and discharge service per cubic metre, including for
Quebec, where machine size and diesel use differ. The delivered beet and
palm fruit markets add transport beyond the farm. Pure bark and mixed
sawmill residue also remain blocked against under-bark forestry products.
Swiss municipal incineration of untreated wood keeps the same treatment
service. Two sanitary-landfill links remain open while the waste moisture
basis is checked. The European waste-wood markets include routes such as
landfill and open burning that the proposed Swiss incineration link omits.
`Oil palm inventory, sections 6.4 and 6.7
<https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf>`_.

The review retains Swiss integrated and organic fava beans with matching
grain moisture and drying. Canadian and rest-of-world fava beans remain
open because the ecoinvent reference water content conflicts with the
stated drying endpoint. Transport to the buyer remains part of the crop
market. The feed mill links remain open while the native scope of freight
is established.

Matching uncoated oriented strand board and average-glue particleboard
retain their factory-gate links. The native inventories include input
freight and model post-consumer wood and biogenic resources differently.
The ecoinvent panel markets include separate transport of finished boards.
Swedish bundled energy wood keeps the species and dry-mass basis, and
Brazilian Paraná pine residue retains the same kiln-dried sawmill product.
The wood wool residue links remain open while the reference volumes at
different moisture contents are checked. The dry wood ash links retain
their specified disposal routes through municipal incineration or
sanitary landfill. `UVEK wood inventory report, sections 1.2, 2.6 and 4.2
<https://www.dflca.ch/inventories/Hintergrund/Werner_2017-report_wood_KBOB_2016.pdf>`_.

The review retains plant-gate hard coal briquettes and matching construction
and disposal packages for coal facilities. It retains the same cryogenic
argon products with differences in electricity and co-product allocation.
Argon venting remains blocked against liquid argon production. Wood syngas
retains fixed-bed and fluidized-bed plant production and the equal mix of
those routes. The global nickel market remains blocked against primary
nickel at the factory because the market also includes secondary production
and delivery. `ecoinvent chemical inventory, report 8, section 7
<https://www.scribd.com/document/1003674374/08-Chemicals-Ecoinvent%E6%95%B0%E6%8D%AE%E5%BA%93>`_.

The bulk iron market retains collection and sorting. The sorting plant link
alone remains blocked because the same native inventory would add collection.
Both cement and mortar routes retain demolition and the specified landfill
stage, including sorting where applicable. The refractory lining treatment
retains cement stabilisation and landfill. The collection market for that
waste remains blocked because the native freight carries stabilising cement
only. Drilling waste retains the two separate treatments at the site. The
Swiss drilling waste market includes both of those treatments and collection.
`Building material disposal, sections 3.4.4 and 3.4.5
<https://www.doka.ch/13_V_building_material_disposal.pdf>`_.

Conventional packed clay roof tiles retain the matching factory process.
Glazed tiles and markets that deliver finished tiles remain blocked against
it. Wet filament winding and hand lay-up are processing services. The native
candidates cover fibre handling or supply a complete composite with its raw
materials. `ecoinvent filament winding documentation
<https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/92747/documentation>`_.

The battery-material review retains matching plant processes for Chilean
brine lithium carbonate, anhydrous lithium hydroxide, hydrothermal lithium
iron phosphate and lithium manganese spinel. The inventories can allocate
inputs and by-products differently. The lithium chloride link remains open
until the hydrochloric acid quantities can be put on a common basis. The
solid-state lithium iron phosphate and delivered mixed-market links remain
blocked against the hydrothermal plant. `Hydrothermal lithium iron phosphate
inventory, section 4.5 and Table S7
<https://pstorage-acs-6854636.s3.amazonaws.com/4309258/es103607c_si_001.pdf>`_.

The plastics review retains the corresponding routes for building insulation
waste made of expanded polystyrene, including collection and incineration.
Corresponding direct PVC treatment links retain the same waste grade and
disposal method. Mixed PVC waste markets remain blocked where the UVEK
candidate represents municipal incineration alone. `Waste treatment general
report, Table A.5 <https://www.doka.ch/13_I_WasteTreatmentGeneral.pdf>`_.

The chemical review retains corresponding factory processes for
butyrolactone, synthetic glycerine, isopropyl acetate and vinyl acetate.
The native dimethyl sulfoxide candidate recovers solvent in a carbon-fibre
plant, so it cannot supply virgin solvent synthesis. Glycerine from oil
esterification remains open while the grade and mass basis are checked. The
native inventories use the allocation from a study of lower-purity glycerine
for biogas. `Carbon fibre manufacturing study, Figure 1
<https://juser.fz-juelich.de/record/878557/files/Postprint.pdf?version=1>`_,
`Biogas production inventory, section 8.6
<https://www.aramis.admin.ch/Default?DocumentID=62237&Load=true>`_.

The waste review retains corresponding treatments for pulp sludge and
graphical paper at sanitary landfills, spent solvents at hazardous waste
incinerators and dry silicon wafer waste at underground deposits. The
source solvent incineration entries labelled with energy recovery have the
same exchanges as their unqualified counterparts. Waste markets remain
blocked where the target drops collection or a separate treatment route.
`Waste incineration inventory, section 2.2.2
<https://www.doka.ch/13_II_WasteIncineration.pdf>`_,
`Landfill and underground deposit inventory, section 10.2.1
<https://www.doka.ch/13_III_Landfills.pdf>`_.

The farm review retains fresh grass from the matching temporary or
permanent meadow on a dry-mass basis, integrated grass seed at the farm,
and greasy fleece and live sheep from the matching meat-oriented flock.
The same grass grade can come from a different land-use rotation. The
review blocks links that turn permanent grassland into a temporary crop.
Processed barley feed also remains distinct from grain at the farm.
Organic ryegrass seed remains open while processing freight is checked.
`Grass cultivation and seed inventory, chapter 2
<https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2007-17_Bioenergy.pdf>`_.

The review retains hardwood charcoal at the factory, untreated clay at
the mine and the service of conditioning natural gas before pipeline
entry. It blocks calcined clay against untreated clay. It also blocks
delivered shavings against the native mill process, which ends at the
silo after powered collection. `Swiss wood inventories, chapter 3
<https://www.dflca.ch/inventories/Hintergrund/Werner_2017-report_wood_KBOB_2016.pdf>`_.

The metals review retains primary aluminium ingots at the factory and
chloride-process titanium dioxide pigment. The native pigment inventory
aggregates extraction, incoming transport and production. The underlying
supplier breakdown is confidential. Sulfate pigment cannot use the
native mixed-route inventory, and chemical upgrading of synthetic rutile
cannot use an inventory for mined rutile concentrate. Iron sinter links
remain open while the moisture basis and treatment of fines are checked.
`European aluminium inventory, chapter 3
<https://european-aluminium.eu/wp-content/uploads/2022/10/environmental-profile-report-for-the-european-aluminium-industry.pdf>`_,
`Titanium dioxide inventory, chapter 85
<https://www.scribd.com/document/1003674374/08-Chemicals-Ecoinvent%E6%95%B0%E6%8D%AE%E5%BA%93>`_.

The plastics review retains the expansion service, with polymer supplied
separately, and the matching factory processes for glazing sealant and
steam-cracked propylene. Regional propylene mixes remain blocked when they
include substantial supply from coal, methanol or propane dehydrogenation.
The native polyether polyol inventory gives no molecular-weight grade, so
the proposed links for specific short- and long-chain grades remain open.
`PlasticsEurope propylene inventory
<https://plasticseurope.lca-data.com/datasetdetail/process.xhtml?lang=en&uuid=1771a376-4ca8-4652-a359-38ad04772ac4&version=00.00.001>`_,
`Long- and short-chain polyether polyol inventories, sections 2.1 and 2.2
<https://plasticseurope.org/wp-content/uploads/2023/03/ISOPA-Eco-profile_Polyols_2021.pdf>`_.

The construction review retains matching farm and municipal digesters, the
low-level waste repository structure and the corresponding wooden hall.
A larger digester designed for methane recovery cannot use the smaller
farm plant. Low-level waste disposal remains open because both inventories
describe the waste haul, while only UVEK links to it explicitly. The
review retains the original onshore and offshore oil and gas well models
with documented differences in how they treat drilling waste. Well closure
and dedicated geothermal drilling remain separate services.
`Oil and gas extraction inventory
<https://esu-services.ch/fileadmin/download/publicLCI/meili-2021-LCI%20for%20the%20oil%20and%20gas%20extraction.pdf>`_.

The bicycle review retains electric bicycle operation per kilometre,
including charging from certified renewable electricity as a separate
case. Bicycle production and disposal links remain open while the
whole-bicycle freight and battery inputs are checked. `Swiss electric
bicycle inventories, appendix
<https://ikaoe.unibe.ch/forschung/e-scooter/Anhang_zu_Schlussbericht_E-Scooter_2013.pdf>`_.

The infrastructure review retains matching construction and maintenance
packages, including the Swiss electricity network, the solar collector
factory and passenger-car maintenance. The published grid inventory assigns
voltage-transforming equipment to the lower voltage levels. Specified
direct-current lines cannot use the average Swiss network, and a small Swiss
waterworks cannot replace a much larger drinking-water or desalination plant
one for one. Core-network videoconferencing and subscriber access also cover
different stages. `Swiss grid inventory report, section 4.2 and Table 4.18 <https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Energy/itten-2014-electricity-mix-v1.3.pdf>`_.

The review retains matching factory-gate alcohols and amines, with differences
in energy, incoming freight and coproduct allocation recorded. The original
solvent inventory explains the feedstock approximations shared by both
databases for tert-amyl alcohol and ethylene glycol diethyl ether. Markets
that add delivery to the customer remain blocked where the proposed UVEK
dataset ends at the factory gate. Bromine stays open where the native brine
or seawater supply is unidentified. `Petrochemical Solvents inventory,
sections 2, 16, 23 and 37
<https://www.scribd.com/document/1070781198/2007-LCI-Petrochemical-Solvents-Sutter>`_.

The road and farm review retains the same road maintenance service per
metre-year, the manufacture and shredding of the compact car glider, and
field operations such as manure spreading and rotary windrowing. UVEK
uses Swiss plastics incineration for glider shredder rejects, while the
source uses a regional waste mix. A finished car still requires a separate
mapping for the full vehicle. The Swiss cold-pressed rapeseed cake cannot
use solvent-extracted meal because the products differ in residual oil.
`Bioenergy inventory, sections 17.7 and 17.8
<https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2007-17_Bioenergy.pdf>`_,
`Measured nutrient composition of pressed and solvent-extracted meal
<https://www.sciencedirect.com/science/article/abs/pii/0377840194900310>`_.

The materials review retains polyethylene fleece, packed high-alumina
refractory bricks, wood wool at the factory and cement-bonded wood wool
boards. The wood wool and board references use the moisture and density
bases in the original inventory. The wood wool and refractory markets
remain blocked wherever their customer freight would be lost. Liquid
packaging board stays open while the native substrate finish and reference
moisture are checked. `Wood inventories, section 10.3 and Figures 10.7–10.8
<https://www.scribd.com/document/1070781682/2007-LCI-Wood-as-Fuel-and-Const-Mat-Werner>`_.

The chemical and mineral review retains the factory processes for
oil-furnace carbon black, moist anion exchange resin, conventional light
soda ash and the corresponding loose or packed quicklime grades. Quicklime
markets with no separate delivery can use the matching production
inventories. Dense soda ash from the Hou process has a different grade and
coproduct route. `Conventionally produced light soda ash
<https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/4718/documentation>`_,
`Original furnace carbon black documentation
<https://eplca.jrc.ec.europa.eu/EUFRP/datasetdetail/process.xhtml?stock=SASLAB&uuid=e2e292c8-6a21-4827-9b04-6966845f80bb&version=01.00.000>`_.

The power review retains construction at the same rated capacity and
design, including the 400 MW combined-cycle plant. It retains the
Dresden electronics factory and the low-level interim storage
infrastructure, with updated construction supplies and different
demolition-waste handling. High-level waste storage stays separate.
Physical electricity consumption cannot replace the European Attribute Mix.
The native ENTSO-E aggregate also includes Switzerland and omits Great Britain,
which is a material contributor to the ecoinvent group for Europe without
Switzerland. `Natural gas inventory, chapter 11
<https://de.scribd.com/document/1070781665/2007-Natural-Gas-Faist-Emmeneger>`_,
`ecoinvent electricity and residual-mix documentation
<https://support.ecoinvent.org/energy>`_.

The waste review retains sanitary landfilling of cooling tower residue at
30 percent water and mechanical treatment of the fraction remaining after
manual dismantling of electronics. The separate cooling tower residue market
includes incoming collection, and the proposed landfill inventory starts
at the landfill gate. The market for the electronics fraction stays open while the
two source freight charges are checked. The gallium review retains the
generic semiconductor grade starting at 6N. Its separate delivered market
and the lower-grade refinery intermediate stay blocked. `Waste treatment
inventories, section 4.8.2
<https://www.scribd.com/document/1070783420/2009-LCI-Waste-Treatment-Services-Doka>`_,
`UVEK ICT inventory, sections 8.8.3–8.8.4
<https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_,
`ecoinvent 3.11 change report, section 9.2
<https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf>`_.

The transport review retains barges, freight wagons, and regional and
long-distance trains where both inventories describe the same design,
capacity and included services. Several track inventories in ecoinvent
bundle construction, maintenance and disposal. The proposed UVEK
construction datasets cover only the construction stage. The used-track
links also stay blocked where the source includes excavation and separately
managed ballast. `Transport Services inventory, chapter 6
<https://www.scribd.com/document/630839442/lca-transportation-pdf>`_.

The farm and forestry review retains matching bale loading, conditioned
barley seed and dry-matter hay production. The farm inventories make
different irrigation and upstream supply assumptions. The source and
target nursery inventories have the same seedling reference quantity,
confirmed by the quantities used in downstream forestry inventories.
The identified harvesters stay separate where one machine represents
a different design mass and engine rating. `Wood inventories,
forestry machinery specifications and nursery flows
<https://www.dflca.ch/inventories/Hintergrund/Werner_2017-report_wood_KBOB_2016.pdf>`_.

The construction review keeps reinforcement steel dismantling for direct
recycling. The sorting option stays open while its transport boundary
is checked. The proposed cured screed is a later stage than the dry
anhydrite mix, and the proposed duct treatment changes metal recycling
to material-specific incineration. `Building Material Disposal inventory,
section 3
<https://www.doka.ch/13_V_building_material_disposal.pdf>`_.

The chemicals review retains the 37 percent furnace liquor and the
48 percent hydrothermal liquor. The original inventories express both
references per kilogram of active sodium silicate. Powdered silicates
and different hydrate grades each keep their own reference. The proposed
calcium nitrate fertilizer uses a kilogram of nitrogen and includes
regional storage. The source uses a kilogram of calcium nitrate at the
factory. Ferrochromium links preserve the specified chromium grade, and
helium links distinguish crude gas, stockpiling and purified liquid supply.
`Detergent inventories, sections 5.1.4–5.1.6 and Tables 5.3–5.7
<https://www.scribd.com/document/1070780195/2007-LCI-Detergents-Zah>`_,
`Highly pure chemicals inventory, chapter 21
<https://www.scribd.com/document/1070780302/2007-LCI-Highly-Pure-Chemicals-Sutter>`_.

The equipment review retains the same 10 MW generator materials, the
same excavation service per cubic metre and the 500 MW oil power plant
infrastructure used by both databases. A 3 kWp building photovoltaic
system can use the matching electrical components. The 570 kWp
ground-mounted system requires its own components and cable lengths.
`Photovoltaic inventory, sections 10.10 and 11.1
<https://www.bifne.de/fileadmin/bifne/userdata/Dokumente/2009_-_Jungbluth_et.al_-_Sachbilanzen_von_Energiesystemen_-_Photovoltaik.pdf>`_.

The coatings review blocks one-to-one links that change how much binder
or solvent a kilogram contains. The native long-oil alkyd includes white
spirit, and the native offset ink includes its carrier oil. The native
acrylic binder and dispersion use an undiluted reference basis. The
ready-to-use filler remains open while its finished composition is checked.
Foil lamination preserves the same process per square metre of foil supplied
separately, with different binder and waste inventories. Conventional and
stretch blow moulding each retain their own forming service and yield.
`Chemical inventories, sections 8.3 and 90.2–90.3
<https://www.scribd.com/document/1003674374/08-Chemicals-Ecoinvent%E6%95%B0%E6%8D%AE%E5%BA%93>`_,
`Building products inventory, Figure 6.9
<https://belglas.com/wp-content/uploads/2019/01/07_buildingproducts.pdf>`_.

The food and forestry review retains raw cow-milk whey at the dairy.
The source assigns the whey a share of dairy production, while the
native model assigns those burdens to the other dairy outputs. The whey
market remains blocked because it includes customer delivery and draws
on soy whey as well as dairy whey. The review retains cork at the forest
road and cork slab at the plant. The cork markets remain blocked where
the target lacks finished-product delivery. The approved recovered
cooking oil is already partly esterified. The Quebec purification process
ends before that chemical step.
`Bioenergy inventory, sections 14.7 and 17.12
<https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf>`_,
`Wood inventories, raw cork and cork slab
<https://www.dflca.ch/inventories/Hintergrund/Werner_2017-report_wood_KBOB_2016.pdf>`_.

The matching brass drilling references measure a kilogram of metal removed.
They each include the amount of brass removed in the service inventory.
Conventional and CNC drilling remain separate. The brass and bronze
production links supply molten alloy, with the metal charge included.
The review retains the Swiss autoclaved block and German normal concrete
block and holds the other regional candidates while the block strength,
density or moisture basis is checked.
`Metal processing inventory, sections 1.2.3 and 8.5
<https://www.scribd.com/document/1070780615/2007-LCI-Metal-Proc-and-Comp-Air-Supply-Steiner>`_,
`Building products inventory
<https://forum.ecoinvent.org/files/uploads/8yXFmRYl10rI.pdf>`_.

The eligible residual landfill links preserve the waste type, moisture
basis and any required cement stabilization. Freight in those UVEK
treatments brings the cement to the landfill. The ecoinvent waste
markets also transport the waste from where it is generated, so those
market links remain blocked. The produced-water links preserve pollutant
discharge per kilogram of water after treatment, with ocean and inland
receiving waters kept separate. The newer study deliberately uses a much
lower chloride estimate for inland releases. UVEK applies its older
offshore concentrations to the inland case, which can affect freshwater
impact results.
`Doka's residual landfill inventory
<https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf>`_,
`Oil and gas extraction inventories, section 10.1
<https://esu-services.ch/fileadmin/download/meili-2023-LCI%20for%20the%20oil%20and%20gas%20extraction.pdf>`_.

The factory-gate chemical links keep each chlorobenzene isomer distinct,
with different allocation between the joint products. For the
ethoxylated alcohols, both the grade and the fatty alcohol source match.
The market that mixes three AE3 feedstock routes and delivers the product
cannot use coconut-based factory production alone. Both databases
measure the 40 percent polycarboxylate solution by its total mass.
Several active-ingredient groups remain open while the purpose of the
freight in the original regional-storehouse inventories is checked.
`Petrochemical solvent inventory, section 9
<https://www.scribd.com/document/1070781198/2007-LCI-Petrochemical-Solvents-Sutter>`_,
`Detergent inventory, sections 4.5 and 5.3
<https://www.scribd.com/document/1070780195/2007-LCI-Detergents-Zah>`_.

The electronics review preserves the desktop and laptop optical-drive
designs and the distinct front and rear metallization pastes. The Swiss
low-voltage distribution network is also retained. The Québec candidate
includes medium-voltage lines and equipment beyond the native scope.
The electricity links distinguish contractual attributes and the chosen
generation technology from a general physical grid mix.
`UVEK ICT inventory report
<https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_,
`Electricity grid inventory, section 4
<https://treeze.ch/fileadmin/user_upload/downloads/Publications/Case_Studies/Energy/itten-2014-electricity-mix-v1.3.pdf>`_,
`Photovoltaics inventory, metallization paste
<https://treeze.ch/fileadmin/user_upload/downloads/PublicLCI/jungbluth-2012-LCI-Photovoltaics.pdf>`_.

The plastics review retains the shared inventories for ABS, SAN and nylon 6,
and keeps nylon 6,6 distinct. Purified butadiene at the plant matches the
older aggregated profile, which also covers the steam-cracker feedstock.
Purified terephthalic acid production preserves oxidation and purification.
Markets with separate finished-product delivery remain blocked where the
target ends at the plant. The zeolite slurry link remains open because
the source properties describe dry mass and the older report describes the
slurry as 50 percent water. The inherited aggregate inventory does not
establish how its reference was rescaled.
`Plastics Europe butadiene profile
<https://plasticseurope.lca-data.com/datasetdetail/process.xhtml?uuid=ffa47ff7-ad60-4c90-83a2-bdfb706a8bf6&version=00.00.001>`_,
`Plastics Europe purified terephthalic acid profile
<https://plasticseurope.lca-data.com/datasetdetail/process.xhtml?uuid=5e3636e6-7674-48d7-a57d-ceb94c891e63&version=00.00.001>`_,
`Detergent inventory, sections 5.4 and 5.5
<https://www.scribd.com/document/1070780195/2007-LCI-Detergents-Zah>`_.

Aluminium and anode plant construction links retain the installation
capacity, lifetime and decommissioning. The mainly prebaked native
anode inventory remains a proxy for the prebaked product and is blocked
for unbaked paste. The oxide inventory used for primary aluminium stays
blocked for non-metallurgical alumina. The chromium metal market matches
the native delivered supply, including the original road, rail and ocean
legs. The chromium producer alone ends before those legs.
`European Aluminium, 2013 environmental profile report, tables 3-3 and 3-4
<https://www.slideshare.net/slideshow/environmental-profilereportfortheeuropeanaluminiumindustryapril20131/27012065>`_,
`ecoinvent v2.1 Code of Practice, section 5.1.12
<https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/code%20of%20practice_ecoinvent%20version%202.pdf>`_.

Core board for paper rolls and three- and five-layer wood board retain the
mill-gate supply. The layered-board market also includes delivery.
Proposed links from converted carton blanks to unbleached board are
blocked because the mill inventory ends before printing, cutting and
creasing. The native rotogravure ink includes toluene, which changes
the quantity of ink solids supplied by a one-for-one replacement.
`ecoinvent carton blank inventory <https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/22865>`_,
`Rüter and Diederichs, building wood products <https://literatur.thuenen.de/digbib_extern/dn050490.pdf>`_.

The ventilation links retain matching duct sizes and fittings at the factory.
Differences in upstream freight, energy and manufacturing waste are recorded
for the links that stay. A demolition link stays blocked when it would send
mineral wool to landfill in place of recycling. The generic chimney
match remains restricted to eight residential boiler inventories. Their
original report specifies the native Swiss chimney by metre. The matching
UVEK hydrogen, synthetic natural gas and methanol boiler inventories use
it at the same allocated length. The native inventory uses fireclay and
steel and has its own service-life assumptions. The conversion preserves
the length assigned by the foreground and keeps the boiler and fuel
exchanges separate.
`Ventilation inventory report <https://www.aramis.admin.ch/Default?DocumentID=63525&Load=true>`_,
`Building material disposal inventory <https://www.doka.ch/13_V_building_material_disposal.pdf>`_,
`Sacchi and Bauer, residential boiler inventories <https://www.bafu.admin.ch/dam/de/sd-web/kCYpryYBYcZt/report_lca_power-to-X_in_residential_sector.pdf>`_.

The LPG boiler and seven industrial inventories purchase generic refinery
LPG by mass. The native propane–butane supply uses Swiss and European
refineries and its service-station distribution as a delivery proxy.
The boiler's title mentions a pipeline, and the fuel comment carries
over a methane calculation. The archived purchase specifies LPG and
the boiler records fossil combustion emissions separately. The conversion
preserves the purchased fuel mass and separate foreground emissions.
`Published CLIC LPG boiler <https://clic.psi.ch/datasets/heat-residential-by-combustion-of-liquefied-petroleum-gas-using-boiler-distributed-by-pipeline/>`_,
`Published CLIC archive <https://zenodo.org/records/24278693>`_.

The delivered keyboard and laser printer links retain distribution and
end-of-life treatment. The native profile uses longer delivery routes and
Swiss treatment. The corresponding factory-gate links stay blocked because
the native profile includes distribution of the assembled device. The desktop
dismantling link stays blocked for equipment whose nickel-metal hydride battery
needs separate treatment. The native profile removed that battery fraction.
`UVEK ICT inventory report
<https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_.

The forestry review retains the factory-gate wooden room door and planing
mill infrastructure. It also retains wet hardwood and softwood slab and
siding markets. The native inventories use the same dry-mass basis and
include road freight, with different sourcing, distances and co-product
allocation. The sawmill infrastructure link stays blocked because it would
drop sorting of the used machinery iron. The used room door link stays
blocked because the native inventory treats the frame alone.
`Werner, wood inventory report, section 1.2 and Annex A.1
<https://www.dflca.ch/inventories/Hintergrund/Werner_2017-report_wood_KBOB_2016.pdf>`_.

The crop-protection review retains 29 delivered active ingredients and
compound classes. The UVEK regional storage inventories include delivery.
The corresponding ecoinvent markets have a delivery stage with their own
distances and suppliers. The factory-gate links stay blocked because the
UVEK storage profiles would add delivery. The diphenylether market also
stays blocked because it explicitly models use at the production site.
The native horn meal inventory includes an overseas import route from
India to Switzerland. The source producer links have no finished-product
haul and the source market uses only inland distribution.
`ecoinvent v2.1 Code of Practice, section 5.1.11
<https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/code%20of%20practice_ecoinvent%20version%202.pdf>`_,
`ecoinvent v3.12 market activity documentation
<https://support.ecoinvent.org/market-activities>`_.

Swiss integrated-production and organic rye seed links retain the documented
seed conditioning and regional storage. The conventional rye grain links
remain open where the native inventory specifies integrated production.
The organic farm-gate grain links preserve the crop and grade, with different
harvest moisture, drying and field practices. The processed rye feed links
stay blocked where the proposed candidate would drop feed milling.
`Jungbluth et al., bioenergy inventories, chapter 8
<https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2007-17_Bioenergy.pdf>`_,
`swiss granum, grain delivery and acceptance conditions
<https://www.swissgranum.ch/richtlinien/uebernahme>`_.

The heating and cooling review retains the matching absorption chiller,
auxiliary electric heater and solar storage tank. Their native profiles
use different material freight and waste treatment assumptions. Screw
compressor links stay blocked where the native model omits treatment of
metal waste and printed wiring boards. The Jakobsberg whole-system
heat and cogeneration-module heat links stay blocked because the proposed
native processes produce only the engine heat. The grass biorefinery
biogas link retains the same gas at storage, with revised allocation and
feedstock assumptions. The mixed-source biogas market stays blocked where
the proposed native supplier covers only biowaste and uses a different
reference quantity.
`Dones et al., energy inventories, section 14.2
<https://www.ecolo.org/documents/documents_in_english/Life-cycle-analysis-PSI-05.pdf>`_,
`Jungbluth et al., bioenergy inventories, section 12.8
<https://esu-services.ch/fileadmin/download/jungbluth-2007-17_Bioenergy.pdf>`_.

The infrastructure review retains matching designs for open composting,
hazardous and municipal waste incineration, and the generic cement factory.
The native inventories use different demolition and freight assumptions.
The newer Canadian clinker and cement plant stays blocked because the
native candidate models a different capacity and service life. The landfill
and incinerator operating contributions are reviewed per kilogram and kept
distinct from waste-specific treatment.
`Doka, building material disposal, section 3.1
<https://www.doka.ch/13_V_building_material_disposal.pdf>`_,
`ecoinvent 3.11 changes, section 10.1.1
<https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf?hsLang=en>`_.

The residual landfill link for reduced dichromate residue preserves cement
stabilisation and treatment at the gate. UVEK's freight in that inventory
carries cement. The ecoinvent waste market adds a separate collection leg
and stays blocked. The two spent-antifreeze incineration variants have the
same waste treatment in ecoinvent cut-off, including the same signed waste
reference. Both match the native treatment with differences in fuel and
auxiliary supply.
`Doka, residual material landfills, section 4
<https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf>`_.

The construction-material review retains the same group III packaged
cement mortar despite a different cement share. It retains the matching
wood-aluminium entrance door with installation inputs. The door market
adds carriage of the finished door and stays blocked. The door disposal
link stays blocked because the native process sends separated steel to
incineration, whereas the source assigns it to recycling.
`Kellenberger et al., building products inventory, parts XVII and XXVI
<https://belglas.com/wp-content/uploads/2019/01/07_buildingproducts.pdf>`_.

The chemical review retains corresponding factory-gate cyclohexane and
cyclohexanone, with different energy and material freight assumptions.
The metals review blocks indium links whose native profile would add or
substitute long-distance air freight. The gallium and selenium candidates
stay blocked where the native inventories omit the upstream supply of
Bayer liquor or copper anode slime.
`Sutter, petrochemical solvents inventory, chapters 18 and 19
<https://www.scribd.com/document/1070781198/2007-LCI-Petrochemical-Solvents-Sutter>`_,
`ecoinvent 3.12 indium inventory
<https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/7894/documentation>`_.

The farm review retains matching cattle and pig housing, hay storage,
milking, mowing and oil mill infrastructure. Construction and operation
use their own reference quantities. For example, hay-store capacity is
measured in cubic metres, and operation is measured per kilogram of dry
hay. The native and source profiles use different freight, energy and waste
assumptions for the same service. The ecoinvent titles for multi-space pig
housing mention renewable electricity, but the linked inventories use
ordinary low-voltage grids for construction and operation. The dried poultry
manure market retains the same processing and delivered product. Fresh poultry
manure remains blocked because the native candidate would add drying and
pelleting and change the moisture basis.
`Werner, farm building inventories, Annex A.2
<https://www.dflca.ch/inventories/Hintergrund/Werner_2017-report_wood_KBOB_2016.pdf>`_,
`Jungbluth et al., vegetable oil mill inventory, section 17.6
<https://esu-services.ch/fileadmin/download/publicLCI/jungbluth-2007-17_Bioenergy.pdf>`_.

The manufacturing links for buses and locomotives stay blocked because
the ecoinvent processes include whole-vehicle disposal and the native
manufacturing profiles omit it. The separate disposal links are retained
for the corresponding waste fractions. Native and source disposal profiles
use different freight and treatment arrangements. The native passenger-car
brake wear candidate uses the older antimony calculation and a different
chromium oxidation state. The CLIC approval uses the public brake wear helper
for the specified European passenger-car foregrounds.
`Spielmann et al., transport services, chapters 5 and 6
<https://www.scribd.com/document/630839442/lca-transportation-pdf>`_,
`ecoinvent 3.12 update summary, transport
<https://ecoinvent.org/ecoinvent-v3-12/>`_.

The PCI connector and packaged logic and memory chip producers are retained
at the factory gate. The native electronics inventories use their own energy
assumptions and include freight for inputs shipped to the assembly plant.
The markets for finished chips and connectors remain blocked where delivery
would be lost. The sawn multicrystalline wafer producers remain open while
substitution of their different thicknesses is checked.
`Hischier et al., electronics inventories, tables 3.13 and 10.3
<https://www.scribd.com/document/1070780233/2007-LCI-Electric-and-Electronic-Equipment-Hischier>`_,
`Jungbluth et al., photovoltaic inventories, section 6
<https://esu-services.ch/fileadmin/download/06_XII_Photovoltaic-v2.2plus.pdf>`_.

The selected underground-deposit processes retain the waste-specific
treatment, packaging and deposit conditions. The associated markets remain
blocked because they also carry the waste to the site. The native treatment
freight is for packaging and other process materials.
`Doka, underground deposits, section 10.2
<https://www.doka.ch/13_III_Landfills.pdf>`_.

The source canal inventory includes operation of the watergates. UVEK
provides that operation in a separate dataset, so the archived link to canal
construction alone remains blocked.
`Spielmann et al., canal construction and operation, table 8-29
<https://www.scribd.com/document/630839442/lca-transportation-pdf>`_.

The review retains the factory-gate double glazing with the same visible area
and thermal performance. The triple-glazing candidate assigns more than
half its glass input to production waste despite the documented seven-percent
loss, so it stays blocked. The lean concrete links that specify ZN/D cement
stay blocked because the proposed native matches use other binders. The
retained mastic asphalt links use the same mix and manufacturing boundary
with different power and heat assumptions.
`Kellenberger et al., bituminous products and glazing, parts XXIII and XXVI
<https://belglas.com/wp-content/uploads/2019/01/07_buildingproducts.pdf>`_,
`ecobau, concrete inventory methodology
<https://calc.ecobau.ch/doc/Hintergrundbericht_Oekobilanzrechner_Betonsorten_v3.pdf>`_.

The cut granite market retains transport of the slab to storage. The
corresponding factory-gate links stay blocked because the UVEK candidate
adds that haul. The source and native expanded vermiculite producers both
carry the raw mineral by sea before expansion. They place that same leg
at different points in their inventories.
`Kellenberger et al., lightweight products and natural stone, parts XXI and XXII
<https://belglas.com/wp-content/uploads/2019/01/07_buildingproducts.pdf>`_.

The retained factory-gate hydrogen peroxide links use kilograms of active
substance. Ecoinvent states that mass basis explicitly, and the original
producer study and the local inventory inputs establish the same basis
for the native dataset. One reviewed European market demand uses the
native plant for acid leaching in hardmetal recycling. The source study
specifies the reagent dose and lists water separately. The substitution
preserves both inputs and ends reagent supply at the plant gate. The
leaching inventory and both cobalt hydroxide inventories that use it pass
validation with their dependencies. The market remains blocked for other
uses. The hydrogen sulphide links remain blocked because the source uses
a supplied sulfur product and the native profile records an elementary
resource extraction in its place.
`Althaus et al., chemical inventories, chapter 44
<https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals>`_,
`Dall’Acqua et al., detergent ingredient inventories, hydrogen peroxide functional unit
<https://www.euzepa.eu/images/5.LCIProdDet.pdf>`_,
`ecoinvent 3.12, hydrogen peroxide market
<https://ecoquery.ecoinvent.org/3.12/cutoff/dataset/18773/documentation>`_,
`Lai et al., cobalt inventory workbook <https://zenodo.org/records/15075067>`_,
`Aromaa et al., hardmetal recycling, table 1 <https://doi.org/10.1021/acssuschemeng.2c01969>`_.

In the SHIFT6m copper(I) chloride inventory, sodium chloride powder
supplies the chloride input by kilogram. The original process specifies
no particular origin, grade or delivery route. The native European
plant supplies the same powder under its own sourcing and production
assumptions. The powder mass is preserved and the copper(I) chloride
inventory passes validation.
`Original SHIFT6m inventory <https://data.mendeley.com/datasets/w3gyzc4x5s/1>`_,
`Amasawa et al., OLED display inventory <https://doi.org/10.1016/j.jclepro.2016.07.025>`_.

The PVC sealing sheet links stay blocked. The native generic PVC treatment
has a different waste composition and residue inventory. The ferromanganese
links remain open while the freight included in the native profile is traced.
Other molybdenum links remain open while the residue, allocation and delivery
coverage of the native zinc-based approximation is checked.
`Doka, building material disposal, PVC products and PVC sealing sheet
<https://www.doka.ch/13_V_building_material_disposal.pdf>`_.

The heating and power review retains the matching gas motor, generator,
gas turbine, radiant floor and 600-litre tank equipment. Their corresponding
reference sizes and main materials match. The native oil-boiler candidates
include delivery of the finished unit, which the exact source links omit.
The review also retains matching sweet- and sour-gas combustion per
megajoule and the same selective catalytic reduction service per kilogram of
nitrogen oxides retained.
`Dones et al., energy system inventories
<https://www.ecolo.org/documents/documents_in_english/Life-cycle-analysis-PSI-05.pdf>`_,
`Meili et al., oil and gas extraction inventories
<https://esu-services.ch/fileadmin/download/publicLCI/meili-2021-LCI%20for%20the%20oil%20and%20gas%20extraction.pdf>`_.

The solar collector links stay blocked where a revised native inventory
would omit mounting steel included in the source collector. Some whole
systems also use different collector sizes. The solar hot-water links
retain matching auxiliary heat where the linked supplier and collector
design correspond. The source solar-and-wood market draws part of its
backup heat from fuel oil, while the native process uses only wood chips.
Some photovoltaic cells and wafers remain open while power per area and
physical wafer specifications are checked.
`Stucki and Jungbluth, solar collector inventories, section 2
<https://esu-services.ch/fileadmin/download/publicLCI/stucki-2010-Solar-Collector.pdf>`_,
`IEA PVPS, photovoltaic inventories
<https://www.iea-pvps.org/wp-content/uploads/2020/12/IEA-PVPS-LCI-report-2020.pdf>`_.

The electronics review retains manufacturing links for matching LCD
backlights, CRT tubes and screens, connectors, powder toner and indium tin
oxide sputtering. These links can accommodate revised electricity,
material composition and incoming freight. Component markets that would
lose delivery to the customer stay blocked, as do specified computers
whose native replacements use different hardware. The archived wireless
access link cannot replace the specified work-at-home transfer service.
CRT frit landfill remains available at the landfill gate. The frit waste
market also includes collection and remains blocked. LCD dismantling
remains blocked where UVEK's downstream lamp process omits the separate
hazardous fraction sent to an underground deposit. The affected CRT,
computer and LCD residue incineration links with fly ash extraction
remain blocked where the extraction step is absent.
`UVEK ICT inventory, sections 8.5, 8.6 and 8.8
<https://www.bafu.admin.ch/dam/de/sd-web/gZ-92Z5p3ki9/report_lci_ict_sector.pdf>`_,
`ecoinvent 3.5 change report, section 10.2.2
<https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/change_report_v3_5_20180823.pdf>`_.

The infrastructure review retains the matching pump station, sanitary and
residual landfill construction, internal company road, rock crushing
and scrap preparation plant. Their market links remain available where
they mix regional versions of the same design without adding a new
delivery step. The general road link stays open while the disposal of
road layers and steel is checked. The direct road decommissioning
candidate remains blocked because it adds a lorry trip to the source's
excavation. The global, rest-of-world and South African tap water links
stay blocked because the Swiss candidate changes where water is withdrawn
and uses an unspecified water release in place of groundwater leakage.

The industrial review retains conventional and CNC chromium-steel
drilling, matching powder-coating and tin-plating services, and Swedish
secondary palladium from electronics scrap. The two palladium inventories
allocate joint-process inputs differently. Links for copper incineration
remain blocked where the target leaves out recovery of sorted copper scrap.
Lithium from electrolysis, copper telluride cement and copper from
platinum-group metal production stay open while co-product allocation or
the included recovery stages are checked.
`Ecoinvent 3.10 change report, section 11.4
<https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/Change%20Report%20v3.10%20-%2020231214.pdf>`_.

The forestry and agriculture review retains the matching wood-drying kiln
and sugar-refinery infrastructure, as well as rice seed preparation.
Cable yarder links remain blocked where the target routes a large steel waste
stream to scrap preparation and the source primarily routes it to landfill.
The producer links to structural timber at Swiss regional storage also
remain blocked because they introduce shipping of the manufactured timber.
The reviewed harvest links for Swiss rapeseed and sunflower would add a
drying stage and change the dry mass per kilogram.
`Forestry machinery inventory, section 2
<https://www.dflca.ch/inventories/Hintergrund/Werner_2017-report_wood_KBOB_2016.pdf>`_,
`Wood product inventories, section 16.5
<https://www.ecobau.ch/resources/uploads/Oekobilanzdaten/Hintergrundberichte/Werner_2020_LCI_complementary_wood_products_KBOB.pdf>`_.

The vehicle review retains the electric-scooter controller, electric
car power distribution unit and Swiss treatment of the matched 90 kg
scooter. The Swiss scooter link preserves the battery chemistry mix
and the main plastic incineration route. The source includes fly ash
extraction. The wider scooter disposal links remain blocked because
the native candidate would move a large plastic fraction from landfill
or dumping to incineration. The tram and track construction links also
remain blocked because their selected targets omit end-of-life treatment.
`Electric scooter inventory
<https://ikaoe.unibe.ch/forschung/e-scooter/Anhang_zu_Schlussbericht_E-Scooter_2013.pdf>`_.

The waste review retains matching reinforced concrete sorting, sanitary
landfill of specific materials and ordinary incineration of spent
drinking-water resins. UVEK includes the effects of short-term leachate
treatment directly in the landfill inventory. Ecoinvent links to regional
treatment activities. Separate metal recovery and fly ash extraction
remain blocked where the selected UVEK link omits those steps. The
spent ethylene oxide catalyst carrier cannot use the formaldehyde
catalyst landfill inventory. The general inert waste link stays open
while the source waste composition is checked against the mineral
building-waste inventory.
`Doka building material disposal, section 3.4
<https://www.doka.ch/13_V_building_material_disposal.pdf>`_,
`Doka landfill models, section 3
<https://www.doka.ch/07_ResidualSlagLandfillsDoka2023.pdf>`_.

The storage review retains the same drinking-water reservoir, solid
chemical storage halls and 10,000-litre cogeneration tank. The 3,000-litre
oil tank candidate adds delivery of the assembled tank. The multi-storey
building and liquid-chemical tank candidates lose sorting or recycling of
major concrete fractions at decommissioning. The 200 mm polyethylene pipe
producer is available at the factory gate. Its market link stays blocked
because that link includes delivery. The decarbonised-water links remain
open while the mass basis of the treatment residue is checked.

The mineral products and drilling review retains Swiss Portland clinker,
Swiss ZN/D cement, and both conventional and CNC drilling of aluminium,
cast iron and steel. Regional fuel, electricity and upstream material
supplies differ. The specified CEM II/A-L cement cannot use the mixed
CEM II/A inventory. The ferronickel and spodumene links lose separate
mine-tailings disposal, and the concrete market links lose delivery of the
finished concrete.
`Holcim declaration for ZN/D Susteno cement
<https://www.holcim.ch/sites/switzerland/files/2023-08/sg_sustenopercent204_herstellererklaerung_dt_fr_it_en_2021-07-14pdf.pdf>`_.

The industrial gas review retains recovered liquid carbon dioxide and
gaseous krypton and xenon from cryogenic air separation. The electrolytic
and specialty chemical inventories can differ in regional utility supply,
incoming freight and coproduct allocation. The hydrogen cyanide link
remains open because the aggregated UVEK profile does not establish the
share of the specified coproduct route.
`Plastics Europe eco-profiles
<https://plasticseurope.org/sustainability/circularity/life-cycle-thinking/eco-profiles-set/>`_.

The electronics review retains matching factory-gate solder alloys and
the computer cable plug set. Their market links include the delivery of
finished goods and stay blocked. The single-crystal electronics wafer
links stay blocked because the area reference represents different wafer
thicknesses. The LCD auxiliaries and assembly links also stay blocked
because the target represents panel manufacture.

The power review retains the 2 MW offshore turbine's fixed parts and
the specified plant construction links where both inventories include
the same equipment and decommissioning scope. It blocks turbine moving
parts where the native dataset omits treatment of dismantled copper. The
uranium mill tailings treatment remains available at the disposal site.
The tailings market includes collection freight and stays blocked. The
uranium hexafluoride links await confirmation that both reference
quantities measure uranium content on the same basis.

The organic chemical review retains diethylene and triethylene glycol from
the same coproduct process, with documented differences in how the two
databases assign burdens. It blocks the generic inorganic mix because the
target counts two ammonium salts by nitrogen mass. The review leaves the
R134a producer links pending because the direct release estimates differ
substantially. The native R134a plant candidate excludes reclaimed
refrigerant and finished-product delivery. The CLIC vehicle helper covers
both for the specified European passenger-car and bus inventories.
The ISOPA MDI link stays open while the grades covered by the older native
inventory are checked.
`ISOPA MDI and TDI eco-profile
<https://www.isopa.org/wp-content/uploads/2022/09/ISOPA_Eco-profile_TDI_MDI_2021.pdf>`_.

The retained European cross-laminated and glued solid timber links use
mixed adhesives. UVEK accounts for combustion of internal wood residues
and ash treatment together in the linked heat inventory. It handles
biogenic carbon differently. Harvested kenaf and sunn hemp links to
processed yarn remain blocked. The mobile chipper and skidder links
remain blocked because the selected targets omit treatment of materials
after disassembly.

The construction review retains the packed adhesive and expanded-clay
mortars. The lime mortar link is blocked because the source binder is
hydrated lime and the target uses mostly Portland cement. The 40 W solar
circuit pump and the packaging-box factory retain matching equipment and
material disposal. The resistor manufacturing service retains the same
scope with the lower energy demand documented in the newer UVEK inventory.

The polymer review retains matching polyvinylfluoride polymer, dispersion
and film at the plant, along with fully recycled expanded-polystyrene
slabs. The 10% recycled slab market stays blocked because its proposed
replacement changes both recycled content and delivery. The liquid epoxy
and polycarbonate links remain open while the older aggregated profiles
are checked for grade and process coverage.

The fuels review retains the steam-cracker aromatics stream called
pyrolysis gasoline in UVEK, and matching long-distance gas pipelines
with differences in regional inputs and waste treatment. The gas
distribution network candidates omit material recovery routes for removed
steel and concrete. The lignite flue-gas treatment candidate omits active
treatment of the resulting gypsum.
`Ecoinvent 3.12 change report, section 5.1
<https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.12/Change%20Report%20v3.12.pdf>`_.

Run ``python -m scripts.audit_uvek_2025_quality`` to reconcile all exact source
identities, verify signed reference quantities and helper input coverage, and
print the current coverage. Add ``--output`` to save the
per-identity report, including the selected candidates, and ``--brightway-root``
to verify recorded supplier and helper-dependency fingerprints against the
named local Brightway databases in read-only mode. The report identifies the
crosswalk and review ledger by SHA-256.

The regression suite converts representative foregrounds through the
Brightway workbook interface, including timber, PET packaging and industrial
materials. It checks the exported target links, the route's biosphere change,
the original input amounts and the sign of waste-treatment demands.

Across the original cut-off source profiles, the resource records 30,732
source identities: 30,475 replacement rules and 257 standalone omission rules.
Profile-specific omissions can also come from replacement rules. The resource
preserves the original scope of each review, including the decisions in the
historical ``docs/uvek_forward_review_queue.json``. A missing 3.12 reference-flow
decision blocks the link, including under permissive policy.

Five further complete waste-market functions
--------------------------------------------

Five markets retain their complete original mixtures in sixteen exact cut-off
profiles: biowaste and textile waste in India, damaged glazed clay roof tile in
Ecuador, and used metallurgical coke and graphite-forming pitch/coke waste in
China. All sixteen use one wet kilogram of the independently reviewed,
material-specific uncontrolled-disposal helper and the original road tonne-km.
Negative market and child reference signs are corrected independently.

These markets omit no component and invent no recovery credit. Complete RER
average-fleet road services approximate source size/EURO/geographic fleet
shares, with fuel, vehicles, maintenance and infrastructure retained.
Original 3.10.1 inventories are checked separately; no 3.9.1 or other missing
profile inherits approval. Existing reverse road and disposal-operating
correspondences are checked independently. Native physical-flow completeness,
accounting indicators and all earlier land-class scopes remain unchanged.

Regional PET-waste market compositions
--------------------------------------

The 3.12 to 2025 quality review verified the 42 regional helpers, the Swiss
fly-ash extraction market and both European market groups against the exact
local inventory records and complete stored recipe graphs. It also verified
the unmanaged disposal and residue helpers against their respective operating
references and the canonical biosphere catalog. It rejected recipes that
replaced incinerator residues with incoming PET, replaced collection containers
with a construction-waste sorting plant, or assigned all polypropylene waste
treatment shares to municipal incineration.

Forty-two regional PET-waste markets retain their inspected treatment and
freight mixtures in 373 exact cut-off profiles from 3.6 through 3.12, including
original 3.9.1 and 3.10.1 inventories. Incoming negative waste demand becomes
positive demand for a generated service; each original treatment fraction
retains its own reference-sign correction. Open dumping, unsanitary landfill
and open burning use the independently reviewed complete source inventories,
including physical emissions and operating services. No market component is
omitted or normalized.

Dedicated CH PET municipal-incineration and sanitary-landfill services retain
the same 0.2%-water material and wet-kilogram basis. Geography, gas capture,
leaching, emission controls, residue treatment, recovered energy and allocation
can differ; no LCIA equivalence or reconstructed recovery credit is claimed.
The legacy ``xx`` PET-landfill name is an actual inspected disposal service.
Two independently checked patch landfill links apply only inside these market
helpers; the global patch landfill decisions remain unresolved.

All original positive road tonne-km in the approved profiles remain. Complete
native services include fuel/energy, vehicles, maintenance and infrastructure.
The native average road fleet approximates source size,
EURO-class and geographic shares, with explicit warnings. Rail, barge and
container-ship services were also inspected independently; their older RoW
market profiles retain positive steam rail and all original freight quantities.
Those five older RoW profiles remain blocked, including under
permissive policy; no coal/ash omission or steam-to-diesel proxy is approved.
Nine Swiss market profiles with fly-ash extraction use the separate explicit
proxy approval documented below; this 42-market review retains its original
scope.
Existing independent reverse freight mappings are checked, with no inferred
reverse PET-treatment correspondence. Native biosphere completeness and earlier
flow-proxy approvals retain their separate scopes.

Complete freight services and packed stone wool
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Reviewed global freight correspondences preserve tonne-kilometres and distinguish
light-commercial vehicles, heavy lorries, rail and inland barges. Light-commercial
freight uses the complete Swiss 3.5-tonne light-duty fleet; unspecified heavy-diesel
freight uses the complete European diesel fleet across weight classes and delivery
cycles. Rail and barge correspondences use complete transport services, including
vehicle production, maintenance, disposal and infrastructure through their linked
inventories. They replace inappropriate vehicle classes or operation-only targets.
Signed demand and genuine avoided-freight credits retain factor +1. No payload,
vehicle-kilometre, passenger-kilometre or lifetime conversion is inferred.

These are geographic fleet proxies. Country, load, fuel, EURO standard, duty,
vintage and emissions mixtures differ. The Swiss light-duty mix includes diesel,
hybrid, gas and battery-electric vehicles; the source generic light-commercial
fleet uses petrol/diesel assumptions. European heavy-diesel class weights follow
Swiss 2020 shares. Global rail traction can include steam, whose share is not
reconstructed by the European fleet proxy. No individual steam operator is
remapped by this review. Existing independently scoped freight reconstructions
retain their own reviewed mixes. Parent inventories retain every original freight
coefficient, other input, genuine credit and separate emission.

Nine exact cut-off profiles of the global packed stone-wool market now retain
both original producer shares and all four delivery-freight coefficients. The
complete Swiss packed rock-wool factory approximates each CH/RoW producer; the
former glass-wool target supplied a different material. The packed and unpacked
factory modules split manufacture between linked inventories, so using unpacked
wool alone omits part of the required boundary. Both inspected packed factories
consume one kilogram of their own unpacked wool and the matching LDPE packing
quantity. Add no second factory, wool or packing step. The documented 100 kg/m3
is a packing assumption, not a density or thermal-performance conversion.

Reports disclose factory geography, energy, binder, raw materials, infrastructure,
vintage, allocation and performance differences. Signed kilograms, caller
uncertainty, formulas, foreground ownership and separate emissions are preserved;
internal market uncertainty and formulas are not reconstructed. The full helper
graph must be included in scoring and exports. Only enumerated cut-off profiles,
including inspected 3.9.1 and 3.10.1 cases, are supported.

Two independently reviewed reverse correspondences preserve factor +1: the native
Swiss light-duty fleet maps to the ecoinvent 3.12 cut-off Swiss light-commercial
fleet market, and native Swiss packed rock wool at plant maps to the Swiss packed
stone-wool factory. The latter adds no global-market delivery freight. Neither
selection reconstructs the original forward global supply mixture. Cross-model
conversion remains unsupported. Historical consequential recipe contents are
retained only as provenance; scoped cut-off recipe identifiers keep those records
separate without changing their contents.

Bulk copper supply
~~~~~~~~~~~~~~~~~~

The global cathode-copper market supplies bulk copper metal. Its former UVEK
``Cathode`` target supplies a lithium-ion battery electrode containing NMC material
and aluminium. Nine inspected cut-off profiles, including 3.9.1 and 3.10.1, now
use the complete ``Copper, at regional storage`` supply with factor +1 per kg.
Signed quantities, uncertainty, formulas, foreground suppliers and separate
emissions are preserved. This nonempty metal supplier is not an empty stock.

Reports identify a screening proxy: UVEK represents a European supply based on
German 1994 primary/secondary copper and import/logistics data. Grade/purity,
supplier mix, vintage, recycling allocation and impact equivalence are not
established. The native secondary-copper documentation recommends a more detailed
analysis when secondary copper materially affects results. No purity, yield or
concentrate-mass scaling is inferred; all native refining, allocation and transport
components remain. The independently authored reverse copper-supply proxy to
ecoinvent 3.12 cut-off is retained unchanged. Consequential routes remain excluded.

Allocated copper stock and ship-disposal dependencies
-----------------------------------------------------

Nine independently inspected cut-off profiles of sorted, pressed copper scrap
marked Recycled Content cut-off contain only self-linked production +1 kg.
They now use an explicit production-only allocated material stock. Their former
UVEK target is economically allocated copper recovered from PV-panel recycling,
with six nonzero operating inputs, including collection and processing transport.
Those burdens do not belong to the empty source stock. Positive demand must not
acquire them, and negative stock quantities must not create a recycling credit.

All signed copper quantities remain unchanged. The exact stock boundary is also
retained at 42 occurrences in five existing ship-disposal functions and one
copper-scrap market, with dependencies propagated through three vessel markets.
All 63 parent source inventories match their existing fingerprints. Original
processing burdens, freight and other independently reviewed recovery credits
remain separate. Export and score the complete returned graph. Each use of the
allocated stock produces an explicit warning; this records an allocation
boundary and makes no claim that actual recycling is impact-free.

Only the enumerated original cut-off profiles, including independently inspected
3.9.1 and 3.10.1 stock profiles, apply. This does not authorize negative-reference
empty treatment stages or recovered-energy stocks. No inverse correspondence
from physical PV-panel recycling to this empty stock is inferred. The former
native recovery process remains outside independent reverse coverage; an owned
allocated-stock helper retains its original graph through reverse migration.
These repairs affect previously mapped prerequisites and preserve the original
pending queue at 221 identities.

European PET market groups
--------------------------

The Europe-without-Switzerland and RER PET market groups now retain all 333
original child-supply weights across eighteen inspected cut-off profiles from
3.6 through 3.12, including the original 3.9.1 and 3.10.1 patch databases. The
first group keeps all 35 regional markets; RER keeps that nested group and the
original Swiss share. The groups add no freight, loss, treatment or recovery
operation. Every child retains its complete already reviewed treatment and
transport graph, including the separately approved Swiss PET FLUWA profiles.
Shares are neither rounded nor renormalized. Source reference -1 kg becomes
helper reference +1 kg with caller factor -1; original negative child inputs
become positive demand for their complete reviewed helpers.

These groups replace unrelated fleece-production heuristics. They inherit all
child technology, geography, allocation and biosphere limitations. They authorize
no new FAE technology proxy, recovery credit, omitted branch, native physical
flow, energy allocation, cross-system-model route or inverse treatment mapping.
Native physical gaps remain subject to the existing coverage policy; complete
helper graphs must be exported and scored together. Reverse conversion still
requires independently reviewed PET-treatment correspondences and refuses
unsupported suppliers transactionally. Two original queue identities are resolved.

Swiss PET markets with fly-ash extraction
-----------------------------------------

Nine original Swiss cut-off PET-market profiles from 3.6 through 3.12,
including 3.9.1 and 3.10.1, use the explicitly approved complete UVEK PET
municipal-incinerator proxy at the original incineration fraction. Both source
and target treat PET with 0.2% water per wet kilogram. The native service does
not model the source FLUWA extraction and recovered zinc-bearing hydroxide
sludge. Reports warn about ash treatment, recovery, emissions, energy and
allocation differences; no extra recovery or avoided-production credit is
added and no scientific or LCIA equivalence is claimed.

The original open-dump and open-burning fractions keep their unchanged complete
source-inventory helpers. Original road tonne-km remain. Later source profiles
also retain rail tonne-km and the exact diesel/electric weights using complete
CH diesel-with-filter and electric-with-shunting services. Fuel/energy,
vehicles, maintenance and infrastructure are included; fleet, filter,
shunting, vintage and geographic differences remain explicit. No fraction or
freight quantity is normalized, omitted or rescaled using capacity or fuel.

Approval applies only to these nine Swiss PET-market profiles. It creates no
global FAE-incinerator correspondence and authorizes no biowaste technology,
native physical-flow proxy, negative-empty allocation or new reverse rule.
Independent reverse freight suppliers are checked; the native PET incinerator
still has no approved reverse correspondence, so reverse conversion refuses
that link without mutating the input. Earlier native completeness and
land-class scopes remain unchanged.

Uncontrolled disposal and source reference signs
-------------------------------------------------

Thirty-six open-dump, unsanitary-landfill and open-burning identities have
complete reconstructions across 217 exact cut-off profiles. They retain 21,844
nonzero biosphere entries and 270 original operating-service inputs in 124
distinct helpers. Complete uncontrolled source inventories supply their own
material-specific releases and fate. They do not inherit controlled landfill or
incinerator inventories, additional collection freight or recovery credits.

Eleven original ecoinvent 3.9 profiles have reference production +1 kg. Their
caller factor remains +1; the other 206 references are -1 kg and use factor -1.
A negative caller quantity against a positive reference remains a credit.
Missing 3.9.1 counterparts cannot inherit those original 3.9 approvals.

The two operating proxies preserve complete diesel-combustion service per MJ
and skid-steer excavation per cubic metre. Fuel supply, lubricants, machinery,
oil disposal and operating emissions remain embedded in those services.
Reports disclose the source global mix versus Swiss/RER supply and the
Swiss 2015 diesel fleet/filter assumptions versus the source year-2000 basis.
No additional diesel purchase, soil-mass conversion, capacity normalization or
excavated-material disposal is inferred. Both reverse operating suppliers were
checked independently; no inverse uncontrolled-treatment correspondence is
inferred.

Canonical ecoinvent biospheres retain every reported entry. For native UVEK
2026, 134 physical-flow definitions remain unmapped across 213 source profiles;
four profiles have no physical-flow gaps. Default coverage and unresolved-link
policies roll back incomplete results. An explicit permissive policy can retain
unlinked physical exchanges with warnings and incomplete coverage; these require
manual linking before scoring. Only the three marked waste accounting
indicators may be omitted where unavailable, under the existing warned
indicator policy. This review extends neither native chemical proxies nor the
36-context residual-landfill land refinement.

Scoring and exporting helpers
------------------------------

Approved helpers represent inspected treatment, processing or supplier assemblies.
Include **all returned datasets** in scoring and export, including nested helpers.
Supply shares, freight and signed credits retain their reviewed coefficients;
BrightPath does not renormalize around an omitted contribution. Internal source
parameter formulas and uncertainties are not reconstructed unless an approval
explicitly provides them.

Explicit empty cut-off stock helpers preserve documented allocation boundaries.
They do not imply that actual recycling, waste treatment or a negative-reference
empty process has no burdens. Missing suppliers cannot inherit a zero-burden
approval. Material-specific, geographic, moisture and process approximations
remain visible in information-loss reports.

Steel-residue markets and recovery handoffs
-------------------------------------------

The active 3.12 quality review blocks sixteen archived market helpers that
omit a nonzero routing link to recovery. Nine rely on handoffs whose omission
is rejected by the current review. Seven still need a signed reference check
for the handoff. The cut-off stock may carry no allocated burden while the
market still has a recorded recovery route.

Seven steel-residue market identities have 56 inspected cut-off profiles in
3.7--3.12, including original 3.9.1 and 3.10.1 databases. Thirty-six profiles
compose the original landfill fractions and complete road, rail and barge
services. Twenty profiles containing unresolved clinker treatment or positive
steam freight remain pending; neither component is omitted or replaced here.

Eighteen exact recovery handoffs are omitted inside the approved market
profiles under the existing user approval. Each inspected handoff is a renaming
activity into empty positive cut-off recovered stock. Warnings and packaged
evidence retain the original signed coefficient and exact profile. All other
quantities remain unchanged: the retained landfill fraction is not normalized
to one kg and no recovery credit is invented. Four independently inspected
patch handoffs are scoped inside these helpers; their direct global mappings
remain pending rather than inheriting a patch fallback.

Four waste-specific landfill treatments are reconstructed across 32 exact
profiles. They preserve their own releases, cement stabilization and hydrated-
cement disposal, with the reviewed full construction/operation suppliers and
material proxies. They replace the earlier direct mapping to a different waste
where applicable. Three existing market compositions now use these complete
children and matching freight services. Original electric/diesel traction and
regional weights remain explicit, without substituting coal freight, aircraft,
operation-only services or steam traction. The earlier composition decisions
remain historical evidence and do not authorize current conversion.

Native UVEK 2026 generic dump-site transformation remains a separate biosphere
gap for the 16 modern landfill profiles that report it. Earlier profiles can
use the existing native correspondences without that refinement. The earlier
36-context native land-class refinement is not extended. Canonical ecoinvent biosphere conversion preserves the generic
land flow; unsupported physical native flows still reject conversion under the
default coverage policy. Independent reverse supplier checks do not imply an
inverse for an omitted recovery handoff or a reconstructed source market.

Packaging-paper sludge landfarming
----------------------------------

The dedicated landfarming identity has four inspected cut-off profiles in
3.10--3.12, including the original 3.10.1 database. Its source reference is
-1 kg of wet sewage sludge containing 97% water. The complete helper has a
+1 kg reference and uses factor -1 for caller quantities. It retains the
reported biosphere exchanges and vacuum-tanker service on the wet-mass basis.

The complete Swiss spreading service includes fuel, tractor, tanker, shed,
pumping and field spreading. Both source and target explicitly exclude sludge
production and sludge releases; the helper therefore retains those releases
separately. The Swiss proxy replaces the source global service mix. Reports
also disclose the native supplier's chromium-VI and waste-heat differences from
the inspected Swiss ecoinvent supplier. These whole-background differences do
not authorize relabelling the sludge's separately reported chromium-III release.
No fertilizer credit, manure supply, collection freight, extra landfill or
wastewater-treatment burden is added. Only the marked waste inventory indicator
may be omitted where unsupported, with a warning.

UVEK 2025/2026 technosphere conversions can preserve every physical release in
canonical ecoinvent biospheres. Native UVEK 2026 soil-ion and groundwater-volume
correspondences remain a separate biosphere review; unresolved physical flows
reject and roll back conversion under the default coverage policy. No new native
chemical proxy is implied by approving this complete technosphere helper.

Landfill-leachate sludge landfarming
------------------------------------

Twenty-two sewage-sludge functions at 97% water have 82 individually inspected
cut-off profiles in 3.10, 3.10.1, 3.11 and 3.12. These replace legacy heuristic
matches to unrelated dry-waste disposal. Complete helpers retain the source
biosphere entries and receiving contexts, plus the whole vacuum-tanker
spreading service on the wet-mass basis. A source reference
of -1 kg becomes a helper reference of +1 kg, with caller factor -1 applied once.

The already reviewed Swiss spreading service includes machinery, fuel, pumping,
field operation and their releases. Its geographic, fleet, capacity and vintage
differences from the source global service mix are reported. Sludge-specific
metals, nitrogen, salts, carbon and water releases remain separate, including
chromium III to agricultural soil. Native spreading combustion emissions do not
authorize relabelling those sludge releases. The independently reviewed reverse
spreading supplier is checked separately; no inverse sludge mapping is inferred.

Canonical ecoinvent biosphere identities remain independent of native UVEK flow
coverage. Default conversion rejects missing physical native flows. Explicitly
permissive conversion keeps those exchanges unlinked, warns about incomplete
coverage, and requires manual mapping before scoring. Only the exact
non-hazardous waste accounting indicator may be warning-omitted if unavailable.
This review approves no new physical proxy or recovered-energy allocation.
Only the enumerated source profiles apply; other patches and consequential
routes remain unsupported. These prerequisite repairs do not reduce the
the original pending identities.

Industrial sludge landfarming
------------------------------

Seven hard-, medium-, soft-fibreboard and particle-board sludge identities have
42 inspected cut-off profiles in 3.9--3.12, including original 3.9.1 and 3.10.1
inventories. Complete helpers retain every wastewater-specific and geographic
release. A -1 kg reference of wet sludge containing 97% water becomes a +1 kg
service with factor -1 for caller quantities. The vacuum-tanker service
retains the reported wet-mass basis.

Both fossil and biogenic CO2 remain explicit. Geographic evaporation and
groundwater quantities, nitrogen, phosphorus, metals and heat retain their
source values. The seven 3.9/3.9.1 inventories also report agricultural-soil
carbon; retain it only in those profiles. Later inventories omit that flow,
so no carbon stock or substitution credit is introduced for them.

The existing complete Swiss spreading-service proxy replaces the global
service mix with warnings about regional diesel, equipment, shed supply,
mixing, capacity, vintage and emissions. Older markets contain Quebec and RoW
suppliers; Quebec uses a larger tanker, mixing and higher fuel consumption.
Source and target spreading functions exclude sludge production and sludge
releases. Retain the sludge releases separately and avoid a second machinery,
collection, wastewater-treatment or fertilizer credit. Preserve sludge
chromium-III soil releases independently of the native equipment service's
chromium-VI combustion-air inventory.

Only the explicitly marked non-hazardous-waste inventory indicator may be
omitted where unsupported, with a warning. Physical native-biosphere gaps
remain unresolved under the default coverage policy; canonical ecoinvent
biosphere conversion retains the original releases. The full Swiss reverse
spreading correspondence is independently inspected and preserves service
volume; an inverse waste-treatment correspondence is not inferred.

Industrial-waste treatment markets
-----------------------------------

Fourteen residue and wet-sludge markets have 84 inspected cut-off profiles in
3.9--3.12, including the original 3.9.1 and 3.10.1 databases. Each source has a
-1 kg waste reference, one -1 kg treatment input, no direct biosphere releases,
and positive road freight. A +1 kg helper and caller factor -1 retain one kg of
the independently reviewed waste-specific landfill or landfarming child.

Keep every original freight row, including the three country contributions in
RoW markets. Their sum remains 0.077 tonne-km per kg of waste. Do not infer a
new distance, moisture correction or regional weighting. The complete UVEK RER
fleet service includes vehicle manufacture, maintenance and roads; it replaces
the source freight fleet with explicit regional, EURO-class, technology and
vintage warnings. Its four size classes do not reconstruct the source fleets.
The independently inspected reverse supplier is a complete ecoinvent freight
market; it does not imply an inverse for these waste-market compositions.

The children retain their existing source releases, material inputs, spreading
service and inventory-indicator policies. No physical release or treatment
fraction is omitted. Eight residue-market graphs support the existing native
UVEK 2026 biosphere correspondences; six sludge-market graphs retain explicit
physical biosphere gaps and reject conversion under the default coverage
policy. Canonical ecoinvent biosphere conversion preserves all these releases.
No new chemical proxy or land-class refinement is authorized by these markets.

Further cut-off waste-market compositions
-------------------------------------------

Fourteen further steel-residue and packaging-paper-sludge markets have 100
inspected cut-off profiles in 3.7--3.12, including original 3.9.1 and 3.10.1
inventories. Seventy-six profiles compose existing independently reviewed
waste-specific landfill or landfarming children at their original fractions.
Negative source references use caller factor -1 and positive helper references;
each waste child retains its independently verified sign and original mass.

Seventy-two exact renaming handoffs into empty positive cut-off recovered stock
are omitted with signed-quantity and profile warnings, including 18 independently
inspected patch chains. All other treatment and freight coefficients stay
unchanged. No fraction is normalized around an omitted handoff, and no recovered
product or avoided-production credit is created. Global patch omission rules do
not inherit these parent-scoped approvals. The existing younger BOF-dust market
approvals and all previously generated treatment helpers remain unchanged.

Complete road, diesel/electric rail and barge proxies retain original tonne-km
and country/traction weights, with fleet, geography, infrastructure, fuel,
shunting, filter, vintage and loading limitations. Full source road operations
were inspected through 492 operating inventories. A matching complete native
container-ship service and its independent reverse correspondence are also
inspected; the older market routes containing that service remain pending when
another freight component is unresolved. No service is scaled using fuel use,
ship capacity, distance or equipment lifetime.

Twenty-four older profiles retain positive steam freight and remain blocked,
including under permissive policy. Neither steam-to-diesel substitution nor
omission of coal-ash treatment is approved. The separate proposal for empty
negative-reference mineral co-processing is not applied by this batch.
Native physical biosphere gaps and the earlier 36-profile landfill refinement
retain their own scopes; these market compositions authorize no new flow proxy.

Sewer throughput per cubic metre
---------------------------------

The active ecoinvent 3.12 cut-off to UVEK 2025 route blocks these four sewer
helpers. Their native disposal branches send the full unreinforced concrete
fraction to landfill. The source also routes substantial shares to recycling
and sorting. The original source inspections and recipes are described below.

The rural and urban sewer construction and market services have 24 inspected
cut-off profiles across 3.9--3.12, including original 3.9.1 and 3.10.1 databases.
They are already normalized per cubic metre of wastewater conveyed. Complete
helpers retain their material supply, machine use, energy, end-of-life demands
and separate air/water releases, without pipe-length, lifetime or capacity
scaling. They provide sewer infrastructure; wastewater treatment remains separate.

Full material suppliers and disposal services retain their disclosed geographic,
technology, market/freight and treatment-mix approximations. The exact patch
polyethylene-waste groups preserve their reported regional shares through
existing country-market correspondences, without extending the global rules to
an unreviewed patch. Water releases retain the reported cubic metres in canonical
exports; native UVEK uses the existing compartment-preserving 1000 kg/m3
correspondences with warnings. All returned nested helpers must be scored/exported.
No real release is omitted, and no reverse sewer-throughput correspondence is
inferred from these forward helpers.
Fifteen existing reverse supplier choices were checked independently. Six native
suppliers still lack approved reverse correspondences: the four disposal services,
global medium-voltage electricity and emulsion PVC. A complete helper graph that
contains them remains blocked on UVEK-to-ecoinvent conversion, including under
permissive policy; quantities and datasets are rolled back together.

Residual-material landfill helpers
-----------------------------------

Twenty-five residual-landfill identities have 142 independently inspected profiles
across cut-off 3.7--3.12, including original 3.9.1 and 3.10.1 databases. Helpers
retain waste-specific releases, stabilization cement, separate hydrated-cement
disposal and the source operating and construction quantities. Two active
blast-furnace-slag profiles in 3.9 have positive reference amounts: these retain
factor +1 and their treatment burdens. The other 140 references use factor -1.

Modern inventories keep their expanded construction and operation inputs. Scoped
proxies use refinery bitumen for construction pitch, normal ready-mix concrete
for 25 MPa concrete, full PVC resin from regional storage, and the existing RER
heavy-fuel-oil industrial-heat proxy for the qualified non-natural-gas heat
commodity. Pipe extrusion remains separate. Reports disclose feedstock,
allocation, strength/mix, fuel/technology, market, geography and delivery
differences. These helper-specific choices do not change global correspondences.

The approved native UVEK 2026 land refinement applies only to 36 profiles of nine
known residual-landfill helpers. Generic ``Transformation, from dump site``
becomes the native residual-material-landfill class and retains the signed
area per kilogram. Canonical ecoinvent biospheres retain the generic label.
Every refinement reports an
information-loss warning. Unrelated foreground land exchanges cannot inherit it.

Generated helpers retain their creation biosphere profile so later migration can
verify their identity against the current packaged recipe and replay its scoped
bindings. Stale identities require regeneration. Strict information-loss policy
rolls back the operation. Only explicitly approved waste/carbon inventory
indicators may be omitted with warnings when absent from the target; actual
emissions remain. Independent reverse component correspondences retain their own
reference signs and do not establish an inverse for a complete landfill helper.

Sewage-sludge digestion and allocated gas
------------------------------------------

The negative sludge reference supplies a treatment service per cubic metre of
sludge. Its helper retains the inspected plant, electricity, heat, chemicals or
lubricating oil and direct emissions with factor -1. Source 3.6 additionally
retains carbon-dioxide resource uptake. The separate positive biogas reference
has no active allocated operating burdens in these cut-off profiles; earlier
zero-valued biosphere records are retained and later production-only profiles
use explicit allocated-stock helpers. Both branches belong to the same original
activity in each inspected version. No gas-production burden or recovery credit
is added to the gas stock, and sludge volume is never equated to gas volume.

All nine versions (3.6--3.12, including 3.9.1 and 3.10.1) were inspected directly.
The two patch contexts are explicitly declared; other correspondences still
require their own exact profile decisions and cannot inherit a base-version
review. Component technology, supply and geographic approximations are reported.
The 3.12 waste-disposal inventory indicator retains its original quantity where
the target biosphere supports it; otherwise only that indicator is omitted with
a warning. Methane, carbon dioxide, resource uptake and operating inputs remain.
The indicator is never used to infer a sludge-volume or gas-yield conversion.
The independent reverse operating reconstruction is described in
:doc:`uvek-export`.

On the 3.12-to-2025 route, the reviewed Swiss positive gas reference and
its existing helper both contain a single production exchange. The
biomethane inventory reaches this reference from ecoinvent 3.9, where
the positive branch also contains production only. The conversion keeps
the archived volume and records the retained allocation. A comparison
of the two references cleared the generic information-loss finding for
this exact route.
`Published CLIC biomethane upgrading inventory <https://clic.psi.ch/datasets/biomethane-production-from-biogas-upgrading-using-amine-scrubbing/versions/1.0.0/>`_.

The same biomethane inventory buys activated silica to dry incoming
biogas. One scoped helper supplies the recorded kilograms as silica gel,
a commercial desiccant used for this purpose. The helper reuses the
published CLIC silica-gel manufacturing model with its five previously
verified UVEK inputs. It retains that model's fine-particle assumption
for dryer dust. The original input specifies no pore grade, water uptake
or regeneration schedule. The helper covers production at the plant gate
and leaves these operating assumptions to the foreground. Activated
carbon remains a separate supplier gap.
`Published CLIC silica-gel inventory <https://clic.psi.ch/datasets/silica-gel-production-for-sorbent-based-direct-air-capture-system/versions/1.0.0/>`_,
`European Commission silica production survey, tables 5.10–5.14 <https://bureau-industrial-transformation.jrc.ec.europa.eu/sites/default/files/2019-11/lvic-s_bref_0907.pdf>`_,
`Experimental study of silica gel for biogas drying <https://doi.org/10.1021/acs.iecr.0c00949>`_.

The remaining biomethane link buys granular activated carbon for hydrogen
sulfide removal. The foreground buys a potassium iodide solution separately
and also accounts for sulfur dioxide from regeneration. Experiments on sewage
biogas establish the function of a steam-activated mineral carbon with
potassium iodide. The experiment reports an already impregnated product.
A helper for the CLIC input needs the manufacturing inventory of the base
carbon so the existing iodide purchase is counted once. The incineration
inventories use powdered carbon for a different cleaning step.
`Published CLIC biomethane inputs and release notes <https://clic.psi.ch/datasets/biomethane-production-from-biogas-upgrading-using-amine-scrubbing/versions/1.0.0/>`_,
`Papurello et al., sewage biogas experiments, materials and methods <https://doi.org/10.3390/pr7090548>`_.

The CH and RoW sewage-sludge markets are independently inspected aliases of
these full treatment services in all nine exact versions. Each market has a
-1 m3 sludge reference and only one -1 m3 input to the same region's digestion
service; there are no other exchanges, emissions or freight. Conversion reuses
the exact child helper with factor -1, including its operating burdens, direct
releases and information-loss warnings. Demanding the market and direct service
together shares the helper while preserving both demands. No extra market
helper, gas production, recovery credit, dry-mass conversion or sludge-to-gas
volume equivalence is introduced. The former biogas-product target is replaced
by the complete sludge-treatment function. Independent reverse component rules
now cover the matching CH plant and seven regional electricity suppliers, with
explicit plant-background and electricity-system warnings. No inverse
sludge-market correspondence is inferred.

Slag-landfill construction and operation
----------------------------------------

Nine construction and operation suppliers use UVEK's dedicated slag compartment.
The former sanitary-landfill suppliers describe a different facility: its capacity
is 1.8 million cubic metres, while the inspected slag compartment holds 375,000
cubic metres at 1,500 kg/m3. One facility unit remains one facility unit; no
capacity rescaling is applied. Operating demand remains per signed kilogram,
separately from infrastructure and waste-specific emissions.

Both imported references are positive. This includes the UVEK operating supplier,
whose native reference is an input waste flow: the mapping retains factor +1.
It does not inherit the sign convention of a negative-reference waste treatment.
The Swiss proxy preserves the identified function and unit while substituting
its own material, heat, electricity, freight and water inventory. Warnings name
these differences, including the source facility's direct water releases absent
from the UVEK facility. Caller-owned emissions remain unchanged. Equal LCIA
scores are not established.

Nine exact cut-off releases 3.6 through 3.12, including 3.9.1 and 3.10.1,
are reviewed; other uninspected versions receive no inherited approval. Existing reverse rules independently
select Swiss slag-landfill construction and operation and remain unchanged.
This review does not authorize whole ash-treatment or leachate-treatment mappings.

Waste-specific bottom-ash landfill services
-------------------------------------------

The active 3.12 route retains residue landfill and market helpers whose
original releases, stabilization, facility and freight dependencies were
verified in the exact local inventories. Two Swiss steel-residue landfill
services and their market wrappers retain a Swiss quarry proxy for their
small sand input. The proxy changes that input's road and rail delivery.
Nine other landfill or market recipes still need evidence for regional sand
delivery or utility suppliers.

Forty-nine bottom-ash identities use generated treatment helpers for 200 exact
cut-off profiles across ecoinvent 3.9, 3.9.1, 3.10, 3.10.1, 3.11 and 3.12.
A negative incoming exchange against the source's -1 kg reference becomes a
positive demand for a +1 kg service; positive credits and zero quantities
retain their corresponding signed meaning. No absolute-value, moisture,
dry-mass, carbon-content or facility-capacity scaling is applied.

Each helper retains the source's releases, original regional operating
weights and reported fraction of the slag-compartment facility per kilogram
of ash. The separately
reviewed Swiss operation and facility replace regional background supplies;
heat, freight, water, electricity and vintage differences remain approximations.

These services start after ash has been generated. They add no municipal
incineration, upstream wastewater treatment, original-waste disposal or recovery
credits. Ordinary MSWI ash, fly-ash-extraction variants and WWT-derived ash keep
their individual release inventories. Polyethylene bottom ash retains its
separate long-term groundwater and surface-water zinc releases.

Native UVEK 2026 uses the explicitly approved water proxies with chemical and
receiving-water warnings. Reported waste/carbon inventory indicators remain
where the requested biosphere supports them; only the three specifically marked
indicators may be omitted with warnings when unavailable. Actual emissions are
retained. Caller uncertainty, formulas, foreground suppliers and separate
emissions remain protected; internal background formulas and uncertainty are
not reconstructed.

The independent reverse supplier mappings still select Swiss ecoinvent slag
operation and construction. Generated graphs with the canonical ecoinvent
biosphere can use those reverse links while retaining their helpers. A complete
native-biosphere graph has a known reverse limit: 28 of the water-flow targets
lack independently reviewed correspondences. Those routes fail transactionally;
no generic-element-to-ion inverse is inferred from the forward approval.

Hot-rolled stainless material
-----------------------------

The global hot-rolled 18/8 stainless market and RoW producer use UVEK's
``Chromium steel 18/8, at plant`` material. The former ``Sheet rolling, chromium
steel`` target was a cold-rolling service with only loss-replacement stock.
The material target supplies one kg of stainless stock and already includes
hot rolling; BrightPath preserves signed kg with factor +1 and adds no further
rolling demand. Geographic, supply-mix, freight and production differences are
reported as approximations. Twenty-three inventory and description fingerprints
bind the seven inspected cut-off versions, their RER producer and both UVEK
process boundaries. The independently inspected reverse material rule already
selects the RER hot-rolled producer and remains unchanged.

Sewer infrastructure capacity classes
-------------------------------------

Sewer construction matches the documented capacity class rather than numbers
shared by otherwise different activity titles. The five ecoinvent network designs
map to UVEK sewer classes 5, 4, 3, 2 and 1 respectively for the networks named
``1.6E8l/year, 6 km``, ``1E9l/year, 30 km``, ``5E9l/year, 110 km``,
``1.1E10l/year, 242 km`` and ``4.7E10l/year, 583 km``. The descriptions establish
the person equivalents and unrounded lengths. Construction and market exchanges
retain **one kilometre as one kilometre**, including negative construction credits.
The total network length and annual throughput are not conversion factors.

These fifteen mappings retain the 100-year lifetime and renovation after
70 years. UVEK substitutes Swiss materials, energy, disposal and emission models;
the source global supply mix and RoW construction geography are not reconstructed.
Information-loss warnings disclose these differences. The five independently
inspected reverse correspondences already select the matching CH constructions
and are unchanged. The newer rural/urban services per cubic metre of conveyed
wastewater require their separate boundary review; they cannot inherit this
kilometre-based correspondence.

Reverse conversion and audit history
------------------------------------

UVEK-to-ecoinvent conversion uses the independently reviewed directional cut-off
resource described in :doc:`uvek-export`. A forward approximation or omission
does not establish an inverse. Both directions reject cross-system-model routes.

Historical scientific reviews remain available for traceability. The authoring
ledger includes observations of both ecoinvent models so existing scientific
fingerprints can be reproduced. The generator publishes only the compatible
cut-off projection; historical consequential decisions cannot execute.
The source and wheel distributions exclude the retired 3.8 operating and
3.9 cable authoring files. The packaged route removes their unused rules
and cable recipes and retains the approved 3.12 cogeneration and plastics
waste mappings. The archive audit runs against the packaged route. Replaying
the retired authoring reviews requires a checkout with the original evidence.

.. toctree::
   :hidden:

   ../history/uvek-reviews-before-system-model-scope

Bottom-ash markets and freight
-------------------------------

Forty-two bottom-ash market identities use helpers for 176 independently
inspected cut-off profiles across the same six exact releases as the ash
services above. Preserve one kg of the matching ash-treatment service and all
source freight in ton-km. A negative market reference becomes positive service
demand with factor -1; caller credits retain their signed meaning. These
markets have no direct biosphere exchanges. Their child helpers keep the
waste-specific releases, facility and operating demand.

Road inputs use the independently inspected complete RER diesel lorry fleet
average. This proxy uses Swiss 2020 size-class shares; geography, load, vehicle
classes, EURO standards, duty and vintage differ from source supplies. Swiss
rail markets retain the source balance of filtered diesel and electric
traction with shunting using complete UVEK services.
Both rail services include vehicles, maintenance, disposal and track
infrastructure; no extra operating or infrastructure burdens are added.
Regional ash markets retain the original road and rail demands per kilogram.
Other reviewed markets retain their road freight, including its original
split across suppliers. The freight choices apply to these helpers.

The independent reverse review adds the complete Swiss electric rail service
to ecoinvent 3.12 cut-off with factor +1 and explicit energy, vintage and asset
warnings. Existing road and diesel rail correspondences are unchanged. Complete
canonical-biosphere helper graphs can reverse; the known native-water reverse
limitations above still apply. Evidence comprises 231 exact inventory and
boundary fingerprints in ``uvek_ash_market_review.json``.

Waste markets with reviewed landfill children
---------------------------------------------

Eleven electric-arc-furnace dust/slag and post-incineration residue market
identities have 54 inspected cut-off profiles. Forty-six complete profiles reuse
their exact reviewed residual-landfill children, retaining waste-specific releases
and operating/construction burdens. Source references are -1 kg; market helpers
use +1 kg with factor -1. Caller signs and each child reference factor remain
independent. No upstream treatment, alternative fate or recovery credit is added.

The helpers retain original road, rail and barge ton-km. Road demand uses the
complete RER fleet proxy. Rail demand preserves the regional balance of
electric and diesel traction for India, Europe outside Switzerland and the
Swiss markets. Complete CH
services include shunting, rolling stock, maintenance and track infrastructure.
The complete RER barge service includes vessels, ports and canals. No second
operation, assets, capacity scaling or mass/distance conversion is added.
Geography, gauge, filters, fleet/class composition, vintage, fuel, load, energy
and background differences remain proxy warnings. Global freight rules and
independently reviewed reverse freight correspondences are unchanged.

Nine identities are fully resolved. Two dust-market identities retain eight
older pending profiles containing unresolved clinker co-processing; some older
global routes also include steam traction. These profiles cannot inherit a later
version's approval, omit the unresolved fraction or renormalize landfill shares.
Only the enumerated profiles can execute, including under permissive policy.

Nested helpers retain packaged review metadata for approved optional indicators
even when they have no contextual land binding. On later migration to native
UVEK, only those indicators may be omitted with explicit warnings when absent
from the target. Real emissions remain. Stale helpers and strict information-loss
policy fail transactionally; caller-owned indicators receive no new omission.

Chemical-plant heat and retained make-up water
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The inspected ``heat, from steam, in chemical industry`` product supplies heat
energy in MJ. It differs from a physical steam feed measured in kg. Four exact
market/factory identities across nine cut-off releases, including 3.9.1 and
3.10.1, use a generated helper with one MJ of the complete UVEK
``Heat, unspecific, in chemical plant`` service per MJ requested. This replaces
the rounded 0.36 kg/MJ steam links and also completes the former direct MJ link.

The original UVEK heat definition explicitly excludes water input under its
closed-loop assumption. The historical helpers retain make-up-water supply
and both physical water releases per megajoule. They preserve the water
providers separately. The complete native heat service includes energy
generation.

Reports disclose a screening proxy for fuel and electricity mix, geography,
combustion efficiency, assets, allocation and vintage; impact equivalence is not
established. Native water supplies retain their geographic and technology proxy
limitations. The canonical physical water identities, compartments, units and
amounts remain explicit. Unsupported physical flows must be reported as
unresolved rather than omitted, including on native UVEK 2026 routes.

Factor +1 preserves caller signed MJ, uncertainty, formulas, metadata, foreground
suppliers and separately listed emissions. Internal source uncertainty and
formulas are not reconstructed. Export and score every returned helper. The
unit-share markets are flattened only after confirming their complete local
producer share and absence of other active exchanges in each exact release.
Missing profiles, consequential inventories, allocated chemical co-product steam,
physical kg-steam and individual steam transport cannot inherit this review.

The reverse native MJ heat identity remains unsupported pending an independent
water-boundary review. No inverse, water cancellation or change to the separate
existing kg-steam reverse correspondence is inferred.

Allocated aluminium and iron stocks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Two explicit ``Recycled Content cut-off`` stocks supply aluminium scrap prepared
for melting and sorted, pressed iron scrap. All nine inspected cut-off releases,
including the actual 3.9.1 and 3.10.1 databases, contain exactly one self-linked
production of +1 kg and no other exchanges. Their allocation boundary is retained
through production-only foreground suppliers, with factor +1 and an explicit
allocation-only warning. This does not assert zero impacts for actual scrap
collection, preparation, recycling or treatment.

The former native suppliers contain real preparation inputs. Those burdens must
not be added to an empty allocated stock. Nineteen existing helper bodies also
use those native suppliers, but their exact source inputs represent different,
nonempty preparation processes; those bodies remain unchanged. This correction
uses source identities rather than replacing every occurrence of a native name.

Preserve signed kg, uncertainty, formulas, caller metadata, foreground suppliers
and separately listed emissions. Export and score every returned helper. Only
the eighteen exact profiles are reviewed. Missing profiles, consequential supply,
negative empty treatment stages and recovered-energy allocation cannot inherit
this decision. Native preparation suppliers do not acquire an inferred reverse
mapping to an empty stock.

Exact source-input omissions in a reviewed recipe
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

A nonempty recipe can declare ``source_input_omissions`` for individually
reviewed source exchanges that are absent from its derived inventory. Each
entry records the exact source technosphere profile and activity, source
inventory SHA-256, original exchange position, complete supported exchange
identity/quantity/uncertainty, and rationale. The schema requires an explicit
verified direct cut-off correspondence to that source activity/profile, and
rejects repeated original positions, zero-valued entries and a shared direct
recipe owner. This is not a general small-exchange threshold or an unavailable
supplier fallback.

Materialization emits a separate ``migration.recipe_source_input_omission``
issue and loss for every declared exchange. Its quantity is stated per one
recipe reference unit, independently of caller demand. The immutable report
and the generated helper's ``brightpath_conversion`` metadata retain the audit.
Strict information-loss policy reports an error; warning policy retains the
loss. The complete omission metadata participates in recipe and generated-helper
identities. Caller-provided metadata cannot grant such an omission.

The exact 3.9 cut-off global HDPE market uses this mechanism for four
explicitly user-approved positive recyclate entries. The original virgin
production and freight entries retain their quantities and uncertainty. The
omitted recycling inventory represents a production process, and its impact
difference remains unquantified. All other
supplier, geography, cumulative-inventory and native biosphere limitations
remain warnings. Other source versions and other omissions are not approved.

Pilot natural-gas heat markets
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The exact RoW natural-gas heat markets from ecoinvent 3.9 and 3.12 cut-off
retain their 43 original supplier entries individually, including coefficients,
order and marginal uncertainty. Native complete heat-output services replace
the source production models per positive MJ of heat. Conversion factor +1
preserves signed caller heat demand and credits. No extra fuel-efficiency,
distribution-loss or network factor is applied: the native services already
contain their production inventories and allocation.

Separate furnace, low-NOx, modulating and condensing technologies remain
separate. Engine heat uses the inspected exergy-allocated native capacity
proxies, including the closer 1 MWe lean-burn endpoint. Utility CHP uses native
country suppliers where available, US for US subregions and ENTSO-E otherwise,
with explicit technology, capacity and geographic warnings. The native RU
identity and upstream burner specify RU but descriptive text says RO; retain
the links and expose the contradiction rather than silently relabelling it.

The packaged review records source/native inventory and metadata witnesses,
heat-output and upstream-burner bases, the native bundle pin and geographic
conflicts. Native internal inventories and uncertainty replace source internal
models; allocation, performance, heat quality, geography, vintage and score
differences remain unquantified. The 2,991 upstream native biosphere exclusions
remain explicit. Only these two market profiles qualify; other source releases,
standalone components, reverse routes and system-model changes remain outside
this decision.

Pilot mixed-fuel heat market
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Only the encountered ecoinvent 3.9 cut-off RoW other-than-natural-gas heat
market receives this scope. Preserve all 188 supplier entries separately,
including their original coefficients, order and marginal uncertainty. The
positive heat reference gives factor +1; negative caller heat credits remain
negative. Add no district network, efficiency factor, normalized shares or
co-output credits.

Complete native heat services cover the reviewed furnace and CHP branches.
Explicit screening differences include wood CHP capacity and vintage,
industrial propane versus a smaller LPG boiler, coal tar versus heavy fuel oil,
straw versus industrial wood chips, and pulp-mill/black-liquor recovered heat
versus wood-chip CHP heat. These replace source production and allocation
models; neither matching MJ units nor a similar name establishes equivalence.
Feedstock, performance, emissions, allocation, geography and uncertainty
differences have unquantified score effects.

Seventy-five allocated-burden helpers keep a one-MJ heat reference. Gas and coke
combustion use audited source fuel demand; refinery gas uses a documented mass
normalization. Bagasse/oil CHP and EAF heat use individually verified source
heat-to-companion inventory ratios to weight complete native donors. Those
ratios are allocation proxies, not energy-unit conversions or physical steel
purchases. Native donor upstream boundaries and allocation differ, including
agricultural/refinery/distillery burdens in bagasse electricity and absent
upstream blast-furnace-gas production. Missing oil geographies use the actual
historical UCTE fleet. No invented supplier, thermal efficiency or recovery
credit repairs these differences.

Twelve source heat outputs contain only positive production. Their market shares
use the actual native positive recovered-heat output, also production only and
documented as zero allocation to energy and full allocation to waste disposal.
This preserves the source allocated-heat boundary with waste/feedstock and
geographic warnings. It does not imply zero physical combustion, qualify an
empty waste-treatment process or introduce a generic empty-provider fallback.
All 188 market entries remain; there are no source omissions or empty helpers.
Six municipal recovered-heat wrappers also use the native plant-gate heat
output, with source routing and allocation differences explicit.

The packaged review retains source/native witnesses, individual allocation
proofs, exact scope and limitations. The native bundle's 2,991 upstream
biosphere exclusions persist. Other versions, standalone producers, reverse
routes and system-model changes do not inherit this review.

Pilot nitrate-salt market assembly
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The exact ecoinvent 3.9 cut-off nitrate-salt market retains fourteen original
salt/storage/construction stages, nineteen internal links and all 280 original
nonproduction terms. Allocated recovered-salt producers buy virgin production
directly; they do not buy the final market or introduce a recovery cycle. The
source-stage solve preserves the modeled virgin production required by each
kilogram of market output.

Reuse 125 exact-scoped external correspondences and 384 existing helper bodies.
Signed conversion factors apply to supported uncertainty and bounds along with
quantities. The positive nitrate reference leaves caller demand and credits
unchanged through factor +1. Foreground ownership, caller formulas and separate
exchanges remain intact.

The packaged parent review retains inherited proxy limitations with their
actual source scopes and review-file hashes. Four dependency recipes' nine
previously reviewed source-input omissions remain exact audits, not a general
allowed-loss exception. No new source omission is authorized. Dependency bodies,
component bindings and full inherited scope fingerprints are checked before
authoring mutates the resource; changes to shared review text also require
renewed review. Existing cut-off-stock guards remain in force.

Nine new direct biosphere exchanges bind through verified publisher UUID,
complete compartment, unit and actual source/destination flow role to the
installed canonical ecoinvent 3.10 biosphere. The complete graph contains 399
foreground records and 2,723 direct biosphere exchanges. Native exclusions and
all inherited unquantified proxy score effects remain explicit. Only this
market/profile is qualified; standalone producers, other versions, reverse
routes and system-model changes do not inherit the composition.
