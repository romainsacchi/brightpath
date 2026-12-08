Migration regression audit
==========================

When checks run
---------------

Routine pull-request CI runs the full live test suite on Linux, in shards.
Windows and macOS check package installation, the command line, imports,
and the Brightway and SimaPro file adapters. Release CI retains the full
cross-platform and historical checks.

CI builds and installs the wheel before checking the audit cache. Both
migration audits must previously have passed for the same wheel contents,
audit programs, baselines, Python, runner image, and installed dependency
metadata. A miss runs both audits. Use the **fresh_audits** option on a
manual CI run to re-run the audits regardless of the cache. GitHub limits
which branches can read each cache, so the first run on a branch can still
need both audits even when another branch has already run them. Release
audits always run fresh.

The separate **Archived UVEK reviews** workflow replays changed historical
tests and their review dependencies. A shared replay or archive change, or
a review artifact that cannot be attributed to specific tests, runs the
full archive. A manual run also replays the full archive. These tests
preserve the evidence for historical decisions and do not grant approval
on the live route.

Purpose and scope
-----------------

Route availability is not a promise that every supplier can migrate. In
particular, reversing a many-to-one mapping may require a scientific decision
that the original mapping does not contain. The audit detects coverage changes
without adding proxies, weakening policies, or rewriting source inventories.

Forced downgrade coverage
~~~~~~~~~~~~~~~~~~~~~~~~~~

The current ecoinvent conversion range starts at **3.5**. Earlier
comparisons in this audit are historical evidence, not supported routes.

At the current boundary, a 3.13 → 3.5 cut-off workbook test visited every
adjacent release. It checked 12,519 supplier identities shared across the
route and all 9,893 source elementary-flow identities. The written workbook
had no unresolved links and preserved amounts and recorded uncertainty
fields. It did not test every source supplier or compare impact scores.

Run ``python -m scripts.audit_forced_downgrade_coverage --output coverage.json``
to screen every source identity against its adjacent older exact ecoinvent
catalog. The audit keeps separate counts for exact matches, approved
correspondences, each approximation, and omissions. It reports a missing
adjacent catalog rather than using another installed release. It does not
count an omission as a mapping, or claim that an entire chain will run.

To include exact local profiles, set ``BRIGHTPATH_REFERENCE_DIR`` before running
the audit. The historical comparisons below include nonconsecutive endpoints
and are not checks of the current chained conversion runtime.

Older releases and additional system models can use local catalogs generated
from the official ecoinvent Activity Overview or Database Overview workbook.
For example, download the cut-off workbook from the
`ecoinvent 3.5 release page <https://support.ecoinvent.org/ecoinvent-version-3.5>`_
and run this from the BrightPath checkout with ``openpyxl`` installed.

.. code-block:: bash

   python -m scripts.catalog_from_ecoinvent_overview activity-overview.xlsx \
     --version 3.5 --system-model cutoff --output-dir ./local-catalogs
   BRIGHTPATH_REFERENCE_DIR=./local-catalogs \
     python -m scripts.audit_forced_downgrade_coverage --output coverage.json

Check that the workbook describes the exact release you specify. The importer
reads names, units, locations, compartments and available UUIDs only. It does
not read process inventory amounts. Older workbooks without flow UUIDs
support name-based matching only. A workbook can expose fewer flows than an
installed release, so prefer an independently verified catalog where available.
Keep these generated catalogs local. They are not BrightPath package data.

If the workbook is incomplete or lacks model-specific links, use the original
linked unit-process EcoSpold2 archive from
`ecoQuery <https://support.ecoinvent.org/files>`_. Extract the archive for
the exact release and system model, then run this from the BrightPath checkout.

.. code-block:: bash

   python -m scripts.catalog_from_ecospold_release \
     "ecoinvent 3.7.1_cutoff_ecoSpold02" \
     --version 3.7.1 --system-model cutoff --output-dir ./local-catalogs

The script uses the archive's filename lookup, linked activity and reference
product UUIDs, and master data. If the lookup is absent, it uses paired
filenames in the original ``datasets`` directory. Some older records list an
undefined model in the master index. In those cases, the script requires the
original dataset to verify its model. No exchange amounts are copied. This
does not support unlinked datasets or the EcoSpold1 archives used by ecoinvent
versions 1 and 2.

Comparing against existing reference catalogs found no differences in supplier
or elementary-flow identities or UUIDs for cut-off 3.7.1, 3.9.1, 3.10.1, 3.12
and 3.13, or consequential 3.10.1. This validates catalog extraction, not
equivalence between releases.

For recent releases, the publisher's
`correspondence file <https://support.ecoinvent.org/ecoinvent-version-3.13>`_
is another source of supplier identities. Pass that workbook to the same
command. It selects the exact release column block in the requested system
model and does not adopt the suggested mappings. Rows without geography are
reported and skipped. Since a correspondence file has no elementary-exchange
list, it requires an exact biosphere catalog from the configured provider.

One expanded screen used packaged catalogs first, then verified local database
catalogs, then publisher metadata for profiles not already present. It screened
120 cut-off, 120 consequential, 105 APOS, 28 EN15804 and 120 biosphere version
pairs. These are counts of pairs screened, not claims of full exchange coverage
or support for every release of every system model. The publisher did not
release `APOS for ecoinvent 3.9 <https://support.ecoinvent.org/ecoinvent-version-3.9>`_.
The published 3.01 overview does not identify linked suppliers by system model,
so it is not used as a substitute for a model-specific catalog.

On the same 493 pairs, documented grid roll-ups and exact-product legacy
markets recovered another 2,446 supplier link instances that had been
omitted. Instances are counted per pair, not as unique products. The
`Brightway Flows 1.1 crosswalk <https://zenodo.org/records/23554066>`_
did not add exact biosphere matches in the older pairs sampled after checking
compartment and unit. Its approximate links include chemical group and
isomer substitutions, so they are not adopted automatically.

The same screen recovered 224 additional biosphere link instances across
63 version pairs from two documented gas unit-label changes and unique
legacy resource labels. A separate opt-in soil sensitivity case recovered
396 more otherwise omitted flows in 3.13 to 3.10.1. This sensitivity case
is not included in the automatic coverage total.

A separate supplier sensitivity test for ecoinvent 3.13 to 3.12 resolved
45 previously unmatched cut-off links, 44 consequential links, 45 APOS
links and 45 EN15804 links. These are opt-in substitutions, not additional
automatic mappings. The test used an older generic lithium carbonate
supply, anhydrous lithium hydroxide on a lithium-equivalent basis, a China
procurement assumption for calcined petroleum coke, and the exporting
electricity market in place of unrepresented import routes. The import
alternative does not reproduce the importer-specific transfer model.

The `3.11 change report <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf#page=59>`_
describes new hard-coal trade links and a more regionalized supply of
high-pressure natural gas. An opt-in receiving-market scenario uses the
older market for the same fuel in the same receiving geography when no
automatic import-route match exists. It keeps the unit and amount, but
does not preserve the exporter, transport mode or distance, or transport
losses of the specific route. It does not change the gas pressure grade,
substitute run-of-mine coal, or borrow a market from another region.

.. code-block:: bash

   python -m scripts.review_downgrade_fuel_imports --source 3.11 --target 3.10.1 \
     --system-model cutoff --output fuel-import-proxies.json

Review the generated bundle and pass it as ``--downgrade-overrides`` for the
matching forced step. The generator rejects nonadjacent routes. The
3.11 → 3.10.1 cut-off scenario resolved 63 imports, including 52 high-pressure
natural gas links and 11 hard-coal links. Another 31 imports lacked an exact
older receiving market and were left unresolved. Across 51 screened adjacent
supplier steps, the scenario recovered 694 links across 18 steps. Runtime
checks verified the exact target links and preserved all amounts and recorded
uncertainty fields. These proxies are excluded from automatic coverage.

The `3.13 change report <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.13/Change%20Report%20v3.13.pdf#page=54>`_
describes the new pharmaceutical wastewater and solvent treatment chains.
An opt-in 3.13 to 3.12 scenario substitutes generic wastewater for the same
volume, and uses the older average-wastewater chain for sludge and residues
only when the treatment method, moisture class and requested output agree.
This does not model pharmaceutical contaminants or their removal.

.. code-block:: bash

   python -m scripts.review_downgrade_pharma_waste --system-model cutoff \
     --output pharma-waste-3.13-to-3.12.json

Pass the generated file with ``--downgrade-overrides`` when using
``--force-ecoinvent-downgrade``. The separate
``--include-hazardous-solvent-proxy`` generator option adds an assumption
that spent solvents are routed to hazardous instead of municipal
incineration. It does not replace the solvent incinerator's electricity,
heat or residues. The scenario also leaves unsanitary landfill and
wastewater heat unresolved when the older generic chain cannot supply the
same service or reference product.

The average-wastewater scenario recovered 64 cut-off, 42 consequential,
49 APOS and 64 EN15804 supplier links. The separate solvent assumption added
8, 8, 4 and 8 links respectively. All 247 links retained their quantities
and uncertainty in an inventory test. These are opt-in approximations and
are not included in the automatic coverage audit.

For the `new 3.13 electric-vehicle packs <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.13/Change%20Report%20v3.13.pdf#page=50>`_,
a separate scenario replaces a kilogram of the 75 or 100 kWh pack with a
kilogram of an older assembled battery of the same chemistry. Markets remain
markets and production datasets remain production datasets. This scenario
does not preserve capacity, energy density, or pack design. Do not use it
to compare results per kWh of battery capacity.

.. code-block:: bash

   python -m scripts.review_downgrade_battery_packs --target 3.12 \
     --system-model cutoff --output batteries-3.13-to-3.12.json

Apply the output through ``--downgrade-overrides``. Missing chemistries
remain unresolved. The scenario recovered 720 pack link instances across
27 tested version and model pairs from 3.13 to releases between 3.8 and
3.12. All links retained their original amounts and uncertainty in
inventory tests.

Standalone modules are not mapped to cells or packs. In the linked 3.13
cut-off archive, all 132 input links of the 12 module production datasets
had exact 3.12 counterparts. The force option can now carry such suppliers
as local foreground processes if the caller provides the original linked
EcoSpold2 files from the exact source release and system model.

.. code-block:: bash

   brightpath migrate-background inventory.xlsx migrated.xlsx \
     --target-technosphere-family ecoinvent --target-technosphere-version 3.12 \
     --target-technosphere-system-model cutoff \
     --target-biosphere-family ecoinvent --target-biosphere-version 3.12 \
     --force-ecoinvent-downgrade --require-complete-downgrade \
     --local-suppliers ./selected-linked-spold-files

Place the selected linked ``.spold`` files directly in the directory or in
its ``datasets`` subdirectory. BrightPath only reads reachable suppliers
that have no automatic or reviewed override match in the older release.
It checks the identifiers and system model against the source catalog,
follows local dependencies, and records the used files' hashes in the audit.
You can point to the full extracted source release without replacing
automatic matches or reviewed overrides with local copies. The shorthand
``--local-suppliers DIRECTORY`` selects the initial source archive. For any
step, use ``--local-suppliers-at VERSION DIRECTORY`` with the step's exact
source version. Repeat this option for multiple archives in one transaction.
For 3.13 → 3.12 → 3.11, for example, the archive versions are 3.13 and 3.12.
If a later step fails, no partially migrated inventory is written.

Each archive's elementary flows must enter the route at their own release.
If the input uses different technosphere and biosphere releases, an archive
supplier with native elementary flows is accepted only when those source
releases agree at the step where the supplier is imported. The result uses
the older background and
retains the supplied newer processes alongside the existing foreground. It
does not make them native to the older release. Generated inventories can
contain licensed data and should be kept within the caller's licensed workspace.

A complete two-step cut-off stress test, 3.13 → 3.12 → 3.11, started
with all 27,400 supplier identities and 9,893 elementary-flow identities
from 3.13. It carried 699 suppliers from the linked 3.13 archive and 373
from the linked 3.12 archive, and retained unmatched elementary flows in
separate source biospheres. The written workbook had no unresolved links,
and all 57,096 retained exchange amounts were checked on read-back. This
is a mixed-release inventory, not a native 3.11 inventory or an impact
comparison.

A separate read-only verification used the ecoinvent 3.11 cut-off and
consequential databases already installed in local Brightway projects. It
matched the database supplier and elementary-flow identities and references
to the exact source catalogs before using any stored exchanges. It then
prepared local foreground suppliers from the stored amounts and ran the
ordinary forced 3.11 → 3.10.1 step. No source project was changed.

The cut-off test covered all 25,412 supplier and 9,795 elementary-flow
identities using 1,088 local suppliers, and checked 64,543 amounts in the
written workbook. The consequential test covered all 22,241 supplier and
9,795 elementary-flow identities using 969 local suppliers, and checked
59,990 amounts. Neither test left unresolved links. These were numerical
snapshots of the linked Brightway data, not exports of the original
editable process formulas.

The same preparation extended the cut-off check through 3.13 → 3.12 →
3.11 → 3.10.1 using two linked source archives and the 3.11 Brightway
database. It verified all 27,400 source supplier and 9,893 source
elementary-flow identities, and all 86,431 amounts on workbook read-back.
It kept 2,160 local suppliers in total and had no unresolved links. This
test used local preparation for the installed Brightway database. The test
did not validate impact scores.

Brightway supplier snapshots
~~~~~~~~~~~~~~~~~~~~~~~~~~~~

If a complete, original linked ecoinvent source release is already installed
in Brightway, you can use it without extracting the original EcoSpold2 files
again. From the BrightPath source checkout, export a private numerical
snapshot for the specific adjacent downgrade:

.. code-block:: bash

   python -m scripts.export_brightway_supplier_snapshot \
     --project MY_BRIGHTWAY_PROJECT \
     --technosphere-db ecoinvent-3.11-cutoff \
     --biosphere-db ecoinvent-3.11-biosphere \
     --source 3.11 --target 3.10.1 --system-model cutoff \
     --catalog-dir ./exact-catalogs --output ./private-suppliers-3.11.json

The exporter verifies the full technosphere and all installed biosphere
identities and original UUIDs against the exact source catalogs. A shared
biosphere catalog can contain flows that a particular system model does not
use. All linked inputs still have to be present and verified. It exports
numerical amounts and scalar uncertainty for suppliers without an automatic
target match, not formulas or parameters. The snapshot
contains licensed inventory data. Keep it local and do not commit or share it.
Pass the JSON file itself to the migration via
``--local-suppliers-at 3.11 ./private-suppliers-3.11.json``, not the project
directory. BrightPath rechecks the UUIDs and uses only the suppliers the
inventory needs and for which no reviewed or automatic mapping takes priority.
Their inputs still pass through each adjacent step. This is a mixed-release
foreground, not a reconstruction of the older ecoinvent database.

The built-in snapshot exporter and migration reproduced the 3.11 → 3.10.1
cut-off and consequential checks above. With the exact source biosphere
available, the conversion left no links unresolved. Excel read-back verified
64,543 cut-off and 59,990 consequential amounts, including scalar uncertainty
parameters where present. The source Brightway projects were not changed.

Separate tests using locally installed linked releases covered every exact
adjacent cut-off downgrade from 3.13 down to 3.5 and nine consequential
downgrades. Each test exercised all installed source suppliers and elementary
flows, and verified the result against the older background with its declared
source-biosphere dependencies. There were no omissions. The 3.6 → 3.5 step
alone carried 1,447 cut-off suppliers and 1,350 consequential suppliers. For
ecoinvent 3.8 cut-off, the local 4,421-flow database worked with the exact
release catalog containing 4,424 flows. All installed flows were verified,
and no exchange required the three flows not installed in that project.

A single cut-off run then went from 3.13 down to 3.5 through all 11 adjacent
steps. It covered the full 3.13 catalog of 27,400 suppliers and 9,893 elementary
flows without omissions. It kept 8,204 local suppliers as foreground and
verified all 235,456 amounts after reopening the Excel output. This verifies
the links and written amounts, not impact scores or equivalence to a native
3.5 inventory.

The same end-to-end test for consequential 3.13 → 3.5 exercised all 11
steps using the linked 3.13 archive and local Brightway snapshots for earlier
releases. It covered all 23,954 source suppliers and 9,893 elementary flows
without omissions. Excel read-back verified 224,127 amounts. The result
retained 6,912 local suppliers.

Full-chain Brightway Excel checks
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

All four system models passed from 3.13 to their earliest supported release
with exact catalogs, local supplier data and declared source biospheres.
Each result had zero unresolved links after Excel read-back.

.. list-table::
   :header-rows: 1

   * - Model
     - Target
     - Supplier steps
     - Source suppliers
     - Local suppliers
     - Amounts checked
   * - Cut-off
     - 3.5
     - 11
     - 27,400
     - 8,204
     - 235,456
   * - Consequential
     - 3.5
     - 11
     - 23,954
     - 6,912
     - 224,127
   * - APOS
     - 3.5
     - 10
     - 28,116
     - 8,870
     - 715,125
   * - EN15804
     - 3.8
     - 7
     - 27,478
     - 5,900
     - 187,392

Each chain started with all 9,893 elementary-flow identities from 3.13.
Separate no-omission checks exercised all 39 adjacent supplier steps with
the identities from their own source release. A synthetic test executes all
215 within-model endpoint pairs. It checks the release order on both axes,
preserves exchange amounts, and verifies the final database identifiers.
There is no APOS technosphere for 3.9, but the shared
biosphere still passes through 3.9. EN15804 starts at 3.8. These are
mixed-release foregrounds, not reconstructions of the older databases or
validations of LCIA scores.

A separate run through the installed CLI verified consequential 3.13 to 3.12
with zero omissions and 652 local suppliers. It wrote a migration report and
an Excel workbook. Reopening the workbook verified the links, and hashing
the workbooks confirmed the source and output digests in the report.

When preparing exact catalogs from the publisher archives, both APOS 3.7
and 3.8 had one stale entry in the filename lookup. In each case the file was
absent from the complete archive and the public overview did not list its
UUID pair. The other linked filename pairs agreed with the overview.
``--skip-index-only-filename`` allows the catalog builder to exclude such a
verified stale entry without ignoring any other discrepancy.

Archive exchanges can also spell a flow label differently from the master
catalog. BrightPath uses the catalog spelling only when the original UUID
matches and the label differs only in surrounding whitespace. It retains
the amount and records the number of restored labels in the report.


An Excel round trip for 3.13 to 3.12 cut-off retained all 72 new battery
module and pack producer and market processes as local suppliers. All 564
external inputs resolved exactly in 3.12. The written workbook had no
omissions and retained all 769 exchange amounts and their uncertainty fields
where present.

To find a usable group among many native source files, run the local-supplier
audit. It keeps automatic matches in place and checks whether the remaining
suppliers can use them or depend on other usable local processes.

.. code-block:: bash

   python -m scripts.audit_local_supplier_coverage ./linked-source-archive \
     --source 3.13 --target 3.12 --system-model cutoff \
     --output coverage.json --selection-file usable-files.txt

The report contains aggregate counts. The optional selection lists filenames
to place or link in the directory passed to ``--local-suppliers``. Using this
subset keeps existing automatic background choices unchanged and avoids
including local processes whose dependencies could not be resolved.
Use ``--retain-source-biosphere`` in the audit to allow verified source-flow
UUIDs when the older biosphere has no match. The resulting selection
requires the corresponding ``--retain-source-biosphere-in`` option during
the Brightway downgrade. Both reports count the retained source flows
separately from matches in the target catalog.

For 3.13 to 3.12 cut-off the automatic mapping covers 26,701 of 27,400
supplier identities. Linked source files recover 478 of the remaining 699,
bringing this scenario to 27,179 supplier identities. Of the 221 that remain,
94 use at least one of 49 unmapped elementary-flow identities and 127 rely
on one of the blocked suppliers. These are supplier coverage counts, not
claims of full coverage of elementary flows or equivalent LCIA results.
The complete selected subset passed an Excel write-and-read check with
zero omitted links, no duplicate process codes, and all 7,842 amounts
and their recorded uncertainty fields preserved.

For Brightway Excel, CSV and TSV, ``--retain-source-biosphere-in DATABASE``
can retain verified elementary flows that have no older match. It writes
an explicit link to the named separate source biosphere database, leaving
name, receiving compartment, unit and amount unchanged. Use it with
``--force-ecoinvent-downgrade`` and, if omissions are unacceptable,
``--require-complete-downgrade``. BrightPath does not install that database.
It must contain the original ecoinvent flow UUIDs. An impact assessment
method must cover those keys if the flows are to contribute to scores.

For a chain such as 3.12 → 3.11 → 3.10.1, repeat
``--retain-source-biosphere-at VERSION DATABASE`` to supply a
database name for each source biosphere release that needs one.
For example, use ``--retain-source-biosphere-at 3.12 ecoinvent-312-biosphere``
and ``--retain-source-biosphere-at 3.11 ecoinvent-311-biosphere``.
Each newly carried flow must have a verified UUID in that step's exact
source catalog. Already-carried flows keep their original verified
database keys through later steps. The audit lists the required databases
and counts their exchange links separately from mappings to the target.
When used together, an exact version binding takes priority over
``--retain-source-biosphere-in`` for that step.

A biosphere-only CLI test of 3.12 → 3.11 → 3.10.1 wrote and reread a workbook
with all 9,850 source flow identities. It preserved all flow amounts and their
recorded uncertainty fields. There were no omissions. The workbook retained
54 links to the 3.12 source biosphere and 4,880 links to the 3.11 source
biosphere. These links still need the named databases and suitable LCIA
factors. The test did not change supplier links or compare impact scores.

The public
`3.3 activity overview <https://support.ecoinvent.org/ecoinvent-version-3.3>`_
lists elementary-flow identities but not UUIDs. With source-flow retention
enabled, a conversion can remember a database key verified earlier in the
same run. BrightPath only keeps that evidence through exact matches with
the same flow name, compartment and unit. A changed UUID or an approximate
match invalidates the earlier key. The old key is used only when a step
has no valid target and the current source cannot provide a verified key.
It is always bound to the named database where it was actually verified.

Before the 3.5 minimum was introduced, an exploratory 3.13 → 3.1 biosphere-only
test completed all 15 adjacent steps without
omitting any of the 9,893 source flow exchanges. An Excel read-back checked
all amounts, uncertainty fields, and retained source database keys.
Previously verified keys resolved 22 exchange instances at 3.3 → 3.2
and 81 more at 3.2 → 3.1. A conversion that starts at a release without
UUIDs cannot invent that earlier evidence. Supplier coverage and LCIA
scores were outside the scope of this test.

Repeating the workbook test from each available biosphere catalog to 3.1
passed from 13 of 15 starting releases. All starting releases from 3.4
through 3.13 passed against their configured catalogs. Starting directly
from 3.3 left 16 flows unmatched at 3.3 → 3.2, and starting from 3.2 left
76 unmatched at 3.2 → 3.1. Those source catalogs did not provide verified
UUIDs for the gaps. The 3.01 target was not available for this test.



With the original linked source files and a separate source biosphere,
an Excel stress test processed all 27,400 cut-off supplier identities
and 9,893 elementary-flow identities from 3.13 to 3.12 with no omissions.
It carried 699 suppliers as foreground processes and retained 226 exchange
instances involving 50 distinct elementary flows in the source biosphere.
The workbook read-back verified all 48,525 amounts and resolved the 50
source keys in an isolated Brightway project. Those 50 are not mapped to
the older catalog. This is a mixed-release inventory, not a native 3.12
inventory or a validation of its impact scores.

The same mixed-release approach passed full-identity checks on additional
routes. All 27,400 suppliers and 9,893 elementary flows were represented
for 3.13 to 3.10.1 cut-off, with 2,271 local suppliers and 4,977 distinct
source flows. The written Excel workbook was read back and checked.
For 3.10.1 to 3.8 consequential, the in-memory result validated all 20,772
suppliers and 4,362 elementary flows, with 2,881 local suppliers and 339
distinct source flows. Neither test omitted a nonzero exchange.
Re-running the consequential route with the full extracted archive, without
preselecting files, used exactly the same 2,881 local suppliers as the audit
and preserved all 120,865 exchange amounts.
An earlier exploratory 3.13 to 3.1 cut-off stress test also completed in memory without
omissions. Version 3.1 is not a supported conversion target now.
It kept 11,982 suppliers locally and 6,040 distinct flows in the source
biosphere. All 384,367 exchange amounts and their uncertainty fields survived
the conversion and link validation.

Older linked formats still need separate attention. The 3.7.1 to 3.1
cut-off audit without snapshot mode finds usable local files for 2,126
additional suppliers, leaving 2,777 supplier identities unresolved.
Inert, unlinked zero rows and
extra zero-valued reference output placeholders can be removed and are
counted in the audit. Rows with formulas, named variables or a specified
uncertainty distribution are not dropped as placeholders in that mode.

Pass ``--local-supplier-snapshot`` to both the local-supplier audit and the
downgrade to use the archive's evaluated amounts for the carried suppliers.
This removes their editable exchange formulas, variables and parameters.
It can exclude zero rows that lack a verified link or are not the selected
reference output, including zero rows that carry a formula or uncertainty.
It does not omit a nonzero row to repair an unresolved supplier link.
Uncertainty on retained exchanges is kept. The report separates the removed
formulas and parameters from the excluded zero rows.

For 3.7.1 to 3.1 cut-off, snapshot mode made all 4,903 missing suppliers
usable alongside the older background and a separate source biosphere.
It excluded 12,454 zero placeholders, of which 58 had an uncertainty
distribution, and froze 21,063 retained exchange formulas. This is a fixed
inventory for numerical analysis, not a replacement for the editable
source model or a guarantee of equivalent uncertainty analysis.

The written 3.7.1 to 3.1 workbook included all 19,128 source supplier
identities and 4,329 distinct elementary-flow identities, with 175,651
retained exchange amounts checked on read-back. There were no unresolved
links or migration omissions after the disclosed zero-row exclusions.
Without snapshot mode, separate in-memory checks also passed from 3.9.1 to
3.1 cut-off and from 3.10.1 to 3.1 consequential. Those two runs validated
220,481 and 240,677 exchange amounts, respectively.

To audit one linked source archive across every older target catalog
configured for the same system model, use:

.. code-block:: bash

   python -m scripts.audit_local_supplier_coverage ./linked-source-archive \
     --source 3.13 --system-model cutoff --all-older-targets \
     --retain-source-biosphere --output coverage.json

The report has one result per exact target version, including patch releases.
Audit a single target if you need a file selection for conversion. This audit
checks that carried suppliers and their dependencies can be linked. It does
not run every conversion, write databases, or compare impact scores.

Six linked source archives covered 70 audited routes, 58 cut-off and 12
consequential. All 70 had no unresolved links when the audit allowed local
source suppliers and a separate source biosphere. The 3.7.1 cut-off archive
also required snapshot mode. The other 303 routes between exact version and
system model pairs in the audit catalogs were not checked with linked source
archives. This count excludes releases for which exact catalogs were not
available, such as 3.01.

The activity and product rename tables in the
`ecoinvent 3.11 Change Report <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.11/Change%20Report%20v3.11.pdf>`_
also support older links for specific road, rail and inland water transport
services. The force option keeps the supplier role, service specification and
unit, checks the exact target catalogs, and tries the original geography before
RoW or GLO. It reports geographic proxies separately from same-region renames.
Across the same 493 axis-specific routes, this recovered 13,842 previously
omitted link instances across 129 pairs, including 1,584 geographic proxies.
For 3.13 to 3.10.1 cut-off, all 111 recovered links kept their original
geography, and an inventory test retained their amounts and uncertainty.

Expanding those documented rules to refrigerated freight, light commercial
vehicles, shipping and selected passenger services recovered another
8,694 link instances, including 270 geographic proxies. Refrigerant, cooling
versus freezing, vehicle class and supplier role remain separate. A legacy
truncated market name is allowed only if the full reference product and unit
match and identify a single market in the chosen geography.

A further review of Tables 1 and 2 covers missing fleet-average and
fuel/size/emission-class passenger cars, small refrigerated lorry
aggregation activities, and selected aircraft, helicopters and tankers.
It keeps the service type, unit and any fuel, vehicle or refrigeration
details used to identify the older service. These rules only fill gaps
left by the existing rules.

For the adjacent 3.11 → 3.10.1 step, the audit recovered 91 supplier
identities in each of the four system models, or 364 across the four
catalogs. None changed the receiving geography or replaced an existing
decision. The runtime verified these links against the exact older catalogs
and kept all exchange amounts and recorded uncertainty fields.


Another 122 link instances differed only in Unicode composition or
whitespace. The force option accepts this only for a unique match with the
same geography and unit, and never overrides a conflicting known product UUID.
Together the two changes improved 135 pairs without replacing earlier
choices. An inventory test verified all 307 newly linked exchanges for
3.13 to 3.10.1 across the four system models with original amounts and
uncertainty.

Section 11.9 of the same change report distinguishes renamed metal-waste
disposal flows from by-products whose fate changed to recycling. The force
option only reverses the documented disposal names. It keeps the metal,
treatment method, unit and reference output, including cases where a treatment
has a separate co-product. It does not substitute a recycling supplier or
collapse the older aluminium markets for landfill and incineration into one.
Across 129 pairs, this recovered 2,256 previously omitted link instances,
including 330 geographic proxies, without replacing earlier choices.
A 3.13 to 3.10.1 inventory test verified 159 same-region links across
cut-off, consequential, APOS and EN15804, with no changes to amounts or
uncertainty.

Reverse-route pilot
~~~~~~~~~~~~~~~~~~~

The 3.13 to 3.12 cut-off pilot distinguishes exact shared identities from
reverse replacements. Of the 27,400 source supplier identities, 26,482 are
shared and seven have a unique correspondence with the same product UUID,
region and unit. The other 911 have no approved link. The biosphere keeps
9,843 of 9,893 source identities without changing any receiving compartment.
These counts describe catalog identities, not typical foreground coverage.

The older packaged edges show why a blanket inverse is unsuitable. A static
collision scan of the pre-3.13 resources found 453 technosphere and 26
biosphere reverse targets without a declared preference, before taking
separate proxy approvals into account. There were five technosphere collisions
in the 3.11 to 3.12 resource alone. The explicit 3.12 to 3.11 downgrade
keeps 24,878 shared supplier identities and 9,783 shared biosphere identities.
Of three replacement candidates, two cotton yarn activities are documented
renames. The names used in 3.11 suggest ring spinning, but ecoinvent confirms
that both inventories already modelled a mix of spinning technologies. The
third candidate, solution-polymerized polybutadiene, replaces an aggregated
inventory and was withheld. The source is the
`ecoinvent 3.12 change report <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.12/Change%20Report%20v3.12.pdf>`_,
section 5 and table 56.

This brings the 3.12 downgrade to 24,880 of 26,533 supplier identities and
9,783 of 9,850 biosphere identities. Existing UVEK handoffs retain their
legacy scope rather than inheriting this new selection of replacements.
Comparing 120 UVEK plans before and after this change produced the same
resource steps, policy findings and availability decisions.

For the 3.10.1 cut-off destination, 22,480 of 25,412 supplier identities are
shared and 70 further links are supported by documented renames. Of 122
technical candidates, the other 52 were withheld. For example, unchanged
products and units do not justify equating imports from different source
countries or combining markets with and without Switzerland.

On the biosphere axis, 4,346 of 9,795 identities match exactly and 15 more
match a documented rename with the same UUID, compartment and unit. The
other 5,434 remain unresolved. The 3.11 report confirms that the renamed
carbon stock-decrease flow retains its input direction. The newly introduced
stock-increase flow is not a synonym and has no reverse rule.
Of those unresolved flows, 2,538 have an older flow with the same name and
unit, but only 1,049 of those share even the same broad compartment. A
name-and-unit match alone is therefore not enough to approve a downgrade.

The canonical ecoinvent 3.10 biosphere bridge is validated independently of
heuristic supplier consent. Its publisher UUID or reviewed chemical-synonym
evidence must preserve the source release, unit and receiving compartment.
Planning records ``migration.canonical_biosphere_identity`` with the scoped
coverage, including unresolved flows. Such unresolved physical exchanges still
cause execution to fail; the informational finding does not authorize a
technosphere correspondence or an inverse biosphere mapping.

The Premise electricity pilot has a separate, exact-profile material review in
``brightpath/data/export/uvek_pilot_material_review.json``. It corrects quicklime,
nylon 66, metallurgical silicon and water-based alkyd paint rather than using
limestone, nylon 6, electronic-grade silicon or solvent-based paint. Positive
source and native references were inspected independently. The paint source
uses a dry-paint coordinate; the native target is a 60% mixture, so its approved
factor is ``1/0.60``, applied to quantities, uncertainty and formulas together.
Other reviewed material factors are ``+1``. Supplier geography, producer/market
boundaries and inventory-vintage differences remain screening limitations.
The same review also corrects the desktop-PC power-supply fan from a printed
circuit board to the documented native fan, and corrugated boxes from testliner
base paper to complete European mixed-fibre single-wall packaging. Signed kg
are retained. The fan inventory excludes assembly, and the box configuration
is an explicit proxy; its complete converting inventory is used without adding
another board or converting burden. These two decisions are limited to the six
inspected cut-off source releases, without implicit 3.11 or patch approval.
Uninspected versions and patches have no implicit approval. These decisions do
not change the overall heuristic policy gate or independently authored reverse
routes; their collector/replay tests do not certify a prospective scenario.

Four further ecoinvent 3.6 cut-off municipal-incineration links use dedicated
glass, polyethylene, polypropylene and polystyrene suppliers, documented in
``brightpath/data/export/uvek_pilot_incinerator_endpoint_review.json``. Their
42 wet-composition entries and both heating values match native UVEK 2026.
The former construction-waste wrappers added transport, and the polypropylene
wrapper supplied polyethylene incineration. The corrected endpoints retain
signed wet kg with factor ``-1`` and preserve separately listed caller freight.
Shorter UVEK 2025 composition documentation and native inventory differences
remain warnings. Only the inspected 3.6 source profiles are reviewed; other
releases remain unresolved, without an inferred reverse correspondence.

The inspected bare mineral-wool landfill link also removes an erroneous
collection wrapper, as recorded in
``brightpath/data/export/uvek_pilot_bare_landfill_review.json``. Its source and
native terminal processes are the same ones traced inside the previously
reviewed collection service. The other inspected bare inert-waste landfill
already has the correct target. Preserve signed kg with factor ``-1``, retain
the bare landfill's own operations and internal logistics once, and add no
collection freight or dismantling. Native long-term leachate and composition
differences remain explicit screening warnings. The correction is gated to the
inspected ecoinvent 3.6 cut-off reference; other versions stay unresolved.

The pilot's delivered tap-water review is recorded separately in
``brightpath/data/export/uvek_pilot_tap_water_review.json``. Three markets across
four inspected source profiles use the complete native Swiss tap-water supply
as an explicitly geographic screening proxy. Both references are kg delivered
at the user, so signed quantities retain factor ``+1``. Source distribution
losses are not multiplied into the target demand: the native inventory already
includes its own abstraction, treatment, pumping, storage and network. Different
treatment mixes, water sources, network losses and regional water-stress results
remain limitations. This metadata review changes no raw migration rule.

Four inspected ecoinvent 3.9 waste markets have exactly one ordinary
municipal-incineration provider: European scrap copper, industrial-electronics
plastic, and European/rest-of-world unspecified rubber. Their separate review,
``brightpath/data/export/uvek_pilot_single_fate_incineration_market_review.json``,
matches wet composition, carbon-origin parameters, technology, ash/cement
quantities and recovery statements. Signed waste kg retain factor ``-1``.
The complete native service keeps its own allocation and internal logistics;
source-market collection freight is not reconstructed, and separately listed
caller freight is preserved. Delivery, auxiliary-energy and background
differences remain warnings. Mixed-fate plastic/oil markets and Swiss copper
with fly-ash extraction are excluded. No raw mapping rule is changed.

Six further exact-profile pilot correspondences are recorded in
``brightpath/data/export/uvek_pilot_matching_supply_service_review.json``:
charcoal, platinum, raw softwood board dried to u=10%, hydraulic excavation,
whole rail freight and petroleum-tanker freight. Positive references preserve
signed kg, m3 or net cargo tonne-km with factor ``+1``. Complete native material
and infrastructure/service boundaries were inspected; no extra drying,
combustion, excavation material, vehicle or recovery credit is added. Native
tanker size, fleet, machinery year, supply allocation and sparse wood
documentation remain warnings. Internal capacity, lifetime, density and heating
values are not demand conversion factors. Raw migration rules are unchanged.

The explicit lignite-scrubber approval is recorded in
``brightpath/data/export/uvek_pilot_lignite_scrubber_review.json`` for ecoinvent
3.6 only. The complete native wet scrubber supplies kg SOx retained at factor
``+1`` and 90% removal. Its warnings identify source disposal of 4.1 kg gypsum
and treatment of 0.0024 m3 wastewater absent from the native coproduct and
ash-wetting boundary, with unquantified score effects. Separate caller stack
emissions remain unchanged; no recovery or avoided-SOx credit is added. This
changes no raw mapping or independently authored reverse route.

``brightpath/data/export/uvek_pilot_fuel_heat_service_review.json`` records six
further exact-profile fuel and heat correspondences. Building-machine diesel
services preserve MJ of fuel combusted, while the three furnace-heat services
preserve MJ of useful heat. The source heavy-fuel-oil reference already applies
its inverse-efficiency scaling, and native heat wrappers contain their burner
factors internally; caller heat demand remains at factor ``+1``. Hard-coal stock
retains signed kg without an LHV factor. Complete native infrastructure, fuel
and residue handling remain included once, with technology/background warnings.
Generator reference ambiguity and direct gas-volume conventions are excluded.

The explicitly approved small-generator normalization is replayed from
``brightpath/data/export/uvek_pilot_generator_fuel_review.json`` for ecoinvent
3.6 only. Factor ``+2.853881278538814`` preserves the audited direct diesel draw:
0.0666667 kg per source labelled MJ versus 0.02336 kg per native fuel MJ.
Source-reference ambiguity, native 10 MW versus source 18.5 kW infrastructure
and unquantified inventory/score differences remain warnings. No electrical
efficiency, extra generator, heat credit or independent inverse is inferred.
The unresolved default prevents uninspected versions from inheriting the factor.

``brightpath/data/export/uvek_pilot_sanitary_inert_review.json`` corrects two
inspected sanitary-landfill endpoints (Swiss 3.6 and European 3.9). All 42
declared wet-composition entries match the complete native inert-material
sanitary service. Factor ``-1`` converts the source negative waste reference
to positive treatment demand without moisture, density or capacity scaling.
Sanitary sealing, leachate treatment and long-term releases remain included.
Twenty-one nominal releases match exact publisher coordinates; the inherited
native manganese definition differs and remains an explicit limitation.
Auxiliary treatment, energy, geography, vintage and unquantified score
differences are warnings. No new helper, recovery credit or inverse is added.

``brightpath/data/export/uvek_pilot_inert_composition_review.json`` adds two
exact RoW helpers: 3.9 zeolite treatment and the 3.12 inert-waste final-disposal
market. Complete reviewed generic operation and facility services retain the
source quantities, uncertainty and documented leachate inventory gap. No
composition-specific oil-catalyst or inert-disposal emissions are inserted.
The market retains all three original freight quantities separately through
the exact previously reviewed regional heavy-lorry proxies. Its nonphysical
waste indicator is retained in ecoinvent 3.10 biosphere; only when unavailable
may that indicator be omitted, with a warning and audit. Source negative waste
references require factor ``-1``. Geography, native background and data gaps
remain explicit; no moisture, capacity, recovery or inverse model is inferred.

``brightpath/data/export/uvek_pilot_european_scrap_steel_review.json`` preserves
the inspected 3.9 European market's landfill/incineration shares and both original
freight quantities. The complete ordinary steel incinerator matches all 42
declared composition entries and the inspected electricity, slag, facility and
internal freight amounts. Native water/oxygen coverage, manganese definitions,
geography and vintage remain explicit screening differences. The original
negative recovered-iron quantity points to the existing exact-profile,
production-only allocated stock helper, with its dependency and source-profile
approval hashes checked. No avoided-primary-steel credit is added. Source
uncertainty is retained and scaled with the deterministic treatment shares;
the Swiss fly-ash-extraction route is outside this decision.

``brightpath/data/export/uvek_pilot_uncontrolled_market_review.json`` preserves
all treatment shares in the inspected 3.9 DE/RoW mixed-plastic and 3.12 RoW
untreated-wood markets. Twenty-two source helpers retain every signed physical
biosphere exchange, full receiving compartment and marginal uncertainty from
open burning, open dumping and unsanitary landfilling. They reuse exact
publisher UUID/unit/context identities in ecoinvent 3.10; label/CAS metadata
differences are warned without a molecular factor or compartment inference.
The unsanitary branches retain the two previously reviewed complete operating
services. Controlled fractions use complete native processes with 44 matched
composition/heating-value coordinates, preserving native limitations and the
source wood thermal-output report's 3.5 versus native 3.49 MJ difference.
Collection remains separate and unnormalized, including individual country rail
amounts through the reviewed whole-fleet proxies. The wood process's nonphysical
waste indicator is retained once outside the native controlled fraction.
Paperboard, fly-ash-extraction and other source profiles remain outside this scope.

``brightpath/data/export/uvek_pilot_teg_supply_review.json`` preserves the exact
3.6 RER triethylene-glycol market's virgin and recovered quantities, with its
original road, rail and barge delivery. The virgin share uses the complete
native ethylene-oxide-derived TEG product. The recovered share retains the
source's positive production-only cut-off reference; its same activity UUID
also has a negative-litre waste-treatment reference with active electricity,
infrastructure and residue-treatment burdens. This evidence distinguishes the
allocated product handover from a missing treatment inventory. No recycling
burden, avoided virgin-product credit or native mass-allocation model is added.
The source rail service is represented by native rail, rather than the erroneous
aircraft endpoint in its raw child heuristic. All three collection suppliers
match previously reviewed source hashes. Quantities, signs, marginal
uncertainty and caller formulas remain; native allocation, precursor/energy,
emission coverage, geography and vintage differences remain warnings. Only the
two inspected positive ecoinvent 3.6 cut-off references are admitted.

``brightpath/data/export/uvek_pilot_pe_collection_review.json`` preserves the
exact 3.9 Europe-without-Switzerland PE/PP final-collection route. The source
already represents this waste with a polyethylene market group; that original
proxy remains explicit. Its 35 deterministic country weights retain all five
treatment fates and their original collection freight. The uncertain
parent-to-group link remains separate, with its original lognormal parameters
and pedigree. Complete native incineration and sanitary-landfill services match
all 44 declared polyethylene composition and heating-value coordinates. Nine
source helpers retain all 943 uncontrolled-treatment elementary exchanges,
their uncertainty, full receiving compartments and reviewed operating services.
Exact publisher UUIDs identify the ecoinvent 3.10 flows; metadata changes remain
warnings. The former building-disposal wrapper's extra 0.01 tkm is not added.
No physical release is omitted, no treatment share is renormalized, and other
source releases and fly-ash-extraction routes remain outside this review.

``brightpath/data/export/uvek_pilot_purge_handover_review.json`` corrects the
inspected ecoinvent 3.9 Chilean sodium-nitrate-rich purge-stream market and its
explicit ``Recycled Content cut-off`` provider. The positive stock reference
contains only self-linked production, with no processing or biosphere exchanges;
the market adds only its original stock handover. Positive foreground helpers
retain that observed allocation and signed kilograms, supported uncertainty and
caller formulas. They replace the unrelated potassium-nitrate nutrient and
indium-residue endpoints. No fuel-energy, nutrient, purity, gas-volume or
concentration factor is inferred from the stream's name. Standard stock warnings
retain the distinction between the allocated handover and physical nitrate
production or recycling. The nonempty reused-salt construction suppliers in the
separate CSP salt market remain outside this decision; no treatment or physical
release is omitted, and other source profiles remain refused.

Five further whole-function matches are documented in
``brightpath/data/export/uvek_pilot_matching_legacy_supplier_review.json``:
natural barite, 35% scrap/65% pig-iron castings, one 10 MWe turbine-construction
unit, the four-tank/16000 m3 storage module and the same 40 W solar-circulation
pump. Actual specifications and production/disposal boundaries were inspected
before reusing the standing matching-material/function/unit approval. Signed kg
and manufactured-module units retain factor ``+1`` without capacity or lifetime
scaling. Converter steel with extra hot rolling and lubricating-oil additive
formulation differences are excluded. Raw mapping rules remain unchanged.

``brightpath/data/export/uvek_pilot_grid_converter_review.json`` subsequently
corrects the inspected 3.6 converter low-alloyed steel target to the existing
native converter/casting process without rolling, and the 3.8 European
medium-voltage target to the complete ENTSO-E grid. Standing inspected
same-function and geographic proxy approval applies. Signed kg/kWh keep factor
``+1``; native grid losses, infrastructure and SF6 exchanges remain internal.
Country coverage, trade, market delivery, vintage and imported biosphere
differences remain warnings. No new helper, manufacturing stage, reverse rule
or cross-system-model route is introduced. Authoring replay retains unresolved
defaults outside the two exact cut-off profiles.

``brightpath/data/export/uvek_pilot_metal_chemical_supply_review.json`` corrects
the inspected 3.6 generic copper market to the existing complete regional
primary/secondary supply. The packaged 3.6-to-3.7 rename establishes the cathode
product identity, while fresh inspection covers the current inventory and all
23 positive-reference suppliers. Its source hash differs from the historical
cathode-review row; no equality with that older inventory is asserted.
The same evidence inspects unchanged complete methanol supply and an allocated
indium-rich residue from zinc production. The latter is a residue product,
not zinc metal or waste-treatment demand. Signed kg keep factor ``+1``;
production shares, allocation, delivery, geography and vintage remain warnings.
Only the copper rule is rewritten in the raw resource. Other exact admissions
are controlled by Premise's approval ledger. No new helper, recovery credit,
empty stock or inverse route is inferred.

``brightpath/data/export/uvek_pilot_wastewater_endpoint_review.json`` corrects
only the inspected 3.6 Swiss class-2 wastewater treatment to its existing native
counterpart without the additional residential sewer network in the old target.
The treatment class, 71,100 population-capacity equivalents and declared COD
match. Keep the native treatment plant and internal sewer grid; the old and new
targets' direct biosphere coordinates agree within each native release.
The -1 m3 waste / +1 m3 service references require factor ``-1`` without volume
or capacity scaling. Complete-process energy, chemical, residue/ash-recovery,
biosphere and vintage differences remain warnings. No new helper, internal
inventory reconstruction, credit, inverse or cross-system-model route is added.
Uninspected profiles retain an unresolved reference-review default.

``brightpath/data/export/uvek_pilot_wood_steel_freight_review.json`` corrects
three suppliers for four inspected cut-off profiles. The 3.6/3.9 wet-chip market
uses complete native RER forest/sawmill and hardwood/softwood supply, retaining
kg dry matter without moisture or yield scaling. The 3.12 EAF/AOD stainless
market uses native EAF 18/8 without the previous target's converter share and
hot rolling. The 3.6 >32 t EURO4 lorry uses the complete native 32–40 t diesel
freight fleet. Its long-haul/regional/urban and EURO-standard suppliers retain
fuel, vehicle lifecycle, roads, maintenance and emissions. Signed kg/tkm keep
factor ``+1``; exact source supply shares, steel details, freight class/standard,
payload, geography, delivery and vintage differ and remain warnings. No helper,
quantity multiplier, extra processing stage or inverse is introduced. Other
profiles retain unresolved reference-review defaults.

``brightpath/data/export/uvek_pilot_secondary_aluminium_pcb_review.json``
corrects the inspected positive 3.6 secondary cast-billet supplier to native
old-scrap refining/alloying/casting, preserving signed kg at factor ``+1``.
It also inspects the unchanged 3.9 PCB preparation service with opposite
waste/service references and factor ``-1``. Allocation, electricity and
facility quantities match; native freight and waste heat remain warned
differences. The source prepared-electronics co-product is a verified positive
production-only cut-off stock. No downstream metallurgy, recovery credit,
helper or empty treatment is introduced. Only the aluminium rule is rewritten;
exact scientific admissions remain in Premise's ledger.

``brightpath/data/export/uvek_pilot_generic_alumina_review.json`` inspects
the unchanged 3.6 positive oxide co-product and 3.12 oxide-market rules.
Both provide generic Al2O3 stock in kg; the original EAA report confirms
calcined oxide as the native output basis. Signed demands retain factor
``+1`` using the complete native extraction/calcination inventory once,
without a hydroxide-feed multiplier or additional calcination. Specialized
purity, phase, particle size and application-grade equivalence are not
established. Co-product allocation, supply mix, delivery and vintage
differences remain warnings. Exact-profile admissions remain in Premise's
ledger; no raw rule, helper, inverse or broader profile approval is added.

``brightpath/data/export/uvek_pilot_inert_landfill_review.json`` reconstructs
only the inspected 3.6 Swiss bare steel/glass landfill services from the
complete generic operation and facility already reviewed for concrete.
The native components retain their inventories, including heat and freight
differences; the facility has the same documented 450,000 m3 capacity.
Signed waste demands use factor ``-1`` against positive service helpers.
The source's missing leachate modelling remains a warned data gap, without
substituting the old native endpoints' different waste compositions. No
collection wrapper, moisture/density/lifetime factor or recovery credit is
added. Two rules gain two helper recipes and one shared review; all earlier
recipes and reviews remain unchanged. Exact source-profile gates, caller
ownership, formulas, uncertainty and separately listed emissions are retained.
Premise pins the two exact admissions; other source versions remain unresolved.
The maintainer generator and historical system-model comparison share
``apply_pilot_reviews`` so both compare the same independently reviewed
corrections. This retains exact executable-rule and helper-coefficient
preservation checks while accounting for later approved supplier/factor changes.

``brightpath/data/export/uvek_pilot_unalloyed_cast_steel_review.json`` inspects
the unchanged 3.9 global unalloyed-steel market rule. Its two actual source
producers and the complete native converter process end at steelmaking and
casting, without rolling. Signed stock kg retain factor ``+1``. Pig-iron/scrap
mix, gas handling, energy, residues, allocation, delivery, geography and vintage
differences remain warnings. No extra rolling, steelmaking or recovery credit
is added. Exact-profile scientific admission remains in Premise's ledger;
other profiles, specialized grades and inverse routes are not inferred.

``brightpath/data/export/uvek_pilot_low_alloyed_cast_stock_review.json``
reconstructs only the inspected 3.6/3.9/3.12 low-alloyed-steel market profiles
from complete native casting and whole-freight components. All 25 source
producer references are positive; their declared endpoints end at casting,
including the Austrian record whose narrative discusses later rolling.
The helpers preserve source BOF/electric shares and all four original market
delivery quantities. They use the existing native low-alloyed converter and
Swiss electric processes as scoped whole-manufacturing geographic proxies,
retaining native plant, alloy, scrap, gas, allocation and vintage differences.
The old native whole-market target's hot rolling and fixed furnace split
are not added. Whole freight retains its fleet, vehicle, infrastructure,
fuel and emissions boundaries at the original net transport quantities.
No yield, allocation, grade, payload, distance or capacity factor is inferred.
Raw child bindings are drift witnesses; the independently reviewed furnace
choices are explicit inside this parent and do not rewrite global child rules.
Only deterministic repeated furnace suppliers are combined; each helper has
two furnace totals and four freight exchanges with their original uncertainty.
One parent gains three profile-specific recipes and one shared review; older
rules, recipes and reviews remain unchanged. Other versions remain unresolved.

Exact rule approvals
--------------------

``MigrationPolicy.approved_compatibility_rules`` optionally carries SHA256
fingerprints for independently reviewed operations. Default strict behavior is
unchanged. With a nonempty set, the planner defers the technosphere resource
decision to execution, which checks every matching external replacement,
deletion and disaggregation before materializing helpers or changing exchanges.
An unapproved match rejects the complete migration transactionally, including
when other matches are approved. Overlapping candidates each require approval.
Owned foreground links are excluded from this background-rule check.

``brightpath.background.rule_approvals.compatibility_rule_fingerprint`` binds
an approval to the exact source and target technosphere profiles, resource,
operation, complete rule, shared reviews and referenced helper-recipe closure,
including profile-specific target recipes. Changing a supplier, factor, review,
helper inventory, dependency or profile invalidates the fingerprint. Computing a fingerprint is not evidence
of scientific approval. Forward approvals bind the direct ecoinvent 3.12 cut-off
to UVEK 2025 rule. A UVEK 2026 output adds the explicit 2025 → 2026 bridge. An approval
for a previous ecoinvent release cannot authorize a rule used after the upgrade
to 3.12. Successful matches retain their fingerprints in reports.
Biosphere, reference-sign, ambiguity, information-loss, unit, system-model and
source/target-link checks remain independent. Broad heuristic warning consent
continues to be a separate policy; it cannot bypass a supplied approval set.

``scripts/audit_migration_coverage.py`` executes synthetic inventories against
the installed package's exact catalogs and migration engine. It covers:

* Every approved UVEK 2025 supplier rule against every packaged ecoinvent
  cut-off target catalog, including exact patch versions, complete composed
  routes, and generated recipe dependencies.
* Every identity in the UVEK source biosphere profile (ecoinvent 3.10) against
  those target biosphere versions. These probes isolate biosphere migration
  from technosphere conversion and do not require UUIDs.
* Static forward and reverse match collisions in all packaged ecoinvent
  technosphere and biosphere resources, including replacement/disaggregation
  overlaps, inherited biosphere fields, preferences, and compatibility proxies.

The probe policy matches CLIC's export policy: inferred reversal and documented
information loss produce warnings; ambiguous rules, missing links, explicit
deletion rules, unsafe technosphere unit changes, and invalid targets remain
errors. The explicit information-loss warning policy permits documented omission
of unrepresentable biosphere unit changes; strict policy rejects the omission
and rolls back. The audit reports accepted omissions as
``omitted_with_warning``, never as fully supported probes. Target coverage must
be complete. Unavailable routes remain visible rather than being skipped.

Each successful probe is independently target-validated and checked for an
unchanged production exchange, finite numerical values, no undocumented
exchange omission, and same-context idempotence. Failed migrations must roll back with
structured errors. Successful output hashes include quantities, uncertainty,
metadata and generated helpers, so changes require review even if coverage
counts stay the same. These hashes detect drift; they do not independently
prove the scientific correctness of every coefficient or uncertainty model.

The audit uses packaged identities and synthetic amounts only, not proprietary
background inventories or a user's local Brightway installation.

Running and reading the audit
-----------------------------

From an installed source checkout:

.. code-block:: console

   python scripts/audit_migration_coverage.py \
     --workers 2 \
     --baseline docs/migration-audit-baseline.json \
     --output /tmp/migration-audit.json

Native UVEK 2026 routes have a separate audit entry point. It discovers 90
independent-axis task/policy combinations from the current exact catalogs:
release bridges, incoming ecoinvent process mappings, approved outgoing process
mappings and both biosphere directions. Each runs under strict policy and under
the explicit information-loss, inferred-reverse and heuristic warning policy::

   python -m scripts.audit_uvek_2026_routes --list-routes
   python -m scripts.audit_uvek_2026_routes \
     --workers 2 --baseline docs/uvek-2026-audit-baseline.json \
     --output /tmp/uvek-2026-audit.json

Discovery without a reviewed ``--baseline`` deliberately exits nonzero. The
historical native baseline contains 90 tasks and 892,550 probes: 443,401
supported, 449,099 blocked and 50 explicitly omitted under the warning policy.
There are no audit errors. Counts repeat source identities across policies,
directions and exact profiles; they are not a global mapping-coverage score.
Both CI and publication compare the installed wheel against this baseline and
upload the full audit report. A resource change during a run aborts it. The legacy
baseline remains independent, allowing its existing probe outcomes to be
compared without mixing them with the larger native-route inventory.

Every release-bridge and incoming process task probes its full source catalog;
every biosphere task does the same. Outgoing process tasks probe all 1,424
approved native supplier identities. The other 10,523 native identities are
reported separately with their count and a stable identity digest. They are
outside the approved export cohort, not successful conversions or skipped
runtime checks. Current discovery excludes incoming and outgoing consequential
routes from executable probes and records both directions as explicit planning
findings. It contains 76 compatible-model tasks. Historical native counts above
predate the system-model restriction and must not be treated as current route
coverage.

Current native audit discovery includes approved omission rules in this cohort.
The biowaste-collection case is reported as ``omitted_with_warning`` and retains
its explicit loss audit; the historical result counts below predate that decision.

Selected native-route results are:

.. list-table:: Supported probes by policy
   :header-rows: 1
   :widths: 55 15 15

   * - Independent route
     - Strict
     - Explicit warnings
   * - UVEK 2025 process to 2026 (11,747 sources)
     - 11,742
     - 11,746
   * - UVEK 2026 process to 2025 (11,947 sources)
     - 11,742
     - 11,746
   * - Approved UVEK 2026 process to ecoinvent 3.12 (1,424 sources)
     - 1,237
     - 1,424
   * - Native biosphere to ecoinvent 3.12 (2,679 sources)
     - 1,789
     - 1,935
   * - Ecoinvent 3.10 biosphere to native (4,362 sources)
     - 1,297
     - 1,297
   * - Ecoinvent 3.12 biosphere to native (9,850 sources)
     - 0
     - 1,471

The release-bridge difference is the four reviewed CH/RER wind revisions; the
remaining washing-machine unit change remains blocked under both policies.
The native-to-2025 direction additionally has 200 identities without a release
correspondence. The ecoinvent 3.12 reverse biosphere route requires acceptance
of inferred reversal. Incoming ecoinvent process routes require heuristic
acceptance and remain mechanically validated heuristic conversions.

For focused iteration, use ``--route`` with an exact task name returned by
``--list-routes``. A subset report is marked partial and cannot pass the release
gate, even against an identical partial baseline. These probes retain the same
rollback, exact-target validation, finite-quantity and idempotence checks as the
legacy audit. Synthetic amounts are used throughout; inventories are not
redistributed. Mechanical success of a heuristic crosswalk remains distinct
from a scientifically reviewed correspondence.

The JSON report contains every probe identity and outcome, structured errors
for blocked identities, route-level warning/loss codes, and collision candidate
identities with their originating rules. Biosphere probes are batched for speed;
failed batches are bisected until individual blocked flows are identified.
Batch warning/loss codes are intentionally reported at route level, not
misattributed to individual flows.

``--workers`` optionally parallelizes independent routes. Results and baseline
fingerprints are sorted and independent of worker completion order.

``supported`` means the probe passed this policy and exact target validation;
it does not mean lossless or scientifically equivalent. ``blocked`` means the
engine safely refused it. ``omitted_with_warning`` identifies a biosphere probe
whose omission was explicitly reported by the engine. ``audit_error`` means an unexpected exception or a
broken invariant, and always fails the gate, even if present in a baseline.

Collision candidates marked ``review_required`` are static overlaps, not
necessarily runtime ambiguities: some may be disambiguated by the executor.
Conversely, a documented proxy only records the chosen policy; it does not
prove equivalence. All candidates remain visible in the report.

Release gate and baseline review
--------------------------------

Both CI and the release build install the newly built wheel and run the audit
outside the source checkout. The full JSON is uploaded as the
``migration-audit`` artifact, including on gate failure. PyPI and Anaconda
publishing depend on the gated build succeeding.

The checked-in ``docs/migration-audit-baseline.json`` records observed coverage
and fingerprints. Known blocked probes are an explicit backlog, not approved
conversions or ignored tests. The gate fails on any change to route coverage,
identities, output fingerprints, error signatures, warnings/losses, collision
candidates, resource manifests, or policy. Adding/removing targets or supplier
cases also requires review. Improvements intentionally require review too.

To update the baseline:

1. Run the audit with the existing baseline and retain its full report.
2. Inspect changed routes, blocked identities, output changes and collisions.
   Fix regressions; do not create arbitrary preferences just to make CI green.
3. Record the reason and evidence for accepted changes in the change description
   and add targeted tests. Scientific proxy decisions belong in the attributed,
   integrity-manifested migration resources, not in the baseline.
4. Only after review, replace the baseline with the report's ``baseline`` object
   and rerun the gate. There is deliberately no automatic bless/update flag.

Without ``--baseline``, the script writes a discovery report and exits nonzero
to require review. Unexpected loader errors also fail the command.

Both UVEK directions now use the named ``brightpath.migration`` schema,
version 3. The ecoinvent-style operation lists, inline supplier identities and
shared review references are validated by the same packaged JSON Schema and
semantic checks. Upstream ecoinvent rules and attribution remain unchanged and
normalize when loaded. Resource and schema-definition digests are included in
the baseline and migration fingerprint.

The schema upgrade preserves all 42,444 reverse-route case outcomes, output
hashes and collision findings in source and wheel audits. Baseline review
accepts only the migration-manifest change and the added schema-definition
digest. Existing unsupported cases remain blocked; neither mapping confidence
nor numerical recipes are adjusted to make the audit pass.

The forward crosswalk accounts for all 30,732 cut-off supplier identities in the
packaged source catalogs, including explicitly pending scientific decisions.
Executable rules are tested against those exact catalogs with complete target-link
coverage. Historical testing exposed an existing amount-factor bug: uncertainty locations,
spreads, bounds and formulas previously remained unscaled. Unit-factor execution
now shares the reverse exporter's scaling routine. Unsupported distributions
roll back with structured errors, including under permissive policy. All
mapping scores, factors, targets and evidence remain unchanged; the seven
existing helper outputs retain their pre-upgrade hashes.

Runtime metadata cleanup subsequently removes duplicated catalog filenames,
generation-method descriptions and evidence hashes from UVEK resources. Forward
reviews retain rationale and limitations; comparison revisions, activity codes
and candidate histories stay in the authoring ledgers. The tissue-paper
supplement likewise keeps rationale and its evidence link, with detailed review
identifiers in its dedicated document. Only the migration-manifest digest changes
in the audit baseline; operational rules, coverage and helper outputs are preserved.

Limitations and next layers
---------------------------

Initial findings (2026-10-08)
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The initial baseline executes 354 approved supplier rules and 4,362 source
biosphere identities against nine exact target versions: 42,444 probes.
Across this matrix, 40,915 probes retain their exchanges and validate, 1,504
are blocked, and 25 explicitly omit an unrepresentable biosphere exchange.
Counts are identity/target pairs, not distinct inventories or failure rates
for the CLIC collection. Warnings and scientific limitations still apply to
validated probes.

.. list-table:: Blocked probes and documented omissions by exact target
   :header-rows: 1

   * - Target
     - Blocked suppliers / 354
     - Blocked biosphere / 4,362
     - Biosphere omissions
   * - 3.6
     - 23
     - 483
     - 5
   * - 3.7
     - 21
     - 481
     - 5
   * - 3.8
     - 21
     - 337
     - 5
   * - 3.9
     - 19
     - 49
     - 5
   * - 3.9.1
     - 19
     - 49
     - 5
   * - 3.10
     - 1
     - 0
     - 0
   * - 3.10.1
     - 1
     - 0
     - 0
   * - 3.11
     - 0
     - 0
     - 0
   * - 3.12
     - 0
     - 0
     - 0

The initial supplier failure at 3.10/3.10.1 was
``Paper, recycling, with deinking, at plant`` (RER): its migrated supplier
``tissue paper production, recycled`` (RER) does not exist in those exact target
catalogs. It is corrected by the reviewed output-specific rename documented
in :doc:`recycled-paper-migration`, not by a similar-looking supplier guess.
Other suppliers in older targets still expose reverse-rule ambiguities and
missing catalog identities. The table above records the initial baseline.

The static scan records 483 collision candidates: 478 require further review,
four have an explicit reverse preference, and one has an explicit proxy.
These counts must not be interpreted as 483 demonstrated runtime bugs. The
11,393 UVEK suppliers without an approved initial mapping remain unresolved
and outside the approved-supplier execution matrix.

The audit also exposed a real reverse-biosphere crash when shared targets
contained list-valued categories. Structural comparison fixes that crash
without choosing among distinct targets. The initial baseline is taken after
this correction and contains no audit errors. Existing blocked conversions
and reported omissions are retained as known limitations, not scientifically
approved resolutions.

Remaining scope
~~~~~~~~~~~~~~~

After the reviewed tissue-paper correction, the source and independently
installed-wheel audits agree on all 42,444 probes: 40,922 supported, 1,497
blocked and 25 reported omissions. Exactly seven cases change, all the
same RER paper supplier changing from blocked to supported at 3.6, 3.7,
3.8, 3.9, 3.9.1, 3.10 and 3.10.1. The other 42,437 outcomes are unchanged,
including output hashes and every biosphere result. All 354 approved supplier
probes now pass at 3.10, 3.10.1, 3.11 and 3.12 under the declared policy.

The baseline update accepts only those coverage improvements, the changed
migration-manifest digest and collision candidate indices shifted by the
inserted rule. All 483 collision findings retain their identities, rule
content and dispositions; no new collision is introduced. The prior baseline
correctly rejected these changes before review. There are no audit errors.

This is exhaustive for the declared UVEK supplier/biosphere matrix, not for
every possible foreground inventory, uncertainty distribution, system model,
or arbitrary ecoinvent-to-ecoinvent supplier combination. Unreviewed UVEK
suppliers remain unresolved and their count is reported separately; a green
gate must not be presented as complete UVEK conversion support.

Format serialization, SimaPro Desktop constraints, native application imports,
and the full collection of published CLIC baskets require separate end-to-end
tests. A deployment should additionally preflight actual baskets and show
dataset-specific compatibility rather than treating a route as universally
exportable. This audit does not change CLIC's UI or publication workflow.

Alpha 10 resource expansion
~~~~~~~~~~~~~~~~~~~~~~~~~~~

The UVEK 2026 catalog and four directed release resources change the migration
and reference-catalog manifest digests. An installed-wheel audit retains all
42,444 established UVEK 2025/ecoinvent case outcomes, output fingerprints,
route warnings and losses, policies, and all 483 collision findings. The
reviewed baseline change accepts only those two manifest digests; coverage
remains 40,922 supported, 1,497 blocked and 25 explicit omissions.

The matrix above still describes the UVEK 2025/ecoinvent export routes. Native
UVEK 2025/2026 routes are additionally exercised by the source test suite and
installed-package smoke checks, including every safe process correspondence,
the reviewed factor-of-1 unit labels, biosphere correspondences, uncertainty,
idempotence, and rollback for unsupported links. Their separate partial
coverage is documented in :doc:`workflows/uvek-2026`; it is not counted as
complete support by this regression matrix.

Alpha 11 publisher-correspondence expansion
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

The publisher-table review in :doc:`workflows/uvek-export` adds 1,070
reference-function correspondences and retains all original 354 rules,
reviews, factors and supporting recipes. The approved supplier matrix grows
to 1,424 cases per target, adding 9,630 successful probes across the nine exact
cut-off target profiles. UVEK 2026 reaches every added source through its
explicit 2025 bridge; separate source tests and installed-wheel checks execute
the complete new cohort under strict policy from both UVEK releases.

The expanded audit contains 52,074 probes: 50,552 supported, 1,497 blocked and
25 explicitly omitted with warnings. Comparing cases by ID with the alpha 10
audit verifies that all 42,444 pre-existing outcomes are identical, including
their output hashes, errors and every biosphere case. The policy and all 483
collision findings remain unchanged. There are no audit errors.

The reviewed baseline accepts the changed migration-manifest digest, the new
supplier cases and their output hashes, and the reduced count of unresolved
UVEK 2025 suppliers (10,323). It does not relax any policy, reclassify an old
blocker or approve any additional biosphere mapping. These are metadata-backed
reference-function correspondences, not claims of unchanged inventories,
allocation or LCIA results. Native UVEK 2026 retains 10,523 process identities
without an approved export correspondence and its separate biosphere limits.
