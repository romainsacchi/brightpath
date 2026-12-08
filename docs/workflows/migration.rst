Background migration
====================

Background migration is independent of file format. It has two explicit
services:

* ``plan_background_migration()`` resolves technosphere and biosphere resource
  routes without reading catalogs or changing inventory data;
* ``execute_background_migration()`` validates the source, applies a plan to a
  copy, validates the target, and commits or rolls back transactionally.

For the original UVEK 2026 release, its native biosphere, and explicit routes
to and from UVEK 2025, see :doc:`uvek-2026`.

``InventoryPipeline.migrate()`` is the usual application entry point and
delegates to the executor with its injected catalog provider.

Plan without changing data
--------------------------

.. code-block:: python

   from brightpath import (
       BackgroundContext,
       BiosphereProfile,
       TechnosphereProfile,
   )
   from brightpath.background import plan_background_migration
   from brightpath.core import MigrationPolicy

   source = BackgroundContext(
       technosphere=TechnosphereProfile("ecoinvent", "3.10", "cutoff"),
       biosphere=BiosphereProfile("ecoinvent", "3.10"),
   )
   target = BackgroundContext(
       technosphere=TechnosphereProfile("ecoinvent", "3.11", "cutoff"),
       biosphere=BiosphereProfile("ecoinvent", "3.11"),
   )

   plan = plan_background_migration(
       source,
       target,
       MigrationPolicy.strict(),
   )
   print(plan.executable)
   for step in plan.technosphere_steps:
       print(step.axis.value, step.source_version, step.target_version)
   for step in plan.biosphere_steps:
       print(step.axis.value, step.source_version, step.target_version)

Planning records exact source/target profiles, resource-series resolutions,
resource names, rule counts, direction, policy findings, and potential losses.
Unsupported routes are inspectable error reports; invalid Python argument types
still raise immediately.

Execute through the pipeline
----------------------------

.. code-block:: python

   migration = pipeline.migrate(
       document,
       target,
       policy=MigrationPolicy.strict(),
   )

   for stage in migration.report.stages:
       print(stage.stage.value, stage.has_errors, dict(stage.metrics))
   for issue in migration.report.issues:
       print(issue.severity.value, issue.code, issue.path, issue.message)
   for loss in migration.report.losses:
       print(loss.code, loss.path, loss.message)

   if not migration.succeeded:
       raise RuntimeError(migration.report.to_json(indent=2))

   assert migration.value.context.format == document.context.format
   pipeline.write(migration.value, "foreground-ei311.xlsx", sidecar=True)

Strict policy
-------------

``MigrationPolicy.strict()`` requires:

* exact source validation before rule application;
* a resource-backed route for every changed background component;
* explicit acceptance before using heuristic compatibility mappings;
* no inferred reverse route, ambiguous rule, applied deletion, information
  loss, or unit change without a numeric factor;
* exact target validation after rule application;
* 100% resolved target-link coverage for technosphere and biosphere.

If any error-policy condition occurs, execution returns the original document.
The migration stage is marked as rolled back and its non-committed changes are
removed from the report. Deletion-rule counts remain planning metadata, but a
forward route is rejected for deletion only when a rule actually matches an
exchange during execution.

Heuristic compatibility has its own ``on_heuristic_mapping`` policy. Setting
``on_information_loss="warn"`` or permitting inferred reverse routes does not
accept heuristics. Use ``MigrationPolicy(on_heuristic_mapping="warn")`` after
reviewing the correspondence evidence. The CLI equivalent is
``migrate-background --allow-heuristic-mapping``; other checks remain strict.

Permissive review
-----------------

``MigrationPolicy.permissive()`` changes policy-controlled failures to
warnings and sets minimum target coverage to zero:

.. code-block:: python

   review = pipeline.migrate(
       document,
       older_target,
       policy=MigrationPolicy.permissive(),
   )
   for issue in review.report.issues:
       print(issue.severity.value, issue.code, issue.message)
   for loss in review.report.losses:
       print("loss", loss.code, loss.message)

This mode is intended for diagnosis and informed manual review. An operation
that continues under permissive policy is not automatically scientifically
valid.

Allocation and uncertainty
--------------------------

Forward disaggregation scales each exchange's distribution and formula by the
documented allocation, including any explicit unit-conversion factor. For a
nonzero factor ``a``, a lognormal ``loc`` becomes ``loc + log(abs(a))`` while
its ``scale`` is retained. This preserves an authored difference between the
nominal amount and the distribution centre; it does not recenter the source.
Normal standard deviations and finite uniform bounds scale consistently.
Triangular modes and bounds scale linearly, with bounds reordered for a
negative factor; inactive standard-deviation fields are retained.
Formulas are multiplied by the same factor without evaluating or inventing
parameter values. Zero factors and unsupported distribution types produce an
error and transactional rollback rather than partially migrated children or
guessed distribution metadata. These arithmetic errors remain errors when
information-loss warnings are allowed.

These operations preserve marginal scaling only. They do not add a correlation
model between split exchanges. Reverse aggregation still has the independently
reported information-loss limitations below; it is not an exact reconstruction
of arbitrary uncertain inputs or their covariance.

Reverse routes
--------------

**ecoinvent 3.5 is the earliest supported migration release.** This floor
applies to changing either ecoinvent axis, in both the usual migration
workflow and forced downgrades. Reading or validating an older inventory
without migrating its background is not affected.

Use an explicit reverse resource when one is available. The ecoinvent cut-off
3.13 to 3.12 resource keeps exact shared links and seven one-to-one supplier
correspondences. Select 3.13 as the source and 3.12 as the target in the usual
migration workflow. Any unmatched external link stops the operation, even
in permissive mode, and the report identifies the exchange to review.
The next explicit step, 3.12 to 3.11, follows the same policy. Requesting
3.13 to 3.11 runs both steps and rolls back if either step finds an
unresolved link.
Both ordinary and forced ecoinvent downgrades use consecutive published
releases. The reviewed 3.11 step targets 3.10.1 and validates its exact links.
If you request 3.10, a further step goes from 3.10.1 to 3.10. If an ordinary
downgrade lacks rules for an adjacent step, it stops. You can opt in to the
forced workflow below. The reviewed 3.11 step has limited biosphere coverage
and does not merge flows into broader compartments.

Some older ecoinvent routes infer a reverse step by reversing an upgrade.
Those steps remain policy-controlled:

* forward one-to-many disaggregation may require lossy reverse aggregation;
* individual exchange metadata cannot always be reconstructed;
* deleted biosphere flows cannot be recovered;
* multiple source rules can map to the same target identity;
* a change of unit is unsafe unless the resource supplies a numeric factor.

Strict policy rejects inferred reverse steps. Permissive policy records both
the warning and explicit ``Loss`` objects. Unsafe unit-changing rules are
skipped rather than applying a new unit to an unchanged amount.

Forced ecoinvent downgrades
---------------------------

Use ``--force-ecoinvent-downgrade`` with ``migrate-background``, or pass
``MigrationPolicy(force_ecoinvent_downgrade=True)`` to the Python API. This is
separate from permissive policy. It requires older ecoinvent target releases
for each changed axis and never changes the system model. For profiles that
are not packaged, point ``BRIGHTPATH_REFERENCE_DIR`` to your local catalog
directory. Each target catalog must identify the exact version and system
model. UUID-based fallbacks use the exact source catalog rather than trusting UUIDs
from the input.

Forced conversion uses consecutive published releases, including patch releases.
It only uses packaged correspondence rules for their exact release step. The
reviewed European primary-aluminium and generic organic-chemical proxies
are available in force mode for 3.12 to 3.11 cut-off. They are reported as
lossy proxies, not exact replacements. Ordinary cut-off downgrades reject
these links if no exact target exists.
For example, 3.12 cut-off to 3.10.1 runs 3.12 → 3.11 → 3.10.1. If the target
were 3.10, it would run one further step from 3.10.1. Supplier and elementary
flow steps are planned separately. If the requested system model did not
exist in one release, its supplier route uses the next release that did
publish that model. For example, ecoinvent did not publish
`APOS for 3.9 <https://support.ecoinvent.org/ecoinvent-version-3.9>`_.
The biosphere route still uses 3.9 when it crosses that boundary.

Every intermediate destination needs an exact catalog. The operation fails
and returns the original inventory if a required catalog is missing. A
supplier or flow absent along the way cannot be mapped directly to a later
destination. The migration report records each executed step separately.

It keeps exact links and uses reviewed downgrade correspondences where
available. It can also infer an older supplier if an upgrade records a
unique, unscaled one-to-one replacement and the product, supply role, import
origin, region and unit are unchanged. Other supplier fallbacks require the
same activity, product and unit at a documented containing electricity
region, RoW or GLO, or an exact-product generic market in the same unit.
For example, the six grids split off from CN-SGCC in ecoinvent 3.9 can map
to CN-SGCC, but CN-CSG cannot. A stable product UUID can establish product
identity across a rename. An older market with a truncated label is eligible
only if its visible name matches the exact target product and the candidate
is unique. For production exchanges with no matching producer,
the force mode can use the exact-product market as an explicit proxy. It
does not apply that fallback to imported supplies or waste services.
Its biosphere fallbacks use one same-UUID match in the same compartment and
unit, or a matching name and unit in a parent compartment. It can also
use a single, more specific compartment in the same medium when there is no
choice between alternatives and it is not a long-term compartment. It does not change
receiving media or invent unit factors. Amounts and uncertainty on retained
exchanges are left unchanged. Two gas resource UUIDs use the documented
older cubic-metre label without scaling, as explained in
`the ecoinvent 3.9 change report, Table 4 <https://support.ecoinvent.org/hubfs/Change-Report-v3.9.pdf#page=18>`_.
For releases before 3.6, a unique historical concentration-labelled
resource can represent the same kilogram of the named element. No
concentration correction is made because the amount is already measured as
element mass. Multiple alternatives remain unmatched. See
`the ecoinvent 3.10 change report, section 2.2.3 <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/Change%20Report%20v3.10%20-%2020231214.pdf#page=18>`_.

If no defensible target exists, the exchange is omitted. The report records
its original fields and amount, and counts omissions separately from
mappings. An output with omissions is not scientifically equivalent to the
source. The CLI writes a ``.downgrade-report.json`` sidecar by default when
writing a file. Use ``--dry-run --json`` to review the decisions without
writing the inventory.

Completing a specific inventory
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use ``--require-complete-downgrade`` with force mode to prevent any output
if even one external exchange would be omitted. Review the report, then
supply ``--downgrade-overrides reviewed.json`` to apply a documented
replacement. Each file is tied to the exact contexts of one adjacent step,
not the endpoints of a multi-step route. Repeat the option to supply files
for several steps in one conversion. If a file is out of scope, or any
replacement is absent from its step's target catalog, the conversion is
not committed.
These are local decisions and do not change the built-in mapping.

.. code-block:: json

   {
     "source": {
       "technosphere": {"family": "ecoinvent", "version": "3.13", "system_model": "cutoff"},
       "biosphere": {"family": "ecoinvent", "version": "3.13"}
     },
     "target": {
       "technosphere": {"family": "ecoinvent", "version": "3.12", "system_model": "cutoff"},
       "biosphere": {"family": "ecoinvent", "version": "3.12"}
     },
     "replacements": [
       {
         "axis": "technosphere",
         "source": ["newer supply", "reference product", "CH", "kilogram"],
         "target": ["reviewed older supply", "reference product", "CH", "kilogram"],
         "rationale": "State the evidence and the modelling assumptions for this substitution."
       }
     ]
   }

The example uses fictional exchanges. Technosphere identities are
``[activity name, reference product, location, unit]``. For biosphere use
``[flow name, [compartment, optional subcompartment], unit]``. Duplicate
source identities are invalid. A rule takes precedence over automatic
matching and never changes foreground-to-foreground links. Amounts and
uncertainty are unchanged by default. Supply an explicit positive
``amount_factor`` for a unit change. The report records each rationale and
factor. Matching every link does not make the older inventory equivalent.

Python callers can pass a ``DowngradeOverrides`` instance from
``brightpath.core.downgrade`` as ``MigrationPolicy(downgrade_overrides=...,
force_ecoinvent_downgrade=True, require_complete_downgrade=True)``.


Using publisher renames
~~~~~~~~~~~~~~~~~~~~~~~

For a catalogue-scale review, generate a local override bundle from the
publisher's correspondence workbook. This example uses the official
`3.10.1 to 3.11 correspondence <https://support.ecoinvent.org/ecoinvent-version-3.11>`_.
Run this from a BrightPath checkout with ``openpyxl`` installed.

.. code-block:: bash

   python -m scripts.review_downgrade_correspondence correspondence.xlsx \
     --source 3.11 --target 3.10.1 --system-model cutoff --output reviewed.json

Provide multiple workbooks to trace a longer chain. The script requires
an exact catalog for each release used in a chain. It accepts only
catalog-verified one-to-one renames with an unchanged product, unit,
location and activity type. Both the publisher's direct-match or
same-dataset flag and an unscaled replacement amount are required. Where an
older workbook does not publish product UUIDs, the exact product name must
stay the same and any UUIDs available in both catalogs must agree. Merges, splits, deleted
suppliers, and conflicting chains do not yield overrides. The script
reports newly resolved links and replacements of weaker fallbacks. It
writes a rule file only if the result is non-empty. Review the generated
file before passing it to ``--downgrade-overrides``. Nothing is added to
BrightPath's built-in catalogs or rules.


Testing a biosphere compartment assumption
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

Use a separate scenario if an older database has the same flow and unit but
not the original compartment. The following example explicitly models
otherwise unmatched forestry-soil emissions as agricultural-soil emissions.

.. code-block:: bash

   python -m scripts.review_downgrade_biosphere \
     --source 3.13 --target 3.10.1 --system-model cutoff \
     --assume soil/forestry soil/agricultural \
       "Sensitivity case using the older agricultural soil exposure model." \
     --output sensitivity-overrides.json

Apply the generated file with ``--downgrade-overrides``. Repeat the flag to use
it alongside a supplier override file for the same exact route. The script finds
exact same-name and same-unit targets only for flows that the automatic
route would otherwise omit. It requires a written rationale and does not
change receiving medium or whether the emission is long-term. BrightPath
only applies these assumptions when you supply the generated file. The
example changes the exposure model, so interpret it as a sensitivity case.


Testing a supplier substitution
~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~~

If an older catalog does not offer a product grade or supplier, record an
explicit scenario assumption before choosing a replacement. For example,
ecoinvent 3.13 distinguishes battery and technical grades of lithium
carbonate where older versions used generic lithium carbonate. This
example substitutes the older generic market for otherwise unmatched
battery-grade markets. It does not reproduce the new purification steps
or regional market mixes. See
`the ecoinvent 3.13 change report, section 9 <https://support.ecoinvent.org/hubfs/Knowledge%20Base/Database/Releases/3.13/Change%20Report%20v3.13.pdf#page=44>`_.

.. code-block:: json

   [
     {
       "source_product": "lithium carbonate, battery grade",
       "source_unit": "kilogram",
       "target": ["market for lithium carbonate", "lithium carbonate", "GLO", "kilogram"],
       "rationale": "Sensitivity case using the older generic supply without modelling battery-grade purification."
     }
   ]

Save the assumptions and generate exact rules for the two releases.

.. code-block:: bash

   python -m scripts.review_downgrade_suppliers assumptions.json \
     --source 3.13 --target 3.12 --system-model cutoff \
     --output sensitivity-suppliers.json

If ``source_activity`` is omitted, the selector only matches generic
markets of that product and unit. Provide the exact ``source_activity`` to
select a particular production, import or treatment activity.
``source_location`` optionally narrows the rule to one source geography.
A positive ``amount_factor`` records an explicit quantity conversion and
is required if the target unit differs. The script rejects overlapping
selectors, selectors that match no source identity, and targets not in
the exact older catalog. It does not replace successful automatic
matches. Review the file and apply it with ``--downgrade-overrides``.

Biosphere identity disambiguation
----------------------------------

Foreground inventories do not always carry biosphere UUIDs. Every packaged
biosphere rule source therefore declares a unique ``(name, categories, unit)``
identity, and forward source matching uses that tuple without requiring a UUID.
UUIDs retained in standard ecoinvent resources record upstream provenance but
do not override a complete tuple.

For each route step, the executor also loads the exact biosphere catalog at
that step's destination. When partial targets or reverse rules produce several
matches, no UUID-specific rule is selected if the exchange tuple is already
valid in the catalog. Otherwise, if the rules' non-UUID targets produce
exactly one catalog-valid identity, that target is applied. Any
remaining multi-rule match reports
``migration.biosphere_replacement_ambiguous`` and applies
``MigrationPolicy.on_ambiguous_rule``. Strict policy rolls the operation back;
a permissive run retains the first packaged rule's deterministic fallback for
review.

This lookup is step-specific for multi-step routes; an intermediate release's
catalog can be needed to disambiguate its incoming biosphere rules. Final
target validation remains a separate transaction gate.

Exact patch versions
--------------------

Exact profile versions are preserved while planning uses a separately recorded
migration series:

.. code-block:: python

   patch_source = BackgroundContext(
       technosphere=TechnosphereProfile("ecoinvent", "3.10.1", "cutoff"),
       biosphere=BiosphereProfile("ecoinvent", "3.10.1"),
   )
   patch_target = BackgroundContext(
       technosphere=TechnosphereProfile("ecoinvent", "3.11.2", "cutoff"),
       biosphere=BiosphereProfile("ecoinvent", "3.11.2"),
   )
   patch_plan = plan_background_migration(patch_source, patch_target)

   assert patch_plan.source_technosphere_resolution.exact_version == "3.10.1"
   assert patch_plan.source_technosphere_resolution.migration_series == "3.10"
   assert patch_plan.target_technosphere_resolution.migration_series == "3.11"

Execution also requires exact 3.10.1 and 3.11.2 catalogs from the injected
provider; packaged 3.10 and 3.11 catalogs are not treated as equivalents. Two
different exact versions in the same series, such as 3.10.1 and 3.10.2, are not
migrated because no resource establishes their equivalence.

Available resource edges
------------------------

Packaged ecoinvent cut-off technosphere edges connect 3.5→3.6 through
3.11→3.12. Packaged biosphere edges cover the same adjacent release series.
Capability discovery reports edges, not a promise that every multi-axis route
is executable under every policy.

The direct forward cross-family route connects ecoinvent 3.12 cut-off to UVEK 2025.
Older supported ecoinvent releases migrate to 3.12 using the existing
release files. UVEK 2026 outputs then use the explicit 2025 → 2026 bridge.
Execution of the cross-family step retains the authored 3.12 supplier rules
and their heuristic and information-loss policies. Biosphere migration uses
the declared target axis and checks the selected links independently.

For the forward resource's fields, compact storage layout and catalog coverage,
see :doc:`ecoinvent-to-uvek`.

The ecoinvent 3.11→3.12 biosphere resource records stable-UUID flow renames
identified from the release master data. A complete cut-off target can
therefore migrate both axes to 3.12:

.. code-block:: python

   target_312 = BackgroundContext(
       technosphere=TechnosphereProfile("ecoinvent", "3.12", "cutoff"),
       biosphere=BiosphereProfile("ecoinvent", "3.12"),
   )
   plan_312 = plan_background_migration(target, target_312)
   assert plan_312.executable
   assert len(plan_312.technosphere_steps) == 1
   assert len(plan_312.biosphere_steps) == 1

Independent background components
---------------------------------

A target may intentionally preserve one component while changing the other:

.. code-block:: python

   technosphere_only_target = BackgroundContext(
       technosphere=TechnosphereProfile("ecoinvent", "3.12", "cutoff"),
       biosphere=BiosphereProfile("ecoinvent", "3.11"),
   )

That plan uses the technosphere edge and no biosphere edge. The caller is
responsible for choosing a scientifically valid combination, and exact target
catalog validation still applies.

Unavailable families and models
-------------------------------

No resources are advertised for:

* authored consequential version migration (forced downgrade can use exact
  consequential catalogs);
* cross-system-model migration;
* unsupported background families.

The forward route covers the packaged ecoinvent 3.6–3.12 cut-off catalogs,
including 3.9.1 and 3.10.1, and UVEK 2025/2026. The cross-family substitution
is approximate and subject to exact source and target catalog validation.
For ecoinvent 3.5 cut-off, supply exact local 3.5 technosphere and biosphere
catalogs through ``BRIGHTPATH_REFERENCE_DIR``. The route uses the packaged
3.5→3.6 migration and the subsequent releases to reach the 3.12 hub.

Reviewed UVEK-to-ecoinvent cut-off exports use independently authored directional
rules and optional foreground recipes. See :doc:`uvek-export`. Both UVEK
directions use :doc:`../migration-resource-schema`; sharing a schema does not
authorize inferred reversal of the heuristic crosswalk.
