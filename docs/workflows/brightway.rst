Brightway workflows
===================

BrightPath has a convenience facade for Brightway Excel and pipeline adapters
for Brightway Excel, block CSV, and block TSV.

Load Brightway Excel with exact context
---------------------------------------

.. code-block:: python

   from brightpath import (
       BackgroundContext,
       BiosphereProfile,
       BrightwayInventory,
       FormatProfile,
       InventoryContext,
       TechnosphereProfile,
   )

   context = InventoryContext(
       format=FormatProfile("brightway_excel", dialect="bw2io"),
       background=BackgroundContext(
           technosphere=TechnosphereProfile("ecoinvent", "3.10", "cutoff"),
           biosphere=BiosphereProfile("ecoinvent", "3.10"),
       ),
   )
   inventory = BrightwayInventory.from_excel(
       "foreground-ei310.xlsx",
       context=context,
   )

Workbooks written by BrightPath embed their exact context. It can be omitted
when reopening such a workbook:

.. code-block:: python

   reopened = BrightwayInventory.from_excel("foreground-roundtrip.xlsx")
   print(reopened.context.background.technosphere.label())
   print(reopened.context.background.biosphere.label())

Third-party workbooks should receive an explicit context. The legacy
``background_profile=BackgroundProfile(...)`` argument still creates a
technosphere profile and documented default biosphere, but cannot express all
background combinations.

Normalize and validate
----------------------

.. code-block:: python

   normalized = inventory.normalize()
   report = normalized.validate()

   for issue in report.issues:
       print(issue.severity, issue.code, issue.path, issue.message)

   if report.has_errors:
       raise RuntimeError("Correct the inventory before writing")

Normalization promotes legacy ``product`` fields, normalizes biosphere
category sequences, and synchronizes production identities. It returns a new
facade. Validation is read-only and can receive an explicit
``catalog_provider=``.

Create a facade from dictionaries
---------------------------------

.. code-block:: python

   inventory = BrightwayInventory.from_data(
       data,
       context=context,
       database_name="foreground-model",
       metadata={"owner": "LCA team"},
       database_parameters=[{"name": "loss", "amount": 0.03}],
       project_parameters=[{"name": "year", "amount": 2030}],
   )

Inputs are copied. ``.data``, ``.metadata``, and parameter properties also
return copies.

Write Brightway Excel
---------------------

.. code-block:: python

   output = normalized.write_excel("foreground-ei310-checked")

The result is an absolute :class:`pathlib.Path` ending in ``.xlsx``. Writing
validates by default. ``validate=False`` skips that facade preflight but cannot
make an unserializable value valid.

Excel, CSV and TSV exports include an exchange ``database`` column. Production
and links to activities included in the document use ``database_name`` (default
``brightpath-inventory``). Missing external labels use the exact technosphere
profile, for example ``ecoinvent-3.12-cutoff`` or ``uvek-2025-cutoff``, and
``biosphere`` for elementary flows. The writer preserves explicit external
labels, such as ``biosphere3``. An exchange's input key supplies a missing label
before the profile defaults are used. Source inventories are unchanged.

A partial export can point to a producer in the same foreground
database that is absent from the file. For a technosphere input with a
matching database label and a two-part key, the writer keeps that key
in Brightway tuple syntax. This allows a subsequent read to recover
the exact foreground code. During background migration a replaced
supplier loses its old database pointer so it can receive the target
label on export.

BrightPath also preserves floating-point comments. In comments and
source notes, it preserves surrounding whitespace and text containing
a double colon. Tagged values distinguish workbook citations from tuples.
These distinctions matter for archived reviews that check the exact
comment on a purchase. Upload analysis also decodes the text before
checking descriptions. A comment made up of spaces still counts as
missing. A long activity comment is reassembled for the preview.

The direct fossil CO₂ plausibility check uses the supplied fuel
product or, if absent, the activity name. For example, a heat purchase
can mention a gas boiler even though the supplier burns the gas. A
purchase of petroleum coke does not imply petrol use. The check is an
estimate for the receiving activity. Separate process emissions can
also contribute to the reported CO₂.

Excel limits a cell to 32,767 characters. BrightPath writes longer
activity comments in consecutive metadata rows, with a part count
in column C of the first row. BrightPath rejoins the parts on read.
Other Brightway readers may show the additional parts as separate
metadata fields. An oversized exchange comment or another field
that cannot fit in a single cell raises a serialization error and
leaves any existing workbook intact. CSV and TSV can carry the full
activity comment in a single field.

The labels let Activity Browser group dependencies and map them to databases
already installed in the receiving project. Database names can differ locally.
Select the corresponding background and biosphere databases during import.

Brightway CSV and TSV
---------------------

Delimited Brightway files are full read/write pipeline formats, not analysis-
only inputs:

.. code-block:: python

   from brightpath import InventoryPipeline
   from brightpath.adapters import default_adapter_registry
   from brightpath.background import catalog_provider_from_environment
   from brightpath.core import ContextHint, FormatProfile

   pipeline = InventoryPipeline(
       default_adapter_registry(),
       catalog_provider_from_environment(),
   )
   read = pipeline.read(
       "foreground.csv",
       hint=ContextHint(
           format=FormatProfile("brightway_csv"),
           background=context.background,
       ),
   )
   pipeline.write(read.value, "foreground.tsv", target_format="brightway_tsv")

The block grammar is the same canonical Brightway layout with a comma or tab
delimiter. Detection inspects the delimiter and block markers. It does not
assume that every ``.csv`` file is SimaPro.

Migrate while staying in Brightway
----------------------------------

Use the injected pipeline when technosphere and biosphere targets, strict
validation, coverage, reverse handling, and loss policy must be explicit:

.. code-block:: python

   from brightpath.core import MigrationPolicy

   target = BackgroundContext(
       technosphere=TechnosphereProfile("ecoinvent", "3.11", "cutoff"),
       biosphere=BiosphereProfile("ecoinvent", "3.11"),
   )
   migrated = pipeline.migrate(
       read.value,
       target,
       policy=MigrationPolicy.strict(),
   )
   if migrated.succeeded:
       pipeline.write(migrated.value, "foreground-ei311.csv")

The document remains in its Brightway format. The facade's
``migrate_background()`` method also accepts a complete ``BackgroundContext``,
a ``MigrationPolicy``, a catalog provider, and external foreground
targets. It raises ``MigrationError`` with the immutable operation report when
the selected policy prevents commit. Legacy ``BackgroundProfile`` and
``TechnosphereProfile`` targets remain available; callers can pair them with
an explicit ``biosphere_profile`` or preserve the existing biosphere. Use the
pipeline when the migration result should be returned as a value instead of
raised as an exception.

Convert only when requested
---------------------------

.. code-block:: python

   simapro = normalized.to_simapro()
   assert simapro.context.background == normalized.context.background

``to_simapro()`` changes only the format view. SimaPro writing has additional
unit, category, section, encoding, and representability constraints. Use
``pipeline.convert(..., policy=ConversionPolicy.strict())`` when those
conditions must be represented in an immutable operation report.

Scope
-----

BrightPath writes exchange artifacts. It does not select a Brightway project,
register a database in a local installation, or distribute proprietary
background inventory contents.
