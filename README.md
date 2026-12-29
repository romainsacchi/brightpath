# BrightPath

[![License: BSD 3-Clause](https://img.shields.io/badge/license-BSD--3--Clause-blue?style=flat-square)](https://opensource.org/license/bsd-3-clause)
[![Python 3.12](https://img.shields.io/badge/python-3.12-blue?style=flat-square)](https://www.python.org/)

**Convert and update foreground life-cycle inventories without losing track of what changed.**

BrightPath helps LCA practitioners move foreground inventories between Brightway,
SimaPro, openLCA, ecoSpold1, ecoSpold2, and ILCD 1.1 process exchange formats. It can also update links from one ecoinvent
release to another. Every operation can be checked before the result is used.

BrightPath helps import and export inventories in the [CLIC database](https://clic.psi.ch/).
[Premise](https://premise.readthedocs.io/en/latest/) also uses BrightPath to
export scenario inventories to SimaPro and openLCA.

> **Release status — 1.0.0 in preparation**
>
> This checkout prepares the first stable release. Public release is pending.
> The ecoinvent-to-UVEK route still uses reviewed and heuristic mappings. Keep
> your source files, record the BrightPath version, and review the migration report.

```text
your foreground inventory
          |
          v
  inspect and validate
          |
          v
convert format and/or update background links
          |
          v
    new file + report
```

## What can I do with it?

See the [parameter and round-trip guide](docs/workflows/parameters.rst) for shared
parameter scopes, formulas, UVEK foreground identity and linked openLCA imports.

| I want to… | BrightPath can… |
|---|---|
| Move a Brightway inventory to SimaPro | Read Brightway Excel and write SimaPro CSV |
| Move a SimaPro inventory to Brightway | Read SimaPro CSV and write Brightway Excel |
| Exchange foreground processes with openLCA | Read and write process-only JSON-LD ZIP packages |
| Exchange legacy single-output processes | Read and write XSD-valid ecoSpold1 XML |
| Exchange modern single-output processes | Read and write XSD-valid ecoSpold2 files and packages |
| Check a file before importing it | Report structural, format, and background-link problems |
| Move an inventory between ecoinvent releases | Migrate technosphere and biosphere links while keeping the file format |

BrightPath works with **foreground inventories**: the processes and exchanges you
model or want to share. It does not include proprietary background databases or
import the result into a Brightway project, SimaPro database, or openLCA database
for you.

## One important idea

A foreground inventory has two independent parts:

- its **file format**: Brightway Excel, SimaPro CSV, and so on;
- its **background links**: for example, ecoinvent 3.10 cut-off.

Converting a format does not update background links. Updating background links does
not change the format. BrightPath keeps these actions separate so that a conversion
cannot silently change the database behind your model.

## Installation

BrightPath requires Python 3.12. Use this command to install it directly from GitHub.

```bash
python -m pip install "git+https://github.com/romainsacchi/brightpath.git"
```

For reproducible workflows, append `@` followed by a release tag or a full commit SHA to the URL.

Installation includes mandatory `olca-schema` and `pyecospold` dependencies for
openLCA JSON-LD exchange and ecoSpold1/2 schema validation. No optional extra is needed.

Check what your installed version supports:

```bash
brightpath formats
```

New to Python? The [getting-started guide](docs/getting-started.rst) explains the
setup and the main concepts in more detail.

## Your first conversion

### Brightway Excel to SimaPro CSV

The example below reads a foreground workbook linked to ecoinvent 3.10 cut-off,
normalizes it, and writes a SimaPro CSV file:

```python
from brightpath import BackgroundProfile, BrightwayInventory

source_background = BackgroundProfile("ecoinvent", "3.10", "cutoff")

inventory = BrightwayInventory.from_excel(
    "foreground.xlsx",
    background_profile=source_background,
)

output = inventory.normalize().to_simapro().write_csv("foreground-simapro.csv")
print(f"Created {output}")
```

Use the background family, version, and system model that the source file actually
uses. BrightPath needs this information to interpret and validate its links.

Ecoinvent SimaPro exports preserve reviewed biosphere flows and supported final-waste
indicators across versions. Optional `category_mode="infer_classifications"` resolves
waste status and non-waste category types independently; ambiguous roles require review.
See the [SimaPro evidence and limitations](docs/simapro-reference-evidence.rst).

### SimaPro CSV to Brightway Excel

The reverse workflow is just as short:

```python
from brightpath import BackgroundProfile, SimaProInventory

source_background = BackgroundProfile("ecoinvent", "3.10", "cutoff")

inventory = SimaProInventory.from_csv(
    "foreground-simapro.csv",
    background_profile=source_background,
)

output = inventory.to_brightway().write_excel("foreground-brightway.xlsx")
print(f"Created {output}")
```

Writing validates the inventory by default. If BrightPath finds a blocking problem,
it stops instead of producing a file that looks successful.

For production workflows that need dry runs, audit reports, or detailed control over
information loss, use the [command-line workflow](docs/workflows/cli.rst) or the
[conversion pipeline](docs/workflows/conversion.rst).

## Inspect, validate, and convert from the command line

Brightway Excel files previously written by BrightPath contain their format and
background context. For those files, the basic commands are compact:

```bash
# See what is in the file
brightpath inspect foreground.xlsx

# Check the inventory without changing it
brightpath validate foreground.xlsx

# Preview a conversion without writing the output
brightpath convert-format foreground.xlsx foreground.csv \
  --target-format simapro_csv \
  --dry-run

# Perform the conversion and save an audit report
brightpath convert-format foreground.xlsx foreground.csv \
  --target-format simapro_csv \
  --report conversion-report.json
```

For a file created elsewhere, state its context explicitly. This example converts a
Brightway Excel inventory linked to ecoinvent 3.10 cut-off:

```bash
brightpath convert-format foreground.xlsx foreground.csv \
  --source-format brightway_excel \
  --source-technosphere-family ecoinvent \
  --source-technosphere-version 3.10 \
  --source-technosphere-system-model cutoff \
  --source-biosphere-family ecoinvent \
  --source-biosphere-version 3.10 \
  --target-format simapro_csv \
  --report conversion-report.json
```

Why so explicit? A `.csv` file can be either Brightway or SimaPro, and similar names
can refer to different background releases. Explicit inputs make mistakes visible.

SimaPro substance-list validation is **optional**. Exports without
`--simapro-version` skip this check, even if a substance-list path is supplied.
To enable it, select the receiving SimaPro version and its matching GLAD workbook:

```bash
brightpath convert-format foreground.xlsx foreground.csv \
  --target-format simapro_csv \
  --simapro-version 10.2 \
  --simapro-substance-list substances.xlsx
```

When enabled, an unlisted or unresolved substance blocks the export, including
during a dry run. Each requested version is checked separately, with no fallback
to another list. The example uses the published Professional 10.2 list.
See [substance-list validation](docs/simapro-stock-validation.rst) for the Python
API, coverage reporting and the current reference-list limits.

### More conversion recipes

Convert a Brightway block CSV file to the equivalent tab-separated format:

```bash
brightpath convert-format foreground.csv foreground.tsv \
  --source-format brightway_csv \
  --source-technosphere-family ecoinvent \
  --source-technosphere-version 3.10 \
  --source-technosphere-system-model cutoff \
  --source-biosphere-family ecoinvent \
  --source-biosphere-version 3.10 \
  --target-format brightway_tsv
```

Convert a UVEK 2025 Brightway workbook to an openLCA JSON-LD package:

```bash
brightpath convert-format foreground-uvek.xlsx foreground-uvek.zip \
  --source-format brightway_excel \
  --source-technosphere-family uvek \
  --source-technosphere-version 2025 \
  --source-technosphere-system-model cutoff \
  --source-biosphere-family ecoinvent \
  --source-biosphere-version 3.10 \
  --target-format openlca_jsonld \
  --report openlca-conversion-report.json
```

The openLCA output is a process-only exchange package. It references compatible
background entities but does not copy the UVEK background database into the ZIP.

For ecoinvent, [`write_ecoinvent_openlca_jsonld`](docs/limitations.rst#versioned-ecoinvent-method-references)
uses the inventory's biosphere version and Brightpath's bundled Nexus flow
references. Import the matching method package into openLCA for LCIA.

## Update ecoinvent links without changing format

This example updates both technosphere and biosphere links from ecoinvent 3.10 to
3.11 and writes another Brightway workbook:

```python
from brightpath import (
    BackgroundContext,
    BackgroundProfile,
    BiosphereProfile,
    BrightwayInventory,
    TechnosphereProfile,
)

inventory = BrightwayInventory.from_excel(
    "foreground-ei310.xlsx",
    background_profile=BackgroundProfile("ecoinvent", "3.10", "cutoff"),
)

target_background = BackgroundContext(
    technosphere=TechnosphereProfile("ecoinvent", "3.11", "cutoff"),
    biosphere=BiosphereProfile("ecoinvent", "3.11"),
)

migrated = inventory.migrate_background(target_background)
migrated.write_excel("foreground-ei311.xlsx")
```

Migration uses a strict policy by default: incomplete, ambiguous, lossy, or unsafe
changes stop the operation. A permissive review mode is available, but its output is
not automatically scientifically valid. See the [migration guide](docs/workflows/migration.rst)
before using a migrated inventory in an assessment.

### Relink an ecoinvent foreground to UVEK 2025

The same migration workflow can relink a foreground inventory from ecoinvent to
UVEK. This example starts with ecoinvent 3.12 cut-off and keeps the Brightway Excel
format:

UVEK conversions require **ecoinvent cut-off**. BrightPath rejects changes between
cut-off and consequential models, including routes through another database or
release. Warning policies cannot enable a cross-model route.

Older supported ecoinvent releases migrate to 3.12 before the cross-family
conversion. Requesting UVEK 2026 adds the explicit 2025-to-2026 migration.

```python
from brightpath import (
    BackgroundContext,
    BackgroundProfile,
    BiosphereProfile,
    BrightwayInventory,
    TechnosphereProfile,
)

inventory = BrightwayInventory.from_excel(
    "foreground-ei312.xlsx",
    background_profile=BackgroundProfile("ecoinvent", "3.12", "cutoff"),
)

uvek_background = BackgroundContext(
    technosphere=TechnosphereProfile("uvek", "2025", "cutoff"),
    biosphere=BiosphereProfile("ecoinvent", "3.10"),
)

from brightpath.core.policies import MigrationPolicy, PolicyAction

uvek_inventory = inventory.migrate_background(
    uvek_background,
    policy=MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN),
)
output = uvek_inventory.write_excel("foreground-uvek-2025.xlsx")
print(f"Created {output}")
```

UVEK 2025 uses ecoinvent 3.10 biosphere identities. For UVEK 2026, declare the
desired biosphere explicitly, such as the native UVEK 2026 profile. The
ecoinvent-to-UVEK supplier mapping uses approximate correspondences. Strict mode refuses these mappings unless
explicitly accepted as above (CLI: `--allow-heuristic-mapping`). Other checks
remain strict. The rules and selected matches are still being
refined and may change between BrightPath releases. Record the package version and
review the migration report before using the result:

```python
for issue in uvek_inventory.last_migration_report.issues:
    print(issue.severity.value, issue.message)
```

## Supported formats and backgrounds

### File formats

| Format | Read | Write | Notes |
|---|:---:|:---:|---|
| Brightway Excel | ✓ | ✓ | `bw2io`-compatible workbooks |
| Brightway block CSV/TSV | ✓ | ✓ | Content is inspected because CSV extensions are ambiguous |
| SimaPro CSV | ✓ | ✓ | Semicolon-delimited, Latin-1 exchange files |
| openLCA JSON-LD ZIP | ✓ | ✓ | Process-only exchange packages |
| ecoSpold1 XML | ✓ | ✓ | Single-output process datasets; structured provenance is required |
| ecoSpold2 | ✓ | ✓ | Single-output activity files, ZIPs, and directories; structured metadata and exact external UUIDs are required |
| ILCD 1.1 | ✓ | ✓ | Single-reference process ZIPs/directories; automatic exact-catalog references for openLCA; explicit metadata and mapping overrides |

OpenLCA Excel is not currently supported.

### Background data

- Exact reference catalogs are available for ecoinvent 3.6–3.12, ecoinvent 3.13 cut-off, and UVEK 2025/2026.
- Packaged ecoinvent cut-off migrations connect releases from 3.5 through 3.13.
- **3.5 is the earliest supported ecoinvent conversion release**, including forced downgrades. BrightPath can still read and inspect older inventories.
- Explicit ecoinvent cut-off downgrades connect 3.13 → 3.12 → 3.11 → 3.10.1 → 3.10. They keep exact shared links, apply reviewed replacements, and stop on unresolved links even in permissive mode.
- Use `--force-ecoinvent-downgrade` for a best-effort downgrade within the same ecoinvent system model. It goes through every published release in order, including patch releases, and stops if a required exact catalog is missing. It reports approximations and any omitted exchanges. A successful run with this flag alone does not guarantee that every exchange was kept.
- Use both `--force-ecoinvent-downgrade` and `--require-complete-downgrade` to allow documented approximations but stop without writing a converted inventory if any exchange would be omitted. With neither flag, BrightPath uses the ordinary migration rules under the default strict policy.
- **Verified with both flags:** ecoinvent 3.13 → 3.5 for cut-off, consequential, and APOS, and 3.13 → 3.8 for EN15804 (its first published release). All 39 adjacent steps passed with no unresolved links or omissions. These runs used exact catalogs and, where needed, licensed local supplier data and separate source biosphere databases. The flags do not supply those inputs, and zero omissions does not imply equivalent impact scores.
- Use `--downgrade-overrides` to supply reviewed replacements for one exact adjacent step. Repeat the option for several steps. If an exact catalog is missing, [build a local catalog from a publisher workbook or the original linked archive](docs/migration-audit.rst#forced-downgrade-coverage).
- On a forced downgrade, `--local-suppliers` can carry missing suppliers as local foreground processes from user-provided linked EcoSpold2 files or a private numerical snapshot exported from Brightway. Use `--local-suppliers` for the first step and repeat `--local-suppliers-at VERSION PATH` for later steps, using the exact source release for each step. Automatic matches and reviewed overrides still take priority. The carried suppliers do not become part of the older background database. See the [migration audit guide](docs/migration-audit.rst#brightway-supplier-snapshots) for the exporter.
- Use `--local-supplier-snapshot` with a local supplier archive if an older archive contains unresolved zero exchanges or zero co-product rows. This keeps evaluated amounts in the local suppliers and discards their editable formulas and parameters.
- For Brightway exports, `--retain-source-biosphere-in DATABASE` can keep verified unmatched elementary flows linked to a separate source biosphere database. For a multi-step downgrade, repeat `--retain-source-biosphere-at VERSION DATABASE` to name the source database for each step. The report counts retained links separately from mappings to the older database.
- The ecoinvent 3.12 cut-off to UVEK 2025 route requires explicit acceptance of heuristic mappings. Check the [approval scope and confidence](docs/workflows/ecoinvent-to-uvek.rst#which-approvals-can-another-buyer-use) for each purchase. A supplier approval can serve a new buyer. CLIC corrections and special approvals apply only to their reviewed uses. Older sources and UVEK 2026 outputs use release migrations.
- Reviewed UVEK 2025/2026 → ecoinvent 3.12 cut-off exports cover 1,516 supplier identities, including supporting recipes and policy-controlled proxies; coverage remains partial.
- UVEK 2025 ↔ 2026 cut-off migrations have explicit directional resources, with reported unmatched identities and missing unit factors. The original 2026 biosphere remains independent of ecoinvent 3.10.
- Consequential version downgrades require the explicit force option. Cross-system-model migrations are not available.

Support is discovered from the installed package, so `brightpath formats` is the
authoritative list for your installation.

## Where to go next

- [Getting started](docs/getting-started.rst) — installation and a complete first workflow
- [Command line](docs/workflows/cli.rst) — inspect, validate, convert, migrate, and save reports
- [Brightway workflows](docs/workflows/brightway.rst) — Excel, CSV, TSV, and Python usage
- [SimaPro workflows](docs/workflows/simapro.rst) — reading, validation, categories, and writing
- [Conversion guide](docs/workflows/conversion.rst) — format changes and information-loss policies
- [ecoSpold1 workflow](docs/workflows/ecospold1.rst) — single-output scope and metadata profiles
- [ecoSpold2 workflow](docs/workflows/ecospold2.rst) — package shapes, metadata, and UUID references
- [ILCD workflow](docs/workflows/ilcd.rst) — process packages, reference mappings, dialects, and uncertainty conventions
- [Migration guide](docs/workflows/migration.rst) — background updates and review policies
- [UVEK 2026](docs/workflows/uvek-2026.rst) — original reference catalog, both migration directions, biosphere choices, and coverage limits
- [Shared migration schema](docs/migration-resource-schema.rst) — rule structure, optional confidence, evidence and recipes
- [Validation guide](docs/workflows/validation.rst) — understand and resolve reported issues
- [API reference](docs/api.rst) — complete Python interface

## Good to know

- Pin BrightPath and record the reference catalog versions used for reproducible workflows.
- Strict mode is the default for conversions and migrations.
- `BAFU` is accepted as an old input name; new output uses `UVEK`.
- Packaged migration resources include source and license metadata, but no proprietary
  ecoinvent inventories. See the [data attribution](brightpath/data/migrations/ATTRIBUTION.md).
- Reference-catalog manifests record provenance, not redistribution rights.
  See the [1.0.0 release decision](RELEASE_READINESS.md#redistribution-decision-for-100-2026-12-08)
  for the scope of the maintainer-confirmed permission.

## Development

```bash
python -m pip install -e ".[dev,docs]"
python -m pytest
```

Routine GitHub CI runs the tests for the live migration route and other package
behaviour. To run the same selection locally, use
`python -m pytest -m "not archive_replay"`. To replay the archived UVEK
review snapshots, use `python -m pytest -m archive_replay` or select
**Also run the archived UVEK review tests** in the manual CI workflow.
Unfiltered pytest and the release workflow still run both groups.

See [CONTRIBUTING.md](CONTRIBUTING.md) for contribution guidelines and
[CHANGELOG.md](CHANGELOG.md) for release notes.

## License

BrightPath source code is distributed under the [BSD-3-Clause license](LICENSE).
Packaged migration resources retain the licenses declared in their files.

ILCD process packages support one reference product output or waste-treatment input, offline XML validation,
and deterministic ZIP export. See [the ILCD workflow](docs/workflows/ilcd.rst) for
metadata requirements, exact reference catalogs, supplier extensions, and limitations.
