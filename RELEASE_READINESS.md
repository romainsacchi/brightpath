# BrightPath release readiness

## 1.0.0 candidate

The first stable release candidate has been merged into `main`. It is not
tagged or published. See [the changelog](CHANGELOG.md#100-unreleased) for
user-facing changes and [the migration audit](docs/migration-audit.rst) for
the downgrade evidence. Final technical release checks remain open.

- Local checks used Python 3.12 on macOS. Formatting, import sorting, lint,
  Bandit, the Sphinx build, distribution metadata checks and installed-wheel
  smoke tests passed. The full cross-platform release matrix is not certified.
- The historical installed-wheel migration audit has been reviewed against
  the candidate at `257a3bf3`. All 58,800 probes completed with no audit
  errors. Existing route summaries, including their case checksums, are
  unchanged. The two new ecoinvent 3.13 cut-off checks resolve 4,362
  biosphere links and explicitly refuse all 1,518 UVEK 2025 supplier probes
  because that export route is unavailable. The six added collision findings
  concern reverse interpretation of many-to-one 3.12 to 3.13 supplier rules
  (spodumene, lithium carbonate and virgin cartonboard). None of the six
  authorizes a reverse mapping. The other 483 findings have the same canonical
  digest as before. The baseline records these results without approving any
  new mapping or weakening the audit. The [Linux CI audit report](https://github.com/romainsacchi/brightpath/actions/runs/48075668944)
  matches the updated baseline exactly. That run used the previous baseline
  and skipped the native UVEK 2026 audit after the historical check failed.
- The [native UVEK 2026 installed-wheel audit](https://github.com/romainsacchi/brightpath/actions/runs/48077340255/artifacts/16197420834)
  at `d37c1e54` ran all 80 tasks with no audit errors. The baseline now
  records four ecoinvent 3.13 biosphere tasks and two unavailable 3.13
  process directions. All 76 existing task summaries and the audit policies
  are unchanged. Of the incoming 3.13 biosphere identities, 50 are new
  relative to 3.12 and are blocked under both policies. Seven 3.12 identities
  are absent from the 3.13 catalog. Shared cases have identical statuses and
  output hashes. The release workflow must rerun both installed-wheel audits
  and the full platform test matrix.
- The maintainer confirmed written redistribution permission for the four
  resource groups below for the public 1.0.0 release.

### Redistribution decision for 1.0.0 (2026-12-08)

The maintainer confirmed that written permission covers the resources in all
four groups for the public release, including source archives, wheels and Conda
packages. This records the maintainer's confirmation. The underlying agreements
are not reproduced here or independently interpreted. Keep the existing
source attribution, terms and notices with the distributed resources.

The decision applies only to the release files from candidate commit
`257a3bf3629903fa399a2a3c47197b2a6f87f9a6`. The tree IDs below pin the
covered content. They do not authorize packaging files normally excluded
from these trees, or future changes to the underlying resources.

| Resource group | Review scope | Git tree |
| --- | --- | --- |
| [Reference catalogs](brightpath/data/export/reference_catalogs/RESOURCE_MANIFEST.json) | Compiled ecoinvent and UVEK identity catalogs | `24e878ace873029da0d115a554c5940706f29c2d` |
| [Migration rules and UVEK mappings](brightpath/data/migrations/ATTRIBUTION.md) | Packaged migration rules, mappings and helper recipes | `47b3251208312dfebfcb1e1f03bfa923f8942b79` |
| [openLCA reference metadata](brightpath/data/export/openlca_references/ATTRIBUTION.md) | Derived identity references and Nexus UUID crosswalk | `c7a47859cf344eeddfc1662d699f0e0b1c24e37c` |
| [SimaPro category lookup](brightpath/data/export/simapro_categories/ATTRIBUTION.md) | Derived activity-to-category lookup | `dadbb87deb67d00b945649741ed6c032aba967e7` |

Mapping and helper support files under `brightpath/data/export/` are pinned
by tree `e4d62ed369c8504f83d51945b184aaecace9f4a1`. Generator defaults and
manifest `legal_review_required` markers stay unchanged. The manifests are
integrity records, so release-specific clearance is recorded here rather
than inferred for regenerated resources.

## 1.0.0a17 preparation (2026-11-26)

The [cross-platform CI run](https://github.com/romainsacchi/brightpath/actions/runs/45770086182)
for `60cf9c6` passed all 26 jobs, including all 24 test groups and both
installed-wheel migration audits. Alpha 17 packages that revision with updated
version metadata. The release workflow verifies the candidate archives and
reruns the platform tests and audits before publishing.

## 1.0.0a16 preparation (2026-11-24)

Alpha 16 supersedes the withdrawn alpha 15 GitHub prerelease. It carries
forward the bundled ecoinvent openLCA references and fixes replay of reviewed
biosphere bindings for helpers that reuse an inventory from a different
ecoinvent release.

Both complete installed-wheel audit reports match their reviewed baselines.
The historical audit covers 52,920 probes and the native UVEK 2026 audit
covers 621,242 probes. Both report zero audit errors. The native replay
restores the alkyd-paint migration and records explicit missing native
biosphere links for the other 18 formerly stale probes. See
`docs/migration-audit-alpha15-review.md` for the evidence and report
checksums.

The report was generated with the corrected runtime before the version bump.
The release workflow will rerun the platform test matrix and both audits.

## 1.0.0a15 preparation (2026-11-24)

This candidate adds linked ecoinvent JSON-LD export with bundled Nexus reference
metadata. It covers the audited method packages for 3.8, 3.9.1, 3.10, 3.11,
3.12, and 3.13. The coverage report identifies the method ZIP and its checksum.
Users supply the matching LCIA methods in openLCA. The release bundle contains
reference metadata and the reviewed UUID crosswalk.

The exact ecoinvent 3.10.1 consequential catalog now ships with its existing
manifest and checksum. This restores catalog validation in clean checkouts.
The Conda smoke checks load all six bundled openLCA reference sets. The Python
package, build metadata, and changelog use version `1.0.0a15`.

Local checks on Python 3.12 passed 555 targeted tests, strict Sphinx, Black,
isort, Ruff, Bandit, and strict Twine checks on the wheel and source archive.
Both distributions contain the six method reference sets and the exact patch
catalog. The installed wheel passed all seven bundled-reference export checks.

The initial broader test run stopped after three UVEK failures with 3,975 tests
passed and one skipped. The follow-up aligns the nitrate scrap and 3.9
acetoacetic-acid replay tests with their generator stages, and checks the
approved 3.9 cut-off waste-market recipes. The rejection checks still cover
all 21 unreviewed profiles. All 637 targeted follow-up tests passed on Python
3.12.

Publication requires the release workflow's cross-platform suite and both
installed-wheel migration audits. The derived reference metadata retains the
project's `legal_review_required` status for a stable public release.

## 1.0.0a14 preparation (2026-11-01)

Alpha14 succeeds the unpublished alpha13 candidate. Its migration and export
runtime is unchanged apart from the public version string. Alpha13 passed all
4,272 tests (one skipped) on Linux, macOS and Windows, plus all quality checks,
but its installed-wheel migration gate correctly rejected stale regression
baselines. No alpha13 package was uploaded to PyPI or Anaconda; its original tag
is preserved and its GitHub release is retained as a draft.

The historical migration baseline has been reviewed against the previous
successful release and exact native catalogs. All 237 changed cases reproduce
both release artifacts: 226 successful cases differ only in names and UUIDs;
11 older-target cases now refuse unavailable source UUIDs. Of the successes,
223 preserve the original final UUID and three retain an existing documented
Naphthalene compartment fallback. Amounts, uncertainties, units, compartments
and other dataset fields are unchanged. The public review is
`docs/migration-audit-alpha14-review.md`.

The separate native UVEK 2026 report is complete: 892,550 probes across
90 routes. Coverage, refusal, warning and loss counts are unchanged. All 223
changed case records have exact old/new artifact reconstruction: 48 are the
three reviewed commodity-target corrections across 16 incoming profiles; 173
successful biosphere cases differ only in name and UUID; two retain the same
refusal with updated identity diagnostics. Amounts, uncertainty, units,
compartments, formulas, production and unrelated batch companions are unchanged.
No disaggregation rule matched these changed native probes. The public review
is `docs/uvek-2026-alpha14-review.md`.

These complete reports were produced with alpha13's installed wheel; alpha14
changes only the runtime version string and the reviewed baseline/documentation
files. Its version checks and all five release quality gates pass locally. The
final wheel must match all 173 unchanged runtime files and the single reviewed
version-line change. The release workflow reruns all cross-platform tests and
both installed-wheel audits under alpha14 before publication. No audit policy
or minimum coverage threshold is weakened.

## 1.0.0a13 candidate validation (2026-11-01; not published)

This alpha collects the export corrections validated with the CLIC local
rehearsal, including native reference identities, quantity and waste directions,
uncertainty and formula preservation, and optional SimaPro substance checking.
It contains reference metadata and conversion code, not the curated CLIC
inventories or local research files. Substance-list validation requires an
explicit target software version and separately supplied catalogue.

Local candidate validation on Python 3.12 completed before tagging:

- Full suite: 4,272 passed, one skipped; 501 upstream/optional-dependency warnings.
- Black, isort, Ruff, Bandit and strict Sphinx HTML: pass.
- Wheel and source distribution build and strict Twine checks: pass.
- All 174 packaged runtime files match the reviewed source byte-for-byte.
- Installed-wheel import and native reference-catalog smoke checks: pass outside
  the checkout, with a private Brightway directory.
- The source archive includes the reverse-biosphere test fixture. Private
  inventories, notebooks, credentials and local curation scripts are excluded.

The release workflow must additionally pass its cross-platform tests and both
installed-wheel migration audit baselines before publishing. CLIC integration
and final rehearsal verification are recorded by CLIC, separately from these
package checks. Earlier sections below are historical validation records.

Native LCA desktop execution and universal background-provider coverage are not
claimed. Unsupported targets and ambiguous scientific identities remain explicit
failures. CLIC's inventory-specific modelling proxies remain application policy.

## 1.0.0a5 preparation (2026-10-08)

Prepared from `main` at `8feafa6`, including the European primary-aluminium
reverse-migration fix. `pyproject.toml`, the public package version, the version
assertion, and the dated changelog target `1.0.0a5`. Sphinx reads the package
version; Conda receives the same version through the release workflow's `VERSION`
environment variable. No separate Conda version bump is needed.

The fix adds an explicitly lossy reverse proxy, with unchanged quantities and
uncertainty and exact-target validation. It preserves both forward mappings,
retains strict handling of unrelated ambiguities, and refreshes the migration
resource manifest and conversion fingerprint. It requires no database migration
or rewrite of published inventories.

The 251-inventory CLIC reproduction completes migration and Brightway round trips
for ecoinvent 3.10.1, 3.11, and 3.12. The full SimaPro basket remains blocked by
existing category folder names longer than 60 characters. That separate format
limitation is retained in the changelog; this alpha must not be described as
fixing the complete SimaPro basket workflow.

### Local alpha validation

Validated a clean export of tracked files at `8feafa6` plus the five release
preparation files. Untracked local inventories and reports were excluded.

- Source checkout and freshly extracted source distribution: 1,311 tests pass
  in each, with 106 upstream/optional-dependency warnings.
- Separately installed wheel outside the checkout: 39 version, migration,
  manifest and facade tests pass; the openLCA package smoke test passes.
- Black, isort, Ruff, Bandit and strict Sphinx HTML: pass; Bandit reports no issues.
- Source/wheel builds and strict Twine metadata checks: pass.
- All 114 packaged runtime files in each artifact match the prepared source
  byte-for-byte. No local inventory directories, IDE files or checkpoints occur.
- The installed wheel includes the aluminium proxy and validates its integrity
  manifest. Its package and distribution versions are both `1.0.0a5`.
- Conda recipe rendering with `VERSION=1.0.0a5` preserves the matching package
  version and required `olca-schema` dependency. This is not a fresh Conda build.

The prepared artifacts are `dist/brightpath-1.0.0a5-py3-none-any.whl` and
`dist/brightpath-1.0.0a5.tar.gz`. Detailed logs, checksums and the artifact
inspection report are under `/private/tmp/brightpath-alpha5-prep/`.
Checks ran on macOS with Python 3.12 and existing runtime dependencies; a clean
dependency installation, Conda solve/build and Linux/Windows CI remain unverified
for this candidate. No CLIC dependency pin or deployment is changed.

Preparation does not publish packages or create a release tag. After committing
and reviewing this preparation, run the final cross-platform CI checks and use
`v1.0.0a5` for the alpha tag. The existing release workflow accepts alpha tags
and publishes to PyPI and Anaconda; pushing that tag is a publication action.

## Historical preparation

Initial review: 2026-09-24, on `main` after `6f94021`. Commit preparation and
validation refreshed on 2026-09-25 against `5c9a0d8` plus the release-preparation
changes. Those reviews used `1.0.0a1`. Preparation on 2026-10-06 targeted the
`1.0.0a2` prerelease. These older validation results are retained as history;
the current alpha target is documented above.

## Corrections made

- Updated Conda requirements and the Python build variant for Python 3.12,
  setuptools 77+, and the required olca-schema dependency.
- Updated Read the Docs from Python 3.11 to 3.12 and corrected the architecture
  documentation's Python support statement.
- Added strict documentation checks to the release workflow and passed manual
  version input through environment variables instead of inserting it into shell code.
- Fixed import ordering, an explicit zip strictness check, and RST heading lengths.
- Included the changelog, maintainer scripts, and the two tracked review fixtures
  needed by the source archive's tests. Local inventories remain excluded.
- Updated the documentation landing page to list openLCA JSON-LD support.
- Replaced credential-like test literals with dummy values.
- Consolidated the changelog under the upcoming 1.0.0 release.

## Initial validation (2026-09-24)

- Checkout tests: 953 passed.
- Final extracted source-distribution tests: 953 passed, 53 warnings.
- Black, isort, Ruff, and Bandit: passed; Bandit reported no issues.
- Sphinx HTML build with warnings treated as errors: passed.
- Source archive and wheel builds, and Twine metadata checks: passed.
- Wheel import and capability discovery outside the checkout: passed.
- Packaged data checked byte-for-byte against the checkout: passed.
- Distribution inspection found no local inventories, IDE folders, or notebook
  checkpoints. The wheel contains runtime resources; source archives also contain
  the explicitly included test fixtures.

Artifacts and logs are under `/private/tmp/brightpath-release-*` and are temporary.
Checks used Python 3.12 on macOS with the existing dependency environment; a clean
Linux/Windows dependency installation and the Conda build were not run locally.
The environment emitted upstream deprecation, requests dependency, and optional
bw2io importer warnings; these did not fail the checks.

## Commit-preparation validation (2026-09-25)

Validated an isolated copy of the tracked working tree at `5c9a0d8` with the
selected release changes. Untracked inventories and generated UVEK export reports
were excluded from this copy and from the commits.

- Full checkout suite: 1,086 passed, 75 warnings.
- The first source-archive run found seven missing-fixture errors because
  `tests/conftest.py` was absent. Added shared pytest fixtures to `MANIFEST.in`;
  the rebuilt, freshly extracted archive passes all 1,086 tests (75 warnings).
- Black, isort, Ruff, Bandit and strict Sphinx HTML: passed.
- Source/wheel builds without build isolation and Twine metadata checks: passed.
- Required source members, including maintainer scripts, shared pytest fixtures,
  the changelog and two review JSON fixtures: verified in the rebuilt archive.
- All 62 wheel resource files match the checkout byte-for-byte. No local inventory
  directories, generated UVEK export reports, IDE files or notebook checkpoints
  are included in the checked distributions.
- Manual/tag release-version selection, Conda recipe rendering and Python 3.12
  requirement alignment: passed.

Logs, archives and check summaries are in
`/private/tmp/brightpath-targeted-commits-20260925/`. Tests used the existing
Python 3.12 macOS environment. A fresh dependency installation, Conda solve/build,
Linux/Windows CI, publishing configuration and channel availability were not
revalidated. The warning types match the upstream/optional dependency warnings
noted in the initial review.

## Outstanding before a stable release

1. Publish the required `olca-schema` Conda package alongside BrightPath. The
   release workflow now builds `conda/olca-schema/` from the checksum-pinned
   PyPI 2.6.2 source, then builds BrightPath with the local channel and uploads
   the dependency first. Both pip and Conda keep `olca-schema` mandatory. The
   BrightPath recipe tests an openLCA JSON-LD round trip with the installed
   packages. On 2026-10-06, both Conda packages built and passed their package
   tests locally on macOS with Python 3.12; the 50 openLCA adapter tests also
   passed. The resulting BrightPath package retains the explicit
   `olca-schema >=2.6.2,<3` runtime dependency. Nothing was uploaded; the Linux
   package checks still need to be repeated against the final candidate.
2. Check whether the removed credential-like test literals were real. If so,
   rotate them; replacing working-tree literals does not remove Git history.
3. Version metadata and the version test now agree on `1.0.0`. The README,
   installation guide and changelog identify it as unpublished. Date the
   changelog at publication and update the installation notices.
4. Run CI on the final commit, including Linux, macOS, and Windows tests, then
   confirm PyPI trusted publishing and Anaconda credentials/environments are
   configured before creating the release tag. The GitHub `pypi` and
   `anaconda` environments and the repository's `ANACONDA_CLOUD` secret
   entry exist. This does not verify the PyPI-side trust binding or the
   Anaconda token's permissions.
