# Plan to improve ecoinvent to UVEK conversion reliability

**Make the engine refuse unreviewed substitutions in study exports first.** The current route can accept the wrong product or function when the target exists in the catalog. A narrower reviewed route with clear blockers is more useful for assessment than a larger set of executable guesses. Start with the links a real foreground uses, then expand from repeatable evidence. [Conversion status audit](ecoinvent-to-uvek-status-2026-11-19.md)

## 1. Require exact approvals for reviewed exports

Use the existing `approved_compatibility_rules` mechanism for the reviewed export workflow. Add CLI support for passing a file of approved rule fingerprints and reuse the transactional executor. An approval should cover the exact source release, actual target edge, rule, factor, and any helper dependencies. Use candidate preview to show the proposed operation, exact source and target, evidence, warnings and unmatched inputs before writing. Document reviewed mode for study exports and the existing heuristic option for screening. [Existing policy](../brightpath/core/policies.py#L133) · [Rule fingerprint](../brightpath/background/rule_approvals.py#L23)

Treat the seven reproduced mismatches as the first regression cases. Add a small set of independently reviewed positive cases covering a direct link, a signed treatment conversion and a focused helper. Require explicit acceptance of the particular omitted contributions in a reviewed export, including top-level omissions that currently warn automatically. Keep unresolved target links fatal in this workflow, including elementary flows inside helpers on the native 2026 route.

**Done when** the seven mismatches appear as blockers in reviewed mode, a known approved foreground exports through the normal entry point, and missing or stale evidence, unaccepted omissions and unresolved links roll back. Candidate previews expose the exact exchange or helper path that needs attention.

## 2. Generate the review queue from what the engine selects

Join the packaged exact source catalogs to the active rules using the same selector as the executor. Use the resource hash to pin the resulting report and queue. Account for missing release decisions, explicitly unresolved decisions, unreviewed direct candidates, reviewed direct links, helpers and omissions. Keep source/target biosphere status and the UVEK 2026 bridge visible alongside technosphere status. Link each issue to the affected source/profile pair and reason so it can be reviewed directly. [Exact-profile selector](../brightpath/background/reference_signs.py#L6) · [Current queue generator](../scripts/group_uvek_review_queue.py#L79)

**Done when** the static audit reproduces the starting counts of 7,123 blocked pairs and 1,459 affected identities at `898ff20`, including patch-release cases that the current queue misses. Add a wheel check for report drift. Use the resulting backlog to plan the next review batch and the existing runtime audit to check changed outputs.

## 3. Review the mappings that determine real results

Choose one representative foreground and a second input that exercises an exact patch release. Use ecoinvent 3.12 and 3.10.1 as starting profiles if they match the actual workflows. Qualify UVEK 2025 with the canonical ecoinvent 3.10 biosphere first. On each foreground, rank the actual blockers and risky proxies by frequency, sensitivity to the study outcome, and evidence availability. Use source-side contribution results where available and include known sign, allocation and treatment risks even for small amounts. Apply the helper criteria below during this pilot.

Review repeatable families first, such as a specified electricity voltage and market boundary, a defined freight service and tonne-kilometre basis, or a bulk material in a known grade and delivery state. Require evidence for the supplied product or function, system boundary, physical unit, signed reference quantity, and geography. Record every remaining proxy limitation. Use automatic checks to flag clear role, chemical, unit or boundary conflicts for review. A similarity score can order the queue. Approval still comes from the inventory evidence. Extend a decision to another release only after the relevant source evidence and target scope have been checked for that release.

**Done when** the pilot has zero unreviewed supplier substitutions and zero unresolved foreground or helper links, every accepted omission is visible, and the study team can explain the largest changes in signed LCI and the LCIA categories that matter for the intended use. Measure progress by how many representative foregrounds pass and which high-contribution exchanges still need review.

## 4. Use helpers to preserve one specific feature of the source inventory

Start with a reviewed native UVEK supplier when it provides the required function. Add a helper when one small, explicit inventory is needed to preserve a feature that the native supplier lacks. Good examples are a market with a few documented shares and delivery freight, a treatment service with a small direct-emission model and complete native operating inputs, and a proven production-only cut-off stock.

For new helpers, start with **one root recipe whose inputs are native suppliers or verified elementary flows**. Allow a small, independently reviewed dependency where it preserves a distinct stage or avoids duplicating a model. Use **three recipes across the full graph, with one child level**, as an initial authoring review trigger. Count reused helpers in the graph and show how many direct exchanges it contains. Review larger cases individually for a concrete study need. If preserving the required function would involve reconstructing a broad upstream supply chain, leave the case unresolved in the general route. Keep the existing nitrate case under its current exact approval and outside the design pattern for new mappings. [Recipe schema](migration-resource-schema.rst#foreground-recipes) · [Nitrate case](ecoinvent-to-uvek-status-2026-11-19.md#what-the-helper-datasets-do)

**Done when** every new helper has a clear per-unit function, a verified signed factor, a closed and reviewable dependency graph, exact biosphere validation, and an export test that includes the full graph. Check quantities and sign direction for positive and negative caller exchanges. Document each omission and preserve the original share and freight coefficients where those define the service.

## 5. Qualify native UVEK 2026 separately on the same foregrounds

Run the reviewed pilot first with the 2026 technosphere and canonical biosphere, then with both native 2026 axes. Inspect failing flows inside the foreground and generated helpers. Start with flows that recur in those actual inventories. Require evidence of physical identity, receiving compartment and unit for each correspondence and document any approved approximation. Rebaseline the installed-wheel audit after reviewing the resulting changes in exact-profile reachability and outputs. [Native 2026 workflow](workflows/uvek-2026.rst) · [Installed-wheel audit](migration-audit.rst)

**Done when** both target configurations have reported results, the native workflow keeps unresolved links fatal in reviewed mode, and every passing pilot has an export and reimport check with all helpers and external links intact.
