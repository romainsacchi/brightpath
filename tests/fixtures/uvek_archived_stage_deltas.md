# Archived UVEK authoring stages

The compressed JSON contains test-only differences from the packaged historical
UVEK resource. Each entry records its original BrightPath commit and review
ledger. It restores only changed rules named in that ledger, changed recipes
in their reviewed closure, and changed review strings referenced by those
rules or recipes. These are existing BrightPath decisions, not background
inventory data or runtime mappings.

To reproduce a stage, read `brightpath/data/migrations/uvek/ecoinvent-to-uvek-2025.json`
and the recorded ledger at the listed commit. Collect rule IDs named in the
ledger, then traverse recipe references in the ledger and these rules.
Compare them with `brightpath/data/migrations/uvek/archive/ecoinvent-to-uvek-2025.json.gz`.
Store only differing entries by ID. Store referenced review entries only when
they also differ. Serialize by sorted keys and gzip with a zero modification
time. The live-route tests separately check the current hub policy and current
plant-gate substitutions.
