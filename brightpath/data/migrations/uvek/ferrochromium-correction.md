# Modified UVEK 2025 ferrochromium inventory

Original source: “Life Cycle Inventory database of the Swiss Federal
Administration, BAFU:2025”.

This notice applies only to the modified inventory
`uvek-ferrochromium-68-chromium-speciation-correction` in
`ecoinvent-to-uvek-2025.json` and inventories generated from that recipe.
It does not apply to the BrightPath source code or change its license.
The modified inventory is made available under terms substantially
equivalent to the [original UVEK 2025 Terms of Use](https://nexus.openlca.org/ws/files/39051),
including attribution, documentation and equivalent terms on further
sharing. Keep this notice with the modified inventory. The Swiss Federal
Office for the Environment has not endorsed the modification.

## What changed

- Original process: **Ferrochromium, high-carbon, 68% Cr, at plant**, GLO,
  one kilogram of alloy.
- The larger of the two releases to non-urban air or from high stacks
  and the sole chromium release to surface water are linked to
  **Chromium III** instead of **Chromium VI**. The smaller air release
  remains **Chromium VI**.
- No masses, input suppliers, other emissions, units, or reference
  quantities were changed. The recipe expresses exchanges in the
  BrightPath schema and gives the derived process a distinct name.
- The later UVEK 2026 representation uses the same two corrected flow
  identities at the same amounts. The comparison did not use ecoinvent
  inventory coefficients. This correction applies to this one plant
  only and does not infer chromium speciation for any other plant.

The BrightPath mapping uses the modified plant-gate inventory only for
the two reviewed CLIC purchases. The plant uses its own historic global
ore, power and smelting model. Market delivery is outside its boundary.
