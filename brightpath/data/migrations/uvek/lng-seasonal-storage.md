# Modified UVEK 2025 LNG import inventories

Original source: “Life Cycle Inventory database of the Swiss Federal
Administration, BAFU:2025”.

This notice covers the four recipes named `uvek-lng-storage-ae-row`,
`uvek-lng-storage-au-row`, `uvek-lng-storage-pe-row` and
`uvek-lng-storage-dz-row` in `ecoinvent-to-uvek-2025.json` and inventories
generated from them. It does not change the license of the BrightPath source
code. The modified inventories are shared under terms substantially equivalent
to the [UVEK 2025 Terms of Use](https://nexus.openlca.org/ws/files/39051),
including attribution, documentation and equivalent terms on further sharing.
Keep this notice with the modified inventories. The Swiss Federal Office for
the Environment has not endorsed these modifications.

## Changes and rationale

- Start with the UVEK 2025 `Natural gas, production XX, at long-distance
  pipeline` import inventories for the United Arab Emirates (AE), Australia
  (AU), Peru (PE) and Algeria (DZ), each for RoW. Each original inventory
  supplies one net megajoule of imported gas including seasonal storage.
- Remove the gas-at-production branch and any pipeline transport exchanges.
  Set the sole gas supply to the existing same-origin UVEK evaporation
  plant. It already covers liquefaction, shipping and regasification. Use
  the gas amount and uncertainty of the UVEK US-to-RoE 100% LNG import
  for this exchange. This preserves the loss allowance without using the
  mixed routes' pipeline shares.
- Keep the origin-specific gas turbine operation and the seven elementary
  storage releases from each original UVEK inventory, including their
  uncertainty and air compartment. Add no storage infrastructure or
  downstream distribution. Give each modified process a distinct name.
  Scale the UVEK exchanges from one net megajoule to the 36 net megajoules
  represented by one source-equivalent standard cubic metre.

The recipes distinguish all-LNG import from the UVEK mixed routes at the
same destination. The corresponding ecoinvent 3.12 cut-off sources were
checked for function, origin, boundary and net fuel-energy basis, not used
as recipe inputs or a source of recipe quantities. BrightPath retains
the caller's standard cubic metres on the source's declared energy basis.
