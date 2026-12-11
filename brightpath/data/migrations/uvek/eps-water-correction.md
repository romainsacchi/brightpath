# Modified UVEK 2025 foam supply for two CLIC purchases

Original source: “Life Cycle Inventory database of the Swiss Federal
Administration, BAFU:2025”. The three linked recipes ending in
`water-air-units` are modified data, not official UVEK datasets. The Swiss
Federal Office for the Environment has not endorsed these modifications.
Keep this notice with the modified inventories and make them available under
terms substantially equivalent to the [UVEK 2025 Terms of Use](https://nexus.openlca.org/ws/files/39051).
This notice does not change the license of BrightPath's code.

The resin recipe starts from `Polystyrene, expandable, at plant` (RER).
The [original Plastics Europe inventory](https://plasticseurope.lca-data.com/datasetdetail/process.xhtml?uuid=b60b30bf-991d-41b8-a295-5d0b2e5f2bb5&version=09.00.000)
reports both evapotranspiration and water vapour in kilograms per kilogram of
resin. UVEK rounds those values to 4.2613 and 12.471 but records both as cubic
metres. The profile's river, sea and groundwater inputs and turbined-water
release already match UVEK after mass-to-volume conversion and are unchanged.

The modified resin records 0.0042613 and 0.012471 cubic metres of liquid-water
equivalent per kilogram instead, using 1,000 kilograms per cubic metre. Each
affected lognormal location parameter is shifted by the natural log of 0.001.
The lognormal scales, other exchanges and positive kilogram reference stay
unchanged.

The linked board and delivery recipes use the corresponding UVEK processes
`Polystyrene foam slab, at plant` (RER) and `Polystyrene foam slab, market mix,
at regional storage` (CH). Only the links to the modified child recipes and
the output identities change. The original foaming, inputs, packaging,
transport and uncertainty remain. No source-background inventory amounts were
used to build the modified recipes.

The 94,000 kg insulation purchase in the CLIC sorbent capture plant (record
1785) uses the delivered board recipe. The 0.084825 g finished foam purchase in
perovskite wafer cleaning (record 338) uses the European plant-gate board
recipe directly. Both are regional proxies on the original mass basis. Their
scope is limited to the two reviewed exchanges. The 2026 release independently
corrects both emissions and records an additional lake-water input. The
modified 2025 inventory retains the 2025 withdrawal inventory.

[CLIC sorbent capture plant](https://clic.psi.ch/datasets/direct-air-capture-system-sorbent-based-100ktco2/) ·
[CLIC perovskite wafer cleaning](https://clic.psi.ch/datasets/perovskite-wafer-cleaning/versions/1.0.0/)
