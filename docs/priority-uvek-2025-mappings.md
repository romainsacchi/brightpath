# Priority ecoinvent to UVEK 2025 mappings

These are the 17 requested supplier identities at the ecoinvent 3.12 cut-off
hub. The status describes the relevant CLIC uses. A scoped approval applies
only to its listed foregrounds and exchange conditions.

| Exchange and location | Decision or evidence still needed |
| --- | --- |
| Market for titanium, GLO | Open. UVEK 2025 has titanium compounds, but no elemental titanium supplier. A helper needs an independently documented metal production route through the grade and form required by each use. |
| Treatment of new aluminium scrap at refiner, aluminium oxide coproduct, RER | Open. The primary alumina candidate does not preserve the recycling coproduct and cut-off boundary. Verify the oxide grade and a secondary supply or recovery route. |
| Market for SOx retained in hard coal flue gas desulfurisation, RER | Existing scoped approval for CLIC 43–45. The helper combines native retention and gypsum disposal. |
| Treatment of inert waste in sanitary landfill, RER | Existing scoped approvals. The biomass IGCC and wood gasification uses still need a model for their mixed ash, char or spent sorbent. |
| Market for ceramic tile, GLO | Verified for the solar receiver in CLIC 1839, where the study specifies basic refractory. Other approved tile uses retain their own targets. |
| Market for coated flat glass, RER | Verified for the published material proxy in CLIC 1839 and the inherited Swiss PWR purchase in CLIC 2251. The thermochemical tower in CLIC 2098 specifies heliostat mirrors. Its reflector and coating basis remain open. The role of coated glass in 2101 still needs confirmation. |
| Market for fresh solar nitrate salts, GLO | Open. The study identifies a 60:40 sodium nitrate and potassium nitrate blend. The exact UVEK catalog has potassium nitrate on nutrient reference bases and no sodium nitrate supply. Build any blend only after obtaining compatible salt supply models. |
| Market for used solar nitrate salts, GLO | Open. The 3.12 market has a positive product reference. It pools recovered outputs from four storage construction inventories and feeds the fresh salt market through a reuse link. The negative CLIC retirement exchange supplies used salt to that market. Preserve this product direction and verify a recovery model and its allocation. |
| Market for inert waste, RER | Verified for CLIC 1840 after reconciling the recorded waste to the installed refractory and insulation. |
| Market for waste reinforcement steel, CH | Verified for CLIC 1840. The recorded waste matches the seven construction reinforcement purchases. The native Swiss scenario applies crushing and mixed rubble treatment for separation before recycling, without deconstruction or a recovered steel credit. |
| Market for unreinforced waste concrete, CH | Verified for CLIC 1840. The existing Swiss helper uses native crushing, mixed rubble treatment and landfill after deconstruction. FOEN's routing distinguishes direct landfill from sorting rejects. |
| Market for waste glass, CH | Verified for CLIC 1840. The installed coated flat glass matches the retired mass. A helper uses the native Swiss flat glass treatment scenario after demolition, including sorting, landfill and incineration. It uses different route shares and ash handling from the source market. |
| Market for waste mineral oil, CH | Verified for CLIC 1840, the Swiss PWR-derived record 2251, and the reviewed CHP use. CLIC 1415 apportions an inherited waste estimate between Swiss and other European markets, and its source table aggregates the records. Confirm that split. |
| Market for waste steel, CH | Verified for CLIC 1840. The installed non-reinforcing steel and cast iron match the recorded waste mass. Native Swiss dry-steel landfill represents the predominant disposal route. It starts at waste receipt and uses its own leaching model. |
| Market for waste copper, CH | Verified for the published disposal scenario in CLIC 1840. The installed copper matches the recorded waste mass. Native Swiss copper incineration uses its own ash management. The original treatment hands recovered copper to cut-off stock. The foreground requests only treatment. |
| Market for mixed plastic waste, DE | Existing scoped approval for reviewed polyethylene pipe retirement. CLIC 3711 uses a zirconia, polysulfone and polyphenylene sulfide diaphragm recipe and records spent solvent and inert waste separately. Establish the composition and treatment of the remaining polymer waste before selecting an incineration model. |
| Sodium production by molten salt electrolysis, RER | Open. The requested output is elemental sodium. A helper needs a public metal production inventory with utilities and residue treatment on a saleable kilogram basis. |

Some existing recipes are specific to the older 3.9 pilot. The nitrate,
concrete and fly ash extraction recipes retain ecoinvent inventory coefficients
or treatment shares. They do not provide an independent data basis for new
helpers on the 3.12 cut-off to UVEK 2025 route.

Sources include [CLIC archive 24278693](https://zenodo.org/records/24278693),
[Gasa et al., solar plant construction and retirement](https://doi.org/10.1016/j.est.2022.105219),
[SQM's description of mined solar salts](https://sqm.com/en/producto/sales-termo-solares/),
[SQM caliche study and limits on public inventory data](https://doi.org/10.1007/s11367-023-02200-x),
[FOEN's Swiss construction-waste inventory, Figure 41](https://www.bafu.admin.ch/dam/en/sd-web/AZteNSLIvKfD/harmonisierte-oekobilanzen-der-entsorgung-von-baustoffen.pdf),
the packaged UVEK 2025 catalog, and read-only checks of the local 3.9 and 3.12
cut-off supplier routes. See the [conversion workflow](workflows/ecoinvent-to-uvek.rst)
for the reviewed mapping methods and boundaries.
