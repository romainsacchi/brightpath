# Priority ecoinvent to UVEK 2025 mappings

These are the 17 requested supplier identities at the ecoinvent 3.12 cut-off
hub. The status describes the relevant CLIC uses. A scoped approval applies
only to its listed foregrounds and exchange conditions.

Thirteen identities have reviewed mappings for their observed CLIC uses.
The aluminium oxide case is resolved in CLIC by correcting the foreground
supplier to cast alloy. Three identities remain open across 29 active
exchanges.

| Exchange and location | Decision or evidence still needed |
| --- | --- |
| Market for titanium, GLO | Open across 27 active exchanges in 24 inventories. Native UVEK has 95% rutile feedstock and no elemental titanium supplier. Public operating data cover parts of the conversion to sponge and ingot. The model still needs a consistent mineral-to-metal balance that separates plant fuels and direct releases from upstream energy and includes residue treatment. |
| Treatment of new aluminium scrap at refiner, aluminium oxide coproduct, RER | All four CLIC uses pass after restoring the cast-alloy output identified by the original workbook. The audit retains the original kilograms and maps the metal to native European secondary aluminium. A true purchase of the coproduct still needs a model for the recovered oxide grade and its share of the refinery burdens. |
| Market for SOx retained in hard coal flue gas desulfurisation, RER | Existing scoped approval for CLIC 43–45. The helper combines native retention and gypsum disposal. |
| Treatment of inert waste in sanitary landfill, RER | Verified for the biomass IGCC and wood gasification uses. The native Swiss treatment carries forward the source model's generic cement-based inert disposal. Its plant and leachate assumptions differ and provide no measured residue or carbon fate. |
| Market for ceramic tile, GLO | Verified for the solar receiver in CLIC 1839, where the study specifies basic refractory. Other approved tile uses retain their own targets. |
| Market for coated flat glass, RER | Verified for CLIC 1839, 2098, 2101 and 2251. The two thermochemical records retain their recorded material model with the same European Interpane coating lineage. This includes CLIC 2098's proxy for heliostat glass. The mapping gives no assurance of a particular reflector specification or optical performance. |
| Market for fresh solar nitrate salts, GLO | Open. The study identifies a 60:40 sodium nitrate and potassium nitrate blend. The companion plant analysis models both salts from mining and treats synthetic supply as a sensitivity case. The exact UVEK catalog has potassium nitrate on nutrient reference bases and no sodium nitrate supply. The Chilean public filings have operating data for individual production stages, but the joint mine and finishing inputs still need reconciliation to the delivered blend. |
| Market for used solar nitrate salts, GLO | Open. The 3.12 market has a positive product reference. It pools recovered outputs from four storage construction inventories and feeds the fresh salt market through a reuse link. The negative CLIC retirement exchange supplies used salt to that market. Solar Two documents recovery for fertilizer. A thermal-storage reuse model still needs a documented usable yield and the burdens allocated to the recovered salt. |
| Market for inert waste, RER | Verified for CLIC 1840 after reconciling the recorded waste to the installed refractory and insulation. |
| Market for waste reinforcement steel, CH | Verified for CLIC 1840. The recorded waste matches the seven construction reinforcement purchases. The native Swiss scenario applies crushing and mixed rubble treatment for separation before recycling, without deconstruction or a recovered steel credit. |
| Market for unreinforced waste concrete, CH | Verified for CLIC 1840. The existing Swiss helper uses native crushing, mixed rubble treatment and landfill after deconstruction. FOEN's routing distinguishes direct landfill from sorting rejects. |
| Market for waste glass, CH | Verified for CLIC 1840. The installed coated flat glass matches the retired mass. A helper uses the native Swiss flat glass treatment scenario after demolition, including sorting, landfill and incineration. It uses different route shares and ash handling from the source market. |
| Market for waste mineral oil, CH | Verified for CLIC 1840, the Swiss PWR-derived record 2251, the reviewed CHP use and the recorded Swiss share in CLIC 1415. The Swiss share in 1415 already goes to hazardous waste incineration. The original publication gives only the combined amount, so the archived split remains a foreground assumption. |
| Market for waste steel, CH | Verified for CLIC 1840. The installed non-reinforcing steel and cast iron match the recorded waste mass. Native Swiss dry-steel landfill represents the predominant disposal route. It starts at waste receipt and uses its own leaching model. |
| Market for waste copper, CH | Verified for the published disposal scenario in CLIC 1840. The installed copper matches the recorded waste mass. Native Swiss copper incineration uses its own ash management. The original treatment hands recovered copper to cut-off stock. The foreground requests only treatment. |
| Market for mixed plastic waste, DE | Verified for the polysulfone coating loss in CLIC 3711 using the existing generic Swiss mixed-plastic incineration proxy. The published coating balance separates polysulfone from zirconia, retained mesh and spent solvent. Existing pipe and equipment scopes retain their own treatments. |
| Sodium production by molten salt electrolysis, RER | Verified for CLIC 329 and 1952 using a five-input helper for technical-grade sodium. Published Downs-cell data set the rates for salt, electricity, bath makeup, electrodes and conditioned solids. The Nafion record retains its documented sodium proxy for potassium amide. |

Some existing recipes are specific to the older 3.9 pilot. The nitrate,
concrete and fly ash extraction recipes retain ecoinvent inventory coefficients
or treatment shares. They do not provide an independent data basis for new
helpers on the 3.12 cut-off to UVEK 2025 route.

Sources include [CLIC archive 24278693](https://zenodo.org/records/24278693),
[the source CARMA workbook](https://github.com/polca/premise/blob/8a4085813b2a821db3eb741561aa612ad819ff76/premise/data/additional_inventories/lci-Carma-CCS.xlsx),
[Nippon Soda's Downs-cell operating data](https://doi.org/10.2473/shigentosozai1953.97.1122_879),
[Gasa et al., solar plant construction and retirement](https://doi.org/10.1016/j.est.2022.105219),
[Gasa et al., mined and synthetic salt scenario comparison](https://doi.org/10.3390/su13073672),
[SQM's Nueva Victoria production and energy data](https://www.sec.gov/Archives/edgar/data/909037/000090903724000022/exhibit962_technicalreport.htm),
[Coya Sur finishing plant assessment](https://firma.sea.gob.cl/publicaciones/2025/09/17/1758125528_2166383224#page=28),
[SQM's description of mined solar salts](https://sqm.com/en/producto/sales-termo-solares/),
[SQM caliche study and limits on public inventory data](https://doi.org/10.1007/s11367-023-02200-x),
[FOEN's Swiss construction-waste inventory, Figure 41](https://www.bafu.admin.ch/dam/en/sd-web/AZteNSLIvKfD/harmonisierte-oekobilanzen-der-entsorgung-von-baustoffen.pdf),
the packaged UVEK 2025 catalog, and read-only checks of the local 3.9 and 3.12
cut-off supplier routes. See the [conversion workflow](workflows/ecoinvent-to-uvek.rst)
for the reviewed mapping methods and boundaries.

## Verification

Replaying the 75 priority records and their dependency chains screened 250
published inventories. Of these, 202 pass individually and 152 pass with
all their dependencies. Compared with the same records in the archive
audit before this priority batch, the two biomass IGCC inventories (1
and 2) and the Nafion inventory (1952) newly pass with all dependencies.
The solar plant construction (1839) still needs fresh salt. Its retirement
(1840) still needs used salt and has a separate aluminium waste issue.

The audit reads the extracted archive directory containing its manifest
and inventory ZIP. To replay the same records and their dependencies,
run the following command from the BrightPath checkout.

```sh
python - /path/to/extracted-clic-archive <<'PY'
import subprocess
import sys

records = """
1 2 40 41 42 43 44 45 46 50 72 74 76 77 329 1129 1415 1837 1838 1839 1840
1952 2037 2040 2057 2058 2063 2065 2071 2079 2098 2101 2156 2157 2158 2202
2203 2244 2245 2251 2983 2984 3646 3688 3710 3711 3974 3976 3978 3980 3982
3984 3986 3988 4005 4063 4064 4242 4264 4265 4268 4273 4274 4275 4287 4288
4291 4292 4293 4296 4297 4309 4310 4319 4320
"""
subprocess.run(
    [sys.executable, "-m", "scripts.audit_clic_uvek_2025", sys.argv[1], "--dry-runs",
     "--output", "priority-uvek-2025-audit.json",
     *(arg for record in records.split() for arg in ("--dataset-id", record))],
    check=True,
)
PY
```

Additional evidence for unresolved cases includes the [Argonne titanium
inventory, Table 19](https://publications.anl.gov/anlpubs/2022/12/178670.pdf#page=47),
the [Argonne 2025 update on natural-rutile feedstock](https://greet.es.anl.gov/publication-ti_update_2025),
the [Solar Two recovered salt report](https://efiling.energy.ca.gov/GetDocument.aspx?DocumentContentId=4554&tn=202771#page=63),
and the [EU reference on aluminium salt slag and recovered oxides](https://publications.jrc.ec.europa.eu/repository/bitstream/JRC107041/kjna28648enn.pdf#page=544).
