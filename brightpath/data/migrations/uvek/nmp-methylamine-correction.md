# Modified UVEK 2025 NMP solvent inventory

Original source: “Life Cycle Inventory database of the Swiss Federal
Administration, BAFU:2025”. This notice accompanies the modified recipe
`uvek-nmp-methylamine-supplier-correction`. Keep it with the modified data and
share the data under terms substantially equivalent to the [UVEK 2025 Terms of
Use](https://nexus.openlca.org/ws/files/39051). The Swiss Federal Office for
the Environment has not endorsed the modification. The notice does not
change BrightPath's code license.

The original process is `N-methyl-2-pyrrolidone, at plant` (RER). It links to
dimethylamine, but its reported air and water emissions identify methylamine.
Using methylamine's molar mass, the native amine and butyrolactone inputs are
equimolar. They would not be equimolar with dimethylamine. The [US EPA
manufacturing description](https://www.epa.gov/sites/default/files/2017-06/documents/nmp_scope_6-22-17_0.pdf#page=59)
independently identifies monomethylamine as the reactant for this route.

The modified recipe links the existing amine mass to the European UVEK
methylamine supplier. It does not change the amount or its uncertainty,
or any other exchange. It provides a positive kilogram of NMP at the plant
gate. It neither adds finished-product freight nor represents a specific
non-European chemical plant. No proprietary source inventory was copied.

Existing NMP buyers keep their approved scopes and signed amounts. The five
reviewed battery and electrolyte-precursor helpers that formerly used the
native NMP input now link to the corrected recipe at their existing doses.
