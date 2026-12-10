# Modified UVEK 2025 long-oil alkyd resin inventory

Original source: “Life Cycle Inventory database of the Swiss Federal
Administration, BAFU:2025”. This notice accompanies the modified recipe
`uvek-long-oil-alkyd-resin-without-dilution-solvent`. Keep it with the
modified data and share the data under terms substantially equivalent to
the [UVEK 2025 Terms of Use](https://nexus.openlca.org/ws/files/39051).
The Swiss Federal Office for the Environment has not endorsed the
modification. The notice does not change BrightPath's code license.

The original European process, `Alkyd resin, long oil, 70% in white
spirit, at plant`, is already normalised to one kilogram of dry resin.
It adds 0.429 kg of white spirit to model the solution, as documented
in section 8.3 and Table 8.2 of the
[original chemicals report](https://www.academia.edu/36619766/Swiss_Centre_for_Life_Cycle_Inventories_Life_Cycle_Inventories_of_Chemicals).
The helper removes that one native solvent purchase. It leaves the
native reaction inputs, process xylene, utilities, emissions and
aggregate inbound freight unchanged. The inbound freight is not
specified by ingredient and may partly include the removed solvent.
This is a factory-gate dry resin proxy, not a wet resin supplier or an
inventory of finished resin delivery.

The approval applies only to the 0.362 kg dry resin purchase in the
[original SHIFT6m printing-ink inventory](https://data.mendeley.com/datasets/w3gyzc4x5s/1).
The purchase amount does not change. No ecoinvent inventory amounts
were used in the helper.
