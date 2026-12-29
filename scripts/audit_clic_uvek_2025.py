"""Audit the latest published inventories in a CLIC archive against UVEK 2025."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import zipfile
from collections import Counter, defaultdict
from dataclasses import asdict, replace
from functools import cache
from itertools import combinations
from math import isfinite
from pathlib import Path

from brightpath import DATA_DIR, BackgroundContext, BiosphereProfile, FormatProfile, InventoryContext
from brightpath.background import PackageCatalogProvider, execute_background_migration
from brightpath.background.catalogs import CatalogNotFoundError
from brightpath.background.clic_preparation import (
    CLIC_FOREGROUND_REVIEWS,
    inactive_supplier_reviews,
    inactive_zero_demand,
    matches_reviewed_clic_producer,
    matches_reviewed_clic_supplier_amount,
    published_quantity_covers,
    published_quantity_review,
    reviewed_edit_satisfies_supplier_intent,
    reviewed_exchange_edits,
)
from brightpath.background.migration import UVEK_IMPORT_SOURCE, UVEK_IMPORT_TARGET, forward_uvek_contexts
from brightpath.background.uvek_quality import (
    APPROVED_CONFIDENCE,
    OUTSIDE_FOREGROUND_SCOPE,
    _identity,
    _reviewed_owner,
    load_uvek_quality_review,
    native_alternative_for_owner,
    recipe_alternative_for_owner,
    requires_exchange_review,
    reviewed_candidates,
    reviewed_native_alternatives,
    reviewed_recipe_alternatives,
    supplier_review,
)
from brightpath.background.validation import _biosphere_identity, validate_background_links
from brightpath.core.context import TechnosphereProfile
from brightpath.core.policies import MigrationPolicy, PolicyAction
from brightpath.migrations.resources import load_uvek_technosphere_resource
from brightpath.migrations.scaling import scale_exchange
from brightpath.models import InventoryDocument
from brightpath.normalization import normalize_inventory
from brightpath.units import normalize_unit
from scripts.clic_priority_cohort import collect_profile, summarize_cohort, trace_publication_history
from scripts.queue_clic_uvek_score_gaps import read_gaps
from scripts.review_clic_supplier_endpoints import (
    CLIC_24278693_REUSE_EXCLUSIONS,
    CLIC_24278693_SHA256,
    reviewed_clic_endpoints,
    reviewed_clic_helper_recipes,
    reviewed_electric_road_cable,
    reviewed_mined_sodium_nitrate,
    reviewed_priority_materials,
)

FIELDS = ("name", "reference product", "location", "unit")
FOREGROUND = {
    "name": "CLIC archive background-link census",
    "reference product": "audit",
    "location": "GLO",
    "unit": "unit",
}
TECH_TYPES = {"technosphere", "substitution"}
INACTIVE_EXCHANGE = "inactive_zero_demand"
FOREGROUND_MATCHES = {
    "foreground",
    "foreground_by_code",
    "foreground_by_identity",
    "foreground_by_premise_workbook",
    "foreground_by_reviewed_rename",
    "foreground_by_reviewed_reference",
    "foreground_by_citation",
    "foreground_by_workbook",
    "foreground_by_workbook_dependency",
}
BACKGROUND_DATABASE_PREFIXES = ("ecoinvent", "bafu", "uvek", "biosphere")
VEHICLE_ALIASES = DATA_DIR / "export" / "clic_24278693_vehicle_aliases.json"
PREMISE_LINKS = DATA_DIR / "export" / "clic_24278693_premise_hydrogen.json"
FOREGROUND_RENAMES = CLIC_FOREGROUND_REVIEWS
INFORMATION_LOSS = "migration.technosphere_information_loss"
# Keep exact fingerprints for reviewed recipes authored directly in the packaged resource.
# Barium: 41c223a, EPA barite route and Chinese industrial energy benchmarks.
# Battery salts: d2b2c2a, plant inputs derived from public process studies and patents.
# Rare earths: d918242, Spanish oxalic acid inventory and public sludge recovery factors.
# Casting and battery acid: a339b7f, the public Alucast assessment and MSA patent inventory.
# Scooter dismantling: 3cc1d98, the native manual treatment facility and published scooter inventory.
# Fluoropolymers: 41c223a, public manufacturing assessments and native supplies.
# Dry cargo container: published material inventory and native steel, fabrication, and coating services.
# Stationary batteries and tailings: d918242, 309abaf and 510e9ba, public designs and native inputs.
# Zinc coating: preserve the public transport uncertainty model for each reviewed sludge market.
# Landfarming: Doka Table A.9 and the native Swiss vacuum-tanker service.
REVIEWED_PACKAGED_HELPER_DIGESTS = {
    "clic-anthracene-oil-coal-tar-taranto": "c031aa47e781859fb26f947cc9365554360cc688b3d189040f0d06cb7cdf92f7",
    "clic-wulf-unalloyed-furnace-dust-landfill": "9ad94acaae18beea8e632fb76f1fd1933d308a22efc4490af7e83db50d543188",
    "clic-nanowire-high-purity-silicon-powder": "a85480ed439dbbf1e9677ae3e8df54089289a55574d8344dc269b5450842fea0",
    "clic-us-tungsten-sodium-hydrosulfide-at-plant": "9ae246bd15196933445ec5c7dcf37cca8b6332a464d807c11c0ad3a226a6cee7",
    "clic-yanacocha-sodium-hydrosulfide-delivered": "07951f76f258d110eaf78cd413b9f66dffb557efe6c0c6b926196d3bd426dcc1",
    "clic-spent-carbon-copper-recovery-acid-moisture": "d68dfd824c26bedb604a236a13e8ff7328eb3277e644d4046ec70108ce545b4b",
    "clic-samarco-antiscalant": "df9135c2046886e716dafbe2180fe87220f05c06ccab494d93de8bd43f69855b",
    "clic-samarco-flotation-meals": "83c9a8038a04262a400e619f0508f459ffe7979271d7eb063cf28e9173a69dc5",
    "clic-samarco-dry-flocculant-blend": "e9bbba1c1bde665f6aecfa6e70db161dbaaa63ef59165a38b9a9490a41eac9ae",
    "clic-spent-carbon-adsorbed-water-evaporation": "089886af49b12558a8f97780b25a2b513384f588ea8fdbaa361d9b2a8752b825",
    "clic-australian-copper-concentrate-conversion": "91b2c141a8f76824d2b0818f3ac216410d718f1dd1ff181b6ca59f1586fdd735",
    "clic-sulfuric-acid-delivery-siasteragi": "8a788c7c620bcb713627540d4488586e49cee5cd15ab765425dcd0d94f76820b",
    "clic-primary-aluminium-other-recycling-handoff": "e9125ba835d8d3a4842e37db17cd4757fd644c6fb7a2e11cc7c8484b2e42fcc6",
    "clic-colombia-delivered-potassium-amyl-xanthate-pellets": "723177b323c423d2916e7c54fa32e07553c255f62b700ea0c150a7356f010ec3",
    "clic-cantung-delivered-potassium-amyl-xanthate-pellets": "9264ca87faace8df5795df95687e591bb6bfc718048c37d6c46ea0f09b2492a1",
    "clic-kaldo-slag-recovery-receipt": "206de68c857502c19c359ccb18f677c6152416acefc2708b16c4df920b2f1335",
    "clic-yanacocha-acid-water-equipment": "4b3ae06afed1d619a7f735ded56b17ff1dff763ad4bf713088ff0f2b9944d6fc",
    "clic-yanacocha-conventional-water-plant": "571f1bc256eaabe7af879f6ba6a2c4cb259c120507720f870186e530d06bcb5e",
    "clic-yanacocha-reverse-osmosis-equipment": "5987ff475fcd1b41cf4bc12b94eea586d8ebc87ed84a0438f6854597c8ec1c5e",
    "clic-south-china-silver-flotation-residue": "0fbb98b192eaca821514d790c01ad02571c6bc410fc6cfcfbc2f3e79189f6afc",
    "clic-russian-steel-slag-to-recovery": "5cc70ba3faaea4da01c0c0f521df4e8978df72d56fbee41f7e28c3a5d2aff34b",
    "clic-taranto-sinter-flux": "32b58c96f09d49992583116717a8ab6c0b17858fb088c8f1c2b54b356f975b7c",
    "clic-taranto-recovered-iron-fines": "39df610982fe03b69db1db57e741a7db609ff62a7fd513959a2319be14d62c68",
    "clic-taranto-converter-flux": "78e453c2abda05fcbae5dbc4f77c25f837d734d8c66d43dfe25ff480253d8ad7",
    "clic-taranto-converter-slag-recovery": "e1f34540852d483081bd570d951e05a2eac37eac3cc4314d4435bd4018026e54",
    "clic-taranto-used-oil-collection-and-treatment": "2c383be2ebd0e9b12cc52a1dd7856e9f772468615fdbde60280cf8c457f86469",
    "clic-aitik-used-oil-rerefining": "6e8ea2faf1613738ca90ad89fa2559bedb2009ef05e9e0973868615f742f1e9e",
    "clic-cast-house-filter-dust-recovery-handoff": "dd4ac582c6fb52aa113f90455cf7cc8cbe62c8c9b82bf06015fabe97e7d08c1b",
    "clic-dimethylformamide-european-delivery": "5ff9ee640c73c534bf501a98a6c2bcbdca956703bde1ab07c3ee05baf430e9ca",
    "clic-casting-scale-external-recovery": "2c5db742c3b6eeb34cb2eabd8fc786085b95841eb5cbdd0d8c2138db4f139ad3",
    "clic-converter-sludge-receipt-and-routing": "e7e9452b74e3b215bcc8edf0b4c05790e90d859a30ff898db5e52c3e233fe3ed",
    "clic-converter-dust-receipt-and-routing": "534b830862aa1d3f23d9c4fe091f90f0fe29471adf0618db11ade44b40ca15a0",
    "clic-ladle-slag-receipt-and-routing": "b25480a2788204c153d758048b8861414989280cf3e61795a3fecbdad22bc442",
    "clic-converter-slag-receipt-and-routing": "6d4164bf8e3ac48c935eaf4e162c4b1d8ff027f6a8c9ca003f9818e9ca2139ea",
    "clic-kroll-mine-wastewater-clarification": "c28328c3393bf0e1ed37770519a005d30f65f9dd149de9cd6aab790cd2014fad",
    "clic-kroll-scrubber-liquor-salt-recovery": "276f9647c3cca1049dcbf317d2bab7be0afe6ee95fae97969163a0a25ff0dc5a",
    "clic-europe-carbon-pot-lining-energy-recovery": "f7a68f461cad9d3e43a30127456d82e838b02e636d9d0c7fed25b4e3bcd424cb",
    "clic-gulf-carbon-pot-lining-steel-feed": "e1f4b38093208407833431637622e4030f79d3727afa1155260f21623ca84bc3",
    "clic-north-america-refractory-pot-lining-leaching": "82aca012f35652ace3982037f65324eedff86c6fd0e6624d075d4ccfffc16def",
    "clic-europe-refractory-pot-lining-kiln-feed": "826b8e2400354855302654ad2ccba1ec7d15d76c89f10b101e014ee21b6536a4",
    "clic-south-america-refractory-pot-lining-kiln-feed": "7231fa49720149dbf712aa1a8f05c4aab6cddecf2128a36e5e27d81655ef9ded",
    "clic-gulf-refractory-pot-lining-kiln-feed": "fc6372088ba87b87d8a09e60dd32bec0fe858dc8073b7231b2c5d138d59357a2",
    "clic-other-asia-refractory-pot-lining-kiln-feed": "6ee65943080d9bf8e98bcd5ec2bd040189cb2cd2911fe56492da9482aadf438d",
    "clic-other-asia-carbon-pot-lining-mineral-fuel": "69b160c2d444d27f7a474b60d56abcbcd75f242a9e5fb7e3c8b056ae17b1f3aa",
    "clic-calcined-diatomite-filter-aid": "485417eb68754366c15dec9be41eb99b8c22617febb79ed3e74393e2e6c50834",
    "clic-vanadium-sinter-wastewater-treatment-and-return": "ea43a2f28e747e016829788eb5cf4d25d8008b8fe87b29697c7b94b25072fddd",
    "clic-delivered-ilmenite-for-brazilian-steel": "80bd0d95a807436f4682bbfb9418479d6b0aae5ca7bb522c349d36e95e4b5039",
    "clic-carbon-epoxy-mould-for-flax-composite": "3d61e178628afe6f5ccb887f3e0123d246a09a089dc85eef75fd848e69d6b074",
    "clic-genesis-2050-pemfc-airframe-composite-and-mould": "764a0acea72d2563e84cbf3bf0219ff66b71cc31cdd708d160899dc1124f77d4",
    "clic-genesis-2050-sofc-airframe-composite-and-mould": "8a6d3c47aafb4ba7326aeec015040201fe4b747f874ffd2ebbe5f4e59a79cab6",
    "clic-genesis-electric-propeller-composite-material-supply": "498a3a68c90938fd3b3ce6a9e11849ded2b307c17658d41613f16eb3f0fb1862",
    "clic-genesis-triple-melt-titanium-stock": "d42f7a2f12611f3da1219925129f9a965fb84566dc685afcc3acce96361baf8d",
    "clic-genesis-2050-powerplant-composite-material-supply": "ec5042070372ea6f096bae9989b8521d60f54425d8262c0993975a6f2955ef2f",
    "clic-aircraft-permanent-magnet-recovery-to-sintered-alloy": "92194f96600badf86f8eeec5543628f6ea79bd9de9c46b475a7a1b54f10f5e98",
    "clic-spanish-dry-cooled-20mw-solar-tower": "bf947df1782163fd6ba7c34e79ac45bbc09b14a90356d16182fe5e6f64f0eb19",
    "clic-treated-fluorescent-lamps-with-underground-residue": "3a13ed9f9038167592436e68ddd609dbd24e67f27df63785570c822fcd2164a4",
    "clic-africa-aluminium-refractory-recycling": "d9d9c1de4428cf1082d732e7afeba5364b57fd312f59d64d32e5a7210accc1f4",
    "clic-other-asia-aluminium-refractory-recycling": "4700df52796f1ec4d54e94e03bd7c6bb849be5a1d5dae6acc4aa389d724f1c60",
    "clic-australia-aluminium-refractory-recycling": "2e0b958111983ed2c4c297c3410ab9d64ddf75fcee14c57a5537e35fe24ac996",
    "clic-gulf-cooperation-council-aluminium-refractory-recycling": "78da16ea06c7209fb2c7e1d11ab14d8bff211be1d3f4ce6c95de15ca90d0bf9a",
    "clic-north-america-aluminium-refractory-recycling": "8fb948b26c58266e2b4816452eee0fc276e912713ca236f670ecd2d6945bb6b5",
    "clic-south-america-aluminium-refractory-recycling": "062fb324989752defd3b23ea0d18250eeec3d29e28f35734712ee26d1f867b35",
    "clic-europe-aluminium-refractory-recycling": "3cdbbd43b94da51e5811f950afbf8cf64e2281d5ca1f2bc1b254a210235dc333",
    "clic-perovskite-delivered-brine-bromine": "9be5df30856e866a63b9ff0e1939015fb929b5503ccf96f748a5457e26198848",
    "clic-diethyl-ether-from-ethanol-at-plant": "961508360acb2fb1bb13c6ea9f527c853cf082a03f37f8b8a62760880eb26272",
    "clic-qaps-alkaline-bath-neutralization-and-salt-disposal": "4c011da55a9a13afc29fcdf8366b052623e3260c0bcf9c64e11afe6f252c9ed9",
    "clic-european-alumina-bauxite-residue-recycling-freight": "1fd6ddd8b57fd08c95f94c3428a5bdaf3634fe0fa7ef9d8060ec2c6631733194",
    "clic-global-alumina-natural-gas-combustion": "4fa6b6bf3a61e921d346a4ae4ecd6cc59ce659be01d3ac21ad634ea5fc43ea70",
    "clic-australian-alumina-natural-gas-combustion": "b63726783c870d8ff1cfe68c3727a56e35d993e2642f7e961d348263fa756578",
    "clic-alumina-hard-coal-combustion": "82fc1d215a81473958dcb06c593bad6f70c996b6f4972dbad07623fbd0975ea9",
    "clic-alumina-heavy-fuel-oil-combustion": "c5c7debc77c8360e9d27773981ff11ef89ed2f48585932ddaeb2017d80de2e64",
    "clic-roe-alumina-natural-gas-combustion": "13e4999f72797e794ef68274d493397b9f77d4e40b8da0f920431cf98a47c75b",
    "clic-global-bauxite-residue-delivery-for-recycling": "6b13eaca6753e8ce256f020f833a32dfca0e9e31356fb69c19fbb202e36f1dc3",
    "clic-australian-bauxite-residue-delivery-for-recycling": "2726ac46ef7bcab26f314da49315bf35b6f2ea37f8f92173093a0dc7e17812f8",
    "clic-south-america-bauxite-residue-delivery-for-recycling": "a87493915872b6e7d9a773e22d362a6caee54c75c3525fd6b7078bd7116fb1cd",
    "clic-other-asia-bauxite-residue-delivery-for-recycling": "2e7931088c90a9c8f75bb17ff6b1639dcdfe8e0709970a172ef94128ee330c0c",
    "clic-roe-bauxite-residue-delivery-for-recycling": "2a2d0a54a8146061fc28e2e63e46a55d03be3686a518efbd6f54745f8d203c26",
    "clic-primary-cast-house-dross-delivery-for-recycling": "a0961f2119bca1d9e1a7a8b6277b666b4b68e7c1d14c43dba4ef02a66e2b9fa7",
    "clic-roe-aluminium-fresh-cathode-carbon-block": "4a07c987761531e08a65b5c65cf039b9a097a08128cb66bbd98ebd7777b7d912",
    "clic-roe-carbon-pot-lining-cryolite-recovery": "36854d4596d067b56e1eb6a7a6b998b62f06400858f13c5ffb6ffe5bebbb102f",
    "clic-roe-refractory-pot-lining-fluoride-recovery": "76bbe958efe32c935649c945daad03d370261c327f5d593249e11a3c23f2bc1d",
    "clic-roe-electrolysis-scrubber-sludge-pond": "875ac91b6c53d6a19d8fde457eee2e3146381cb652377356e1653d68c86fc7b7",
    "clic-roe-anode-carbon-waste-landfill": "c52ee4718bb160d0d0dd1dfbd0e381a6bcba7308845230e551eef6389caeff03",
    "clic-roe-anode-refractory-external-recycling": "962e11bc0e241e39b57c68c40c0403872a92cbf3128139e6d7afae9360b212d0",
    "clic-xinjiang-ammonia-solution-28": "009b1c06b4b0fd59b35e45a60ca9bbc16f17e47ed64f50c9f0168f2ba16d842a",
    "clic-soderberg-electrode-paste-bell-bay": "417f1fbfd9764923aa0f4051dd070ec85997a7d3761d6d937aa0864d0e218336",
    "clic-synthetic-graphite-crucible": "b1954ff759cd6a1b0df6013976549919dda1360c2d8a9b81c7e611b599a9e998",
    "clic-medium-temperature-coal-tar-pitch": "359be54d8311d79280546068a21e786d5a61a8f50eda6c2247a6a58627a838ea",
    "clic-coal-tar-pitch-aluminium-anode-binder": "730414072024611518623954cef7784e2a5f7b2aff02d261e76dad784d4b98a2",
    "clic-naphthalene-2-sulfonic-acid-delivered": "562551207136f3bd5df760395559e1950c88b27d48cfeae39ca1aad75883baf9",
    "clic-steel-lost-wax-fuel-pump-service": "d07a5697a87637afa2024b8005b7e1e7817581cb64a02458b10f45ddfcb0df54",
    "clic-dazhou-reagent-diammonium-hydrogen-phosphate": "c16c0d38e4a3525c819ba56d8b7f986c11cbd0ffb5ee484a80eeb10c70c6a4d4",
    "clic-huainan-battery-grade-ethyl-methyl-carbonate": "6937a0cbc40371221186e23675da90bc6bc1ffaa5f7977bc5818a2920404e689",
    "clic-shandong-road-coking-coal": "b9a58f2d70af8f9b78d55df80324e839cdd738441bfd01abd2cf800a90d2ef44",
    "clic-shandong-secondary-ferrous-feed": "26d2534504c3e0ffad34973617f786823c18e464306d061c158c251f86a0eb9d",
    "clic-shandong-furnace-blast": "584dbcaf2880369c0b6efee879d66c0a1b78de56e9598039bee344416b8fad07",
    "clic-shandong-pressed-dust-pellets": "612561d4bde4185073952b24bb7777a6ee60739008574e5dbc9fc3ca17706ff9",
    "clic-shandong-silicomanganese": "e9771226c33d2db691acbfbbcdda0843cb496424ce1b309daef4b95722270ba2",
    "clic-shandong-washed-coking-coal-supply": "55697db03521a2fee3eb854b5ef73a7ccf3bbef6c533b1b68d2fd0459710f120",
    "clic-chinese-municipal-waste-treatment-with-collection": "25fd70a96f9152001ec1d0816d84e9f88cea107a5203c6c7a684fdff5b6d607a",
    "clic-chinese-mine-conveyor-freight": "c401b3f3e2cbc2c8cf8c4b53662e7f23e8bdec039976821f3cb04c5ee4951e39",
    "clic-hongbo-dibutyl-phthalate": "87d2ab58844403fe02b0fc51f707028f17799432a6555b6630487a80d8760243",
    "clic-eucalyptus-particleboard-plant-gate": "e914e80a4a8068e7018394d71c7f0c2166d3880f59aed4672e9424d590fa5e4c",
    "clic-anhui-phosphate-rock-yangtze": "2249c0243c68b07a36918797f7b7f5bb93ad971d3517183e8b9a4e134644940d",
    "clic-mapochs-bof-residual-landfill": "97df69efe5867ed40e2f1a89e5c3fd982348cb4854c0ecba78aaf05bd78df3ae",
    "clic-normal-butane-cyanex-272": "146f9c44c432788888d7151f96f359583f8a67465ba16bbc6a9f35f9bbee7431",
    "clic-thionyl-chloride-dichlorosulfonimide": "883f850d1a6424f60dd75d4688474d70e8cf9c74caed8cf8e0fb8af2cb426a13",
    "clic-delivered-hydraulic-sand-for-brazilian-steel": "a2f09de7d2e23a652eab4aa8c3b1d2a920f81d07dc8e2bad5b59fc0729d30059",
    "clic-silver-nitrate-analytical-grade": "1535e301f3305496f52a99698034f0220232b2c4fe35805e80ce0d664f4a7228",
    "clic-shielded-surface-mount-power-inductor": "403faf1a986af6dff3a58b172dc6209f1ae198cef8d1c5dd63a17c107e101d9c",
    "clic-delivered-clay-for-brazilian-steel": "2840dc84a8cff42a2fcc62c109c7488d97944ef11c251d0640f7fd8f850f6961",
    "clic-delivered-basalt-for-brazilian-steel": "9627a60ff7712deeb96948324bad9cec301e3be72a5445502fa192c0a1d36aac",
    "clic-delivered-european-polycarboxylates-40": "be0c63e112628dfe54f3e8f9c0d5846185e8462694da26dc798bf3ee3b5f2a9e",
    "clic-vanadium-pig-iron-delivered-fireclay": "3e92f166cf31e8640d864639e9c304cceb80a8425f4d27e114d8e46814a786e1",
    "clic-nmvp-delivered-isopropyl-acetate": "474961391cba0d36b468e2b89681cd1e55303e466a6a248e845773500fb6f6ca",
    "clic-iai-africa-aluminium-medium-voltage": "240e55364e68603c78a82118cc75e943e234116669d8a77bad556015b4a0f468",
    "clic-iai-gcc-aluminium-medium-voltage": "42553f31bcbd39e6c180c39a810952d242e06d603bdf68ef27c745cc969158e4",
    "clic-chlorosulfonic-acid-nagda-proxy": "0f5210f59e886b87f8e04bb23037ad04070b25ba8c32eac22bd4d02ebd7ea0dd",
    "clic-sulfamic-acid-urea-oleum": "9648a40b154957b1885d76a5ffd4a5044c6942e0d92bde3c71e9a8dc79b8a289",
    "clic-smr-spent-fuel-treatment": "1c564bfd10d91384d441240ccf763826b87f635bf33ca332e72f58d6d7e5ed81",
    "clic-smr-operational-low-level-waste": "5f6e303e6ffd37540a47ced76ba158893a427b3216971f910df416e3674310d4",
    "clic-yanacocha-haul-road-construction": "2587b0313131be982bba261ddc20080ce2902e561bbd08564999042eaff52f56",
    "clic-yanacocha-service-road-construction": "eed49d56b4242f76216395425be39530856b295d8cbb9308aae8c1a6c4092818",
    "clic-yanacocha-process-groundwater-abstraction": "60db7d3aa3aaffa74e4399d7f3e450e9af30d20e41880f52c674b1cbe507ac5e",
    "clic-forest-ethanol-cellulase-protein": "746ef0616525337b40c575e2395b0aabfbf0b688671c677ef77b3d3da73660eb",
    "clic-fermentation-corn-steep-liquor-50pc": "ef932e68d3b02ef754765b8eea4e7cc77615373f77e4f6b92bea1df77f0e331e",
    "clic-forest-ethanol-a300-sorbitol-steep-liquor": "03a33bba22566679b9a778cd0fb776a97197a47db4652aae753d339bbfdb859e",
    "clic-eucalyptus-integrated-cellulase-materials": "b6a96d01f63cfbc13096f08f9d02cada77846fce628fb555d2396324df599a4c",
    "clic-spain-2007-delivered-mineral-nitrogen": "3eaed994574209f0c176a17b7888c57330b16ccb83c64b0f936d8287f8cae189",
    "clic-spain-2007-delivered-mineral-phosphorus": "8af679b6071c546631ab8f983e3adc7eab40f794021479c0ddb4070aa8f66ca2",
    "clic-spain-2007-delivered-mineral-potassium": "3b3366d6dbc7c1ed0f5e36ca6008cbdf1aad9fb0285594c88612d4765fd7dab6",
    "clic-galicia-eucalyptus-nursery-delivered": "66759b7e44af3594db21f7c487f9a6653eff86ead14b82c5010a99e25bd33a5c",
    "clic-fankou-delivered-sodium-butyl-xanthate-powder": "2eaa5b038c4678041f590833bbc513d7e18de826c0de7be52507878a1fc33d06",
    "clic-gold-cip-steam-activated-coconut-shell-carbon": "bf2d0ee74f84a80c94974279d8c12959d68b311374d28a32be2e133cc5e433fe",
    "clic-wickerts-module-plastic-delivered-incineration": "eec6e62fbdef14f1ddadb9b8a6c10acba6620610b8af591bb23f35a5a15ccd6a",
    "clic-genesis-dry-sodium-thiosulfate": "779366e61ad87889e71ac9e2366109d22640f0d629ff2dca9c5fdf1aed47125b",
    "clic-shandong-casting-mould-powder": "895ecabaf1350a2ee48bb485e0f615f444f82899964ee440ff62801cea625fa7",
    "clic-shandong-light-burned-magnesia-balls": "d601b5313fde6d3fdeb6aee07195b8a8bfca61bfa975bcb9e66e07b66b5c9421",
    "clic-francini-aluminium-remelting-half-treatment": "f1ba0d5f1a5598d9b789928a0caf8e90a827589dba1f4ee6d15437d28ec54551",
    "clic-swiss-paper-non-gas-process-heat": "146671c8d8be17ccf68bea3e7b6f1ed36f26fc65c3d31305f5f320f561429fb5",
    "clic-zambia-high-voltage-electricity-2022": "437bf9e001a358eae086a6a900faa35bc766798b7e06d5c06a5c50feef7456f7",
    "clic-congo-dr-high-voltage-grid-2022": "ab56eb8dc6626ee07ab0463c82cd412a26e8c1e67d5d365caf33508b7785ea0e",
    "clic-congo-dr-medium-voltage-grid-2022": "df07c25a66f2a045449fee5443752a3f8938b1395ccff4a44a62fd7506a3b211",
    "clic-greenbushes-swis-medium-voltage": "c460ad4a0051a8e813d02df7aea7b76a2a0d38aab5e828f68246367abc44485e",
    "clic-china-aluminium-industry-high-voltage": "844e197138695716c36876803bd99ef4981c4c77b93f667e4a74b1053de5e42f",
    "clic-milled-unactivated-bentonite-pellet-binder": "76bb7a01247163285262e479765a60639370beb0e38c35b82422eadd3f9d804c",
    "clic-mt-weld-legacy-diesel-electricity": "5091ad879d6fd41a581ae08f51066ecd85028cd60c5b8098091d9dd8aa330790",
    "clic-tasmania-2009-10-medium-voltage": "5847d21c7a66684b6e00b731a3abbe4b8b62989dcbd3fd6cb7b27fdbaaedb5a1",
    "clic-mapochs-za-freight-rail": "34ddce50967d3fe811dd4fa18507068adf0577e5356b9f579b58cd0be6d28540",
    "uvek-long-oil-alkyd-resin-without-dilution-solvent": "00a3f9c839c3c3f944c981984195a6423872acb933938b8194dd264b8f8493f1",
    "clic-eucalyptus-ethanol-delivered-vinyl-acetate": "578101d85b2f5fb587f94c0c9d868465296a3e172d31c72479ce0d989b7ccb18",
    "clic-bat4ever-delivered-petroleum-coke": "e595f29956dd6a92c58fd4359d94227a3726b2ff810fb70d150c4a4a2ce449d9",
    "clic-bat4ever-delivered-unsorted-iron-scrap": "113f95f5e18899049b2df141a41465a0b052bfa3b6b7dd5ca7f43557f5b32575",
    "clic-lab-pvc-pipe-recycling-half-treatment": "45f8d4fa8d7eeaa89976d17fd8df1a6156f9e6cfa9ead5c8f48c55d916ff1a44",
    "clic-bat4ever-dry-polyacrylamide-homopolymer": "207fafb48275b28b9c6a8e244c5bc5fbeb29b0b541316b57f5b45f38b5436131",
    "clic-anhydrous-citric-acid-european-calcium-route": "7a991647a579bdf07708e9bbe37c48be300a3a8758d3aa6263788ad1c8861a94",
    # Primary silver reweights only the primary refinery shares in the UVEK stock.
    "clic-primary-silver-refinery-mix": "a9bc6538886e6a362316f4019a43a197ef9cca586c95ee8d7b0ae8951ae464e7",
    # ZL3 ingot uses UVEK primary metals and independent composition and melting evidence.
    "clic-zamak-zl3-primary-ingot": "30b8399eae157aab7be53cf0e578764efd4983190370191423bc132450e47336",
    # Casting adds foundry inputs from the public BREF to the reviewed ingot helper.
    "clic-zamak-primary-pressure-die-cast": "cea06161215b33a12b13a225959a7ba76fcda1710f0e112503b319f93aae163c",
    "clic-ae21-palm-alcohol-public-design": "3c5e6037056c767f249a1abc7a67fcb13c9a5b6be694fe50fd55623193b2c1fa",
    "clic-barium-oxide-dry-fluidized-bed": "1a61b0f2e218efd85a13c559284505cdd68cd0dd3e6157d8d502e4527e589268",
    "clic-anhydrous-trisodium-phosphate": "3d8dda6c8fc205e8416ea4d8c065e07bac840e751255a98a76c9c64b957f6ff8",
    "clic-dimethylamine-public-methylamines": "b01e321251f0dbbf971ec7f610cf266227e6d3fbfb662a98bc316344b1ca1c0d",
    "clic-swiss-tram-track-construction-with-land": "6658a47c386401508283c580272f163d74cd98531156171f0f690bf7614031f6",
    "clic-swiss-tram-manufacture-and-retirement": "0bee14af33f42cf951c3d8ce45e1ba6111954ed0cc720a4ccdb03e588784903f",
    "clic-swiss-tram-track-removal-to-aggregate-recycling": "af0bc466f218aa4a20868ccb671530cc7dd0c20ab1271dfe990e6a86d4d4f80e",
    "clic-anhydrous-aluminium-chloride-zibo-plant-gate": "dde40b5cbf3480c55012f1f7a82c4e3ec4d266106e26e6f1d6e74346e97c5853",
    "clic-gansu-portland-425-backfill-cement": "b265ed85a2bd6a76b5757b27f2bd402bfd44b247657aabc020951d32fff83909",
    "clic-4n-aluminium-segregation-plant-gate": "2c2b130b417563044dc98b7eb31f23503c69cebf70f77744385aa4df80efb64a",
    "swiss-mineral-wool-collection-to-recycling": "c50dc04e571c11953426375ce9677ef116216e617232caf7e3dc7ddea54fde17",
    "mineral-wool-collected-for-inert-landfill": "13cdfc229dd359f372109d67f5bd7ab692d74d549aabe94c3efb5e2ebe91ba54",
    "spent-wafer-sawing-slurry-recycling-at-facility": "178f7996d38139a94ab6168bb000be38111aa12ea1245e79cd9353ece5fcfde3",
    "clic-genesis-pem-load-cable": "d6ed9b54007505ad17e3366286dd0d83b2adc8da89fca446f0869a2cdf997b68",
    "swiss-videoconference-participant-hour": "4e3281dd9a70159f5ae1653bfd5cd167aec039ae29c0ed24ed8e7253abc5dda8",
    "swiss-videoconference-participant-hour-certified": "c2c7262aa0e3fc06be2645a154bf1ffc5bc0227b5b142793e3b465eb1a76c7aa",
    "forestry-harvester-productive-hour-native-unit-label": "7a02000c966a8e19fcac56fbbc79721ee7a2a254d6ac3b187fa77b71014b075b",
    "coal-slurry-impoundment-with-disposal-indicator": "f5aed0be95745b74082ce3fadef5e1b0a416244d0c4bee6ea339846f3105e9c4",
    "collected-dry-nickel-smelter-slag-residual-landfill-ch": "e9835102f6d83f79a65614ec106a25ac92313a0e1f38545d3d8cc1d91712e4f3",
    "collected-swiss-residual-landfill-0493280bc8381938": "bc59fa194c446658c7794cacb9f8e207d73057a03d5d5a460abf309e363d570c",
    "collected-swiss-residual-landfill-275fb6b590d57893": "b71e5b599c38a0340aa347904bc0f7f4bdd848fb62b236eef88036c1bc0a6cda",
    "collected-swiss-residual-landfill-3d722e5bec5aacaf": "d8b2ebc106af6857a4d02e1f5dc767214e9bd3f662ea06b028187e1b885d7c00",
    "collected-swiss-residual-landfill-5f62f68fb445bf91": "a0c33c384009991b60bfb2718f83c37bfd9f4def60da7de1072fc5532de9d346",
    "collected-swiss-residual-landfill-b3d0883187b67679": "44443d4b216fbffca2b8e415f90a8ed689f103f5d5cd5e366bcdb0270a458f5e",
    "collected-swiss-residual-landfill-de309cf26e006494": "ef5c9f97cabc623a12090e38fb6263db2da120006d8c69f66f525bdeb73139c3",
    "collected-swiss-residual-landfill-e1f9beee71423e42": "fea6d66feb2c3489d485777c07f714bfabae1f10a20052909256dbf28781d074",
    "uvek-swiss-feed-delivery-maize": "2b5e828827d47ebc9482fc3010bd82fcab328955dbd31972878e5b862c466cc5",
    "uvek-swiss-feed-delivery-protein-peas": "91cf938bcd5121b096200dc10dedf6d618004d7dec41f43a6120e48bbc167a18",
    "uvek-swiss-feed-delivery-wheat": "78a0702f8c9ce4f431e578d05ed980ed44d66858a40686d8171c927fe64edc02",
    "uvek-lng-storage-ae-row": "b7b32c8d8074f007d0a7358e865f4f75b158268fa1d48ca9fa82d781627fa646",
    "uvek-lng-storage-au-row": "b53893f6b1ea8a726972f852aae0269ff78e167a8b99fa57881321f5fd4eabc0",
    "uvek-lng-storage-dz-row": "b81350b10258f3a7610350db704ab0ae0f187ea8705444f587035a3d901d2bde",
    "uvek-lng-storage-pe-row": "1dc9397735db6be93921b852119ffc89e4d750921b7868646c947a85b2719a27",
    "uvek-ferrochromium-68-chromium-speciation-correction": "6735a66cc4cf3b3997e713ffd78b9fad0a79b1ef0c3cdfc11bdc125e38cb99ce",
    "uvek-passenger-car-glider-water-unit": "b8f22b0eea4e5c28852fd8fbb31b822310261374e438c4b93a02840c48f6d9dc",
    "clic-delivered-perimeter-eps-water-air-units": "5bb60b921b9065b698403532204c6905ea2dfd98cca89d72673c0e839bf36b72",
    "uvek-eps-foam-water-air-units": "5feec81f17dc13aa28cefe3d544a9444a864afe8d8ac7bc89326caf364424f23",
    "uvek-eps-resin-water-air-units": "52c00bce2f8f5ac2d2188f85e643338bfd3a9e9b1a031e553718758e53c7f266",
    "uvek-almeria-tomato-greenhouse-land": "fb32226d10997adfa82c2dbe8e095fa3f2ec1319dacc4e9ec99fe5b12529da50",
    "clic-southern-china-medium-voltage-electricity": "b2633d8b22826aed5f908b302354ff9ef59566e8ecd9ce158199a6c1866c95fd",
    "clic-offset-ink-without-diluent": "97c5032c933f057f17d20da43f5b91334dcfa4e2b9224575fa142e4a1c3a76e3",
    "clic-carma-syngas-coarse-olivine": "7c66967b6cd78f699436ac1d219af95c0b975e2301251b28b0f4ac9a17e1c504",
    "clic-pelamis-specialist-vessel-operations": "565e396d6e768319b07fa033cf41419218ece554c69042b2a6cabfb903b193f6",
    "clic-caustic-soda-96-percent-flakes": "5a911a531b93ef78109e8d163d15f9a306325d03d2931b02aa9f45929c2f6156",
    "clic-high-purity-ground-limestone-delivered-cn": "32d3bd062ead53b4b5b7187464ed16508f7c6d6efed88738045f3d3d08ae408c",
    "clic-spodumene-concentration-reagent-mix": "d98a6db70a3a16753335e189d8dbc2f83b839309e156fdac620b0efcb2e9b992",
    "clic-ronnskar-metallic-iron-powder": "464e398ff53d4a9e3f0758d57baeac44e7d7f9aa11c926c952bfb1597ecfaead",
    "clic-ronnskar-litharge-flux": "7e134c69adabab7e03e30d80269fd208ee885e676c591a77703965b13c755612",
    "clic-ronnskar-pyrite-concentrate": "512eb10db306e8a67ef7bb7e427803a216739ba6b68434cff03050d78cfd374a",
    "landfarming-drilling-waste-doka": "56daad09367e5980a6ee7fb3195ec4ae9df79e7acb414ad85c987ec92366a291",
    "landfarming-pure-wood-ash-doka": "6143bedfc47e6fab3a60eb2360073fdb81c3c7ba5e2c46be58498a0080f79dd7",
    "regional-freight-market-composition-1d952e720b85db0ba6d9": "33cd97cee994efe518c92b1f8f1259116558e16b37fd4626adc0a71a65d999bb",
    "regional-freight-market-composition-edf85ab6aca6761b28e7": "046209fb58b643f223f013cb8c2ea6c69ffb977f45bfcc8f32b9857257ec9b30",
    "regional-freight-market-composition-fbbe64a75f01d08d2985": "7022c2c4bf141a09d99fa7ae7ffe302bda0c54c182ba9117a8fad69bd4e1618f",
    # Exact unit pass-throughs: one same-product kilogram and no separate market inventory.
    "market-composition-406702023d723a2baeb3": "f5170a4cfbed44b23b4c0abacbddd2a4d9f6a5215360870671a6e74fb37ea047",
    "market-composition-e0d44a32b6b07e7bf29d": "fdf47df5d90f9530e60ada1fffb22449b721514579eb7bd4d663f527e4885589",
    "market-composition-61d50af5426242673ab6": "633baf2685de75f3d899b60b551b68fab16f832f01d1316b3bf65c24755b13e5",
    "market-composition-a87eca11cd88f6b5da72": "390b601e5a6732950fbdf37eb06992a0b9d2dcd435bf4124a126fc621f181150",
    "market-composition-f55a989e81b9930d4f7a": "f6b754ac6404eceed5348e907ccb225f21b4ba56ce874d6f35c7901f3a11dbf0",
    "market-composition-48fcbf0054a1258a8d83": "c35d7de80a046caa95e340d2d400ade6132a1cd8c13c9d85d45dd64927790313",
    # One signed material handoff to verified input-free cut-off stock.
    "steel-312-recovery-handoff-be4841ca7aea2cc2": "c1a6807ba91bbc4bba2c506ea2f161e9fba8633ca853524cdb9c798d7f2f225f",
    "steel-312-recovery-handoff-f30d412c1215c5b3": "0262230631bdd5ca0ee19796c2b9de927400ee707581a5e207050cef93fa6019",
    "steel-312-recovery-handoff-26d9a4e5919fbd2f": "f78f886452f1858bc7742392877bd1429bb88b632bbe47f5fefd4cd1b4866fc3",
    "steel-312-recovery-handoff-5c217771c04f21c3": "19a905fc2a370a5866f020d36a06d97d355765b4ddb9ffa715f4da4768f615f8",
    "steel-312-recovery-handoff-e3787b71e999dd66": "7739705f7a20d53e4e88d179438377309e424e4983b98dbf7bd9ffb1f63db9b3",
    "steel-312-recovery-handoff-6357875a5812fc1b": "6c60dced1d142937f6d0d8ebaaecb33130084d50e5f33c5fe6ed42425d0332eb",
    "steel-312-recovery-handoff-f0326ff94722ab2f": "d3c07986be7e74bbe2bbab217e074f3a432ad9120bca148aea95a8bf7b23834b",
    # Complete venting per kilogram, plus a separate waste-accounting indicator.
    "venting-r12-waste-indicator": "729a584df7c0f398e650e10d61ac0ea12fd81ea851a436d2625798f8d4ea4f51",
    "venting-r134a-waste-indicator": "8f6c3ddbf90fd34d42b707a3959a0ee7c4b685c520749d25e333c5496433f75f",
    "venting-r600a-waste-indicator": "1daefbc5ff4a14ffb9a06a545f40331bc12e2590d221ccf893c3b77cf9bbc2e6",
    # Grid correction using the native UVEK water inventory's own electricity quantity.
    "colombia-312-tap-water-grid-correction": "e600373a10a5f5f26f7e551d7ea06f1121e65de1103f7c63ac995bc76d97434b",
    # Published battery materials and energy, plus the documented recovery proxy.
    "clic-sodium-nickel-chloride-battery": "8de01b4f9fa1c4c959608c8782da3b76fde1a6adb8905abbc78108cce06d7146",
    "clic-sodium-nickel-chloride-battery-recovery": "eb501b993ab50a87dc552525f5a70311db5cc7a2447f52b7883311b83b53a935",
    "clic-nf3-class-3-sewer-with-swiss-concrete-recovery": "d8f5e562149b5b2fec9dd3ef12d04701d776f8ec27418ec3e410088a8f5d087d",
    "clic-capacitor-barium-carbonate": "c9f3166a7de7440e56c7cb9515da528160ebb00df694da9d64b799594428f417",
    "clic-battery-vinylene-carbonate": "0a17aade3e78ef5aa09074f59493d63f1d82e5406ee550c94e04618febc26eea",
    "uvek-nmp-methylamine-supplier-correction": "8e115b6060b22cec3d904bbdc15cfd9c518204c76eeedab6f4a5aab6c0e5b773",
    "clic-nmc-precursor-manganese-sulfate": "1aee4ff420195578a8d1a3ce3a2b016525a5db4d9a20c95dfa53a19c65b42561",
    "clic-nmc111-manganese-sulfate": "df7fc3d729451729c45cd8cb1be657df7cb992d159afb051cc4c243ed19272d1",
    "clic-rare-earth-oxalic-acid": "9c3ecfe0fda60f907271dd09807b39a2c0060ec48406f3f3bb0f0a78fc0e4e84",
    "clic-rare-earth-dried-sludge": "646a55cdf65e79fea1ede292703a22d04db60673722f343a5a8d6660b43dfb7e",
    "clic-aluminium-investment-casting-cz": "7469e93f6f1785070700250e2caceefccc09a3ce8947d60c4f541e54750e6c10",
    "clic-methanesulfonic-acid-direct-sulfonation": "675799d26dcab32a0ff4ba2897d4f412d33487b16471dad1000d0d5f9a1a4f85",
    "clic-electric-scooter-dismantling-facility": "6302fffb9c7858e2e7023453a18de0011790be6f28166f66c4e995fb9651b364",
    "clic-vinylidene-fluoride-monomer": "37c177f31027cefc7dbcd339e384681372c879071120606cdc18b77191d2d6f8",
    "clic-polyvinylidene-fluoride-binder": "fc9f5615de60116b42d34bf8a55f15da358d9531d76a7278bb8723a91a2465e2",
    "clic-steel-dry-intermodal-container-40ft": "f38e47d164970fbd8dd45499cb9ffda7714e610d90fcae42ce6bf124f3e6c887",
    "clic-stationary-lead-acid-battery": "85583521188e5d7f8bd1f774b7c1059ebe73298bfa85de5bffb4f67f3348dfa7",
    "clic-backfill-polyester-fibre": "6b8bfb6708e841cbde25fe5071cde79eec4347e13af4b87b22afadf9a14f00f0",
    "clic-tailings-polyacrylamide-powder": "4d018de86ad250cfc9e1c95f0195303711f448c3d772f381ea6f2e6963211e89",
    "clic-virgin-granular-hard-coal-activated-carbon": "deb41a903de9e7e8f7372323586985d168a5fae5d9f68c6f9a0809f8af6a7cbb",
    "clic-aircraft-furnishing-flame-retardant-foam": "63d80b97113c6a93e888667b2d75423e79438b9d9adfde59460092256ae6cb56",
    "clic-araxa-furnace-graphite-electrode": "d91def938cfae3b07829d755936acb4c58c4f74218471689e78e929961d5a4e6",
    "clic-delivered-nca-hydroxide-precursor": "8710a680ca59f8cb0ceb593af2a72004aea5f57fcc972d21294403c1a56703f0",
    "clic-temco-ferromanganese-slag-stock-handoff": "0c04d38f9651abb3b445d2c4e11ad524bf7373472ac5aa81c6544f290de67411",
    "clic-cast-house-dross-collection-and-landfill": "81093e4fa7f38cda71f8eb023c58a5bf188337d8ebc2d3993626016cc9347848",
    "clic-mixed-spent-pot-lining-landfill": "30919ca03fd4284a423a2242a08b64143f72ce5ce709b1d394e9f6f3ecc8298b",
    "clic-solar-potassium-nitrate-whole-product": "fad764f2d1a793a50580fd2602da8759e93834b43b51474650558969c9636c76",
}
UNREVIEWED_HELPER = "audit.helper_provenance_unreviewed"
FOREGROUND_QUANTITY_REVIEW = "audit.foreground_quantity_review_required"
FOREGROUND_SUPPLIER_INTENT_REVIEW = "audit.foreground_supplier_intent_review_required"
MAPPING_BLOCKERS = {
    "pending",
    "reject",
    "unresolved",
    "stale",
    OUTSIDE_FOREGROUND_SCOPE,
    INFORMATION_LOSS,
    UNREVIEWED_HELPER,
}
PASSED_STATUSES = {"migrated", "validated"}
OUTPUT_BIOSPHERE = BiosphereProfile("ecoinvent", "3.10")
TARGET = BackgroundContext(UVEK_IMPORT_TARGET, OUTPUT_BIOSPHERE)
POLICY = MigrationPolicy(on_heuristic_mapping=PolicyAction.WARN)
SCREEN = replace(MigrationPolicy.permissive(), minimum_coverage=0)


def source_context(row):
    return BackgroundContext(
        TechnosphereProfile(row["background_family"], row["background_version"], row["background_system_model"]),
        BiosphereProfile(row["biosphere_family"], row["biosphere_version"]),
    )


def document(snapshots, background):
    return InventoryDocument(data=snapshots, context=InventoryContext(FormatProfile("brightway_excel"), background))


def migration_snapshot(row):
    """Use the published CLIC activity code when the imported snapshot has no code."""
    snapshot = row["inventory_snapshot"]
    if snapshot.get("code") or not row.get("activity_code"):
        return snapshot
    return {**snapshot, "code": row["activity_code"]}


def read_archive(folder):
    manifest = json.loads((folder / "manifest.json").read_bytes())
    if manifest["format"] != "clic-inventory-archive-v4":
        raise ValueError("The audit requires a CLIC v4 archive.")
    path = folder / manifest["archive"]
    if hashlib.sha256(path.read_bytes()).hexdigest() != manifest["archive_sha256"]:
        raise ValueError("Archive checksum does not match Zenodo manifest.")
    with zipfile.ZipFile(path) as archive:
        for name, sha in manifest["payloads"].items():
            if hashlib.sha256(archive.read(name)).hexdigest() != sha:
                raise ValueError(f"Archive member {name} failed checksum validation.")
        with archive.open("datasets.jsonl") as f:
            datasets = {record["id"]: record for record in map(json.loads, f)}
        with archive.open("versions.jsonl") as f:
            versions = list(map(json.loads, f))
        with archive.open("dependencies.jsonl") as f:
            known_missing = {
                (record["version_id"], record["exchange_index"])
                for record in map(json.loads, f)
                if "version_id" in record
            }
    if len(versions) != manifest["version_count"] or len(datasets) != manifest["dataset_count"]:
        raise ValueError("Archive record counts do not match the manifest.")
    latest = {}
    for version in sorted(versions, key=lambda row: tuple(map(int, row["semantic_version"].split(".")))):
        if version["status"] == "published":
            latest[version["dataset_id"]] = version
    if latest.keys() != datasets.keys():
        raise ValueError("Archive does not have a published version for every dataset.")
    return datasets, latest, versions, known_missing, manifest["archive_sha256"]


def inventory_fingerprint(exchanges, significant_digits=8):
    """Hash normalized physical exchanges at the precision used for workbook comparisons."""
    if significant_digits not in (7, 8):
        raise ValueError("A workbook fingerprint requires seven or eight significant digits.")
    totals = defaultdict(float)
    for exchange in exchanges:
        if exchange["type"] not in ("production", "technosphere", "substitution", "biosphere"):
            continue
        identity = tuple(part.casefold() for part in _identity(exchange))
        categories = exchange.get("categories") or ()
        if isinstance(categories, str):
            categories = tuple(part.strip() for part in categories.split("::"))
        if exchange["type"] == "biosphere":
            identity = (identity[0], "", "", identity[3])
        totals[exchange["type"], identity, tuple(categories)] += float(exchange["amount"])
    vector = [(key, format(amount, f".{significant_digits}g")) for key, amount in sorted(totals.items()) if amount]
    return hashlib.sha256(json.dumps(vector, separators=(",", ":")).encode()).hexdigest()


def workbook_dependency_record(proof, registration, snapshot):
    """Describe a dependency traced to a registered workbook inventory."""
    rid = registration["audit_dependency_id"]
    return {
        **proof["workbook_profiles"][registration["workbook"]],
        "id": rid,
        "dataset_id": rid,
        "name": snapshot["name"],
        "semantic_version": None,
        "inventory_snapshot": snapshot,
        "workbook_source": {
            "publication": proof["source"],
            "file": registration["workbook"],
            "sha256": registration["workbook_sha256"],
            "database": registration["database"],
            "activity_code": registration["code"],
        },
    }


def verify_workbook_sources(folder, proof):
    """Verify the recorded evidence and load the registered workbook dependencies."""
    from bw2io.importers.excel import ExcelImporter

    by_workbook = defaultdict(list)
    dependencies = {}
    for registration in (*proof["aliases"], *proof.get("unresolved_suppliers", ())):
        by_workbook[registration["workbook"]].append(registration)
    for name, registrations in by_workbook.items():
        path = folder / name
        checksum = hashlib.sha256(path.read_bytes()).hexdigest()
        if {row["workbook_sha256"] for row in registrations} != {checksum}:
            raise ValueError(f"The original CLIC workbook checksum differs for {name}.")
        workbook = ExcelImporter(path)
        inventories = defaultdict(list)
        for inventory in workbook.data:
            inventories[tuple(part.casefold() for part in _identity(inventory))].append(inventory)
        for registration in registrations:
            identity = tuple(part.casefold() for part in registration["identity"])
            workbook_identity = tuple(part.casefold() for part in registration.get("workbook_identity", identity))
            if workbook_identity != identity and (
                workbook_identity[2:] != identity[2:] or "inventory_sha256" not in registration
            ):
                raise ValueError(f"The renamed workbook supplier {identity} has no matching unit or fingerprint.")
            inventories_for_product = inventories[workbook_identity]
            if len(inventories_for_product) != 1:
                raise ValueError(f"Cannot verify the workbook supplier {identity} in {name}.")
            (supplier,) = inventories_for_product
            production = [exchange for exchange in supplier["exchanges"] if exchange["type"] == "production"]
            if (
                len(production) != 1
                or float(production[0]["amount"]) != 1
                or tuple(part.casefold() for part in _identity(production[0])) != workbook_identity
            ):
                raise ValueError(f"The workbook supplier {identity} lacks a positive unit reference in {name}.")
            if "code" in registration and supplier["code"] != registration["code"]:
                raise ValueError(f"The workbook activity code differs for {identity} in {name}.")
            if "inventory_sha256" in registration:
                exchanges = supplier["exchanges"]
                if workbook_identity != identity:
                    # The archived activity can have a new name for the same positive reference.
                    archived_reference = dict(zip(FIELDS, registration["identity"], strict=True))
                    exchanges = [
                        {**exchange, **archived_reference} if exchange["type"] == "production" else exchange
                        for exchange in exchanges
                    ]
                if (
                    inventory_fingerprint(exchanges, registration.get("inventory_significant_digits", 8))
                    != registration["inventory_sha256"]
                ):
                    raise ValueError(f"The workbook inventory fingerprint differs for {identity} in {name}.")
            if "audit_dependency_id" in registration:
                rid = registration["audit_dependency_id"]
                if not isinstance(rid, int) or rid >= 0 or rid in dependencies:
                    raise ValueError(f"Invalid or duplicate workbook dependency ID in {name}.")
                if "code" not in registration or _identity(supplier) != tuple(registration["identity"]):
                    raise ValueError(f"The workbook dependency {identity} disagrees with its registered reference.")
                dependencies[rid] = workbook_dependency_record(proof, registration, supplier)
    return len(by_workbook), dependencies


def read_premise_workbook(folder, name, checksum):
    """Read the original foreground workbook after checking its digest."""
    from bw2io.importers.excel import ExcelImporter

    path = folder / name
    if hashlib.sha256(path.read_bytes()).hexdigest() != checksum:
        raise ValueError(f"The Premise workbook checksum differs for {name}.")
    return ExcelImporter(path).data


def verify_premise_workbook_links(folder, proof, latest, versions):
    """Verify supplier inventories and position-specific CLIC demands in Premise workbooks."""
    workbooks = {}
    for name, checksum in proof["workbooks"].items():
        inventories = defaultdict(list)
        for inventory in read_premise_workbook(folder, name, checksum):
            inventories[_identity(inventory)].append(inventory)
        workbooks[name] = inventories

    def workbook_inventory(name, row):
        snapshot = row["inventory_snapshot"]
        identity = _identity(snapshot)
        candidates = workbooks[name][identity]
        if len(candidates) != 1:
            raise ValueError(f"The Premise material in {name} is missing or ambiguous for CLIC {row['id']}.")
        (candidate,) = candidates
        exchanges = list(candidate["exchanges"])
        label_updates = proof.get("workbook_label_updates", {}).get(str(row["dataset_id"]), ())
        for update in label_updates:
            positions = [
                number
                for number, edge in enumerate(exchanges)
                if edge["type"] == update["type"] and _identity(edge) == tuple(update["original"])
            ]
            if len(positions) != 1:
                raise ValueError(f"A reviewed Premise exchange label in {name} changed for CLIC {row['id']}.")
            (position,) = positions
            new_name, new_product = update["current_labels"]
            exchanges[position] = {**exchanges[position], "name": new_name, "reference product": new_product}
        if inventory_fingerprint(exchanges, 7) != inventory_fingerprint(snapshot["exchanges"], 7):
            raise ValueError(f"The Premise material in {name} differs from CLIC {row['id']}.")
        return {**candidate, "exchanges": exchanges}

    supplier_identities = {}
    for key, name in proof["suppliers"].items():
        sid = int(key)
        supplier = workbook_inventory(name, latest[sid])
        identity = _identity(supplier)
        production = [edge for edge in supplier["exchanges"] if edge["type"] == "production"]
        if len(production) != 1 or _identity(production[0]) != identity or production[0]["amount"] != 1:
            raise ValueError(f"The Premise supplier {sid} lacks a positive unit reference in {name}.")
        supplier_identities[sid] = identity

    revised_demands = set(proof["revised_demands"])
    historical = {row["id"]: row for row in versions if row["status"] == "superseded"}
    bindings = {}
    for link in proof["links"]:
        sid = link["supplier_id"]
        identity = supplier_identities[sid]
        for key, position in link["consumers"].items():
            rid = int(key)
            current = latest[rid]
            original = historical[current["revision_of_id"]] if rid in revised_demands else current
            if original["dataset_id"] != rid:
                raise ValueError(f"The original Premise inventory belongs to a different CLIC dataset than {rid}.")
            consumer = workbook_inventory(link["consumer_workbook"], original)
            demand = current["inventory_snapshot"]["exchanges"][position]
            if (
                _identity(demand) != identity
                or demand["type"] not in TECH_TYPES
                or demand.get("input")
                or not isfinite(demand["amount"])
                or demand["amount"] <= 0
            ):
                raise ValueError(f"The current Premise demand differs at CLIC {rid} exchange {position}.")
            reference = {key: value for key, value in demand.items() if key not in {"comment", "amount"}}
            candidates = [
                edge
                for edge in original["inventory_snapshot"]["exchanges"]
                if {key: value for key, value in edge.items() if key not in {"comment", "amount"}} == reference
            ]
            if len(candidates) != 1:
                raise ValueError(f"The original Premise demand is ambiguous at CLIC {rid} exchange {position}.")
            amount = candidates[0]["amount"]
            workbook_demands = [
                edge for edge in consumer["exchanges"] if edge["type"] == demand["type"] and _identity(edge) == identity
            ]
            if (
                len(workbook_demands) != 1
                or amount <= 0
                or format(workbook_demands[0]["amount"], ".7g") != format(amount, ".7g")
                or (rid not in revised_demands and amount != demand["amount"])
            ):
                raise ValueError(f"The signed Premise demand differs at CLIC {rid} exchange {position}.")
            key = ("premise_workbook", current["id"], position)
            if key in bindings:
                raise ValueError(f"Duplicate Premise workbook link at CLIC {rid} exchange {position}.")
            bindings[key] = sid
    return bindings


def restore_premise_suppliers(folder, proof, latest, provider):
    """Prepare working copies for verified supplier corrections before the release migration."""
    restored = {}
    for correction in proof.get("supplier_corrections", ()):
        workbook = correction["workbook"]
        originals = read_premise_workbook(folder, workbook, correction["sha256"])
        authored_supplier = tuple(correction["workbook_supplier"])
        archived_supplier = tuple(correction["archived_supplier"])
        release_supplier = tuple(correction["release_supplier"])
        hub_supplier = tuple(correction["hub_supplier"])
        profile = TechnosphereProfile(**correction["source_profile"])
        if (
            correction["confidence"] not in {"medium", "high"}
            or not archived_supplier[2:] == authored_supplier[2:] == release_supplier[2:] == hub_supplier[2:]
            or not {archived_supplier, release_supplier} <= provider.load_technosphere(profile).identities
        ):
            raise ValueError(f"The reviewed correction in {workbook} has incompatible supplier identities.")
        for key, position in correction["consumers"].items():
            rid = int(key)
            row = restored.get(rid, latest[rid])
            if source_context(row).technosphere != profile:
                raise ValueError(f"The reviewed correction in {workbook} has the wrong source profile for CLIC {rid}.")
            snapshot = row["inventory_snapshot"]
            identity = tuple(part.casefold() for part in _identity(snapshot))
            original = [item for item in originals if tuple(part.casefold() for part in _identity(item)) == identity]
            exchanges = list(snapshot["exchanges"])
            if len(original) != 1 or not 0 <= position < len(exchanges):
                raise ValueError(f"The reviewed correction in {workbook} is ambiguous for CLIC {rid}.")
            demand = exchanges[position]
            matches = [
                edge
                for edge in original[0]["exchanges"]
                if edge["type"] == "technosphere" and _identity(edge) == authored_supplier
            ]
            if (
                len(matches) != 1
                or demand["type"] != "technosphere"
                or _identity(demand) != archived_supplier
                or demand.get("input")
                or not isfinite(demand["amount"])
                or demand["amount"] <= 0
                or format(demand["amount"], ".7g") != format(matches[0]["amount"], ".7g")
            ):
                raise ValueError(f"The reviewed supplier or demand in {workbook} changed for CLIC {rid}.")
            lifted, fatal = lift_to_hub(source_context(row), (release_supplier,), provider)
            if fatal or lifted.get(release_supplier) != (hub_supplier,):
                raise ValueError(f"The reviewed correction in {workbook} changed its migration path for CLIC {rid}.")
            exchanges[position] = {**demand, **dict(zip(FIELDS, release_supplier, strict=True))}
            restored[rid] = {
                **row,
                "inventory_snapshot": {**snapshot, "exchanges": exchanges},
                "reviewed_supplier_corrections": [
                    *row.get("reviewed_supplier_corrections", ()),
                    {
                        "exchange_index": position,
                        "workbook": workbook,
                        "workbook_revision": correction["workbook_revision"],
                        "workbook_supplier": authored_supplier,
                        "archived_supplier": archived_supplier,
                        "release_supplier": release_supplier,
                        "hub_supplier": hub_supplier,
                        "confidence": correction["confidence"],
                        "reason": correction["reason"],
                        "evidence": correction["evidence"],
                    },
                ],
            }
    return restored


def normalize_workbook_dependency(row, provider):
    """Bind spelling variations to unique identities in the workbook's exact catalog."""
    profile = source_context(row)
    catalog = provider.load_technosphere(profile.technosphere).identities
    background = profile.technosphere
    database_label = f"{background.family} {background.version} {background.system_model}"
    snapshot = normalize_inventory(document([row["inventory_snapshot"]], profile)).data[0]
    aliases = defaultdict(list)
    for identity in catalog:
        aliases[tuple(part.casefold() for part in identity)].append(identity)
    for exchange in snapshot["exchanges"]:
        if exchange.get("database") != database_label or exchange["type"] not in TECH_TYPES:
            continue
        identity = _identity(exchange)
        matches = aliases.get(tuple(part.casefold() for part in identity), ())
        if identity not in catalog and len(matches) == 1:
            exchange.update(zip(FIELDS, matches[0], strict=True))
            exchange["product"] = exchange["reference product"]
    return {**row, "inventory_snapshot": snapshot}


def workbook_dependency_references(proof):
    """Create reference records for the workbook suppliers with reviewed UVEK counterparts."""
    companion = proof.get("uvek_companion", {})
    counterparts = companion.get("counterparts", {})
    dependencies = {}
    for registration in proof.get("unresolved_suppliers", ()):
        rid = registration["audit_dependency_id"]
        if str(rid) not in counterparts:
            continue
        reference = dict(zip(FIELDS, registration["identity"], strict=True))
        dependencies[rid] = workbook_dependency_record(
            proof,
            registration,
            {
                **reference,
                "database": registration["database"],
                "code": registration["code"],
                "exchanges": [{**reference, "type": "production", "amount": 1}],
            },
        )
    return dependencies


def verify_workbook_counterparts(folder, proof, dependencies, provider):
    """Verify native counterparts against the target and optionally replay their source workbooks."""
    companion = proof.get("uvek_companion")
    if not companion:
        return {}
    contents = None
    if folder is not None:
        path = folder / companion["file"]
        if not path.is_file():
            return {}
        contents = path.read_bytes()
        if hashlib.sha256(contents).hexdigest() != companion["sha256"]:
            raise ValueError("The original vehicle UVEK companion checksum differs.")
    target_catalog = provider.load_technosphere(TARGET.technosphere)
    target_biosphere = provider.load_biosphere(TARGET.biosphere)
    if (target_catalog.digest, target_biosphere.digest) != (
        companion["target_technosphere_sha256"],
        companion["target_biosphere_sha256"],
    ):
        raise ValueError("The vehicle counterparts were reviewed for different target catalogs.")
    verified = {}
    for identifier, reviewed in companion["counterparts"].items():
        rid = int(identifier)
        row = dependencies[rid]
        snapshot = row["inventory_snapshot"]
        identity = tuple(reviewed["identity"])
        if identity not in target_catalog.identities or tuple(part.casefold() for part in identity) != tuple(
            part.casefold() for part in _identity(snapshot)
        ):
            raise ValueError(f"The reviewed workbook counterpart does not match the exact target for {row['name']}.")
        if contents is not None:
            source = source_context(row)
            hub = BackgroundContext(UVEK_IMPORT_SOURCE, source.biosphere)
            if not execute_background_migration(document([snapshot], source), hub, provider, POLICY).succeeded:
                continue
        verified[rid] = {
            **reviewed,
            "confidence": "medium",
            "source_technosphere_verified": UVEK_IMPORT_SOURCE.label(),
            "source_workbook_replayed": contents is not None,
            "study": companion["study"],
            "companion_file": companion["file"],
            "companion_sha256": companion["sha256"],
        }
        if correction := reviewed.get("air_emission_correction"):
            if contents is None:
                helper = native_workbook_emission_helper(identity, correction, correction["amount"])
            else:
                helper = workbook_emission_helper(contents, snapshot, identity, correction)
            helper["comment"] = f"{reviewed['reason']} {companion['file']} in {proof['source']}."
            check = validate_background_links([helper], TARGET, provider)
            if any(issue.severity.value == "error" for issue in check.issues):
                raise ValueError(f"The workbook emission correction does not match the exact target for {row['name']}.")
            verified[rid]["helper_inventory"] = helper
    return verified


def workbook_emission_helper(contents, snapshot, identity, correction):
    """Restore a reviewed air flow from the public UVEK edition on its original basis."""
    records = list(csv.reader(io.StringIO(contents.decode("latin-1")), delimiter=";"))
    label = f"{snapshot['name']}/{snapshot['location']} U"
    (start,) = [
        pos
        for pos, (row, following) in enumerate(zip(records, records[1:]))
        if row[:1] == ["Process name"] and following[:1] == [label]
    ]
    end = next(pos for pos in range(start + 1, len(records)) if records[pos][:1] == ["End"])
    process = records[start:end]

    def section(header):
        first = next(pos + 1 for pos, row in enumerate(process) if row[:1] == [header])
        last = next((pos for pos in range(first, len(process)) if not any(process[pos])), len(process))
        return process[first:last]

    (reference,) = section("Products")
    (emission,) = [row for row in section("Emissions to air") if row[:1] == [correction["source_name"]]]
    amount = float(emission[3])
    if (
        reference[0] != label
        or normalize_unit(reference[1]) != identity[3]
        or float(reference[2]) != 1
        or emission[1]
        or normalize_unit(emission[2]) != "kilogram"
        or not isfinite(amount)
        or amount <= 0
        or ("amount" in correction and amount != correction["amount"])
    ):
        raise ValueError("The public workbook air emission has a different unit, reference, compartment or sign.")
    return native_workbook_emission_helper(identity, correction, amount)


def native_workbook_emission_helper(identity, correction, amount):
    """Build the reviewed native component and its documented direct air emission."""
    if not isfinite(amount) or amount <= 0:
        raise ValueError("The reviewed workbook air emission must be a positive finite mass.")
    native = dict(zip(FIELDS, identity, strict=True))
    helper = {**native, "name": f"{native['name']}, with published air emission"}
    return {
        **helper,
        "code": correction["id"],
        "exchanges": [
            {**helper, "type": "production", "amount": 1},
            {**native, "type": "technosphere", "amount": 1},
            {
                "name": correction["target_name"],
                "categories": ("air",),
                "type": "biosphere",
                "unit": "kilogram",
                "amount": amount,
            },
        ],
    }


def validate_workbook_bindings(migrated, links, counterparts, provider):
    """Bind verified external demands in the migrated copy and check their target links."""
    target_by_source = {}
    expected = Counter()
    for exchange, rid in links:
        identity = _identity(exchange)
        if target_by_source.setdefault(identity, rid) != rid:
            raise ValueError("A workbook demand has multiple candidate target bindings.")
        expected[identity, exchange["type"], exchange["amount"]] += 1
    helpers = {
        rid: counterparts[rid]["helper_inventory"]
        for rid in set(target_by_source.values())
        if "helper_inventory" in counterparts[rid]
    }
    bound = []
    found = Counter()
    for exchange in migrated[0]["exchanges"]:
        if exchange["type"] not in TECH_TYPES or (identity := _identity(exchange)) not in target_by_source:
            continue
        found[identity, exchange["type"], exchange["amount"]] += 1
        rid = target_by_source[identity]
        target_identity = _identity(helpers[rid]) if rid in helpers else counterparts[rid]["identity"]
        target = dict(zip(FIELDS, target_identity, strict=True))
        binding = {**exchange, **target, "product": target["reference product"]}
        binding.pop("input", None)
        binding.pop("database", None)
        bound.append(binding)
    if found != expected:
        raise ValueError("Migration changed the signed demands for the verified workbook counterparts.")
    report = validate_background_links([{"exchanges": bound}, *helpers.values()], TARGET, provider)
    return {issue.code for issue in report.issues if issue.severity.value == "error"}


def archive_indices(latest, versions, workbook_proof=None, workbook_dependencies=None):
    published_codes = defaultdict(list)
    foreground_identities = defaultdict(set)
    for row in latest.values():
        snap = row["inventory_snapshot"]
        identity = _identity(snap)
        foreground_identities[(None, identity)].add(row["dataset_id"])
        if database := snap.get("database"):
            foreground_identities[(database, identity)].add(row["dataset_id"])
    for row in versions:
        if row["status"] not in ("published", "superseded"):
            continue
        snap = row["inventory_snapshot"]
        key = (snap.get("database"), snap.get("code"))
        if all(key):
            published_codes[key].append(row)
            if key[1].startswith("clic-"):
                published_codes[None, key[1]].append(row)
    if workbook_proof:
        verified_versions = {
            (row["dataset_id"], row["semantic_version"]): row["inventory_snapshot"]
            for row in versions
            if row["status"] in ("published", "superseded")
        }
        verified_codes = {(rid, snapshot.get("code")) for (rid, _), snapshot in verified_versions.items()}
        for alias in workbook_proof["aliases"]:
            supplier = alias["supplier_id"]
            identity = tuple(alias["identity"])
            if _identity(latest[supplier]["inventory_snapshot"]) != identity or foreground_identities[
                None, identity
            ] != {supplier}:
                raise ValueError("A reviewed CLIC workbook alias disagrees with the archive.")
            if "inventory_sha256" in alias:
                original = verified_versions.get((supplier, alias["matched_publication"]))
                matches = (
                    original
                    and inventory_fingerprint(original["exchanges"], alias.get("inventory_significant_digits", 8))
                    == alias["inventory_sha256"]
                )
            else:
                matches = (supplier, alias["code"]) in verified_codes
            if not matches:
                raise ValueError("A reviewed CLIC workbook alias disagrees with the archive.")
            foreground_identities[alias["database"], identity, "workbook"].add(supplier)
        for supplier in workbook_proof.get("unresolved_suppliers", ()):
            identity = tuple(supplier["identity"])
            key = (supplier["database"], identity)
            if foreground_identities.get((*key, "workbook")):
                raise ValueError("A CLIC workbook supplier cannot be both matched and unresolved.")
            rid = supplier.get("audit_dependency_id")
            if workbook_dependencies and rid in workbook_dependencies:
                dependency = workbook_dependencies[rid]
                published_codes[supplier["database"], supplier["code"]].append(dependency)
                foreground_identities[(*key, "workbook_dependency")].add(rid)
            else:
                foreground_identities[(*key, "workbook_unresolved")].add(supplier["code"])
    return published_codes, foreground_identities


def locate_foreground(row, exchange, code_index, name_index, catalog, latest):
    snap = row["inventory_snapshot"]
    identity = _identity(exchange)
    key = tuple(exchange.get("input") or ())
    explicit_db = exchange.get("database")
    matches = code_index.get(key, ())
    match_kind = "foreground"
    if not matches and len(key) == 2 and all(str(part).startswith("clic-") for part in key):
        # Standalone CLIC exports can rebadge the database while preserving the activity code.
        matches = code_index.get((None, key[1]), ())
        match_kind = "foreground_by_code"
    if matches:
        candidates = {candidate["dataset_id"] for candidate in matches}
        current = {supplier for supplier in candidates if _identity(latest[supplier]["inventory_snapshot"]) == identity}
        if len(current) == 1:
            supplier = next(iter(current))
            if "workbook_source" in latest[supplier]:
                match_kind = "foreground_by_workbook_dependency"
            return match_kind, supplier
        return "foreground_mismatch" if not current else "foreground_ambiguous", None
    if len(key) == 2:
        if not str(key[0]).casefold().startswith(BACKGROUND_DATABASE_PREFIXES):
            return "foreground_missing", None
        return "background", None
    database = explicit_db or snap.get("database")
    ids = name_index.get((database, identity), ()) if database else ()
    same_workbook = explicit_db and explicit_db == snap.get("database") and identity not in catalog
    workbook_dependencies = name_index.get((explicit_db, identity, "workbook_dependency"), ()) if same_workbook else ()
    if workbook_dependencies:
        if len(workbook_dependencies) != 1 or ids:
            return "foreground_ambiguous", None
        return "foreground_by_workbook_dependency", next(iter(workbook_dependencies))
    if len(ids) > 1 or (ids and not explicit_db and identity in catalog):
        return "foreground_ambiguous", None
    if ids:
        return "foreground", next(iter(ids))
    if same_workbook:
        workbook = name_index.get((explicit_db, identity, "workbook"), ())
        if len(workbook) == 1:
            return "foreground_by_workbook", next(iter(workbook))
    if explicit_db and identity not in catalog and not explicit_db.casefold().startswith(BACKGROUND_DATABASE_PREFIXES):
        # Some original study workbooks use a shared database name across CLIC collections.
        if doi := original_doi(row):
            cited = {
                supplier for supplier in name_index.get((None, identity), ()) if original_doi(latest[supplier]) == doi
            }
            if len(cited) == 1:
                return "foreground_by_citation", next(iter(cited))
            if cited:
                return "foreground_ambiguous", None
        if explicit_db == snap.get("database") and name_index.get((explicit_db, identity, "workbook_unresolved")):
            return "foreground_workbook_unresolved", None
    # Unkeyed snapshots from the same published catalog can refer to a
    # foreground in another collection. Infer this only for a unique full
    # identity that is absent from the declared source background.
    if not explicit_db and identity not in catalog:
        global_matches = name_index.get((None, identity), ())
        if len(global_matches) == 1:
            return "foreground_by_identity", next(iter(global_matches))
        if global_matches:
            return "foreground_ambiguous", None
    return "background", None


def verified_foreground_renames(latest, codes, proof):
    """Bind reviewed stale labels to archived, version-pinned foreground suppliers."""
    bindings = {}
    for rename in proof["renames"]:
        consumer = latest.get(rename["consumer_id"])
        if consumer is None:
            continue
        supplier = latest[rename["supplier_id"]]
        index = rename["exchange_index"]
        exchange = consumer["inventory_snapshot"]["exchanges"][index]
        archived_key = tuple(rename["archived_key"])
        archived_identity = tuple(rename["archived_identity"])
        supplier_identity = tuple(rename["supplier_identity"])
        candidates = codes.get(archived_key, ())
        error = f"Reviewed CLIC foreground rename disagrees with publication {consumer['id']}, exchange {index}."
        if (
            consumer["id"] != rename["consumer_publication"]
            or supplier["id"] != rename["supplier_publication"]
            or {row["dataset_id"] for row in candidates} != {rename["supplier_id"]}
            or _identity(supplier["inventory_snapshot"]) != supplier_identity
            or _identity(exchange) != archived_identity
            or tuple(exchange.get("input") or ()) != archived_key
            or archived_identity[2:] != supplier_identity[2:]
            or exchange["type"] != "technosphere"
            or not isfinite(exchange["amount"])
            or exchange["amount"] <= 0
        ):
            raise ValueError(error)
        reference_snapshots = [supplier["inventory_snapshot"]]
        if publication := rename.get("superseded_publication"):
            if supplier.get("revision_of_id") != publication:
                raise ValueError(error)
            previous = [row for row in candidates if row["id"] == publication and row["status"] == "superseded"]
            if len(previous) != 1 or _identity(previous[0]["inventory_snapshot"]) != archived_identity:
                raise ValueError(error)
            reference_snapshots.append(previous[0]["inventory_snapshot"])
        elif not any(row["id"] == supplier["id"] for row in candidates):
            raise ValueError(error)
        for snapshot in reference_snapshots:
            production = [row for row in snapshot["exchanges"] if row["type"] == "production"]
            if len(production) != 1 or _identity(production[0]) != _identity(snapshot) or production[0]["amount"] != 1:
                raise ValueError(error)
        key = ("reviewed_foreground_rename", consumer["id"], index, archived_key, archived_identity)
        if key in bindings:
            raise ValueError(error)
        bindings[key] = rename["supplier_id"]
    return bindings


def verified_foreground_references(latest, versions, codes, names, proof):
    """Verify reviewed references whose intended publication is established by the archive."""
    publications = {row["id"]: row for row in versions}
    bindings = {}
    for review in proof.get("reference_reviews", ()):
        for reference in review["links"]:
            consumer = latest.get(reference["consumer_id"])
            if consumer is None:
                continue
            supplier = latest[reference["supplier_id"]]
            position = reference["exchange_index"]
            exchange = consumer["inventory_snapshot"]["exchanges"][position]
            key = tuple(reference["archived_key"])
            identity = tuple(reference["identity"])
            candidates = (
                {row["dataset_id"] for row in codes.get(key, ())} if key else names.get((None, identity), set())
            )
            snapshot = supplier["inventory_snapshot"]
            production = [edge for edge in snapshot["exchanges"] if edge["type"] == "production"]
            error = (
                f"Reviewed CLIC foreground reference disagrees with publication {consumer['id']}, exchange {position}."
            )
            if (
                consumer["id"] != reference["consumer_publication"]
                or supplier["id"] != reference["supplier_publication"]
                or tuple(exchange.get("input") or ()) != key
                or ("archived_database" in reference and exchange.get("database") != reference["archived_database"])
                or _identity(exchange) != identity
                or _identity(snapshot) != identity
                or candidates != set(reference["archived_candidate_ids"])
                or exchange["type"] != "technosphere"
                or not isfinite(exchange["amount"])
                or exchange["amount"] <= 0
                or len(production) != 1
                or _identity(production[0]) != identity
                or production[0]["amount"] != 1
            ):
                raise ValueError(error)
            if workbook := review.get("shared_workbook"):
                # The workbook accession is recorded in each publication's predecessor.
                predecessors = [publications[row["revision_of_id"]] for row in (consumer, supplier)]
                if any(f"({workbook}#" not in row.get("release_notes", "") for row in predecessors):
                    raise ValueError(error)
            if review.get("identical_copies"):
                copies = [row for row in codes.get(key, ()) if row["status"] == "published"]
                source = source_context(consumer)
                if (
                    len(copies) < 2
                    or {row["dataset_id"] for row in copies if source_context(row) == source}
                    != {supplier["dataset_id"]}
                    or any(row["inventory_snapshot"]["exchanges"] != snapshot["exchanges"] for row in copies)
                ):
                    raise ValueError(error)
            if previous_id := reference.get("previous_consumer_publication"):
                previous = publications[previous_id]
                older_demands = [
                    edge
                    for edge in previous["inventory_snapshot"]["exchanges"]
                    if tuple(edge.get("input") or ()) == key and edge["type"] == "technosphere"
                ]
                if (
                    previous_id != consumer["revision_of_id"]
                    or names.get((None, identity)) != {supplier["dataset_id"]}
                    or supplier["dataset_id"] in candidates
                    or len(older_demands) != 1
                    or _identity(older_demands[0]) == identity
                    or not any(
                        _identity(row["inventory_snapshot"]) == _identity(older_demands[0]) for row in codes[key]
                    )
                ):
                    raise ValueError(error)
            elif supplier["dataset_id"] not in candidates:
                raise ValueError(error)
            binding = ("reviewed_foreground_reference", consumer["id"], position, key, identity)
            overlapping = ("reviewed_foreground_catalog_reference", consumer["id"], position, key, identity)
            if binding in bindings or overlapping in bindings:
                raise ValueError(error)
            if reference.get("catalog_overlap", False):
                database = reference.get("archived_database")
                if (
                    reference["catalog_overlap"] is not True
                    or key
                    or not isinstance(database, str)
                    or not database.strip()
                    or database.casefold().startswith(BACKGROUND_DATABASE_PREFIXES)
                    or candidates != {supplier["dataset_id"]}
                ):
                    raise ValueError(error)
                binding = overlapping
            bindings[binding] = supplier["dataset_id"]
    return bindings


def verified_foreground_supplier_intent_findings(latest, proof, *, key="open_supplier_intent_reviews"):
    """Verify recorded supplier reviews against the identity and quantity in the archive."""
    findings = {}
    for review in proof.get(key, ()):
        archived_sign = review["archived_amount_sign"]
        if archived_sign not in (-1, 1):
            raise ValueError("Reviewed CLIC supplier intent must record the archived sign as -1 or 1.")
        for link in review["links"]:
            consumer = latest[link["consumer_id"]]
            position = link["exchange_index"]
            exchanges = consumer["inventory_snapshot"]["exchanges"]
            error = f"Reviewed CLIC supplier intent disagrees with publication {consumer['id']}, exchange {position}."
            if consumer["id"] != link["consumer_publication"] or not 0 <= position < len(exchanges):
                raise ValueError(error)
            exchange = exchanges[position]
            archived_amount = link.get("archived_amount", review.get("archived_amount"))
            if key == "foreground_quantity_corrections" and "archived_biosphere_exchange" in link:
                matches = exchange["type"] == "biosphere" and exchange == link["archived_biosphere_exchange"]
            else:
                matches = exchange["type"] == "technosphere"
            if (
                _identity(exchange) != tuple(review["archived_identity"])
                or not matches
                or not isfinite(exchange["amount"])
                or exchange["amount"] * archived_sign <= 0
                or (archived_amount is not None and exchange["amount"] != archived_amount)
                or ("archived_amount" in review and exchange["amount"] != review["archived_amount"])
                or ("archived_comment" in link and exchange.get("comment") != link["archived_comment"])
            ):
                raise ValueError(error)
            if key == "open_supplier_intent_reviews" and link.get("allow_published_purchases") is True:
                recorded = published_quantity_review(
                    migration_snapshot(consumer), source_context(consumer).technosphere, proof=proof
                )
                if published_quantity_covers(recorded, link):
                    continue
            if key == "open_supplier_intent_reviews" and (
                link.get("allow_reviewed_subtotal_correction")
                or link.get("allow_reviewed_elementary_correction")
                or link.get("allow_reviewed_group_correction")
                or link.get("allow_reviewed_supplier_removal")
            ):
                edits = reviewed_exchange_edits(
                    migration_snapshot(consumer), source_context(consumer).technosphere, proof=proof
                )
                if reviewed_edit_satisfies_supplier_intent(edits.get(position), link):
                    continue
            findings.setdefault(link["consumer_id"], []).append(
                {
                    **link,
                    "archived_identity": review["archived_identity"],
                    "archived_amount_sign": archived_sign,
                    **({"archived_amount": archived_amount} if archived_amount is not None else {}),
                    **({"corrected_amount": review["corrected_amount"]} if "corrected_amount" in review else {}),
                    **({"restore_treatment_demand": True} if review.get("restore_treatment_demand") is True else {}),
                    **({"restore_treatment_route": True} if review.get("restore_treatment_route") is True else {}),
                    "basis": review["basis"],
                    "evidence": review["evidence"],
                }
            )
    return findings


def _matches_runtime_binding(row, demand, link):
    """Check optional runtime coordinates against the same publication as the audit."""
    if "runtime_owner" not in link:
        return True
    owner = migration_snapshot(row)
    profile = source_context(row).technosphere
    alias = row.get("activity_code")
    expected = {"identity": list(_identity(owner)), "code": owner.get("code"), "source_version": profile.version}
    archived = link.get("archived_exchange")
    return (
        profile.family == "ecoinvent"
        and profile.system_model == "cutoff"
        and bool(owner.get("code"))
        and link["runtime_owner"] == expected
        and link.get("runtime_code_aliases") == ([alias] if alias and alias != owner["code"] else [])
        and demand.get("database") == (archived.get("database") if archived else link["archived_database"])
        and demand.get("comment") == (archived.get("comment") if archived else link["archived_comment"])
        and not demand.get("code")
        and not demand.get("input")
        and not demand.get("formula")
    )


def apply_reviewed_foreground_suppliers(latest, proof, provider):
    """Bind reviewed background exchanges to exact published CLIC suppliers."""
    revised = dict(latest)
    positions = set()
    reviews = [(review, False) for review in proof.get("foreground_market_reviews", ())]
    reviews.extend((review, True) for review in proof.get("foreground_supplier_corrections", ()))
    for review, corrects_product in reviews:
        report_field = "reviewed_foreground_supplier_corrections" if corrects_product else "reviewed_foreground_markets"
        for link in review["links"]:
            rid, supplier_id, position = link["consumer_id"], link["supplier_id"], link["exchange_index"]
            owner, supplier = revised[rid], latest[supplier_id]
            snapshot, market = owner["inventory_snapshot"], supplier["inventory_snapshot"]
            exchanges = list(snapshot["exchanges"])
            key = tuple(link["supplier_key"]) if "supplier_key" in link else None
            archived_key = (market.get("database"), market.get("code"))
            archived, target = tuple(link["archived_identity"]), tuple(link["supplier_identity"])
            error = f"Reviewed foreground binding disagrees with CLIC publication {owner['id']}, exchange {position}."
            if not 0 <= position < len(exchanges) or (rid, position) in positions or rid == supplier_id:
                raise ValueError(error)
            demand = exchanges[position]
            reference = [row for row in market["exchanges"] if row["type"] == "production"]
            if corrects_product:
                product_matches_review = (
                    archived[1] != target[1]
                    and archived[3] == target[3]
                    and target[2] in ("GLO", snapshot.get("location"))
                    and demand.get("database") == link["archived_database"]
                    and not demand.get("code")
                )
            elif review.get("use_published_producer") is True:
                product_matches_review = matches_reviewed_clic_producer(archived, target)
            else:
                product_matches_review = (
                    target[0].startswith("market for ") and archived[1:] == target[1:] and target[2] == "GLO"
                )
            if (
                owner["id"] != link["consumer_publication"]
                or supplier["id"] != link["supplier_publication"]
                or _identity(demand) != archived
                or archived not in provider.load_technosphere(source_context(owner).technosphere).identities
                or (not archived[0].startswith("market for ") and review.get("use_published_producer") is not True)
                or not product_matches_review
                or demand.get("input")
                or demand["type"] != "technosphere"
                or not matches_reviewed_clic_supplier_amount(demand, link)
                or not _matches_runtime_binding(owner, demand, link)
                or _identity(market) != target
                or target[3] != "kilogram"
                or (key is not None and (key != archived_key or not all(key)))
                or (
                    key is None
                    and (
                        all(archived_key)
                        or review.get("use_published_producer") is not True
                        or review.get("verified_reference_grade") is not True
                    )
                )
                or len(reference) != 1
                or _identity(reference[0]) != target
                or reference[0]["amount"] != 1
            ):
                raise ValueError(error)
            positions.add((rid, position))
            exchanges[position] = {
                **demand,
                **dict(zip(FIELDS, target, strict=True)),
                "product": target[1],
                **({"input": list(key), "database": key[0]} if key is not None else {"database": None}),
            }
            revised[rid] = {
                **owner,
                "inventory_snapshot": {**snapshot, "exchanges": exchanges},
                report_field: [
                    *owner.get(report_field, ()),
                    {**link, "confidence": "medium", "basis": review["basis"], "evidence": review["evidence"]},
                ],
            }
    return revised


def apply_reviewed_background_suppliers(latest, proof, provider):
    """Restore evidenced suppliers and releases in a copy of the pinned archive."""
    revised = dict(latest)
    inactive_edits = {}
    for review in inactive_supplier_reviews(proof):
        for link in review["links"]:
            rid, position = link["consumer_id"], link["exchange_index"]
            row = latest[rid]
            if rid not in inactive_edits:
                inactive_edits[rid] = reviewed_exchange_edits(
                    migration_snapshot(row), source_context(row).technosphere, proof=proof
                )
            edit = inactive_edits[rid].get(position)
            if row["id"] != link["consumer_publication"] or edit is None or edit[0] is not None:
                raise ValueError(
                    f"Invalid inactive supplier review for CLIC publication {row['id']}, "
                    f"exchange {link['exchange_index']}."
                )
            if link.get("remove_spurious_purchase_when_present"):
                current = revised[rid]
                exchanges = list(current["inventory_snapshot"]["exchanges"])
                # Preserve archived exchange positions in the census. The dry run drops fixed zeros.
                exchanges[position] = {**exchanges[position], "amount": 0}
                revised[rid] = {
                    **current,
                    "inventory_snapshot": {**current["inventory_snapshot"], "exchanges": exchanges},
                    "reviewed_inactive_background_suppliers": [
                        *current.get("reviewed_inactive_background_suppliers", ()),
                        {**link, "basis": review["basis"], "evidence": review["evidence"]},
                    ],
                }
    reviewed = verified_foreground_supplier_intent_findings(latest, proof, key="background_supplier_corrections")
    for rid, combinations in verified_foreground_supplier_intent_findings(
        latest, proof, key="background_supplier_combinations"
    ).items():
        reviewed.setdefault(rid, []).extend(combinations)
    for rid, corrections in reviewed.items():
        row = revised[rid]
        snapshot = row["inventory_snapshot"]
        exchanges = list(snapshot["exchanges"])
        source = source_context(row).technosphere
        catalog = provider.load_technosphere(source).identities
        runtime_edits = reviewed_exchange_edits(migration_snapshot(latest[rid]), source, proof=proof)
        positions = set()
        extra = []
        for correction in corrections:
            position = correction["exchange_index"]
            exchange = exchanges[position]
            original = tuple(correction["archived_identity"])
            if "supplier_split" in correction:
                edit = runtime_edits.get(position)
                biosphere = provider.load_biosphere(source_context(row).biosphere).identities
                if (
                    position in positions
                    or original not in catalog
                    or not edit
                    or not isinstance(edit[0], tuple)
                    or any(
                        (
                            _biosphere_identity(item) not in biosphere
                            if item["type"] == "biosphere"
                            else _identity(item) not in catalog
                        )
                        for item in edit[0]
                    )
                ):
                    raise ValueError(f"Invalid supplier split for CLIC publication {row['id']}, exchange {position}.")
                positions.add(position)
                exchanges[position] = edit[0][0]
                extra.extend(edit[0][1:])
                continue
            if elementary := correction.get("elementary_flow"):
                name, categories, unit = elementary
                release = name, tuple(categories), unit
                biosphere = provider.load_biosphere(source_context(row).biosphere).identities
                edit = runtime_edits.get(position)
                if (
                    position in positions
                    or original not in catalog
                    or release not in biosphere
                    or not edit
                    or edit[0] is None
                    or edit[0]["type"] != "biosphere"
                ):
                    raise ValueError(
                        f"Invalid elementary release correction for CLIC publication {row['id']}, exchange {position}."
                    )
                positions.add(position)
                exchanges[position] = edit[0]
                continue
            target = tuple(correction["supplier_identity"])
            if (
                position in positions
                or "archived_amount" not in correction
                or exchange.get("input")
                or exchange.get("code")
                or exchange.get("database") != correction["archived_database"]
                or (original == target and correction.get("corrected_amount", exchange["amount"]) == exchange["amount"])
                # Cross-location corrections must also match the exact runtime review.
                or (original[2] != target[2] and position not in runtime_edits)
                or (correction.get("restore_treatment_demand") and "corrected_amount" not in correction)
                or (original[3] != target[3] and "corrected_amount" not in correction)
                or ("corrected_amount" in correction and "runtime_owner" not in correction)
                or original not in catalog
                or target not in catalog
                or ("runtime_owner" in correction and position not in runtime_edits)
            ):
                raise ValueError(
                    f"Invalid background supplier correction for CLIC publication {row['id']}, exchange {position}."
                )
            positions.add(position)
            if companion := correction.get("companion"):
                companion_position = companion["exchange_index"]
                if (
                    companion_position in positions
                    or not 0 <= companion_position < len(exchanges)
                    or _identity(exchanges[companion_position]) != tuple(companion["archived_identity"])
                    or exchanges[companion_position]["amount"] != companion["archived_amount"]
                ):
                    raise ValueError(
                        f"Invalid supplier combination for CLIC publication {row['id']}, exchange {position}."
                    )
                if companion.get("subtract_subtotal") is not True:
                    edit = runtime_edits.get(companion_position)
                    if edit is None or edit[2] != runtime_edits[position][2]:
                        raise ValueError(
                            f"Invalid edited companion for CLIC publication {row['id']}, exchange {position}."
                        )
                    positions.add(companion_position)
                    if edit[0] is not None:
                        exchanges[companion_position] = edit[0]
                    else:
                        # Keep the archived position for the census. The dry run removes fixed zeros.
                        exchanges[companion_position] = {**exchanges[companion_position], "amount": 0}
                    if edit[0] is None and not inactive_zero_demand(exchanges[companion_position]):
                        raise ValueError(
                            f"Invalid inactive companion for CLIC publication {row['id']}, exchange {position}."
                        )
            exchanges[position] = (
                runtime_edits[position][0]
                if "runtime_owner" in correction
                else {**exchange, **dict(zip(FIELDS, target, strict=True)), "product": target[1]}
            )
            if exchanges[position] is None:
                # Keep the archived position of a consolidated or cancelled input for the census.
                inactive = {**exchange, "amount": 0}
                if correction.get("corrected_amount") != 0 or not inactive_zero_demand(inactive):
                    raise ValueError(
                        f"Invalid inactive supplier correction for CLIC publication {row['id']}, exchange {position}."
                    )
                exchanges[position] = inactive
        revised[rid] = {
            **row,
            "inventory_snapshot": {**snapshot, "exchanges": exchanges + extra},
            "reviewed_background_supplier_corrections": corrections,
        }
    return revised


def apply_reviewed_foreground_amounts(latest, proof, *, kind):
    """Restore evidenced signs or quantities in a copy of the pinned archive."""
    if kind not in ("sign", "quantity"):
        raise ValueError(f"Unknown CLIC foreground amount correction {kind}.")
    key = f"foreground_{kind}_corrections"
    reviewed = verified_foreground_supplier_intent_findings(latest, proof, key=key)
    revised = dict(latest)
    for rid, corrections in reviewed.items():
        row = latest[rid]
        snapshot = row["inventory_snapshot"]
        exchanges = list(snapshot["exchanges"])
        positions = set()
        for correction in corrections:
            position = correction["exchange_index"]
            error = f"Invalid foreground {kind} correction for CLIC publication {row['id']}, exchange {position}."
            if position in positions or "archived_amount" not in correction:
                raise ValueError(error)
            positions.add(position)
            if kind == "sign" and "corrected_amount" in correction:
                raise ValueError(error)
            if "runtime_owner" in correction:
                edits = reviewed_exchange_edits(migration_snapshot(row), source_context(row).technosphere, proof=proof)
                replacement = edits[position][0] if position in edits else None
                if (
                    not isinstance(replacement, dict)
                    or _identity(replacement) != _identity(exchanges[position])
                    or replacement.get("input") != exchanges[position].get("input")
                ):
                    raise ValueError(error)
                exchanges[position] = replacement
                correction["corrected_amount"] = replacement["amount"]
                continue
            exchange = dict(exchanges[position])
            archived_amount = correction["archived_amount"]
            if kind == "sign":
                factor = -1
            else:
                corrected = correction.get("corrected_amount")
                if (
                    type(corrected) not in (int, float)
                    or not isfinite(corrected)
                    or corrected == 0
                    or (corrected > 0) != (archived_amount > 0)
                    or corrected == archived_amount
                ):
                    raise ValueError(error)
                factor = corrected / archived_amount
            scale_exchange(exchange, factor)
            exchanges[position] = exchange
            correction["corrected_amount"] = exchange["amount"]
        revised[rid] = {
            **row,
            "inventory_snapshot": {**snapshot, "exchanges": exchanges},
            f"reviewed_{key}": corrections,
        }
    return revised


def apply_reviewed_foreground_biosphere_names(latest, proof, provider):
    """Restore reviewed elementary-flow names in copies of pinned foreground exchanges."""
    revised = dict(latest)
    positions = set()
    for review in proof.get("foreground_biosphere_name_corrections", ()):
        rid, position = review["consumer_id"], review["exchange_index"]
        row = revised[rid]
        snapshot = row["inventory_snapshot"]
        exchanges = list(snapshot["exchanges"])
        error = f"Invalid biosphere name correction for CLIC publication {row['id']}, exchange {position}."
        if row["id"] != review["consumer_publication"] or not 0 <= position < len(exchanges):
            raise ValueError(error)
        exchange = exchanges[position]
        archived = review["archived_exchange"]
        compartment, unit = tuple(archived["categories"]), archived["unit"]
        old = archived["name"], compartment, unit
        new = review["corrected_name"], compartment, unit
        catalog = provider.load_biosphere(source_context(row).biosphere).identities
        if (
            (rid, position) in positions
            or exchange != archived
            or (
                "runtime_owner" in review
                and (
                    not _matches_runtime_binding(row, exchange, review)
                    or review.get("source_biosphere")
                    != [source_context(row).biosphere.family, source_context(row).biosphere.version]
                    or review.get("target_biosphere") != [OUTPUT_BIOSPHERE.family, OUTPUT_BIOSPHERE.version]
                )
            )
            or exchange["type"] != "biosphere"
            or any(exchange.get(field) for field in ("input", "code", "flow_id", "CAS number"))
            or old == new
            or old not in catalog
            or new not in catalog
        ):
            raise ValueError(error)
        positions.add((rid, position))
        exchanges[position] = {**exchange, "name": new[0]}
        revised[rid] = {
            **row,
            "inventory_snapshot": {**snapshot, "exchanges": exchanges},
            "reviewed_foreground_biosphere_name_corrections": [
                *row.get("reviewed_foreground_biosphere_name_corrections", ()),
                review,
            ],
        }
    return revised


def classify_exchange(row, number, exchange, known_missing, codes, names, catalog, latest):
    for link in row.get("reviewed_foreground_markets", ()):
        if (
            "supplier_key" not in link
            and link["exchange_index"] == number
            and tuple(link["supplier_identity"]) == _identity(exchange)
            and link["archived_amount"] == exchange.get("amount")
        ):
            return "foreground", link["supplier_id"]
    if (row["id"], number) in known_missing:
        return "foreground_missing_documented", None
    premise_supplier = names.get(("premise_workbook", row["id"], number))
    if premise_supplier is not None and _identity(exchange) not in catalog:
        return "foreground_by_premise_workbook", premise_supplier
    kind, supplier = locate_foreground(row, exchange, codes, names, catalog, latest)
    if kind == "foreground_mismatch":
        key = ("reviewed_foreground_rename", row["id"], number, tuple(exchange.get("input") or ()), _identity(exchange))
        corrected = names.get(key)
        if corrected is not None:
            return "foreground_by_reviewed_rename", corrected
    if kind in {"foreground_mismatch", "foreground_ambiguous"} or (kind == "background" and not exchange.get("input")):
        identity = _identity(exchange)
        position = (row["id"], number, tuple(exchange.get("input") or ()), identity)
        key = ("reviewed_foreground_reference", *position)
        overlap = ("reviewed_foreground_catalog_reference", *position)
        if overlap in names:
            return "foreground_by_reviewed_reference", names[overlap]
        if identity not in catalog and key in names:
            return "foreground_by_reviewed_reference", names[key]
    return kind, supplier


def original_doi(row):
    return str(row.get("original_doi") or "").strip().casefold().removeprefix("https://doi.org/")


def record_details(row, dataset, foreground, findings):
    result = {
        "name": row["name"],
        "slug": dataset["slug"],
        "database": row["inventory_snapshot"].get("database"),
        "version": row["semantic_version"],
        "background": "UVEK 2025" if source_context(row) == TARGET else row["background_version"],
        "direct_findings": dict(findings),
        "study": original_doi(row) or row["inventory_snapshot"].get("database") or "unspecified",
        "source_id": row["dataset_id"],
        "declared_foreground_suppliers": sorted(foreground),
    }
    if "workbook_source" in row:
        result["workbook_source"] = row["workbook_source"]
    if "reviewed_supplier_corrections" in row:
        result["reviewed_supplier_corrections"] = row["reviewed_supplier_corrections"]
    if "reviewed_foreground_markets" in row:
        result["reviewed_foreground_markets"] = row["reviewed_foreground_markets"]
    if "reviewed_foreground_supplier_corrections" in row:
        result["reviewed_foreground_supplier_corrections"] = row["reviewed_foreground_supplier_corrections"]
    return result


def audit_native(rows, datasets, latest, known_missing, codes, names, provider):
    catalog = provider.load_technosphere(TARGET.technosphere).identities
    results = {}
    validation_errors = Counter()
    all_findings = Counter()
    for row in rows:
        rid = row["dataset_id"]
        foreground = set()
        findings = Counter()
        snapshot = row["inventory_snapshot"]
        exchanges = []
        original_indices = []
        inactive = []
        for number, exchange in enumerate(snapshot["exchanges"]):
            if inactive_zero_demand(exchange):
                findings[INACTIVE_EXCHANGE] += 1
                inactive.append(number)
                continue
            if exchange["type"] in TECH_TYPES:
                kind, supplier = classify_exchange(row, number, exchange, known_missing, codes, names, catalog, latest)
                if kind != "background":
                    findings[kind] += 1
                    if supplier is not None:
                        foreground.add(supplier)
                    continue
            if exchange["type"] == "substitution":
                exchange = {**exchange, "type": "technosphere"}
            exchanges.append(exchange)
            original_indices.append(number)
        report = validate_background_links([{"exchanges": exchanges}], TARGET, provider)
        errors = []
        for issue in report.issues:
            if issue.severity.value != "error":
                continue
            index = None
            if issue.path.startswith("datasets[0].exchanges["):
                index = original_indices[int(issue.path.split("[")[-1].removesuffix("]"))]
            errors.append(
                {"code": issue.code, "exchange_index": index, "identity": dict(issue.details.get("identity", {}))}
            )
        foreground_error = findings.keys() - FOREGROUND_MATCHES - {INACTIVE_EXCHANGE}
        validation_errors.update(error["code"] for error in errors)
        all_findings.update(findings)
        findings.update(error["code"] for error in errors)
        results[rid] = record_details(row, datasets[rid], foreground, findings)
        if inactive:
            results[rid]["inactive_zero_exchange_indices"] = inactive
        results[rid]["dry_run"] = {
            "status": "blocked" if errors or foreground_error else "validated",
            "error_codes": sorted({error["code"] for error in errors}),
            "findings": errors,
        }
    return results, {
        "datasets": len(rows),
        "gathered_exchange_findings": dict(all_findings),
        "dry_runs": dict(Counter(row["dry_run"]["status"] for row in results.values())),
        "dry_run_error_codes": dict(validation_errors),
    }


def dependency_coverage(records, priorities, scope, *, published_ids=None, review_exclusions=None, decisions=None):
    """Count checked systems and group mapping gaps and shared foreground questions."""
    mappings = defaultdict(set)
    for index, supplier in enumerate(priorities):
        if supplier["outcome"] in MAPPING_BLOCKERS:
            for rid in supplier["dataset_ids"]:
                mappings[rid].add(index)

    available = set(records)
    if published_ids is None:
        published_ids = available
    passed = {rid for rid, row in records.items() if row.get("dry_run", {}).get("status") in PASSED_STATUSES}
    tolerated = MAPPING_BLOCKERS | FOREGROUND_MATCHES | {"keep", INACTIVE_EXCHANGE}
    complete_by_background = Counter()
    verified_helpers = {}
    observed_mapping_counts = Counter()
    reachable = Counter()
    sole_blocker_systems = defaultdict(list)
    grouped_blockers = defaultdict(list)
    review_batches = defaultdict(list)
    review_links = defaultdict(list)
    reviews_by_owner = defaultdict(set)
    systems_by_review = defaultdict(list)
    systems_with_only_one_foreground_review = defaultdict(list)
    systems_with_two_foreground_reviews = defaultdict(list)
    systems_with_mixed_reviews = defaultdict(list)
    mixed_review_owners = defaultdict(set)
    for rid, row in records.items():
        if rid in passed:
            continue
        for finding in row.get("foreground_supplier_intent_findings", ()):
            key = (
                finding["basis"],
                tuple(finding["archived_identity"]),
                finding["archived_amount_sign"],
                tuple(sorted(finding["evidence"])),
            )
            review_links[key].append(
                {field: finding[field] for field in ("consumer_id", "consumer_publication", "exchange_index")}
            )
            reviews_by_owner[rid].add(key)
    for rid, row in records.items():
        visited = set()
        pending = [rid]
        while pending:
            node = pending.pop()
            if node in visited:
                continue
            visited.add(node)
            if node in records:
                pending.extend(records[node]["declared_foreground_suppliers"])
        if scope in ("all", "selected") and not visited <= available:
            raise ValueError(f"Dataset {rid} links to a foreground excluded from the audit.")
        blocked_by = visited - passed
        mapping_gaps = {rule for node in blocked_by for rule in mappings.get(node, ())}
        other_gaps = blocked_by - mappings.keys()
        for node in blocked_by & mappings.keys():
            if records[node]["direct_findings"].keys() - tolerated:
                other_gaps.add(node)
        row["dependency_coverage"] = {
            "foreground_datasets": len(visited),
            "passed": not blocked_by,
            "blocking_foreground_ids": sorted(blocked_by - {rid}),
            "crosswalk_blockers": len(mapping_gaps),
            "other_observed_blockers": len(other_gaps),
        }
        if rid not in published_ids:
            continue
        if not blocked_by:
            complete_by_background[row["background"]] += 1
            for node in visited:
                verified_helpers.update(records[node]["dry_run"].get("helper_provenance", {}))
        foreground_questions = {key for node in blocked_by for key in reviews_by_owner.get(node, ())}
        for review in foreground_questions:
            systems_by_review[review].append(rid)
        if foreground_questions and len(foreground_questions) + len(mapping_gaps) <= 2 and all(
            records[node]["direct_findings"].keys() <= tolerated | {FOREGROUND_SUPPLIER_INTENT_REVIEW}
            and records[node]["direct_findings"].get(FOREGROUND_SUPPLIER_INTENT_REVIEW, 0)
            == len(records[node].get("foreground_supplier_intent_findings", ()))
            and not (records[node].get("dry_run") or {}).get("error_codes")
            and (node in mappings or node in reviews_by_owner)
            for node in blocked_by
        ):
            if mapping_gaps:
                (question,) = foreground_questions
                (gap,) = mapping_gaps
                systems_with_mixed_reviews[question, gap].append(rid)
                mixed_review_owners[question, gap].update(blocked_by)
            elif len(foreground_questions) == 1:
                (question,) = foreground_questions
                systems_with_only_one_foreground_review[question].append(rid)
            else:
                systems_with_two_foreground_reviews[tuple(sorted(foreground_questions))].append(rid)
        observed_mapping_counts[len(mapping_gaps)] += 1
        reachable.update(mapping_gaps)
        if len(mapping_gaps) == 1 and not other_gaps:
            (gap,) = mapping_gaps
            sole_blocker_systems[gap].append(rid)
        if 2 <= len(mapping_gaps) <= 3 and not other_gaps:
            grouped_blockers[frozenset(mapping_gaps)].append(rid)
        if mapping_gaps and not other_gaps:
            reviews = frozenset((node, rule) for node in blocked_by for rule in mappings[node])
            review_batches[reviews].append(rid)
    for index, supplier in enumerate(priorities):
        if supplier["outcome"] in MAPPING_BLOCKERS:
            system_ids = sorted(sole_blocker_systems[index])
            supplier["dependent_systems"] = reachable[index]
            supplier["systems_with_only_this_observed_blocker"] = len(system_ids)
            supplier["dataset_ids_with_only_this_observed_blocker"] = system_ids
    blocker_groups = [
        {
            "suppliers": [
                {"identity": priorities[index]["identity"], "rule_id": priorities[index]["rule_id"]}
                for index in sorted(
                    gaps, key=lambda index: (priorities[index]["identity"], priorities[index]["rule_id"] or "")
                )
            ],
            "dataset_ids": sorted(dataset_ids),
        }
        for gaps, dataset_ids in grouped_blockers.items()
    ]
    blocker_groups.sort(
        key=lambda group: (
            -len(group["dataset_ids"]),
            len(group["suppliers"]),
            [(supplier["identity"], supplier["rule_id"] or "") for supplier in group["suppliers"]],
        )
    )
    foreground_reviews = [
        {
            "basis": basis,
            "archived_identity": identity,
            "archived_amount_sign": sign,
            "evidence": evidence,
            "links": sorted(links, key=lambda link: (link["consumer_id"], link["exchange_index"])),
            "affected_published_inventories": sorted(systems_by_review[basis, identity, sign, evidence]),
            "potentially_completed_inventory_ids": sorted(
                systems_with_only_one_foreground_review[basis, identity, sign, evidence]
            ),
        }
        for (basis, identity, sign, evidence), links in review_links.items()
    ]
    foreground_reviews.sort(
        key=lambda review: (
            -len(review["potentially_completed_inventory_ids"]),
            -len(review["affected_published_inventories"]),
            review["archived_identity"],
            review["archived_amount_sign"],
            review["basis"],
            review["evidence"],
        )
    )
    paired_foreground_reviews = [
        {
            "reviews": [
                {
                    "archived_identity": question[1],
                    "links": sorted(
                        (link["consumer_id"], link["exchange_index"]) for link in review_links[question]
                    ),
                }
                for question in questions
            ],
            "potentially_completed_inventory_ids": sorted(ids),
        }
        for questions, ids in sorted(
            systems_with_two_foreground_reviews.items(), key=lambda item: (-len(item[1]), item[0])
        )
    ]
    return {
        "verified_individually": len(passed & published_ids),
        "verified_with_dependencies": sum(complete_by_background.values()),
        "verified_with_dependencies_by_background": dict(complete_by_background),
        "verified_helper_recipes": dict(sorted(verified_helpers.items())),
        "systems_by_known_crosswalk_blocker_count": dict(sorted(observed_mapping_counts.items())),
        "groups_of_two_or_three_observed_mapping_blockers": blocker_groups,
        "mapping_review_batches": ranked_mapping_review_batches(
            {reviews: ids for reviews, ids in review_batches.items() if len(reviews) <= 3},
            priorities,
            review_exclusions or {},
            decisions or {},
        ),
        "supplier_grouped_review_batches": ranked_mapping_review_batches(
            review_batches, priorities, review_exclusions or {}, decisions or {}, group_by_supplier=True
        ),
        "foreground_supplier_intent_review_groups": foreground_reviews,
        "paired_foreground_supplier_intent_reviews": paired_foreground_reviews,
        "paired_foreground_and_crosswalk_reviews": [
            {
                "foreground_review": {
                    "archived_identity": question[1],
                    "links": sorted(
                        (link["consumer_id"], link["exchange_index"])
                        for link in review_links[question]
                        if link["consumer_id"] in mixed_review_owners[question, gap]
                    ),
                },
                "crosswalk_review": {
                    **{field: priorities[gap][field] for field in ("identity", "rule_id", "outcome")},
                    "dataset_ids": sorted(
                        mixed_review_owners[question, gap].intersection(priorities[gap]["dataset_ids"])
                    ),
                },
                "potentially_completed_inventory_ids": sorted(ids),
            }
            for (question, gap), ids in sorted(
                systems_with_mixed_reviews.items(), key=lambda item: (-len(item[1]), item[0])
            )
        ],
    }


def ranked_mapping_review_batches(review_batches, priorities, exclusions, decisions, *, group_by_supplier=False):
    """Rank review batches by the chains they could finish, retaining every required use."""
    grouped = defaultdict(set)
    inventory_ids = defaultdict(set)
    for reviews, ids in review_batches.items():
        key = reviews
        if group_by_supplier:
            key = frozenset(
                (tuple(priorities[index]["identity"]), priorities[index]["rule_id"]) for _, index in reviews
            )
            if len(key) > 3:
                continue
        grouped[key].update(reviews)
        inventory_ids[key].update(ids)

    batches = []
    for key in grouped:
        subsets = [frozenset(subset) for size in range(1, len(key) + 1) for subset in combinations(key, size)]
        affected = {rid for subset in subsets for rid in inventory_ids.get(subset, ())}
        reviews = {review for subset in subsets for review in grouped.get(subset, ())}
        tasks = []
        for owner, index in reviews:
            supplier = priorities[index]
            outcome = supplier["outcome"]
            rule = supplier["rule_id"]
            prior_approval = outcome == OUTSIDE_FOREGROUND_SCOPE or (
                outcome in {INFORMATION_LOSS, UNREVIEWED_HELPER}
                and bool(reviewed_native_alternatives(decisions.get(rule, {})))
            )
            exclusion = exclusions.get((rule, owner)) if prior_approval else None
            task = {
                "owner_id": owner,
                "identity": supplier["identity"],
                "rule_id": rule,
                "outcome": outcome,
                "existing_mapping_to_check": prior_approval and exclusion is None,
            }
            if exclusion:
                task["prior_reuse_exclusion"] = exclusion
            tasks.append(task)
        tasks.sort(key=lambda task: (task["owner_id"], task["identity"], task["rule_id"] or "", task["outcome"]))
        batch = {"reviews": tasks, "potentially_completed_inventory_ids": sorted(affected)}
        if group_by_supplier:
            batch["supplier_count"] = len(key)
        batches.append(batch)
    return sorted(
        batches,
        key=lambda batch: (
            -len(batch["potentially_completed_inventory_ids"]) / batch.get("supplier_count", len(batch["reviews"])),
            -sum(review["existing_mapping_to_check"] for review in batch["reviews"]) / len(batch["reviews"]),
            len(batch["reviews"]),
            batch["potentially_completed_inventory_ids"],
        ),
    )


def reviewed_helper_provenance(resource):
    """Recognize the authored UVEK/public recipes and input-free cut-off stock."""
    authored = {
        decision["target"]["recipe_ref"]: decision["recipe"]
        for decision in (
            *reviewed_clic_endpoints().values(),
            *reviewed_priority_materials().values(),
            reviewed_electric_road_cable()[1],
        )
        if "recipe" in decision and not decision["recipe"].get("zero_burden")
    }
    authored.update(reviewed_clic_helper_recipes())
    authored["clic-chilean-mined-sodium-nitrate"] = reviewed_mined_sodium_nitrate()
    provenance = {}
    for recipe_id, recipe in resource["recipes"].items():
        if recipe.get("source_input_omissions"):
            continue
        if recipe == authored.get(recipe_id):
            provenance[recipe_id] = "uvek_or_public"
        elif recipe_id in REVIEWED_PACKAGED_HELPER_DIGESTS:
            canonical = json.dumps(recipe, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)
            if hashlib.sha256(canonical.encode()).hexdigest() == REVIEWED_PACKAGED_HELPER_DIGESTS[recipe_id]:
                provenance[recipe_id] = "uvek_or_public"
        elif recipe.get("zero_burden") and not recipe["inputs"] and not recipe.get("parameters"):
            provenance[recipe_id] = "input_free_cutoff_stock"
    return provenance


def unreviewed_recipe_roots(resource, provenance):
    """Identify recipes whose generated inventories would fail the provenance check."""
    recipes = resource["recipes"]

    @cache
    def approved(recipe_id):
        return recipe_id in provenance and all(
            approved(exchange["recipe"]) for exchange in recipes[recipe_id]["inputs"] if "recipe" in exchange
        )

    return {recipe_id for recipe_id in recipes if not approved(recipe_id)}


def screen_uvek_supplier(resource, candidates, decisions, unreviewed_recipes, *, foreground=None, exchange=None):
    """Check a reviewed supplier for losses and unverified recipe inputs before a dry run."""
    outcome, rule_id, _ = supplier_review(
        resource,
        candidates,
        decisions,
        UVEK_IMPORT_SOURCE,
        UVEK_IMPORT_TARGET,
        foreground=foreground,
        exchange=exchange,
    )
    if outcome != "keep":
        return outcome, rule_id
    ((operation, rule),) = candidates
    decision = decisions[rule_id]
    owner = _reviewed_owner(foreground)
    exchanges = foreground.get("exchanges", ()) if foreground else ()
    if native_alternative_for_owner(decision, owner, exchange=exchange, exchanges=exchanges):
        return outcome, rule_id
    alternate = recipe_alternative_for_owner(decision, owner, exchange=exchange, exchanges=exchanges)
    if rule.get("technosphere_information_loss") and not alternate:
        return INFORMATION_LOSS, rule_id
    if operation == "replace":
        recipe = alternate["recipe_id"] if alternate else rule["target"].get("recipe_ref")
        if recipe in unreviewed_recipes:
            return UNREVIEWED_HELPER, rule_id
    return outcome, rule_id


def supplier_alternatives(decision):
    """List all foreground-specific alternatives considered by migration."""
    return (*reviewed_native_alternatives(decision), *reviewed_recipe_alternatives(decision))


def generated_helper_provenance(result, reviewed):
    """Report provenance for every helper generated by the executed migration."""
    generated_codes = set()
    for stage in result.report.stages:
        generated_codes.update(stage.metrics.get("generated_dataset_codes", ()))
    recipes = {
        dataset["code"]: dataset["brightpath_conversion"]["recipe_id"]
        for dataset in result.value.data
        if dataset.get("code") in generated_codes
    }
    if recipes.keys() != generated_codes:
        raise ValueError("The migrated inventory is missing a generated helper from its migration report.")
    return {recipe_id: reviewed.get(recipe_id, "unreviewed") for recipe_id in sorted(set(recipes.values()))}


def lift_to_hub(profile, suppliers, provider):
    """Run BrightPath on distinct, source-validated background links in a dry-run census."""
    if profile.technosphere == UVEK_IMPORT_SOURCE:
        return {identity: (identity,) for identity in suppliers}, ()
    snapshot = {**FOREGROUND, "exchanges": [{**FOREGROUND, "type": "production", "amount": 1}]}
    for index, identity in enumerate(suppliers):
        snapshot["exchanges"].append(
            {
                **dict(zip(FIELDS, identity, strict=True)),
                "type": "technosphere",
                "amount": 1,
                "clic_census_index": index,
            }
        )
    hub = BackgroundContext(UVEK_IMPORT_SOURCE, profile.biosphere)
    run = execute_background_migration(document([snapshot], profile), hub, provider, SCREEN)
    if not run.succeeded:
        return {}, tuple(sorted({issue.code for issue in run.report.issues if issue.severity.value == "error"}))
    mapped = defaultdict(list)
    for exchange in run.value.data[0]["exchanges"][1:]:
        mapped[suppliers[exchange["clic_census_index"]]].append(_identity(exchange))
    return {identity: tuple(mapped[identity]) for identity in suppliers}, ()


def lift_scoped_exchanges(profile, snapshot, provider):
    """Lift the actual quantities before testing exact foreground approvals."""
    source_catalog = provider.load_technosphere(profile.technosphere).identities
    positions = "clic_census_index"
    probe = {**FOREGROUND, "exchanges": [{**FOREGROUND, "type": "production", "amount": 1}]}
    probe["exchanges"].extend(
        {**exc, positions: index}
        for index, exc in enumerate(snapshot["exchanges"])
        if exc["type"] == "biosphere"
        or (exc["type"] in TECH_TYPES and _identity(exc) in source_catalog and not inactive_zero_demand(exc))
    )
    # A required release can change name at the hub, just like a purchase.
    hub = next(
        context for context in forward_uvek_contexts(profile, TARGET) if context.technosphere == UVEK_IMPORT_SOURCE
    )
    run = execute_background_migration(document([probe], profile), hub, provider, SCREEN)
    lifted = run.value.data[0]["exchanges"][1:] if run.succeeded else []
    by_position = defaultdict(list)
    for exc in lifted:
        if exc["type"] in TECH_TYPES:
            by_position[exc.get(positions), _identity(exc)].append(exc)
    foreground = [
        exc
        for exc in snapshot["exchanges"]
        if exc["type"] in TECH_TYPES and _identity(exc) not in source_catalog and not inactive_zero_demand(exc)
    ]
    # The migration probe has a synthetic unit output. Signed doses must be
    # checked against the buyer's actual production, even across a market split.
    production = [exc for exc in snapshot["exchanges"] if exc["type"] == "production"]
    return {**snapshot, "exchanges": [*lifted, *foreground, *production]}, by_position


def select_dependency_closure(dataset_ids, latest, known_missing, codes, names, provider, workbook_counterparts):
    """Follow active foreground links using the archive's complete supplier index."""

    @cache
    def source_catalog(profile):
        return provider.load_technosphere(profile).identities

    selected = set(dataset_ids)
    pending = list(dataset_ids)
    while pending:
        rid = pending.pop()
        if rid in workbook_counterparts:
            continue
        row = latest[rid]
        catalog = source_catalog(source_context(row).technosphere)
        for number, exchange in enumerate(row["inventory_snapshot"]["exchanges"]):
            if exchange["type"] not in TECH_TYPES or inactive_zero_demand(exchange):
                continue
            _, supplier = classify_exchange(row, number, exchange, known_missing, codes, names, catalog, latest)
            if supplier is not None and supplier not in selected:
                selected.add(supplier)
                pending.append(supplier)
    return {rid: row for rid, row in latest.items() if rid in selected}


def supplier_purchase_counts(issues):
    """Count applied purchases by their own scope and rating, including repeated supplier lines."""
    paths = set()
    counts = defaultdict(Counter)
    for issue in issues:
        if issue.code != "migration.uvek_supplier_quality_approved" or issue.details["disposition"] != "keep":
            continue
        scope = issue.details.get("approval_scope")
        confidence = issue.details.get("confidence")
        if not scope or confidence not in APPROVED_CONFIDENCE:
            raise ValueError(f"Missing scope or unsupported supplier confidence at {issue.path}.")
        for path in issue.details["matching_paths"]:
            if path in paths:
                raise ValueError(f"Duplicate UVEK supplier approval at {path}.")
            paths.add(path)
            counts[scope][confidence] += 1
    return {scope: dict(ratings) for scope, ratings in counts.items()}


def summarize_supplier_purchases(datasets, *, complete_only):
    """Count the approved external purchases once per published buyer, without propagating upstream uses."""
    scopes, grades = Counter(), Counter()
    buyers = 0
    for record in datasets.values():
        if complete_only and not record["dependency_coverage"]["passed"]:
            continue
        purchases = record.get("dry_run", {}).get("supplier_purchases")
        if purchases:
            buyers += 1
            for scope, counts in purchases.items():
                scopes[scope] += sum(counts.values())
                grades.update(counts)
    return {
        "direct_buyers": buyers,
        "purchases": sum(scopes.values()),
        "buyer_specific": sum(scopes.values()) - scopes["supplier"],
        "by_scope": dict(scopes),
        "by_confidence": dict(grades),
    }


def check_activity_code(snapshot, published_code, profile, provider, targets, original):
    """Compare a passing workbook conversion with the same inventory under its published CLIC code."""
    if not published_code:
        return {"status": "missing_code"}
    if published_code == snapshot.get("code"):
        return {"status": "same_code"}
    alternate = document([{**snapshot, "code": published_code}], profile)
    replay = execute_background_migration(alternate, TARGET, provider, POLICY, targets)
    if not replay.succeeded:
        errors = [issue for issue in replay.report.issues if issue.severity.value == "error"]
        return {
            "status": "blocked",
            "error_codes": sorted({issue.code for issue in errors}),
            "blocking_rule_ids": sorted({issue.details["rule_id"] for issue in errors if "rule_id" in issue.details}),
        }

    def approvals(run):
        return [
            (
                issue.path,
                issue.details.get("rule_id"),
                issue.details.get("matching_paths"),
                issue.details.get("approval_scope"),
                issue.details.get("confidence"),
                issue.message,
            )
            for issue in run.report.issues
            if issue.code == "migration.uvek_supplier_quality_approved"
        ]

    # Only the owner's spelling of its code may differ. In particular, a
    # passing fallback can still change a supplier, quantity or helper.
    actual, *helpers = replay.value.data
    expected, *expected_helpers = original.value.data
    if (
        actual.get("code") != published_code
        or {**actual, "code": expected.get("code")} != expected
        or helpers != expected_helpers
        or approvals(original) != approvals(replay)
    ):
        return {"status": "different_result"}
    return {"status": "equivalent"}


def main(
    folder,
    scope,
    verify_calls,
    output_path=None,
    vehicle_workbooks=None,
    premise_workbooks=None,
    *,
    dataset_ids=(),
    priority_list=None,
    check_activity_codes=False,
):
    if check_activity_codes and (not verify_calls or scope == "native"):
        raise ValueError("Activity code checks require ecoinvent dry runs.")
    migration_manifest = DATA_DIR / "migrations" / "RESOURCE_MANIFEST.json"
    manifest_digest = hashlib.sha256(migration_manifest.read_bytes()).hexdigest()
    datasets, latest, versions, known_missing, archive_sha256 = read_archive(folder)
    cohort = None
    if priority_list is not None:
        if scope != "all" or dataset_ids:
            raise ValueError("A priority list requires a full CLIC audit.")
        with priority_list.open(encoding="utf-8") as stream:
            cohort = {key: {} for key in read_gaps(stream)}
        originals = latest.copy()
    if dataset_ids and scope != "all":
        raise ValueError("Explicit dataset IDs require --scope all so dependencies can use any profile.")
    if unknown := set(dataset_ids) - latest.keys():
        raise ValueError(f"Unknown published CLIC dataset IDs: {sorted(unknown)}.")
    workbook_evidence = VEHICLE_ALIASES.read_bytes()
    workbook_proof = json.loads(workbook_evidence)
    if workbook_proof["archive_sha256"] != archive_sha256:
        workbook_proof = None
    workbook_dependencies = {}
    if vehicle_workbooks is not None:
        if workbook_proof is None:
            raise ValueError("The vehicle workbook review belongs to a different CLIC archive.")
        count, workbook_dependencies = verify_workbook_sources(vehicle_workbooks, workbook_proof)
        print(f"Verified supplier evidence in {count} original vehicle workbooks.", flush=True)
    elif workbook_proof is not None and scope == "all" and verify_calls:
        workbook_dependencies = workbook_dependency_references(workbook_proof)
    provider = PackageCatalogProvider()
    workbook_dependencies = {
        rid: normalize_workbook_dependency(row, provider) for rid, row in workbook_dependencies.items()
    }
    workbook_counterparts = (
        verify_workbook_counterparts(vehicle_workbooks, workbook_proof, workbook_dependencies, provider)
        if workbook_dependencies and scope == "all" and verify_calls
        else {}
    )
    codes, names = archive_indices(latest, versions, workbook_proof, workbook_dependencies)
    rename_evidence = FOREGROUND_RENAMES.read_bytes()
    rename_proof = json.loads(rename_evidence)
    rename_evidence_sha256 = None
    foreground_supplier_findings = {}
    foreground_supplier_notes = {}
    if rename_proof["archive_sha256"] == archive_sha256:
        names.update(verified_foreground_renames(latest, codes, rename_proof))
        names.update(verified_foreground_references(latest, versions, codes, names, rename_proof))
        foreground_supplier_findings = verified_foreground_supplier_intent_findings(latest, rename_proof)
        foreground_supplier_notes = verified_foreground_supplier_intent_findings(
            latest, rename_proof, key="reviewed_supplier_intent_notes"
        )
        rename_evidence_sha256 = hashlib.sha256(rename_evidence).hexdigest()
    premise_evidence = PREMISE_LINKS.read_bytes()
    premise_proof = json.loads(premise_evidence)
    premise_matches_archive = premise_proof["archive_sha256"] == archive_sha256
    foreground_quantity_findings = (
        {
            (finding["dataset_id"], finding["semantic_version"]): finding
            for finding in premise_proof.get("open_foreground_quantity_findings", ())
        }
        if premise_matches_archive
        else {}
    )
    premise_evidence_sha256 = None
    if premise_workbooks is not None:
        if not premise_matches_archive:
            raise ValueError("The Premise workbook review belongs to a different CLIC archive.")
        premise_bindings = verify_premise_workbook_links(premise_workbooks, premise_proof, latest, versions)
        names.update(premise_bindings)
        restored = restore_premise_suppliers(premise_workbooks, premise_proof, latest, provider)
        latest.update(restored)
        premise_evidence_sha256 = hashlib.sha256(premise_evidence).hexdigest()
        print(f"Verified {len(premise_bindings)} CLIC links against original Premise workbooks.", flush=True)
        if restored:
            print(f"Restored reviewed workbook background suppliers in {len(restored)} inventories.", flush=True)
    if rename_evidence_sha256 is not None:
        latest = apply_reviewed_foreground_biosphere_names(latest, rename_proof, provider)
        for kind in ("sign", "quantity"):
            latest = apply_reviewed_foreground_amounts(latest, rename_proof, kind=kind)
        latest = apply_reviewed_background_suppliers(latest, rename_proof, provider)
        latest = apply_reviewed_foreground_suppliers(latest, rename_proof, provider)
    published_ids = set(latest)
    latest.update(workbook_dependencies)
    datasets.update({rid: {"slug": None} for rid in workbook_dependencies})
    if dataset_ids:
        selected_rows = select_dependency_closure(
            dataset_ids, latest, known_missing, codes, names, provider, workbook_counterparts
        )
        scope = "selected"
        print(
            f"Selected {len(selected_rows)} inventories from {len(set(dataset_ids))} requested CLIC records.",
            flush=True,
        )
    else:
        selected_rows = latest
    profile_groups = defaultdict(list)
    for rid, row in selected_rows.items():
        if rid in workbook_counterparts:
            continue
        context = source_context(row)
        if context.technosphere.family == "ecoinvent" and (
            scope in ("all", "selected") or (scope == "3.12" and context.technosphere.version == "3.12")
        ):
            profile_groups[context].append(row)

    supplier_notes = {}
    foreground_edges = defaultdict(set)
    datasets_out = {
        rid: {
            **record_details(workbook_dependencies[rid], datasets[rid], (), {}),
            "native_counterpart": {key: value for key, value in reviewed.items() if key != "helper_inventory"},
            "dry_run": {
                "status": "validated",
                "error_codes": [],
                "helper_provenance": (
                    {reviewed["helper_inventory"]["code"]: "uvek_or_public"} if "helper_inventory" in reviewed else {}
                ),
            },
        }
        for rid, reviewed in workbook_counterparts.items()
        if rid in selected_rows
    }
    summaries = {}
    if scope in ("all", "native", "selected"):
        native_rows = [row for row in selected_rows.values() if source_context(row) == TARGET]
        print(f"Validating {len(native_rows)} native UVEK 2025 foregrounds", flush=True)
        native, summaries["UVEK 2025"] = audit_native(
            native_rows, datasets, latest, known_missing, codes, names, provider
        )
        datasets_out.update(native)
        print("UVEK 2025", summaries["UVEK 2025"], flush=True)
    ledger = {}
    if profile_groups:
        resource = load_uvek_technosphere_resource()
        reviewed_helpers = reviewed_helper_provenance(resource)
        unreviewed_recipes = unreviewed_recipe_roots(resource, reviewed_helpers)
        index = reviewed_candidates(resource, UVEK_IMPORT_SOURCE)
        ledger = load_uvek_quality_review()["decisions"]
        hub_catalog = provider.load_technosphere(UVEK_IMPORT_SOURCE).identities

    @cache
    def scoped_exchanges(rid):
        row = latest[rid]
        return lift_scoped_exchanges(source_context(row), migration_snapshot(row), provider)

    @cache
    def review_hub_supplier(hub, rid=None, number=None):
        row = latest[rid] if rid is not None else None
        foreground = migration_snapshot(row) if row is not None else None
        exchange = foreground["exchanges"][number] if number is not None else None
        candidates = index.get(hub, ())
        if number is not None and source_context(row).technosphere != UVEK_IMPORT_SOURCE and len(candidates) == 1:
            decision = ledger.get(candidates[0][1]["id"], {})
            owner = _reviewed_owner(foreground)
            if requires_exchange_review(decision, owner):
                foreground, at_hub = scoped_exchanges(rid)
                matching = at_hub.get((number, hub), ())
                exchange = matching[0] if len(matching) == 1 else None
            else:
                # A different buyer may require a line check for this supplier.
                # Never compare a pre-migration identity to the 3.12 reference.
                exchange = None
        outcome, rule = screen_uvek_supplier(
            resource,
            candidates,
            ledger,
            unreviewed_recipes,
            foreground=foreground,
            exchange=exchange,
        )
        return outcome, hub, rule

    for profile, rows in sorted(
        profile_groups.items(), key=lambda item: tuple(map(int, item[0].technosphere.version.split(".")))
    ):
        version = profile.technosphere.version
        count_from_workbooks = sum(row["dataset_id"] in workbook_dependencies for row in rows)
        count_published = len(rows) - count_from_workbooks
        print(f"Screening {count_published} ecoinvent {version} foregrounds", flush=True)
        try:
            source_catalog = provider.load_technosphere(profile.technosphere).identities
        except CatalogNotFoundError:
            if cohort is not None:
                raise ValueError(f"Cannot reconcile priorities without the ecoinvent {version} catalog.") from None
            summaries[version] = {"datasets": count_published, "source_catalog_missing": True}
            continue
        supplier_uses = defaultdict(lambda: defaultdict(list))
        dataset_findings = defaultdict(Counter)
        targets = defaultdict(set)
        workbook_bindings = defaultdict(list)
        inactive_exchanges = defaultdict(list)
        decisions = {}
        for row in rows:
            rid = row["dataset_id"]
            snapshot = row["inventory_snapshot"]
            counts = dataset_findings[rid]
            held_positions = {finding["exchange_index"] for finding in foreground_supplier_findings.get(rid, ())}
            for number, exchange in enumerate(snapshot["exchanges"]):
                if exchange["type"] not in TECH_TYPES:
                    continue
                if inactive_zero_demand(exchange):
                    counts[INACTIVE_EXCHANGE] += 1
                    inactive_exchanges[rid].append(number)
                    continue
                classification, target_rid = classify_exchange(
                    row, number, exchange, known_missing, codes, names, source_catalog, latest
                )
                if classification != "background":
                    counts[classification] += 1
                    if cohort is not None:
                        kind = "foreground" if classification in FOREGROUND_MATCHES else classification
                        decisions[rid, number] = [(kind, None)]
                    if target_rid is not None:
                        foreground_edges[rid].add(target_rid)
                        if target_rid in workbook_counterparts:
                            workbook_bindings[rid].append((exchange, target_rid))
                    # Never feed archive foreground references to the supplier crosswalk.
                    targets[rid].add(tuple(str(exchange.get(key) or "") for key in FIELDS))
                    continue
                if number in held_positions:
                    # The intended supplier must be established before screening the archived proxy.
                    if cohort is not None:
                        decisions[rid, number] = [("foreground_review", None)]
                    continue
                identity = _identity(exchange)
                supplier_uses[identity][rid].append(number)
        audited = tuple(sorted(identity for identity in supplier_uses if identity in source_catalog))
        lifted, fatal = lift_to_hub(profile, audited, provider)
        for identity, uses in sorted(supplier_uses.items()):
            if identity not in source_catalog:
                findings = [("source_catalog_unlinked", identity, None)]
            elif fatal:
                findings = [("version_route_error", identity, None)]
            elif not lifted[identity] or any(x not in hub_catalog for x in lifted[identity]):
                findings = [("version_route_unlinked", identity, None)]
            else:
                findings = [review_hub_supplier(hub) for hub in lifted[identity]]
            alternatives = {rule: supplier_alternatives(ledger.get(rule, {})) for _, _, rule in findings}
            exchange_scoped = any(requires_exchange_review(ledger.get(rule, {})) for rule in alternatives)
            for rid, positions in uses.items():
                groups = ((number, 1) for number in positions) if exchange_scoped else ((None, len(positions)),)
                for number, count in groups:
                    reviewed = [
                        (
                            review_hub_supplier(hub, rid, number)
                            if outcome == OUTSIDE_FOREGROUND_SCOPE
                            or alternatives[rule]
                            or ledger.get(rule, {}).get("excluded_foregrounds")
                            else (outcome, hub, rule)
                        )
                        for outcome, hub, rule in findings
                    ]
                    if cohort is not None:
                        for position in positions if number is None else (number,):
                            decisions[rid, position] = [(kind, hub) for kind, hub, _ in reviewed]
                    for kind in {outcome for outcome, *_ in reviewed}:
                        dataset_findings[rid][kind] += count
                    for key in reviewed:
                        note = supplier_notes.setdefault(key, {"uses": Counter(), "source_versions": defaultdict(set)})
                        note["uses"][rid] += count
                        note["source_versions"][version].add(rid)

        if cohort is not None:
            collect_profile(
                cohort,
                originals,
                rows,
                profile,
                source_catalog,
                decisions,
                lambda context, suppliers: lift_to_hub(context, suppliers, provider),
                projected=None if fatal else lifted,
            )

        calls = Counter()
        errors = Counter()
        no_quality_block = 0
        for row in rows:
            rid = row["dataset_id"]
            outcome = dataset_findings[rid]
            quantity_finding = foreground_quantity_findings.get((rid, row["semantic_version"]))
            supplier_findings = foreground_supplier_findings.get(rid, ())
            if quantity_finding:
                outcome[FOREGROUND_QUANTITY_REVIEW] += 1
            if supplier_findings:
                outcome[FOREGROUND_SUPPLIER_INTENT_REVIEW] += len(supplier_findings)
            has_block = outcome.keys() - FOREGROUND_MATCHES - {"keep", INACTIVE_EXCHANGE}
            if not has_block:
                no_quality_block += 1
            details = record_details(row, datasets[rid], foreground_edges[rid], outcome)
            if quantity_finding:
                details["foreground_quantity_finding"] = quantity_finding
            if supplier_findings:
                details["foreground_supplier_intent_findings"] = supplier_findings
            if "reviewed_inactive_background_suppliers" in row:
                details["reviewed_inactive_background_suppliers"] = row["reviewed_inactive_background_suppliers"]
            snapshot = migration_snapshot(row)
            if rid in inactive_exchanges:
                inactive = inactive_exchanges[rid]
                details["inactive_zero_exchange_indices"] = inactive
                removed = set(inactive)
                snapshot = {
                    **snapshot,
                    "exchanges": [
                        exchange for number, exchange in enumerate(snapshot["exchanges"]) if number not in removed
                    ],
                }
            if verify_calls and not has_block:
                result = execute_background_migration(
                    document([snapshot], profile), TARGET, provider, POLICY, targets[rid]
                )
                new_errors = {issue.code for issue in result.report.issues if issue.severity.value == "error"}
                if result.succeeded and workbook_bindings[rid]:
                    bindings = workbook_bindings[rid]
                    new_errors.update(
                        validate_workbook_bindings(result.value.data, bindings, workbook_counterparts, provider)
                    )
                    details["native_workbook_dependencies"] = sorted({dependency for _, dependency in bindings})
                helpers = generated_helper_provenance(result, reviewed_helpers) if result.succeeded else {}
                if "unreviewed" in helpers.values():
                    new_errors.add(UNREVIEWED_HELPER)
                    outcome[UNREVIEWED_HELPER] += 1
                    details["direct_findings"][UNREVIEWED_HELPER] = outcome[UNREVIEWED_HELPER]
                if check_activity_codes and not new_errors and result.succeeded and rid in published_ids:
                    details["activity_code_check"] = check_activity_code(
                        snapshot, row.get("activity_code"), profile, provider, targets[rid], result
                    )
                errors.update(new_errors)
                details["dry_run"] = {
                    "status": "blocked" if new_errors else "migrated",
                    "error_codes": sorted(new_errors),
                    "blocking_rule_ids": sorted(
                        {
                            finding.details["rule_id"]
                            for finding in (*result.report.issues, *result.report.losses)
                            if finding.code in new_errors and "rule_id" in finding.details
                        }
                    ),
                }
                if helpers:
                    details["dry_run"]["helper_provenance"] = helpers
                if details["dry_run"]["status"] == "migrated":
                    counts = supplier_purchase_counts(result.report.issues)
                    if counts:
                        details["dry_run"]["supplier_purchases"] = counts
                for finding in result.report.issues:
                    if finding.code == "migration.clic_published_quantities":
                        details["dry_run"]["published_quantity_warning"] = finding.message
                quantity_basis = [
                    {
                        "rule_id": finding.details["rule_id"],
                        **finding.details["foreground_quantity_basis"],
                    }
                    for finding in result.report.issues
                    if finding.code == "migration.uvek_supplier_quality_approved"
                    and "foreground_quantity_basis" in finding.details
                ]
                if result.succeeded and quantity_basis:
                    details["dry_run"]["foreground_quantity_basis"] = quantity_basis
                calls[details["dry_run"]["status"]] += 1
            datasets_out[rid] = details
        totals = Counter()
        for first in dataset_findings.values():
            totals.update(first)
        summaries[version] = {
            "datasets": count_published,
            "unique_background_links": len(supplier_uses),
            "source_validated": len(audited),
            "with_no_technosphere_blocker": no_quality_block,
            "gathered_exchange_findings": dict(totals),
            "version_route_error_codes": fatal,
            "dry_runs": dict(calls),
            "dry_run_error_codes": dict(errors),
        }
        if count_from_workbooks:
            summaries[version]["workbook_dependencies"] = count_from_workbooks
        print(version, summaries[version], flush=True)
    priorities = []
    for (outcome, identity, rule), details in supplier_notes.items():
        uses = details["uses"]
        groups = {datasets_out[rid]["study"] for rid in uses}
        priorities.append(
            {
                "outcome": outcome,
                "identity": identity,
                "rule_id": rule,
                "datasets": len(uses),
                "project_groups": len(groups),
                "exchanges": sum(uses.values()),
                "source_versions": {v: len(ids) for v, ids in details["source_versions"].items()},
                "dataset_ids": sorted(uses),
            }
        )
    if scope in ("all", "selected") and datasets_out.keys() != selected_rows.keys():
        raise ValueError(f"The audit omitted {len(selected_rows.keys() - datasets_out.keys())} inventories.")
    for rid in datasets_out.keys() & foreground_supplier_notes.keys():
        datasets_out[rid]["foreground_supplier_review_notes"] = foreground_supplier_notes[rid]
    for rid in datasets_out.keys():
        if corrections := selected_rows[rid].get("reviewed_background_supplier_corrections"):
            datasets_out[rid]["reviewed_background_supplier_corrections"] = corrections
        if corrections := selected_rows[rid].get("reviewed_foreground_sign_corrections"):
            datasets_out[rid]["reviewed_foreground_sign_corrections"] = corrections
        if corrections := selected_rows[rid].get("reviewed_foreground_quantity_corrections"):
            datasets_out[rid]["reviewed_foreground_quantity_corrections"] = corrections
        if corrections := selected_rows[rid].get("reviewed_foreground_biosphere_name_corrections"):
            datasets_out[rid]["reviewed_foreground_biosphere_name_corrections"] = corrections
    coverage = dependency_coverage(
        datasets_out,
        priorities,
        scope,
        published_ids=published_ids,
        review_exclusions=CLIC_24278693_REUSE_EXCLUSIONS if archive_sha256 == CLIC_24278693_SHA256 else None,
        decisions=ledger,
    )
    workbook_out = {rid: row for rid, row in datasets_out.items() if rid in workbook_dependencies}
    coverage["verified_workbook_dependencies"] = sum(
        row["dependency_coverage"]["passed"] for row in workbook_out.values()
    )
    coverage["verified_native_workbook_counterparts"] = len(workbook_counterparts.keys() & datasets_out.keys())
    priorities.sort(
        key=lambda row: (-row.get("systems_with_only_this_observed_blocker", 0), -row["datasets"], row["identity"])
    )
    if hashlib.sha256(migration_manifest.read_bytes()).hexdigest() != manifest_digest:
        raise ValueError("The packaged migration manifest changed during the CLIC audit.")
    output = {
        "scope": scope,
        "dry_runs_requested": verify_calls,
        "migration_target": asdict(TARGET),
        "archive_sha256": archive_sha256,
        "migration_manifest_sha256": manifest_digest,
        "workbook_evidence_sha256": hashlib.sha256(workbook_evidence).hexdigest() if workbook_proof else None,
        "premise_workbook_evidence_sha256": premise_evidence_sha256,
        "foreground_rename_evidence_sha256": rename_evidence_sha256,
        "profiles": summaries,
        "coverage": coverage,
        "priority_suppliers": priorities,
        "datasets": {rid: row for rid, row in datasets_out.items() if rid in published_ids},
        "workbook_dependencies": workbook_out,
    }
    if verify_calls and scope != "native":
        output["supplier_purchases"] = {
            "individual": summarize_supplier_purchases(output["datasets"], complete_only=False),
            "with_dependencies": summarize_supplier_purchases(output["datasets"], complete_only=True),
        }
    if cohort is not None:
        converted = (
            {rid for rid, row in output["datasets"].items() if row["dependency_coverage"]["passed"]}
            if verify_calls
            else None
        )
        output["priority_cohort"] = summarize_cohort(cohort, converted=converted)

        @cache
        def historical_catalog(technosphere):
            return provider.load_technosphere(technosphere).identities

        def historical_supplier(profile, row, index, exchange):
            catalog = historical_catalog(profile.technosphere)
            if _identity(exchange) not in catalog:
                return False
            kind, _ = classify_exchange(row, index, exchange, known_missing, codes, names, catalog, latest)
            return kind == "background"

        output["priority_cohort"]["publication_history"] = trace_publication_history(
            cohort,
            originals,
            versions,
            source_context,
            historical_supplier,
            lambda context, suppliers: lift_to_hub(context, suppliers, provider),
            converted=converted,
        )
    if check_activity_codes:
        counts = Counter(
            row["activity_code_check"]["status"] for row in output["datasets"].values() if "activity_code_check" in row
        )
        output["activity_code_checks"] = dict(sorted(counts.items()))
        print("Published activity code checks", output["activity_code_checks"], flush=True)
    if dataset_ids:
        output["requested_dataset_ids"] = sorted(set(dataset_ids))
    out = output_path or folder / f'clic-uvek-2025-{scope}{"" if verify_calls else "-screen"}.json'
    out.write_text(json.dumps(output, indent=2, ensure_ascii=False) + "\n")
    print(
        f"Verified {coverage['verified_individually']} inventories individually and "
        f"{coverage['verified_with_dependencies']} with their foreground dependencies.",
        flush=True,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("folder", type=Path)
    parser.add_argument("--scope", choices=("all", "3.12", "native"), default="all")
    parser.add_argument(
        "--dataset-id",
        dest="dataset_ids",
        type=int,
        action="append",
        default=[],
        help="Audit this published CLIC record and its dependencies. Repeat to select several records.",
    )
    parser.add_argument("--dry-runs", action="store_true")
    parser.add_argument(
        "--check-activity-codes",
        action="store_true",
        help="Compare successful ecoinvent dry runs under the workbook and published CLIC codes.",
    )
    parser.add_argument("--output", type=Path)
    parser.add_argument("--priority-list", type=Path, help="Recheck a versioned supplier TSV against the full archive.")
    parser.add_argument(
        "--vehicle-workbooks", type=Path, help="Verify evidence against the original vehicle workbooks."
    )
    parser.add_argument(
        "--premise-workbooks", type=Path, help="Verify the recorded links against the original Premise workbooks."
    )
    args = parser.parse_args()
    if args.dataset_ids and args.scope != "all":
        parser.error("--dataset-id requires --scope all")
    if args.check_activity_codes and (not args.dry_runs or args.scope == "native"):
        parser.error("--check-activity-codes requires --dry-runs with --scope all or 3.12")
    main(
        args.folder,
        args.scope,
        args.dry_runs,
        args.output,
        args.vehicle_workbooks,
        args.premise_workbooks,
        dataset_ids=args.dataset_ids,
        priority_list=args.priority_list,
        check_activity_codes=args.check_activity_codes,
    )
