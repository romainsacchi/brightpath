"""Publisher system-model labels used by linked EcoSpold2 release files."""

ECOSPOLD_SYSTEM_MODELS = {
    "cutoff": frozenset({"allocation, cut-off by classification"}),
    "apos": frozenset({"allocation at the point of substitution", "allocation, ecoinvent default"}),
    "consequential": frozenset({"substitution, consequential, long-term"}),
    "en15804": frozenset({"allocation, cut-off, en15804", "allocation, cut-off, en15804:2012+a2:2019"}),
}
