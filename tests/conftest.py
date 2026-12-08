import json
from copy import deepcopy
from datetime import datetime

import pytest


@pytest.fixture(scope="session", autouse=True)
def handle_private_titanium_replay():
    """Skip historical generator stages that require local titanium evidence."""
    from scripts import review_uvek_deferred_titanium as review

    apply_review = review.apply_deferred_titanium_review

    def replay(resource, root=review.ROOT):
        if not (root / review.PRIVATE_EVIDENCE_PATH).is_file():
            pytest.skip("Historical titanium replay requires the private evidence file.")
        return apply_review(resource, root)

    with pytest.MonkeyPatch.context() as monkeypatch:
        monkeypatch.setattr(review, "apply_deferred_titanium_review", replay)
        yield


def _uses_archived_uvek_review(item):
    """Identify tests that exercise an authored pre-hub resource instead of the live route."""
    historical_modules = {
        "test_uvek_canonical_biosphere_identity",
        "test_uvek_crt_residue_omissions",
        "test_uvek_crt_treatments",
        "test_uvek_incineration_composition",
        "test_uvek_metals_38_native_services",
        "test_uvek_migration_resources",
        "test_uvek_omissions",
        "test_uvek_paper_treatments",
        "test_uvek_priority_inventory_review",
        "test_uvek_ships_38_remaining",
        "test_uvek_ships_312_remaining",
    }
    module = item.module
    name = module.__name__.rsplit(".", 1)[-1]
    if name in {"test_uvek_copper_cathode", "test_uvek_mdea_312", "test_uvek_stainless_stock"}:
        return False  # These modules exercise the supported 3.12 hub route.
    if (
        name == "test_uvek_migration_resources"
        and item.originalname == "test_every_unrestricted_reviewed_forward_rule_runs_from_the_hub_catalog"
    ):
        return False  # Exercise the active review ledger and runtime, not the historical authoring snapshot.
    if name == "test_uvek_cutoff_feed_products":
        version = getattr(getattr(item, "callspec", None), "params", {}).get("version")
        signed_products = "test_physical_coproducts_and_markets_keep_signed_kg_uncertainty_formulas_and_components"
        if item.originalname.startswith("test_direct_312_") or (
            item.originalname == signed_products and version == "3.12"
        ):
            return False  # These cases check the current quality ledger and hub route.
    if (
        name == "test_uvek_antifouling_omissions"
        and item.originalname == "test_live_route_refuses_to_omit_antifouling_emissions"
    ):
        return False
    if (
        name == "test_uvek_resolved_child_markets"
        and item.originalname == "test_live_route_does_not_restore_retired_eaf_dust_market_helpers"
    ):
        return False
    if name == "test_uvek_sewer_grids" and item.originalname in {
        "test_grid_landfill_mismatch_blocks_conversion",
        "test_grid_rejection_does_not_block_owned_foreground",
    }:
        return False  # These cases exercise the current quality ledger, not the original approval.
    # Scientific review modules share the original sign-review fixtures.
    # They assert the originally inspected endpoint, including cases that
    # never claim coverage of the same inventory after release migration.
    uses_sign_review = name.startswith("test_uvek_") and any(
        getattr(getattr(module, helper, None), "__module__", "").endswith("test_uvek_reference_signs")
        for helper in ("consumer", "contexts")
    )
    return name in historical_modules or uses_sign_review


def pytest_itemcollected(item):
    if isinstance(item, pytest.Function) and (
        "authored_uvek_review" in item.fixturenames or _uses_archived_uvek_review(item)
    ):
        item.add_marker(pytest.mark.archive_replay)


@pytest.fixture(autouse=True)
def replay_historical_uvek_reviews(request):
    """Keep the pre-hub scientific review cases as authored-resource tests."""
    if _uses_archived_uvek_review(request.node):
        request.getfixturevalue("authored_uvek_review")


@pytest.fixture
def authored_uvek_review(monkeypatch, request):
    """Replay original mapping evidence at its authored boundary for scientific review tests."""
    from brightpath.background import execution, migration, uvek_import

    plan = migration._plan_background_migration

    def plan_authored(source, target, policy, *, compose_uvek_import=False, uvek_handoff=False):
        return plan(source, target, policy, uvek_handoff=uvek_handoff)

    for module in (migration, execution):
        monkeypatch.setattr(module, "_plan_background_migration", plan_authored)
    monkeypatch.setattr(execution, "forward_uvek_contexts", lambda source, target: ())
    legacy_authoring_steps = {
        "test_uvek_deferred_naocl": ("review_uvek_deferred_naocl", "apply_deferred_naocl_review"),
        "test_uvek_deferred_wafer": ("review_uvek_deferred_wafer", "apply_deferred_wafer_review"),
        "test_uvek_deferred_waste_markets": (
            "review_uvek_deferred_waste_markets",
            "apply_deferred_waste_markets_review",
        ),
        "test_uvek_fuels_311_remaining": ("review_uvek_fuels_311_remaining", "apply_fuels_311_remaining_review"),
        "test_uvek_fuels_37_rolled_steel": ("review_uvek_fuels_37_services", "apply_fuels_37_services_review"),
        "test_uvek_fuels_37_sand_hour": ("review_uvek_fuels_37_sand_hour", "apply_fuels_37_sand_hour_review"),
        "test_uvek_fuels_37_services": ("review_uvek_fuels_37_services", "apply_fuels_37_services_review"),
        "test_uvek_fuels_37_stocks": ("review_uvek_fuels_38_gas_wood", "apply_fuels_38_gas_wood_review"),
        "test_uvek_fuels_38_compost": ("review_uvek_fuels_38_compost", "apply_fuels_38_compost_review"),
        "test_uvek_fuels_38_construction_stocks": (
            "review_uvek_fuels_38_delivered_materials",
            "apply_fuels_38_delivered_materials_review",
        ),
        "test_uvek_fuels_38_construction_waste": (
            "review_uvek_fuels_38_cast_profiles",
            "apply_fuels_38_cast_profiles_review",
        ),
        "test_uvek_fuels_38_crops": ("review_uvek_fuels_38_crops", "apply_fuels_38_crops_review"),
        "test_uvek_fuels_38_infrastructure_water": (
            "review_uvek_fuels_38_chemical_heat",
            "apply_fuels_38_chemical_heat_review",
        ),
        "test_uvek_fuels_38_nutrients": ("review_uvek_fuels_38_nutrients", "apply_fuels_38_nutrients_review"),
        "test_uvek_fuels_38_ph_agent": ("review_uvek_fuels_38_ph_agent", "apply_fuels_38_ph_agent_review"),
        "test_uvek_fuels_38_services": ("review_uvek_fuels_38_services", "apply_fuels_38_services_review"),
        "test_uvek_generic_cable_39": ("review_uvek_generic_cable_39", "apply_generic_cable_39_review"),
        "test_uvek_heat_310_closure": ("review_uvek_heat_310_closure", "apply_heat_310_closure_review"),
        "test_uvek_heat_310_infrastructure": ("review_uvek_heat_310_waste", "apply_heat_310_waste_review"),
        "test_uvek_heat_310_products": ("review_uvek_heat_310_waste", "apply_heat_310_waste_review"),
        "test_uvek_heat_310_routes": ("review_uvek_heat_310_routes", "apply_heat_310_routes_review"),
        "test_uvek_heat_310_utilities": ("review_uvek_heat_310_utilities", "apply_heat_310_utilities_review"),
        "test_uvek_heat_310_waste": ("review_uvek_heat_310_waste", "apply_heat_310_waste_review"),
        "test_uvek_heat_312_markets": ("review_uvek_heat_312_markets", "apply_heat_312_markets_review"),
        "test_uvek_heat_38_closure": ("review_uvek_heat_38_closure", "apply_heat_38_closure_review"),
        "test_uvek_heat_38_corrections": (
            "review_uvek_heat_38_corrections",
            "apply_heat_38_corrections_review",
        ),
        "test_uvek_heat_38_profiles": ("review_uvek_heat_38_profiles", "apply_heat_38_profiles_review"),
        "test_uvek_heat_38_services": ("review_uvek_heat_38_services", "apply_heat_38_services_review"),
        "test_uvek_heat_dependencies": ("review_uvek_heat_dependencies", "apply_heat_dependency_review"),
        "test_uvek_pilot_inert_compositions": (
            "review_uvek_pilot_inert_compositions",
            "apply_pilot_inert_composition_review",
        ),
        "test_uvek_pilot_inert_landfills": (
            "review_uvek_pilot_inert_landfills",
            "apply_pilot_inert_landfill_review",
        ),
        "test_uvek_heat_compressed_air": ("review_uvek_heat_compressed_air", "apply_heat_compressed_air_review"),
        "test_uvek_heat_profiles": ("review_uvek_heat_profiles", "apply_heat_profile_review"),
        "test_uvek_heat_salts": ("review_uvek_heat_salts", "apply_heat_salts_review"),
        "test_uvek_hydrogen_train_direct_39": (
            "review_uvek_hydrogen_train_direct_39",
            "apply_hydrogen_train_direct_39_review",
        ),
        "test_uvek_hydrogen_train_plastic_312": (
            "review_uvek_hydrogen_train_plastic_312",
            "apply_hydrogen_train_plastic_312_review",
        ),
        "test_uvek_pilot_nitrate_cleanfill": (
            "review_uvek_pilot_nitrate_cleanfill",
            "apply_pilot_nitrate_cleanfill_review",
        ),
        "test_uvek_lfp_battery_312": ("review_uvek_lfp_battery_312", "apply_lfp_battery_312_review"),
        "test_uvek_metals_38_chemical_markets": (
            "review_uvek_metals_38_chemical_markets",
            "apply_metals_38_chemical_markets_review",
        ),
        "test_uvek_mining_38_high_slag": ("review_uvek_mining_38_high_slag", "apply_mining_38_high_slag_review"),
        "test_uvek_mining_38_material_suppliers": (
            "review_uvek_mining_38_material_suppliers",
            "apply_mining_38_material_suppliers_review",
        ),
        "test_uvek_mining_38_pam_public": ("review_uvek_mining_38_pam_public", "apply_mining_38_pam_public_review"),
        "test_uvek_mining_38_polyester_fibre": (
            "review_uvek_mining_38_polyester_fibre",
            "apply_mining_38_polyester_fibre_review",
        ),
        "test_uvek_metals_38_native_services": (
            "review_uvek_metals_38_native_services",
            "apply_metals_38_native_services_review",
        ),
        "test_uvek_metals_38_operating_services": (
            "review_uvek_metals_38_operating_services",
            "apply_metals_38_operating_services_review",
        ),
        "test_uvek_packaging_38_complete": ("review_uvek_packaging_38_complete", "apply_packaging_38_complete_review"),
        "test_uvek_partial_paperboard": ("review_uvek_partial_paperboard", "apply_partial_paperboard_review"),
        "test_uvek_passenger_car_310": ("review_uvek_passenger_car_310", "apply_passenger_car_310_review"),
        "test_uvek_passenger_car_38": ("review_uvek_passenger_car_310", "apply_passenger_car_310_review"),
        "test_uvek_passenger_car_39": ("review_uvek_passenger_car_39", "apply_passenger_car_39_review"),
        "test_uvek_passenger_car_direct_37": ("review_uvek_passenger_car_310", "apply_passenger_car_310_review"),
        "test_uvek_passenger_car_remaining_312": (
            "review_uvek_passenger_car_remaining_312",
            "apply_passenger_car_remaining_312_review",
        ),
        "test_uvek_passenger_car_services_312": (
            "review_uvek_passenger_car_services_312",
            "apply_passenger_car_services_312_review",
        ),
        "test_uvek_pcc_allocated_carbonate": (
            "review_uvek_pcc_allocated_carbonate",
            "apply_pcc_allocated_carbonate_review",
        ),
        "test_uvek_pcc_last_four": ("review_uvek_pcc_last_four", "apply_pcc_last_four_review"),
        "test_uvek_pcc_market": ("review_uvek_pcc_market", "apply_pcc_market_review"),
        "test_uvek_pilot_nitrate_goods": ("review_uvek_pilot_nitrate_goods", "apply_pilot_nitrate_goods_review"),
        "test_uvek_pilot_pe_collection": ("review_uvek_pilot_pe_collection", "apply_pilot_pe_collection_review"),
        "test_uvek_pilot_polymer_routes": ("review_uvek_pilot_polymer_routes", "apply_pilot_polymer_routes_review"),
        "test_uvek_pilot_purge_handover": ("review_uvek_pilot_purge_handover", "apply_pilot_purge_handover_review"),
        "test_uvek_pilot_uncontrolled_markets": (
            "review_uvek_pilot_uncontrolled_markets",
            "apply_pilot_uncontrolled_market_review",
        ),
        "test_uvek_pulp_heat_urea": ("review_uvek_pulp_heat_urea", "apply_pulp_heat_urea_review"),
        "test_uvek_separator_grids_39": ("review_uvek_separator_grids_39", "apply_separator_grids_39_review"),
        "test_uvek_ships_312_remaining": ("review_uvek_ships_312_remaining", "apply_ships_312_remaining_review"),
        "test_uvek_ships_39_market_boundaries": (
            "review_uvek_ships_39_market_boundaries",
            "apply_ships_39_market_boundaries_review",
        ),
    }
    module_name = request.module.__name__.rsplit(".", 1)[-1]
    original_sign_cases = {
        "test_uvek_bottom_ash": {"test_changed_operating_component_cannot_inherit_complete_ash_helper_approval"},
        "test_uvek_cable_rail": {
            "test_cable_helper_contains_processing_and_wire_incineration_without_foreign_stock_or_collection_boundary",
            "test_caller_can_reject_proxy_information_loss_transactionally",
        },
    }
    parameters = getattr(getattr(request.node, "callspec", None), "params", {})
    source_version = parameters.get("version")
    test_row = parameters.get("row", {})
    use_original_sign_case = request.node.originalname in original_sign_cases.get(module_name, ()) or (
        module_name == "test_uvek_chemical_heat_runtime" and source_version == "3.12"
    )
    if module_name == "test_uvek_additional_cutoff_waste_markets":
        # The exact 3.9 refinements are in the combined archive. The 3.12
        # historical quantity checks predate later changes to those suppliers.
        use_original_sign_case = (
            source_version != "3.9"
            and request.node.originalname
            != "test_unreviewed_positive_steam_profiles_stay_blocked_transactionally_under_permissive_policy"
        )
    if module_name == "test_uvek_antifouling_omissions":
        # The historical export check needs the later alkyd paint review too.
        use_original_sign_case = (
            request.node.originalname != "test_paint_manufacturing_survives_and_only_retained_inventory_is_exported"
        )
    if module_name == "test_uvek_resolved_child_markets" and source_version == "3.12":
        # The original 3.12 market recipes include freight. Later reviews
        # replaced two dust markets with treatment-only endpoints.
        use_original_sign_case = True
    if (
        module_name == "test_uvek_modal_transport"
        and request.node.originalname == "test_modal_proxies_preserve_signed_tkm_uncertainty_formulas_and_modes"
        and parameters.get("label") == "ecoinvent-3.12-cutoff"
    ) or (
        source_version == "3.12"
        and request.node.originalname
        in {
            "test_complete_road_services_and_swiss_rail_shares_preserve_caller_state",
            "test_all_424_affected_parent_profiles_keep_signed_demand_and_complete_graph",
            "test_every_propagated_parent_retains_its_reference_sign_and_complete_recipe_graph",
        }
    ):
        use_original_sign_case = True
    step = legacy_authoring_steps.get(module_name)
    if (
        module_name == "test_uvek_heat_38_profiles"
        and test_row.get("rule_id") == "bp-18e8ed0207bbd5f8"
        and request.node.originalname
        in {
            "test_same_unit_correspondence_keeps_all_caller_quantity_fields",
            "test_older_effective_profiles_are_retained_or_explicitly_superseded",
        }
    ):
        step = ("review_uvek_pilot_materials", "apply_european_delivered_water_review")
    if (
        module_name == "test_uvek_heat_dependencies"
        and request.node.originalname == "test_other_release_cannot_borrow_exact_scope"
        and test_row.get("rule_id") == "bp-f1bc637c4fcf6060"
    ):
        step = ("review_uvek_heat_310_utilities", "apply_heat_310_utilities_review")
    if (
        module_name == "test_uvek_native_nongas_heat_proxy"
        and request.node.originalname == "test_replay_is_idempotent_or_refuses_atomically"
    ):
        step = ("review_uvek_native_nongas_heat_proxy", "apply_native_nongas_heat_proxy_review")
    if (
        module_name == "test_uvek_remaining_electricity_grids_39"
        and request.node.originalname == "test_signed_uncertain_product_demand_keeps_native_inventory_and_final_freight"
    ):
        step = ("review_uvek_remaining_electricity_grids_39", "apply_remaining_electricity_grids_39_review")
    if module_name == "test_uvek_weee_freight_39":
        step = ("review_uvek_euro_v_freight_39", "apply_euro_v_freight_39_review")
    if (
        module_name == "test_uvek_pilot_nitrate_pe_country"
        and request.node.originalname == "test_country_authoring_replay_is_atomic_and_rejects_changed_evidence"
    ):
        step = ("review_uvek_pilot_nitrate_pe_country", "apply_pilot_nitrate_pe_country_review")
    if (
        module_name == "test_uvek_pilot_nitrate_sand"
        and request.node.originalname == "test_sand_refuses_uninspected_source_versions"
    ):
        step = ("review_uvek_pilot_nitrate_sand", "apply_pilot_nitrate_sand_review")
    if module_name == "test_uvek_pilot_nitrate_water":
        if request.node.originalname == "test_water_preserves_prior_312_south_african_runtime_graph" or (
            request.node.originalname == "test_water_refuses_uninspected_source_versions"
            and source_version == "3.12"
            and test_row.get("rule_id") == "bp-b5f627281d517e19"
        ):
            step = ("review_uvek_pilot_nitrate_water", "apply_pilot_nitrate_water_review")
        elif (
            request.node.originalname == "test_water_refuses_uninspected_source_versions"
            and source_version == "3.12"
            and test_row.get("rule_id") == "bp-fe711136ab4271bf"
        ):
            step = ("review_uvek_fuels_312_dependencies", "apply_fuels_312_dependencies_review")
    if module_name == "test_uvek_fuels_312_dependencies":
        node = request.node.originalname
        rule_id = parameters.get("rid")
        original_fuel_rules = {"bp-7fe8308839f735bb", "bp-76fe8c58029110f6", "bp-cf83bb724223e5b7"}
        if node in {
            "test_delivered_gas_retains_explicit_36_mj_source_basis_and_pressure",
            "test_historical_hydrogen_keeps_a_market_interface",
            "test_replay_is_idempotent_and_preserves_prior_selected_targets_and_signs",
            "test_changed_decisions_are_refused_before_mutation",
        } or (
            node == "test_reviewed_profiles_keep_caller_sign_and_normal_uncertainty" and rule_id in original_fuel_rules
        ):
            step = ("review_uvek_fuels_312_dependencies", "apply_fuels_312_dependencies_review")
    hazardous_paint_312 = (
        module_name == "test_uvek_pilot_hazardous_paint"
        and request.node.originalname == "test_hazardous_paint_respects_exact_reviewed_source_versions"
        and source_version == "3.12"
    )
    if hazardous_paint_312 and test_row.get("rule_id") == "bp-62002dd49882716c":
        step = ("review_uvek_pilot_hazardous_paint", "apply_pilot_hazardous_paint_review")
    if (
        module_name == "test_uvek_pilot_materials"
        and request.node.originalname == "test_material_correction_preserves_reference_sign_uncertainty_and_formula"
        and source_version == "3.12"
    ):
        step = ("review_uvek_pilot_materials", "apply_pilot_silver_market_review")
        if parameters["decision"]["rule_id"] == "bp-56229a990a6a39be":
            step = ("review_uvek_heat_38_corrections", "apply_heat_38_corrections_review")
    if (
        module_name == "test_uvek_pilot_low_alloyed_cast_stock"
        and request.node.originalname == "test_cast_stock_retains_furnace_shares_delivery_and_separate_caller_rolling"
        and source_version == "3.12"
    ):
        step = ("review_uvek_pilot_low_alloyed_cast_stock", "apply_pilot_low_alloyed_cast_stock_review")
    if (
        module_name == "test_uvek_steel_recovery_omissions"
        and request.node.originalname == "test_steel_omission_selection_preserves_local_suppliers_and_cached_resource"
    ):
        step = ("review_uvek_steel_39_remaining_residue", "apply_steel_39_remaining_residue_review")
    if (
        module_name == "test_uvek_pilot_ng_heat_market"
        and request.node.originalname == "test_heat_preserves_signed_caller_demand_and_all_supplier_entries"
    ):
        step = ("review_uvek_pilot_ng_heat_market", "apply_pilot_ng_heat_market_review")
    if (
        module_name == "test_uvek_pilot_nitrate_goods"
        and request.node.originalname == "test_material_compositions_require_a_separate_review_for_other_releases"
        and source_version == "3.12"
        and test_row.get("rule_id") == "bp-a04e605696e65e2c"
    ):
        step = ("review_uvek_passenger_car_remaining_312", "apply_passenger_car_remaining_312_review")
    if (
        module_name == "test_uvek_pilot_nitrate_concrete_delivery"
        and request.node.originalname == "test_concrete_delivery_refuses_uninspected_source_versions"
    ):
        step = ("review_uvek_pilot_nitrate_concrete_delivery", "apply_pilot_nitrate_concrete_delivery_review")
    if (
        module_name == "test_uvek_pilot_nitrate_inert39"
        and request.node.originalname == "test_inert39_retains_the_312_recipe_and_exact_selected_profile_entry"
    ):
        step = ("review_uvek_pilot_nitrate_inert39", "apply_pilot_nitrate_inert39_review")
    if (
        module_name == "test_uvek_pilot_fae_routes"
        and request.node.originalname == "test_fae_refuses_uninspected_source_versions"
    ):
        step = ("review_uvek_pilot_fae_routes", "apply_pilot_fae_routes_review")
    if (
        module_name == "test_uvek_pilot_wastewater_routes"
        and request.node.originalname == "test_wastewater_requires_a_separate_review_for_other_versions"
    ):
        step = ("review_uvek_pilot_wastewater_routes", "apply_pilot_wastewater_routes_review")
        if source_version == "3.12" and test_row["rule_id"] == "bp-abc1d07ff55a5bbe":
            step = ("review_uvek_fuels_312_dependencies", "apply_fuels_312_dependencies_review")
        elif source_version == "3.12" and test_row["rule_id"] == "bp-3c10f9aaee8ffe42":
            step = ("review_uvek_passenger_car_remaining_312", "apply_passenger_car_remaining_312_review")
    if (
        module_name == "test_uvek_polymer_carton_39"
        and request.node.originalname == "test_existing_approved_profiles_keep_the_same_full_physical_binding"
    ):
        step = ("review_uvek_polymer_carton_39", "apply_polymer_carton_39_review")
    if (
        module_name == "test_uvek_fuels_39_material_markets"
        and request.node.originalname == "test_prior_nickel_312_selection_and_direct_native_output_are_unchanged"
    ):
        step = ("review_uvek_fuels_39_material_markets", "apply_fuels_39_material_markets_review")
    if (
        module_name == "test_uvek_pulp_heat_energy"
        and request.node.originalname != "test_high_voltage_312_approvals_replay_from_the_ledger"
    ):
        step = ("review_uvek_pulp_heat_energy", "apply_pulp_heat_energy_review")
    if (
        module_name == "test_uvek_passenger_car_direct_312"
        and parameters.get("review_file") != "uvek_passenger_car_quicklime_312_review.json"
    ):
        step = ("review_uvek_hydrogen_train_direct_39", "apply_hydrogen_train_direct_39_review")
    if (
        module_name == "test_uvek_solvent_supply_markets_39"
        and request.node.originalname == "test_older_permissions_keep_physical_suppliers_authority_and_factor"
    ):
        step = ("review_uvek_solvent_supply_markets_39", "apply_solvent_supply_markets_39_review")
    if (
        module_name == "test_uvek_sodium_methoxide_market_39"
        and request.node.originalname == "test_older_38_binding_authority_and_direct_stock_are_preserved"
    ):
        step = ("review_uvek_sodium_methoxide_market_39", "apply_sodium_methoxide_market_39_review")
    if (
        module_name == "test_uvek_deferred_materials"
        and request.node.originalname == "test_restored_material_keeps_signed_quantity_and_uncertainty"
        and test_row.get("rule_id") == "bp-7c580ffe9daa9693"
    ):
        # This archived test targets the former bleached-paper correspondence.
        # The active-route tests separately check the scoped unbleached paper.
        step = ("review_uvek_deferred_materials", "apply_deferred_materials_review")
    elif (
        module_name == "test_uvek_deferred_concrete"
        and request.node.originalname == "test_concrete_market_refuses_uninspected_source_versions"
    ):
        step = ("review_uvek_deferred_concrete", "apply_deferred_concrete_review")
    elif (
        module_name == "test_uvek_deferred_delivered_gas"
        and request.node.originalname == "test_gas_uninspected_source_releases_remain_refused"
    ):
        step = ("review_uvek_deferred_delivered_gas", "apply_deferred_delivered_gas_review")
    if step:
        from uvek_review_helpers import compiled_authoring_stage_resource

        resource = compiled_authoring_stage_resource(*step)
    elif (
        module_name == "test_uvek_msw_markets_39"
        and request.node.originalname == "test_prior_38_root_and_all_its_recipes_stay_unchanged"
    ):
        from uvek_review_helpers import archived_stage_resource

        resource = archived_stage_resource("msw_markets_39")
    elif module_name in {
        "test_uvek_mining_liquid_nitrogen",
        "test_uvek_pilot_nitrate_concrete",
        "test_uvek_pilot_nitrate_operating",
        "test_uvek_truck_tin_38",
        "test_uvek_trucks_five_markets_38",
        "test_uvek_trucks_materials_312",
        "test_uvek_trucks_native_38",
        "test_uvek_trucks_native_40",
        "test_uvek_trucks_native_services_312",
    }:
        from uvek_review_helpers import archived_stage_resource

        resource = archived_stage_resource(module_name.removeprefix("test_uvek_"))
    elif module_name in {
        "test_uvek_primary_aluminium_adapter_38",
        "test_uvek_recycling_materials_38",
        "test_uvek_recycling_ch_38",
    }:
        from uvek_review_helpers import recorded_authoring_resource

        resource = recorded_authoring_resource(request.module.REVIEW)
        if module_name == "test_uvek_recycling_materials_38":
            # At authoring commit 9a99510 these two separately approved
            # inputs did not yet have the later 3.12-only sign reviews.
            inherited = {"bp-1d21220403ae07ee", "bp-bcbdba04b76114f4"}
            for rule in resource["replace"]:
                if rule["id"] in inherited:
                    rule.pop("reference_flow_sign_review")
    elif (
        module_name == "test_uvek_pilot_nitrate_paint"
        and request.node.originalname == "test_paint_requires_a_separate_review_for_other_versions"
        and source_version == "3.12"
        and test_row.get("rule_id") == "bp-0a7001a49cb20a0f"
    ):
        from uvek_review_helpers import recorded_authoring_resource

        from brightpath import DATA_DIR

        review = json.loads((DATA_DIR / "export/uvek_final_energy_models_312_review.json").read_text())
        resource = recorded_authoring_resource(review, rule_ids={test_row["rule_id"]})
    elif hazardous_paint_312 and test_row.get("rule_id") == "bp-e0c46eb6a6d0891b":
        from uvek_review_helpers import recorded_authoring_resource

        from brightpath import DATA_DIR

        review = json.loads((DATA_DIR / "export/uvek_battery_reused_312_review.json").read_text())
        resource = recorded_authoring_resource(review, rule_ids={test_row["rule_id"]})
    elif module_name == "test_uvek_chemical_markets_39":
        resource = request.module.chemical_markets_authoring_resource()
    elif module_name == "test_uvek_chemical_steam_39":
        resource = request.module.chemical_steam_authoring_resource()
    elif module_name == "test_uvek_direct_waste_services_39":
        resource = request.module.direct_waste_authoring_resource()
    elif module_name == "test_uvek_factory_markets_39":
        resource = request.module.factory_markets_authoring_resource()
    elif module_name == "test_uvek_ferrosilicon_last_supplies":
        resource = request.module.ferrosilicon_last_supplies_authoring_resource()
    elif (
        module_name
        in {
            "test_uvek_complete_patch_boundaries",
            "test_uvek_exact_patch_boundaries",
        }
        and request.node.originalname
        == "test_exact_patch_profiles_preserve_stock_uncertainty_and_audit_every_omitted_handoff"
    ):
        # These assertions include the later steel recovery review, which
        # withheld the patch-specific handoffs that the earlier sign snapshot omitted.
        from brightpath.migrations.resources import load_uvek_technosphere_history

        resource = load_uvek_technosphere_history()
    elif use_original_sign_case or module_name in {
        "test_uvek_cdr_312_steel_wastewater",
        "test_uvek_complete_patch_boundaries",
        "test_uvek_exact_patch_boundaries",
        "test_uvek_market_compositions",
        "test_uvek_nutrient_reference_omissions",
        "test_uvek_processing_compositions",
        "test_uvek_sewer_grids",
        "test_uvek_steel_recovery_omissions",
    }:
        # These assertions pin the original service. Later reviews replaced some
        # of its helpers or narrowed its scope; neither changes the old evidence.
        from uvek_review_helpers import reference_sign_review_resource

        resource = reference_sign_review_resource()
    elif module_name in {
        "test_uvek_acetoacetic_acid_39",
        "test_uvek_acid_surfactant_salts_39",
        "test_uvek_ammonium_sulfate_39",
        "test_uvek_argon_liquid_39",
        "test_uvek_battery_chemicals_39",
        "test_uvek_battery_first_materials_39",
        "test_uvek_battery_fluoride_39",
        "test_uvek_battery_native_direct_38",
        "test_uvek_battery_native_direct_39",
        "test_uvek_battery_native_materials_39",
        "test_uvek_battery_three_native_39",
        "test_uvek_ferrosilicon_market",
        "test_uvek_hydrogen_train_ferrosilicon_312",
        "test_uvek_nmc532_battery_312",
        "test_uvek_passenger_car_37_corrections",
    }:
        from uvek_review_helpers import pre_clic_review_resource

        resource = pre_clic_review_resource()
    else:
        from brightpath.migrations.resources import load_uvek_technosphere_history

        resource = load_uvek_technosphere_history()

    def load_archived_resource():
        return resource

    for module in (execution, migration, uvek_import, request.module):
        if hasattr(module, "load_uvek_technosphere_resource"):
            monkeypatch.setattr(module, "load_uvek_technosphere_resource", load_archived_resource)


@pytest.fixture
def unreviewed_uvek_correspondence(monkeypatch):
    """Keep rollback tests independent of real mapping approvals in the review queue."""
    from brightpath.migrations.resources import load_uvek_technosphere_resource

    resource = deepcopy(load_uvek_technosphere_resource())
    rule = next(
        r
        for r in resource["replace"]
        if r["source"]["name"] == "market for electricity, low voltage" and r["source"]["location"] == "CH"
    )
    rule["reference_flow_sign_review"] = {
        "status": "unresolved",
        "reason": "Synthetic unreviewed correspondence for transactional rollback verification.",
        "evidence": ["Synthetic test fixture; the packaged electricity mapping remains unchanged."],
    }
    monkeypatch.setattr("brightpath.background.execution.load_uvek_technosphere_resource", lambda: resource)
    return deepcopy(rule["source"])


@pytest.fixture
def fixed_simapro_clock(monkeypatch):
    """Keep export timestamps constant when comparing repeated renders."""

    class FixedDatetime(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 1, 1, tzinfo=tz)

    monkeypatch.setattr("brightpath.formats.simapro_csv.datetime.datetime", FixedDatetime)


@pytest.fixture
def migration_resource():
    """Provide an independent synthetic shared-schema resource."""
    from brightpath.migrations.schema import intern_review

    target = {"name": "Target", "reference product": "product", "location": "CH", "unit": "kilogram"}
    result = {
        "schema": "brightpath.migration",
        "schema_version": 3,
        "name": "synthetic-crosswalk",
        "axis": "technosphere",
        "status": "active",
        "reverse_policy": "explicit_only",
        "source_profiles": [{"family": "ecoinvent", "version": "3.12", "system_model": "cutoff"}],
        "target_profile": {"family": "uvek", "version": "2025", "system_model": "cutoff"},
        "replace": [],
        "disaggregate": [],
        "delete": [],
        "recipes": {},
        "reviews": {},
        "coverage": {"source_identities": 3, "mapped_identities": 2, "unresolved_identities": 1},
        "custom_metadata": {"preserved": True},
    }
    review = intern_review(result, {"rationale": "Synthetic review", "limitations": ["Geographic proxy"]})
    rule = {
        "id": "synthetic-a",
        "source": {**target, "name": "Source", "custom_field": [1, 2]},
        "target": target,
        "confidence": 0.5,
        "mapping_method": "review",
        "review_ref": review,
        "conversion_factor": 0.1,
    }
    result["replace"] = [rule, {**deepcopy(rule), "id": "synthetic-b", "source": {**rule["source"], "location": "RER"}}]
    return result
