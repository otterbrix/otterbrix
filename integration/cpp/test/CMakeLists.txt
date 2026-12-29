project(test_otterbrix)

add_definitions(-DDEV_MODE)

set( ${PROJECT_NAME}_SOURCES
        test_instances.cpp
        test_engine_startup_refusal.cpp
        test_engine_logs.cpp
        test_engine_shutdown.cpp
        test_function_registry_per_engine.cpp
        test_builtin_unregister.cpp
        test_pmr_abi.cpp
        test_pmr_abi_sanitizer_host.cpp
        test_collection.cpp
        test_collection_logical_plan.cpp
        test_collection_sql.cpp
        test_explain.cpp
        test_index.cpp
        test_insert.cpp
        test_delete_column_pruning.cpp
        test_index_create_failure.cpp
        test_index_key_type_gate.cpp
        test_kernel_type_reachability.cpp
        test_decimal_multiply.cpp
        test_derived_column_names.cpp
        test_catalog_scan_cost.cpp
        test_log_laziness.cpp
        test_index_mirror_gate.cpp
        test_insert_type_promotion.cpp
        test_string_literal.cpp
        test_index_key_binding.cpp
        test_s3_commit_scaling.cpp
        test_s3_cleanup_scaling.cpp
        test_index_flush_scope.cpp
        test_ssb_load_scaling.cpp
        test_insert_scaling.cpp
        test_scan_pin_scope.cpp
        test_string_projection.cpp
        test_constraint_write_paths.cpp
        test_check_constraint_ddl.cpp
        test_index_bootstrap_failure.cpp
        test_catalog_write_refusal.cpp
        test_catalog_delete_refusal.cpp
        test_drop_cascade_lost_row.cpp
        test_catalog_read_refusal.cpp
        test_udf_refusal_registry_state.cpp
        test_oid_alloc_refusal.cpp
        test_accumulate_refusal.cpp
        test_wal_write_refusal.cpp
        test_shutdown_checkpoint_refusal.cpp
        test_index_unfinished_bootstrap.cpp
        test_index_flush_refusal.cpp
        test_index_type_persistence.cpp
        test_index_threshold_config.cpp
        test_index_txn_log_routing.cpp
        test_index_read_through_agent.cpp
        test_index_concurrent_merge.cpp
        test_index_fetch_visibility.cpp
        test_index_scan_limit_cap.cpp
        test_index_delete_horizon.cpp
        test_index_mvcc.cpp
        test_txn_id_reservation.cpp
        test_index_agent_owns_hash_storage.cpp
        test_index_ordered_read_through_agent.cpp
        test_index_rebuild_crash.cpp
        test_index_stale_after_compact.cpp
        test_vacuum_index_rebuild.cpp
        test_checkpoint_rebuild_before_truncate.cpp
        test_auto_checkpoint_rebuild_refusal.cpp
        test_commit_discard_horizon.cpp
        test_maintenance_wiring_refusal.cpp
        test_ddl_commit_marker_after_drain.cpp
        test_index_rebuild_live_snapshot.cpp
        test_checkpoint_rebuild_snapshot.cpp
        test_dml_dictionary_rowids.cpp
        test_persistence_gaps.cpp
        test_auto_checkpoint_fires_on_threshold.cpp
        test_wal_address_always_wired.cpp
        test_replay_floor_reopen.cpp
        test_delete_floor_resurrection.cpp
        test_delete_row_windows.cpp
        test_index_scan_compact_race.cpp
        test_index_stale_window_measure.cpp
        test_index_stale_window_refusal.cpp
        test_drop_under_cursor.cpp
        test_wal_storage_namespace_dirs.cpp
        test_null_persistence.cpp
        test_struct_null_field_read.cpp
        test_append_pin_lifetime.cpp
        test_gather_string_lifetime.cpp
        test_fk_cascade_row_identity.cpp
        test_fk_arity_mismatch.cpp
        test_fk_omitted_ref_columns.cpp
        test_fk_parent_column_drop.cpp
        test_fk_default_column.cpp
        test_fk_positions_after_drop.cpp
        test_check_expr_unenforceable.cpp
        test_inline_constraints.cpp
        test_constraint_entry_lost_target.cpp
        test_check_row_without_expression.cpp
        test_hand_built_constraints.cpp
        test_created_oid.cpp
        test_oid_reuse.cpp
        test_fk_cascade_unknown_action.cpp
        test_fk_cascade_parent_index_width.cpp
        test_constraint_unresolvable_target.cpp
        test_declared_key_conkey_loss.cpp
        test_resolve_constraint_unresolved_table.cpp
        test_text_column_storage.cpp
        test_update.cpp
        test_wal_pool.cpp
        test_crash_before_first_checkpoint_matrix.cpp
        test_wal_span_crash_recovery.cpp
        test_persistence.cpp
        test_alter_drop_column_positions.cpp
        test_vacuum_drop_column_seal_refusal.cpp
        test_ddl_in_transaction.cpp
        test_cursor_under_concurrent_ddl.cpp
        test_insert_on_conflict.cpp
        test_alter_rename_column.cpp
        test_alter_rename_column_collisions.cpp
        test_alter_missing_column.cpp
        test_wal_nested_payload_replay.cpp
        test_wal_operation_parts.cpp
        test_type_spec_write_gate.cpp
        test_wide_integer_literal.cpp
        test_decimal_literal_exactness.cpp
        test_uuid_cursor_roundtrip.cpp
        test_insert_param_column_routing.cpp
        test_insert_param_retype_preserves_cells.cpp
        test_select_missing_table_refusal.cpp
        test_unresolved_target_dml_refusal.cpp
        test_fk_cascade_set_default_specs.cpp
        test_pipeline_context_move.cpp
        test_delete_affected_count.cpp
        test_dml_affected_rows.cpp
        test_insert_positional_values.cpp
        test_dml_without_columns.cpp
        test_create_in_missing_database.cpp
        test_schema_level.cpp
        test_information_schema.cpp
        test_set_config.cpp
        test_transaction_access.cpp
        test_insert_default_cells.cpp
        test_pg_attrdef.cpp
        test_pg_key_columns.cpp
        test_constraint_names.cpp
        test_constraint_views.cpp
        test_pg_catalog_views.cpp
        test_engine_state.cpp
        test_reg_types.cpp
        test_roles.cpp
        test_current_place.cpp
        test_remote_databases.cpp
        test_connection_names.cpp
        test_remote_ddl.cpp
        test_not_null.cpp
        test_host_transactions.cpp
        test_close_session.cpp
        test_udf_cast_in_block.cpp
        test_streaming_cursor.cpp
        test_limit_stops_its_source.cpp
        test_describe.cpp
        test_host_pushdown.cpp
        test_host_multi_backend.cpp
        test_decorrelation.cpp
        test_long_string_literal.cpp
        test_tinyint_numeric_cast.cpp
        test_oid_type.cpp
        test_alter_add_column_reads.cpp
        test_alter_add_column_types.cpp
        test_typed_null_without_storage.cpp
        test_matview_null_column.cpp
        test_computed_drop_complex_type.cpp
        test_multiple_primary_keys.cpp
        test_sql_features.cpp
        test_window.cpp
        test_unique_constraint_operator.cpp
        test_lateral_join_type_mismatch.cpp
        test_index_scan_runtime_key.cpp
        test_create_index_backfill_batched.cpp
        test_create_index_catchup_refusal.cpp
        test_create_index_inflight_dml.cpp
        test_create_index_backfill_addressing.cpp
        test_index_stale_marker_crash.cpp
        test_row_id_reuse_crash.cpp
        test_txn_id_reuse_replay.cpp
        test_correctness_bugs.cpp
        test_order_by_expressions.cpp
        test_order_by_nulls.cpp
        test_arithmetic_type_guards.cpp
        test_array_empty_literal.cpp
        test_like_type_guards.cpp
        test_unary_plus.cpp
        test_multi_database_isolation.cpp
        test_view_expansion.cpp
        test_view_binding.cpp
        test_statement_shape_refusal.cpp
        test_index_null_correctness.cpp
        test_aggregate_filter.cpp
        test_dispatcher_watchdog_log.cpp
        test_null_three_valued_logic.cpp
        test_null_arithmetic.cpp
        test_null_aggregates.cpp
        test_null_deep_path.cpp
        test_null_array_element.cpp
        test_null_comparison.cpp
        test_null_predicate_3vl.cpp
        test_convert_tz.cpp
        test_datetime_literals.cpp
        test_copy_from.cpp
        test_catalog_compat.cpp
        test_datetime_functions.cpp
        test_string_functions.cpp
        test_math_functions.cpp
        test_aggregate_functions.cpp
        test_formatting_functions.cpp
        test_array_functions.cpp
        test_comparison_functions.cpp
        test_enum_functions.cpp
        test_uuid.cpp
        test_null_case_3vl.cpp
        test_null_semantics_matrix.cpp
        test_production_scenarios.cpp
        test_join.cpp
        test_extension_source.cpp
        test_host_tables.cpp
        test_host_name_resolution.cpp
        test_join_raw.cpp
        test_name_resolution.cpp
        test_connections.cpp
        test_udfs.cpp
        test_register_cast.cpp
        test_batch_execution.cpp
        test_table_function.cpp
        test_lateral_subquery.cpp
        test_group_by_node_data.cpp
        test_group_cardinality.cpp
        test_group_operator_contracts.cpp
        test_arithmetic.cpp
        test_clean_break_startup.cpp
        test_column_projection.cpp
        test_computed_schema.cpp
        test_pushdown_filter.cpp
        test_cte_pushdown.cpp
        test_subqueries.cpp
        test_hash_join.cpp
        test_star_join_e2e.cpp
        test_returning.cpp
        test_delete_using_returning_allocations.cpp
        test_dictionary_input_allocations.cpp
        test_expression_matrix.cpp
        test_group_by_expressions.cpp
        test_parser_extension.cpp
        test_engine_lifecycle.cpp
        test_parameterized_queries.cpp
        test_prepare.cpp
        test_list_array.cpp
        test_quantified.cpp
        test_lost_wakeup_streaming.cpp
        test_lost_wakeup_realpath.cpp
        test_bounded_execution.cpp
        test_streaming_dml.cpp
        test_streaming_match.cpp
        test_streaming_index_scan.cpp
        test_index_oid_selection.cpp
        test_streaming_join.cpp
        test_autocommit.cpp
        test_savepoint.cpp
        test_transaction_status.cpp
        test_empty_statement_transaction.cpp
        test_sqlstate_codes.cpp
        test_session_settings.cpp
        test_parse_error_position.cpp
        test_streaming_ddl_leaf.cpp
        test_streaming_recursive_cte.cpp
        test_large_aggregate_dml.cpp
        test_stacked_constraints.cpp
        test_unique_constraint_e2e.cpp
        test_bounded_dml_flush.cpp
        test_aggregate_pushdown_e2e.cpp
        test_clause_answers.cpp
        test_disk_pushdown.cpp
        test_pushdown_traffic.cpp
        test_jsonb_support.cpp
        test_select_intermediate.cpp
        test_empty_result_schema.cpp
        test_create_table_duplicate.cpp
        test_create_table_with_options.cpp
        test_alter_drop_constraint.cpp
        test_drop_default_restrict.cpp
        test_drop_index_repeat.cpp
        test_drop_restrict_deptype.cpp
        test_fixture_root_qualification.cpp
        test_pg_catalog_dml_guard.cpp
        test_pg_catalog_read.cpp
        test_catalog_name_uniqueness.cpp
        test_unqualified_name_ambiguity.cpp
        test_rollback_freezes_checkpoint.cpp
        test_wal_replay_rowid_drift.cpp
        test_recovery_hold.cpp
        test_constant_aggregates.cpp
        test_avg_sum_widening.cpp
        test_join_key_width.cpp
        test_explain_host_plan.cpp
        test_undefined_side_key.cpp
        test_param_fold_and_limit_bounds.cpp

        concurrency/concurrency.cpp
        concurrency/test_visibility.cpp
        concurrency/test_row_conflicts.cpp
        concurrency/test_constraints.cpp
        concurrency/test_ddl.cpp
        concurrency/test_savepoint.cpp

        # TODO: casts for dynamic schema
        # stress tests with sanitizer are incredibly slow
        # $<$<NOT:$<BOOL:${ENABLE_ASAN}>>:stress_test_sql_features.cpp>
)

add_executable(${PROJECT_NAME} ${${PROJECT_NAME}_SOURCES})

set_source_files_properties(test_pmr_abi_sanitizer_host.cpp
                            PROPERTIES COMPILE_DEFINITIONS "_ADDRESS_SANITIZER=1;OTTERBRIX_TSAN_ENABLED")

# GCC 14 reports maybe-uninitialized on param_storage temporaries in inlined copies here;
# suppress -Werror for this file without altering the allocation counts it measures.
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL 14
   AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS 15)
    set_source_files_properties(test_delete_using_returning_allocations.cpp
                                PROPERTIES COMPILE_OPTIONS "-Wno-error=maybe-uninitialized")
endif()

# The fixture-root guard scans this directory's sources at run time; it needs to know where
# they are. PRIVATE and not a header constant: the path is a property of THIS build.
target_compile_definitions(${PROJECT_NAME} PRIVATE INTEGRATION_TEST_SOURCE_DIR="${CMAKE_CURRENT_SOURCE_DIR}")

target_link_libraries(
        ${PROJECT_NAME} PRIVATE

        cpp_otterbrix
        non_thread_scheduler

        otterbrix::demo_extension
        otterbrix::test_generaty
        otterbrix::log
        otterbrix::cursor
        otterbrix::session
        otterbrix::services
        otterbrix::planner
        otterbrix::locks

        spdlog::spdlog
        #CONAN_PKG::date
        Catch2::Catch2WithMain
        absl::crc32c
        absl::int128
        benchmark::benchmark
        actor-zeta::actor-zeta
        Boost::boost
        fmt::fmt
        #CONAN_PKG::libcurl
        #libbacktrace::libbacktrace

)

include(CTest)
include(Catch)
# TODO: proper timeout config for ASAN & TSAN
# ctest --timeout cannot lower an explicit TIMEOUT property, so the cap is a configure-time knob
set(OTTERBRIX_TEST_TIMEOUT 1800 CACHE STRING "per-test ctest timeout, seconds")
catch_discover_tests(${PROJECT_NAME} PROPERTIES TIMEOUT ${OTTERBRIX_TEST_TIMEOUT})

# Profiling binary for arithmetic
add_executable(profile_arithmetic profile_arithmetic.cpp)
target_link_libraries(profile_arithmetic PRIVATE
        cpp_otterbrix
        otterbrix::test_generaty
        otterbrix::log
        otterbrix::cursor
        otterbrix::session
        otterbrix::services
        otterbrix::locks
        spdlog::spdlog
        Catch2::Catch2
        absl::crc32c
        absl::int128
        benchmark::benchmark
        actor-zeta::actor-zeta
        Boost::boost
        fmt::fmt
)

# Storage-cost measurement harness. Deliberately NOT a
# Catch2 test and NOT registered with CTest: it prints numbers and asserts
# nothing, so a slow machine can never turn it red.
add_executable(measure_storage_costs measure_storage_costs.cpp)
target_link_libraries(measure_storage_costs PRIVATE
        cpp_otterbrix
        otterbrix::test_generaty
        otterbrix::log
        otterbrix::cursor
        otterbrix::session
        otterbrix::services
        otterbrix::planner
        otterbrix::locks
        spdlog::spdlog
        Catch2::Catch2
        absl::crc32c
        absl::int128
        benchmark::benchmark
        actor-zeta::actor-zeta
        Boost::boost
        fmt::fmt
)
