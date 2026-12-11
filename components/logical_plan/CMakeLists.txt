project(logical_plan CXX)

set(SOURCE_${PROJECT_NAME}
        forward.cpp
        execution_plan.cpp
        effective_table_oid.cpp
        node.cpp
        node_aggregate.cpp
        node_alter_column.cpp
        node_alter_table.cpp
        node_check_constraint.cpp
        node_fk_check.cpp
        node_fk_cascade.cpp
        node_sequence.cpp
        node_dynamic_cascade_delete.cpp
        node_register_udf.cpp
        node_unregister_udf.cpp
        node_register_cast.cpp
        node_transaction.cpp
        node_catalog_resolve.cpp
        detached_block.cpp
        node_allocate_oids.cpp
        node_checkpoint.cpp
        node_create_collection.cpp
        node_create_constraint.cpp
        node_create_database.cpp
        node_create_schema.cpp
        node_create_index.cpp
        node_create_macro.cpp
        node_create_matview.cpp
        node_create_sequence.cpp
        node_create_type.cpp
        node_create_view.cpp
        node_cursor.cpp
        node_refresh_matview.cpp
        node_data.cpp
        node_delete.cpp
        node_drop.cpp
        node_function.cpp
        node_group.cpp
        node_having.cpp
        node_insert.cpp
        node_insert_on_conflict.cpp
        node_join.cpp
        node_limit.cpp
        node_match.cpp
        node_select.cpp
        node_sort.cpp
        node_union.cpp
        node_window.cpp
        node_recursive_cte.cpp
        node_remote.cpp
        node_cte_scan.cpp
        node_update.cpp
        node_set_setting.cpp
        node_prepare.cpp
        node_execute.cpp
        node_deallocate.cpp
        node_vacuum.cpp
        param_storage.cpp
)

add_library(otterbrix_${PROJECT_NAME}
        ${SOURCE_${PROJECT_NAME}}
)

add_library(otterbrix::${PROJECT_NAME} ALIAS otterbrix_${PROJECT_NAME})

set_property(TARGET otterbrix_${PROJECT_NAME} PROPERTY EXPORT_NAME ${PROJECT_NAME})

target_link_libraries(
        otterbrix_${PROJECT_NAME} PUBLIC
        otterbrix::types
        otterbrix::expressions
        otterbrix::table
        otterbrix::catalog
        otterbrix::casts

        absl::int128
        Boost::boost
)

target_include_directories(
        otterbrix_${PROJECT_NAME}
        PUBLIC
)
