project(services)

set( ${PROJECT_NAME}_HEADERS
    # wal
    wal/base.hpp
)

set(${PROJECT_NAME}_SOURCES
        dev_pump.cpp

    # collection
        collection/executor.cpp

        collection/view_definition.cpp
        collection/explain/explain_plan.cpp
        collection/explain/renderer_postgres.cpp

    # disk
        disk/agent_disk.cpp
        disk/catalog_template.cpp
        disk/manager_disk.cpp
        disk/manager_disk_io.cpp
        disk/manager_disk_bootstrap.cpp
        disk/manager_disk_ddl.cpp
        disk/manager_disk_resolve.cpp
        disk/manager_disk_storage.cpp
        disk/table_replay.cpp
        disk/manager_disk_offer.cpp
        disk/oid_reservation.cpp
        disk/oid_free_set.cpp

    # dispatcher
       dispatcher/dispatcher.cpp
       dispatcher/registry_changes.cpp
       dispatcher/enrich_logical_plan.cpp
       dispatcher/resolve_type.cpp
       dispatcher/resolve_arithmetic.cpp
       dispatcher/resolve_function.cpp
       dispatcher/validate_logical_plan.cpp
       dispatcher/validation/schema.cpp
       dispatcher/validation/context.cpp
       dispatcher/validation/resolve_expression.cpp
       dispatcher/validation/parameter_types.cpp

    # engine
        engine/engine.cpp

    # index
        index/bitcask_index_disk.cpp
        index/disk_hash_table.cpp
        index/btree_index_disk.cpp
        index/btree_record_codec.cpp
        index/bitcask_index_agent.cpp
        index/btree_index_agent.cpp
        index/btree_txn_log.cpp
        index/manager_index.cpp
        index/index_rebuild_driver.cpp
        index/index_types.cpp

    # wal
        wal/wal_binary.cpp
        wal/wal_page.cpp
        wal/wal_page_writer.cpp
        wal/wal_page_reader.cpp
        wal/manager_wal_replicate.cpp
        wal/wal.cpp
        wal/wal_reader.cpp
)

add_library(otterbrix_${PROJECT_NAME}
        ${${PROJECT_NAME}_HEADERS}
        ${${PROJECT_NAME}_SOURCES}
)

add_library(otterbrix::${PROJECT_NAME} ALIAS otterbrix_${PROJECT_NAME})

set_property(TARGET otterbrix_${PROJECT_NAME} PROPERTY EXPORT_NAME ${PROJECT_NAME})

target_link_libraries(
        otterbrix_${PROJECT_NAME} PRIVATE
        otterbrix::casts
        otterbrix::operators
        otterbrix::date
        otterbrix::file
        otterbrix::table
        otterbrix::types
        otterbrix::context
        otterbrix::physical_plan
        otterbrix::physical_plan_generator
        otterbrix::storage
        otterbrix::catalog
        otterbrix::cursor
        otterbrix::session
        otterbrix::planner
        otterbrix::sql
        otterbrix::index
        otterbrix::b_plus_tree
        otterbrix::log
        otterbrix::logical_plan
        otterbrix::locks

        absl::crc32c
        absl::int128
        absl::flat_hash_map
        absl::node_hash_map
        actor-zeta::actor-zeta
        Boost::boost
        spdlog::spdlog
)

target_include_directories(
        otterbrix_${PROJECT_NAME}
        PUBLIC
        ${CMAKE_SOURCE_DIR}
)

if (DEV_MODE)
    add_definitions(-DDEV_MODE)
    add_subdirectory(disk/tests)
    add_subdirectory(dispatcher/tests)
    add_subdirectory(engine/tests)
    add_subdirectory(index/tests)
    add_subdirectory(wal/tests)
endif()
