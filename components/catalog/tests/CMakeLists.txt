project(test_catalog)

add_definitions(-DDEV_MODE)

set(${PROJECT_NAME}_SOURCES
        # V4 migration: catalog state is owned by manager_disk_t (pg_catalog.* tables).
        # Read-side coverage lives in services/disk/tests (resolve / DDL) and
        # services/dispatcher/tests (catalog_view_t / validate). Per-component tests here
        # cover only the structural primitives.
        test_identity_primitives.cpp
        test_oids.cpp
        test_system_schemas.cpp
        test_type_spec_roundtrip.cpp
        test_default_spec_roundtrip.cpp
        test_catalog_golden_bytes.cpp
        test_pg_attribute_mvcc_columns.cpp
        test_oid_csv_channel.cpp
        test_type_spec_error_channel.cpp
        test_type_spec_encoder_domains.cpp
        test_prorettype_channel.cpp
        test_proargmatchers_channel.cpp
        test_proc_arguments.cpp
        test_constraint_write_gate.cpp
        test_cascade_plan_steps.cpp
        test_settings.cpp
        test_session_settings.cpp
)

add_executable(${PROJECT_NAME} ${${PROJECT_NAME}_SOURCES})

target_link_libraries(
        ${PROJECT_NAME} PRIVATE
        otterbrix::catalog
        otterbrix::services
        otterbrix::table

        absl::int128
        actor-zeta::actor-zeta
        Boost::boost
        Catch2::Catch2WithMain
)

include(CTest)
include(Catch)
catch_discover_tests(${PROJECT_NAME})
