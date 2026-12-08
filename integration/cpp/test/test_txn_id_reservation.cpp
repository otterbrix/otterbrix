#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>

#include <components/cursor/cursor.hpp>
#include <components/table/row_version_manager.hpp>
#include <services/disk/oid_reservation.hpp>

#include <cstdint>
#include <string>

TEST_CASE("integration::cpp::txn_id_reservation") {
    auto config = test_create_config(integration_fixture_path("test_txn_id_reservation"));
    test_clear_directory(config);
    config.log.level = log_t::level::off;
    auto resource = core::pmr::otterbrix_resource();

    const auto statement = [&](const std::string& sql) {
        test_spaces space(config);
        auto session = otterbrix::session_id_t();
        auto cursor = space.dispatcher()->execute_sql(session, sql);
        REQUIRE(cursor->is_success());
    };
    const auto reserved = [&] {
        auto bound = services::disk::read_txn_id_reservation(&resource, config.disk.path);
        REQUIRE_FALSE(bound.has_error());
        return bound.value();
    };

    statement("CREATE TABLE t (id BIGINT);");
    const auto first = reserved();
    REQUIRE(first > components::table::TRANSACTION_ID_START);

    INFO("the restart's first transaction takes an id at the old bound, so it reserves the next block");
    statement("INSERT INTO t VALUES (1);");
    CHECK(reserved() == first + services::disk::TXN_ID_RESERVATION_BLOCK);
}
