// Both index families answer by the reader's transaction. index_scan rechecks every id against the table,
// so an id the index wrongly ADDS is hidden downstream; each check here is one where a wrong index answer DROPS a row.
// Rows sit past row_group_size (1024), as in test_index_delete_horizon.

#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <catch2/generators/catch_generators.hpp>

#include <components/cursor/cursor.hpp>
#include <components/physical_plan/operators/operator_create_index_backfill.hpp>

#include <sstream>
#include <string>
#include <string_view>

using namespace components;
using namespace components::cursor;

namespace {

    constexpr unsigned kSeedRows = 2000;

    cursor_t_ptr
    run(otterbrix::wrapper_dispatcher_t* dispatcher, otterbrix::session_id_t& session, const std::string& sql) {
        return dispatcher->execute_sql(session, sql);
    }

    cursor_t_ptr run(otterbrix::wrapper_dispatcher_t* dispatcher, const std::string& sql) {
        auto session = otterbrix::session_id_t();
        return dispatcher->execute_sql(session, sql);
    }

    std::string by_id(int64_t id) { return "SELECT id FROM mvcc.t WHERE id = " + std::to_string(id) + ";"; }

    size_t rows_of(const cursor_t_ptr& cursor) {
        REQUIRE(cursor->is_success());
        return cursor->size();
    }

    std::string create_index(const std::string& method) {
        return "CREATE INDEX mvcc_t_id ON mvcc.t" + method + " (id);";
    }

    void seed_rows(otterbrix::wrapper_dispatcher_t* dispatcher) {
        std::stringstream seed;
        seed << "INSERT INTO mvcc.t (id, v) VALUES ";
        for (unsigned row = 0; row < kSeedRows; ++row) {
            seed << "(" << row << ", " << row << ")" << (row + 1 == kSeedRows ? ";" : ", ");
        }
        REQUIRE(run(dispatcher, seed.str())->is_success());
    }

    void require_index_scan(otterbrix::wrapper_dispatcher_t* dispatcher) {
        auto plan = run(dispatcher, "EXPLAIN " + by_id(1500));
        REQUIRE(plan->is_success());
        std::string text;
        for (size_t row = 0; row < plan->size(); ++row) {
            auto cell = plan->get<std::string_view>(0, row);
            REQUIRE_FALSE(cell.has_error());
            text += std::string(cell.value());
        }
        INFO("every probe must read through the index:\n" << text);
        REQUIRE(text.find("Index Scan") != std::string::npos);
    }

    // `method`: "" for the ordered family, " USING hash" for the hashed one.
    void prepare(otterbrix::wrapper_dispatcher_t* dispatcher, const std::string& method) {
        REQUIRE(run(dispatcher, "CREATE SCHEMA mvcc;")->is_success());
        REQUIRE(run(dispatcher, "CREATE TABLE mvcc.t (id bigint, v bigint);")->is_success());
        REQUIRE(run(dispatcher, create_index(method))->is_success());
        seed_rows(dispatcher);
        require_index_scan(dispatcher);
    }

} // namespace

TEST_CASE("integration::cpp::index_mvcc::rollback_to") {
    const std::string method = GENERATE(as<std::string>{}, "", " USING hash");
    INFO("CREATE INDEX ..." << method);
    auto config = test_create_config(integration_fixture_path("test_index_mvcc/rollback_to"));
    test_clear_directory(config);
    config.log.level = log_t::level::off;
    test_spaces space(config);
    auto* dispatcher = space.dispatcher();
    prepare(dispatcher, method);

    auto session = otterbrix::session_id_t();
    REQUIRE(run(dispatcher, session, "BEGIN;")->is_success());

    SECTION("a delete after the savepoint") {
        REQUIRE(run(dispatcher, session, "SAVEPOINT s;")->is_success());
        REQUIRE(run(dispatcher, session, "DELETE FROM mvcc.t WHERE id = 1500;")->is_success());
        REQUIRE(rows_of(run(dispatcher, session, by_id(1500))) == 0);
        REQUIRE(run(dispatcher, session, "ROLLBACK TO s;")->is_success());

        INFO("the index must give the row back to the transaction");
        CHECK(rows_of(run(dispatcher, session, by_id(1500))) == 1);
        REQUIRE(run(dispatcher, session, "COMMIT;")->is_success());
        INFO("and the commit must not carry the undone delete");
        CHECK(rows_of(run(dispatcher, by_id(1500))) == 1);
    }

    SECTION("a delete of an own insert from before the savepoint") {
        REQUIRE(run(dispatcher, session, "INSERT INTO mvcc.t (id, v) VALUES (5000, 5000);")->is_success());
        REQUIRE(run(dispatcher, session, "SAVEPOINT s;")->is_success());
        REQUIRE(run(dispatcher, session, "DELETE FROM mvcc.t WHERE id = 5000;")->is_success());
        REQUIRE(run(dispatcher, session, "ROLLBACK TO s;")->is_success());

        INFO("the insert must keep its entry");
        CHECK(rows_of(run(dispatcher, session, by_id(5000))) == 1);
        REQUIRE(run(dispatcher, session, "COMMIT;")->is_success());
        CHECK(rows_of(run(dispatcher, by_id(5000))) == 1);
    }
}

// VACUUM's CHECKPOINT round rebuilds an index only for a table it compacts, and an open snapshot or writer keeps the
// table's versions above the watermark: the sweep alone acts on the index here.
TEST_CASE("integration::cpp::index_mvcc::vacuum") {
    const std::string method = GENERATE(as<std::string>{}, "", " USING hash");
    INFO("CREATE INDEX ..." << method);
    auto config = test_create_config(integration_fixture_path("test_index_mvcc/vacuum"));
    test_clear_directory(config);
    config.log.level = log_t::level::off;
    test_spaces space(config);
    auto* dispatcher = space.dispatcher();
    prepare(dispatcher, method);

    SECTION("an older snapshot") {
        auto reader = otterbrix::session_id_t();
        REQUIRE(run(dispatcher, reader, "BEGIN;")->is_success());
        REQUIRE(rows_of(run(dispatcher, reader, by_id(1500))) == 1);

        REQUIRE(run(dispatcher, "DELETE FROM mvcc.t WHERE id = 1500;")->is_success());
        REQUIRE(run(dispatcher, "VACUUM;")->is_success());

        INFO("control, unindexed: the reader's snapshot still owns the row");
        REQUIRE(rows_of(run(dispatcher, reader, "SELECT id FROM mvcc.t WHERE v = 1500;")) == 1);
        INFO("the delete is above the watermark the reader holds: its entry must survive the sweep");
        CHECK(rows_of(run(dispatcher, reader, by_id(1500))) == 1);
        REQUIRE(run(dispatcher, reader, "COMMIT;")->is_success());
        CHECK(rows_of(run(dispatcher, by_id(1500))) == 0);
    }

    SECTION("an open writer") {
        auto writer = otterbrix::session_id_t();
        REQUIRE(run(dispatcher, writer, "BEGIN;")->is_success());
        REQUIRE(run(dispatcher, writer, "INSERT INTO mvcc.t (id, v) VALUES (5000, 5000);")->is_success());
        REQUIRE(run(dispatcher, writer, "DELETE FROM mvcc.t WHERE id = 1600;")->is_success());

        REQUIRE(run(dispatcher, "VACUUM;")->is_success());

        INFO("the writer's pending insert is alive: the sweep must not take it");
        CHECK(rows_of(run(dispatcher, writer, by_id(5000))) == 1);
        REQUIRE(run(dispatcher, writer, "ROLLBACK;")->is_success());
        INFO("its pending delete is alive too: rolled back, the row must still be indexed");
        CHECK(rows_of(run(dispatcher, by_id(1600))) == 1);
    }
}

// A reader of the new index starts after the builder: a delete the builder sees, every reader sees
TEST_CASE("integration::cpp::index_mvcc::backfill") {
    const std::string method = GENERATE(as<std::string>{}, "", " USING hash");
    INFO("CREATE INDEX ..." << method);
    auto config = test_create_config(integration_fixture_path("test_index_mvcc/backfill"));
    test_clear_directory(config);
    config.log.level = log_t::level::off;
    test_spaces space(config);
    auto* dispatcher = space.dispatcher();
    REQUIRE(run(dispatcher, "CREATE SCHEMA mvcc;")->is_success());
    REQUIRE(run(dispatcher, "CREATE TABLE mvcc.t (id bigint, v bigint);")->is_success());
    seed_rows(dispatcher);
    const std::string some_rows = "DELETE FROM mvcc.t WHERE id >= 1500 AND id < 1510;";
    constexpr uint64_t kSomeRows = 10;
    const auto fed_by = [&](otterbrix::session_id_t& session) {
        const auto before = components::operators::create_index_backfill_rows();
        REQUIRE(run(dispatcher, session, create_index(method))->is_success());
        return components::operators::create_index_backfill_rows() - before;
    };

    SECTION("a committed delete") {
        REQUIRE(run(dispatcher, some_rows)->is_success());
        auto builder = otterbrix::session_id_t();
        CHECK(fed_by(builder) == kSeedRows - kSomeRows);
        require_index_scan(dispatcher);
        CHECK(rows_of(run(dispatcher, by_id(1505))) == 0);
        CHECK(rows_of(run(dispatcher, by_id(1510))) == 1);
    }

    SECTION("a rolled-back insert") {
        auto writer = otterbrix::session_id_t();
        REQUIRE(run(dispatcher, writer, "BEGIN;")->is_success());
        REQUIRE(run(dispatcher, writer, "INSERT INTO mvcc.t (id, v) VALUES (5000, 5000), (5001, 5001);")->is_success());
        REQUIRE(run(dispatcher, writer, "ROLLBACK;")->is_success());
        auto builder = otterbrix::session_id_t();
        CHECK(fed_by(builder) == kSeedRows);
        require_index_scan(dispatcher);
        CHECK(rows_of(run(dispatcher, by_id(5000))) == 0);
    }

    SECTION("the builder's own delete") {
        auto builder = otterbrix::session_id_t();
        REQUIRE(run(dispatcher, builder, "BEGIN;")->is_success());
        REQUIRE(run(dispatcher, builder, some_rows)->is_success());
        CHECK(fed_by(builder) == kSeedRows - kSomeRows);
        CHECK(rows_of(run(dispatcher, builder, by_id(1505))) == 0);
        CHECK(rows_of(run(dispatcher, builder, by_id(1510))) == 1);
        REQUIRE(run(dispatcher, builder, "COMMIT;")->is_success());
        require_index_scan(dispatcher);
        CHECK(rows_of(run(dispatcher, by_id(1505))) == 0);
    }

    SECTION("another transaction's pending delete") {
        auto writer = otterbrix::session_id_t();
        REQUIRE(run(dispatcher, writer, "BEGIN;")->is_success());
        REQUIRE(run(dispatcher, writer, some_rows)->is_success());
        auto builder = otterbrix::session_id_t();
        INFO("the delete may still roll back: the rows stay indexed");
        CHECK(fed_by(builder) == kSeedRows);
        REQUIRE(run(dispatcher, writer, "ROLLBACK;")->is_success());
        require_index_scan(dispatcher);
        CHECK(rows_of(run(dispatcher, by_id(1505))) == 1);
    }
}
