// A LIMIT whose window is full ends its input, as PostgreSQL 18's ExecLimit does: the scan below it is left before its
// end and its cursor closed, after the write when one is above. A write above the LIMIT, and a sort or an aggregate
// below it, still see every row they need.

#include "host_fixture.hpp"

#include <components/sql/parser/parser.h>
#include <components/sql/transformer/transformer.hpp>
#include <components/sql/transformer/utils.hpp>
#include <core/pmr.hpp>
#include <services/collection/executor.hpp>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

using components::cursor::cursor_t_ptr;
using components::types::logical_type;
using host_fixture::host_t;

namespace {

    using ints_t = std::vector<std::int64_t>;

    otterbrix::session_id_t any() { return otterbrix::session_id_t(); }

    constexpr std::int64_t kBatches = 20;
    constexpr std::int64_t kRows = kBatches * 1024;

    std::atomic<std::uint64_t> g_source_awaits{0};
    void count_source_await(const components::operators::operator_t*) { g_source_awaits.fetch_add(1); }

    // How often the executor waited for a source while this lives: its open, then one per batch.
    struct source_awaits_t {
        source_awaits_t() {
            g_source_awaits.store(0);
            services::collection::executor::dev_set_source_await_hook(&count_source_await);
        }
        ~source_awaits_t() { services::collection::executor::dev_set_source_await_hook(nullptr); }
        std::uint64_t count() const { return g_source_awaits.load(); }
    };

    // s.big (a BIGINT, b BIGINT), a = 0 .. kRows - 1 and b = 1: `a + 0 >= b + 0` is a filter the disk's scan does not
    // take, having expressions on both sides.
    void big(host_t& host) {
        host.db.ok(any(), "CREATE SCHEMA s;");
        host.db.ok(any(), "CREATE TABLE s.big (a BIGINT, b BIGINT);");
        for (std::int64_t from = 0; from < kRows; from += 2048) {
            std::string sql = "INSERT INTO s.big (a, b) VALUES ";
            for (std::int64_t row = from; row < from + 2048; ++row) {
                sql += "(" + std::to_string(row) + ", 1)" + (row + 1 == from + 2048 ? ";" : ", ");
            }
            host.db.ok(any(), sql);
        }
    }

    const std::string orders = "m2.shop.public.orders";
    constexpr std::int64_t kOrders = 20;

    // m2.shop.public.orders with kOrders rows (id, id * 10), id from 1, answered in pages of 2.
    void orders_of(host_t& host) {
        host.register_orders();
        host_actor::rows_t rows;
        for (std::int64_t id = 1; id <= kOrders; ++id) {
            rows.push_back({id, id * 10});
        }
        host.backend().set_rows(orders, rows);
        host.backend().set_batches(orders, std::vector<std::size_t>(static_cast<std::size_t>(kOrders), 2));
        host.backend().clear_journal();
    }

    cursor_t_ptr window(host_t& host, const otterbrix::session_id_t& session, const std::string& sql, uint64_t n) {
        auto* resource = host.resource();
        core::pmr::arena_resource_t arena(resource);
        auto parsed = raw_parser(&arena, sql.c_str());
        REQUIRE_FALSE(parsed.has_error());
        components::sql::transform::transformer transformer(resource, sql.c_str());
        auto plan = transformer.transform(components::sql::transform::pg_cell_to_node_cast(linitial(parsed.value())))
                        .finalize();
        REQUIRE_FALSE(plan.has_error());
        plan.value().fetch_window = n;
        return host.send(session, std::move(plan.value()));
    }

} // namespace

TEST_CASE("integration::cpp::limit_stops_its_source::a_filtered_scan_of_a_connection") {
    host_t host("test_limit_stops/connection");
    orders_of(host);
    const auto closes = [&] { return host.backend().cursor_closes(); };

    // The LIMIT is above the filter, so the backend's scan has none.
    CHECK(host.db.ints(any(), "SELECT id FROM m2.shop.public.orders WHERE id > 1 LIMIT 3;") == ints_t{2, 3, 4});
    CHECK(closes() == 1);
    // The window starts in one page and ends in another.
    CHECK(host.db.ints(any(), "SELECT id FROM m2.shop.public.orders WHERE id > 1 LIMIT 3 OFFSET 4;") ==
          ints_t{6, 7, 8});
    CHECK(closes() == 2);
    // A window the rows do not fill: the scan ends by itself.
    CHECK(host.db.ints(any(), "SELECT id FROM m2.shop.public.orders WHERE id > 18 LIMIT 3;") == ints_t{19, 20});
    CHECK(closes() == 2);
    // An OFFSET without a LIMIT is never full.
    CHECK(host.db.ints(any(), "SELECT id FROM m2.shop.public.orders WHERE id > 1 OFFSET 17;") == ints_t{19, 20});
    CHECK(closes() == 2);

    CHECK(host.backend().open_cursors() == 0);
    CHECK(host.backend().open_transactions() == 0);
}

TEST_CASE("integration::cpp::limit_stops_its_source::a_filtered_scan_of_a_table") {
    host_t host("test_limit_stops/table");
    big(host);
    // A filter the disk takes is counted to the LIMIT by the disk, and this case would prove nothing.
    const auto plan = host.db.strings(any(), "EXPLAIN SELECT a FROM s.big WHERE a + 0 >= b + 0 LIMIT 3;");
    REQUIRE(std::any_of(plan.begin(), plan.end(), [](const std::string& line) {
        return line.find("Filter") != std::string::npos;
    }));
    source_awaits_t awaits;
    CHECK(host.db.ints(any(), "SELECT a FROM s.big WHERE a + 0 >= b + 0 LIMIT 3;") == ints_t{1, 2, 3});
    CHECK(awaits.count() < static_cast<std::uint64_t>(kBatches));
}

TEST_CASE("integration::cpp::limit_stops_its_source::limit_zero_keeps_the_columns") {
    host_t host("test_limit_stops/zero");
    orders_of(host);
    auto answered = host.db.ok(any(), "SELECT id, amount AS total FROM m2.shop.public.orders WHERE id > 1 LIMIT 0;");
    CHECK(answered->size() == 0);
    REQUIRE(answered->column_count() == 2);
    CHECK(answered->type_data()[0].type() == logical_type::BIGINT);
    CHECK(answered->type_data()[1].alias() == "total");
    CHECK(host.backend().cursor_closes() == 1);
}

// What needs every row of the scan reads every row of it.
TEST_CASE("integration::cpp::limit_stops_its_source::a_sort_or_an_aggregate_below_the_limit") {
    host_t host("test_limit_stops/below");
    orders_of(host);
    CHECK(host.db.ints(any(), "SELECT id FROM m2.shop.public.orders WHERE id > 1 ORDER BY id DESC LIMIT 2;") ==
          ints_t{20, 19});
    CHECK(host.db.ints(any(), "SELECT count(*) FROM m2.shop.public.orders WHERE id > 1 LIMIT 1;") == ints_t{19});
    CHECK(host.backend().cursor_closes() == 0);
}

// DISTINCT holds nothing back: it passes each new row on at once, so the LIMIT above it fills before the scan's end.
TEST_CASE("integration::cpp::limit_stops_its_source::a_distinct_below_the_limit") {
    host_t host("test_limit_stops/distinct");
    orders_of(host);
    CHECK(host.db.ints(any(), "SELECT DISTINCT amount - amount FROM m2.shop.public.orders WHERE id > 1 LIMIT 1;") ==
          ints_t{0});
    CHECK(host.backend().cursor_closes() == 1);
    CHECK(host.backend().open_cursors() == 0);
}

// A LATERAL inner runs once for each outer row, and each run ends its own scan.
TEST_CASE("integration::cpp::limit_stops_its_source::a_lateral_limit") {
    host_t host("test_limit_stops/lateral");
    orders_of(host);
    host.db.ok(any(), "CREATE SCHEMA s;");
    host.db.ok(any(), "CREATE TABLE s.keys (k BIGINT);");
    host.db.ok(any(), "INSERT INTO s.keys (k) VALUES (1), (2), (3);");
    CHECK(host.db.ints(any(),
                       "SELECT q.id FROM s.keys o, LATERAL (SELECT id FROM m2.shop.public.orders WHERE id > o.k "
                       "LIMIT 1) q;") == ints_t{2, 3, 4});
    CHECK(host.backend().cursor_closes() == 3);
    CHECK(host.backend().open_cursors() == 0);
}

// The inputs of a join run whole before it. What the join adds once its LIMIT is full, the LIMIT drops.
TEST_CASE("integration::cpp::limit_stops_its_source::a_limit_over_a_join") {
    host_t host("test_limit_stops/join");
    orders_of(host);
    big(host);
    host.db.ok(any(), "CREATE TABLE s.keys (k BIGINT);");
    host.db.ok(any(), "INSERT INTO s.keys (k) VALUES (0), (20000);");
    CHECK(
        host.db.ints(any(),
                     "SELECT o.id FROM m2.shop.public.orders o JOIN s.keys k ON o.id > k.k WHERE o.id > 1 LIMIT 2;") ==
        ints_t{2, 3});
    CHECK(host.backend().cursor_closes() == 0);
    // The row of s.keys matching row 20000 looks unmatched once the LIMIT ends the join's input.
    CHECK(host.db.ints(any(),
                       "SELECT count(a) FROM (SELECT s.big.a FROM s.big FULL JOIN s.keys ON s.big.a = s.keys.k "
                       "LIMIT 3) q;") == ints_t{3});
    // The join is fed no further either: row 20000 of s.big, which would divide by zero, is never joined.
    CHECK(
        host.db.ints(any(), "SELECT 100 / (s.big.a - 20000) FROM s.big JOIN s.keys ON s.big.a >= s.keys.k LIMIT 3;") ==
        ints_t{0, 0, 0});
}

// The LIMIT of a sub-select ends its own scan and nothing above it.
TEST_CASE("integration::cpp::limit_stops_its_source::a_limit_below_other_operators") {
    host_t host("test_limit_stops/above");
    orders_of(host);
    CHECK(host.db.ints(any(), "SELECT sum(id) FROM (SELECT id FROM m2.shop.public.orders WHERE id > 1 LIMIT 5) q;") ==
          ints_t{20});
    CHECK(host.backend().cursor_closes() == 1);
    // The outer window is full after the first page the inner one lets through.
    CHECK(
        host.db.ints(any(), "SELECT id FROM (SELECT id FROM m2.shop.public.orders WHERE id > 1 LIMIT 5) q LIMIT 1;") ==
        ints_t{2});
    CHECK(host.backend().open_cursors() == 0);
}

// A write takes exactly the rows the LIMIT let through, and all of them are written.
TEST_CASE("integration::cpp::limit_stops_its_source::a_write_with_a_limit") {
    host_t host("test_limit_stops/write");
    big(host);
    host.db.ok(any(), "CREATE TABLE s.copy (a BIGINT);");
    {
        source_awaits_t awaits;
        auto written = host.db.ok(any(), "INSERT INTO s.copy (a) SELECT a FROM s.big WHERE a + 0 >= b + 0 LIMIT 1500;");
        CHECK(written->affected_rows() == 1500);
        CHECK(awaits.count() < static_cast<std::uint64_t>(kBatches));
    }
    CHECK(host.db.ints(any(), "SELECT count(*) FROM s.copy;") == ints_t{1500});
    CHECK(host.db.ints(any(), "SELECT max(a) FROM s.copy;") == ints_t{1500});
    {
        source_awaits_t awaits;
        auto updated = host.db.ok(any(), "UPDATE s.big SET b = 0 WHERE a + 0 >= b + 0 LIMIT 1500;");
        CHECK(updated->affected_rows() == 1500);
        CHECK(awaits.count() < static_cast<std::uint64_t>(kBatches));
    }
    CHECK(host.db.ints(any(), "SELECT count(*) FROM s.big WHERE b = 0;") == ints_t{1500});
    {
        source_awaits_t awaits;
        auto deleted = host.db.ok(any(), "DELETE FROM s.big WHERE a + 0 >= b + 0 LIMIT 1500;");
        CHECK(deleted->affected_rows() == 1500);
        CHECK(awaits.count() < static_cast<std::uint64_t>(kBatches));
    }
    CHECK(host.db.ints(any(), "SELECT count(*) FROM s.big;") == ints_t{kRows - 1500});
}

// The rows of a connection's table are written by the numbers its scan gave out: the scan is read no further once the
// LIMIT is full, and closed after the write.
TEST_CASE("integration::cpp::limit_stops_its_source::a_write_to_a_connection_with_a_limit") {
    host_t host("test_limit_stops/write_connection");
    orders_of(host);
    big(host);
    const std::vector<std::size_t> the_scan_open{1};

    auto updated = host.db.ok(any(), "UPDATE m2.shop.public.orders SET amount = 0 WHERE id > 1 LIMIT 3;");
    CHECK(updated->affected_rows() == 3);
    CHECK(host.backend().open_cursors_at_write() == the_scan_open);
    CHECK(host.backend().cursor_closes() == 1);

    host.backend().clear_journal();
    auto deleted = host.db.ok(any(), "DELETE FROM m2.shop.public.orders WHERE id > 1 LIMIT 3;");
    CHECK(deleted->affected_rows() == 3);
    CHECK(host.backend().open_cursors_at_write() == the_scan_open);
    CHECK(host.backend().cursor_closes() == 2);
    CHECK(host.backend().open_cursors() == 0);

    {
        source_awaits_t awaits;
        auto written = host.db.ok(any(),
                                  "INSERT INTO m2.shop.public.orders (id, amount) SELECT a, b FROM s.big "
                                  "WHERE a + 0 >= b + 0 LIMIT 1500;");
        CHECK(written->affected_rows() == 1500);
        CHECK(awaits.count() < static_cast<std::uint64_t>(kBatches));
    }
    CHECK(host.backend().rows(orders).size() == static_cast<std::size_t>(kOrders - 3 + 1500));
}

// The write fails while the scan it left is still open: the scan is closed all the same, before the abort.
TEST_CASE("integration::cpp::limit_stops_its_source::a_failed_write_to_a_connection_with_a_limit") {
    host_t host("test_limit_stops/write_fails");
    orders_of(host);
    host.backend().set_failing_round(1);
    const auto error = host.db.refused(any(), "DELETE FROM m2.shop.public.orders WHERE id > 1 LIMIT 3;");
    CHECK(error.type == core::error_code_t::connection_closed);
    CHECK(host.backend().open_cursors() == 0);
    CHECK(host.backend().cursor_closes() == 1);
    CHECK(host.backend().open_cursors_at_abort() == std::vector<std::size_t>{0});
    CHECK(host.backend().open_transactions() == 0);
    CHECK(host.backend().rows(orders).size() == static_cast<std::size_t>(kOrders));
}

TEST_CASE("integration::cpp::limit_stops_its_source::a_window_over_a_limit") {
    host_t host("test_limit_stops/window");
    orders_of(host);
    const auto session = any();
    const std::string sql = "SELECT id FROM m2.shop.public.orders WHERE id > 1 LIMIT 3;";
    auto whole = window(host, session, sql, 10);
    REQUIRE(whole->is_success());
    CHECK(whole->size() == 3);
    CHECK_FALSE(whole->has_more());
    CHECK(host.backend().cursor_closes() == 1);

    auto first = window(host, session, sql, 2);
    REQUIRE(first->is_success());
    CHECK(first->size() == 2);
    REQUIRE(first->has_more());
    auto rest = host.db.dispatcher()->fetch_next(session, first->portal_id(), 10);
    REQUIRE(rest->is_success());
    CHECK(rest->size() == 1);
    CHECK_FALSE(rest->has_more());
    CHECK(host.backend().cursor_closes() == 2);
    CHECK(host.backend().open_cursors() == 0);
}
