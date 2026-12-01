// One statement over otterbrix's disk and the backends of two connections, each of its own actor.

#include "host_fixture.hpp"

#include <algorithm>
#include <string>
#include <vector>

using host_fixture::host_t;
using host_fixture::strings;
using rows_t = host_actor::rows_t;

namespace {

    otterbrix::session_id_t any() { return otterbrix::session_id_t(); }

    const std::string orders = "m2.shop.public.orders";
    const std::string notes = "pg.db.public.notes";

    rows_t sorted_rows(const components::cursor::cursor_t_ptr& cursor) {
        rows_t rows;
        for (const auto& chunk : cursor->chunks()) {
            for (std::uint64_t row = 0; row < chunk.size(); ++row) {
                std::vector<int64_t> values;
                for (std::uint64_t column = 0; column < chunk.column_count(); ++column) {
                    values.push_back(chunk.get_value<int64_t>(column, row));
                }
                rows.push_back(std::move(values));
            }
        }
        std::sort(rows.begin(), rows.end());
        return rows;
    }

    rows_t sorted(rows_t rows) {
        std::sort(rows.begin(), rows.end());
        return rows;
    }

    void clear_journals(host_t& host) {
        host.backend("m2").clear_journal();
        host.backend("pg").clear_journal();
    }

} // namespace

TEST_CASE("integration::cpp::host_multi_backend::one_statement_over_the_disk_and_two_backends") {
    host_t host("test_host_multi_backend/three_storages", nullptr, {"m2", "pg"});
    host.register_orders();
    host.backend("m2").set_rows(orders, {{1, 100}, {2, 200}, {3, 300}});
    host.backend("m2").set_default(orders, "id", 77);
    host.register_database("pg", "db");
    host.db.ok(any(), "CREATE TABLE pg.db.public.notes (id BIGINT, note BIGINT);");
    host.backend("pg").set_rows(notes, {{1, 11}, {2, 22}});
    host.db.ok(any(), "CREATE SCHEMA loc;");
    host.db.ok(any(), "CREATE TABLE loc.t (id BIGINT, qty BIGINT);");
    host.db.ok(any(), "INSERT INTO loc.t (id, qty) VALUES (1, 5), (2, 6), (3, 7);");
    clear_journals(host);

    SECTION("a read of the three") {
        auto joined = host.db.ok(any(),
                                 "SELECT o.amount, n.note, t.qty FROM m2.shop.public.orders AS o "
                                 "JOIN pg.db.public.notes AS n ON o.id = n.id JOIN loc.t AS t ON t.id = o.id;");
        CHECK(sorted_rows(joined) == rows_t{{100, 11, 5}, {200, 22, 6}});
        CHECK(host.backend("m2").changes() == strings{"scan " + orders});
        CHECK(host.backend("pg").changes() == strings{"scan " + notes});
    }

    SECTION("an INSERT into the disk of what the two backends join") {
        auto inserted = host.db.ok(any(),
                                   "INSERT INTO loc.t (id, qty) SELECT o.id + 10, n.note FROM m2.shop.public.orders "
                                   "AS o JOIN pg.db.public.notes AS n ON o.id = n.id;");
        CHECK(inserted->affected_rows() == 2);
        CHECK(sorted_rows(host.db.ok(any(), "SELECT id, qty FROM loc.t;")) ==
              rows_t{{1, 5}, {2, 6}, {3, 7}, {11, 11}, {12, 22}});
        CHECK(host.backend("m2").changes() == strings{"scan " + orders});
        CHECK(host.backend("pg").changes() == strings{"scan " + notes});
    }

    SECTION("an INSERT into one backend of what the disk and the other backend join") {
        auto inserted = host.db.ok(any(),
                                   "INSERT INTO m2.shop.public.orders (amount) SELECT t.qty + n.note FROM loc.t AS t "
                                   "JOIN pg.db.public.notes AS n ON t.id = n.id;");
        CHECK(inserted->affected_rows() == 2);
        CHECK(sorted(host.backend("m2").rows(orders)) == rows_t{{1, 100}, {2, 200}, {3, 300}, {77, 16}, {77, 28}});
        CHECK(host.backend("m2").changes() ==
              strings{"insert " + orders + " id:bigint,amount:bigint unnamed: id default:"});
        CHECK(host.backend("pg").changes() == strings{"scan " + notes});
    }
}
