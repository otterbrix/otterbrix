#include "session_sql_fixture.hpp"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>

// The engine's own state where PostgreSQL has a function or view for it: the transaction's id, the relations'
// sizes and their rows.

namespace {

    using strings = std::vector<std::string>;

} // namespace

TEST_CASE("integration::cpp::engine_state::transaction_id") {
    session_sql::fixture_t db("test_engine_state/transaction_id");
    const otterbrix::session_id_t session;

    // Both names are one id.
    const auto both = db.ints(session, "SELECT pg_current_xact_id() - txid_current();");
    REQUIRE(both.size() == 1);
    CHECK(both.front() == 0);

    SECTION("a transaction block keeps its id; the next transaction has a greater one") {
        db.ok(session, "BEGIN;");
        const auto first = db.ints(session, "SELECT txid_current();");
        const auto second = db.ints(session, "SELECT pg_current_xact_id();");
        db.ok(session, "COMMIT;");
        const auto after = db.ints(session, "SELECT txid_current();");
        REQUIRE(first.size() == 1);
        CHECK(second == first);
        REQUIRE(after.size() == 1);
        CHECK(after.front() > first.front());
    }
    SECTION("each autocommit statement is a transaction of its own") {
        const auto first = db.ints(session, "SELECT txid_current();");
        const auto second = db.ints(session, "SELECT txid_current();");
        REQUIRE(first.size() == 1);
        REQUIRE(second.size() == 1);
        CHECK(second.front() > first.front());
    }
    SECTION("an argument is refused") { CHECK(db.run(session, "SELECT txid_current(1);")->is_error()); }
}

TEST_CASE("integration::cpp::engine_state::relation_sizes") {
    session_sql::fixture_t db("test_engine_state/relation_sizes");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE TABLE t (a bigint, b text);");
    db.ok(session, "CREATE TABLE u (a bigint);");
    db.ok(session, "CREATE INDEX t_a ON t (a);");
    db.ok(session, "INSERT INTO t SELECT x, 'row ' || CAST(x AS text) FROM generate_series(1, 3000) AS g(x);");
    db.ok(session, "INSERT INTO u VALUES (1);");
    db.ok(session, "CHECKPOINT;");

    SECTION("a table's own file, its indexes and both together") {
        const auto row = db.strings(session,
                                    "SELECT CAST(pg_relation_size('t'::regclass) > 0 AS text) || ':' || "
                                    "CAST(pg_table_size('t'::regclass) = pg_relation_size('t'::regclass) AS text) || "
                                    "':' || CAST(pg_indexes_size('t'::regclass) > 0 AS text) || ':' || "
                                    "CAST(pg_indexes_size('t'::regclass) = pg_relation_size('t_a'::regclass) AS text) "
                                    "|| ':' || CAST(pg_total_relation_size('t'::regclass) = "
                                    "pg_table_size('t'::regclass) + pg_indexes_size('t'::regclass) AS text);");
        CHECK(row == strings{"true:true:true:true:true"});
    }
    SECTION("a table without indexes, an index, and an oid with no relation") {
        const auto row = db.strings(session,
                                    "SELECT CAST(pg_indexes_size('u'::regclass) AS text) || ':' || "
                                    "CAST(pg_indexes_size('t_a'::regclass) AS text) || ':' || "
                                    "CAST(pg_total_relation_size('t_a'::regclass) = "
                                    "pg_relation_size('t_a'::regclass) AS text) || ':' || "
                                    "CAST(pg_relation_size(CAST(4000000000 AS oid)) IS NULL AS text);");
        CHECK(row == strings{"0:0:true:true"});
    }
    SECTION("the relation's oid from pg_class") {
        const auto row = db.strings(session,
                                    "SELECT relname || ':' || CAST(pg_relation_size(oid) = "
                                    "pg_relation_size(relname::regclass) AS text) FROM pg_catalog.pg_class WHERE "
                                    "relname IN ('t', 'u') ORDER BY relname;");
        CHECK(row == strings{"t:true", "u:true"});
    }
    SECTION("a bigger table takes more") {
        const auto row = db.strings(session,
                                    "SELECT CAST(pg_relation_size('t'::regclass) > pg_relation_size('u'::regclass) AS "
                                    "text);");
        CHECK(row == strings{"true"});
    }
}

TEST_CASE("integration::cpp::engine_state::size_pretty") {
    session_sql::fixture_t db("test_engine_state/size_pretty");
    const otterbrix::session_id_t session;
    const auto pretty = db.strings(session,
                                   "SELECT pg_size_pretty(CAST(x AS bigint)) FROM (VALUES (1, 0), (2, 10239), "
                                   "(3, 10240), (4, 1048576), (5, 20971520), (6, -10240), (7, 123456789), "
                                   "(8, 1000000000000000), (9, 4611686018427387904)) v(n, x) ORDER BY n;");
    CHECK(pretty ==
          strings{"0 bytes", "10239 bytes", "10 kB", "1024 kB", "20 MB", "-10 kB", "118 MB", "909 TB", "4096 PB"});
}

TEST_CASE("integration::cpp::engine_state::row_counts") {
    session_sql::fixture_t db("test_engine_state/row_counts");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE TABLE t (a bigint);");
    db.ok(session, "INSERT INTO t SELECT x FROM generate_series(1, 7) AS g(x);");
    db.ok(session, "DELETE FROM t WHERE a <= 3;");

    const auto counts = db.ints(session,
                                "SELECT pg_stat_get_live_tuples('t'::regclass) * 10 + "
                                "pg_stat_get_dead_tuples('t'::regclass);");
    REQUIRE(counts.size() == 1);
    CHECK(counts.front() == 43);

    SECTION("pg_class.reltuples is the live rows; a view has none") {
        db.ok(session, "CREATE VIEW v AS SELECT a FROM t;");
        const auto row = db.strings(session,
                                    "SELECT relname || ':' || CAST(CAST(reltuples AS bigint) AS text) FROM "
                                    "pg_catalog.pg_class WHERE relname IN ('t', 'v') ORDER BY relname;");
        CHECK(row == strings{"t:4", "v:-1"});
    }
    SECTION("an oid with no table counts none") {
        const auto none = db.ints(session,
                                  "SELECT pg_stat_get_live_tuples(CAST(4000000000 AS oid)) + "
                                  "pg_stat_get_dead_tuples(CAST(4000000000 AS oid));");
        CHECK(none == std::vector<std::int64_t>{0});
    }
    SECTION("an uncommitted delete leaves the rows live") {
        db.ok(session, "BEGIN;");
        db.ok(session, "DELETE FROM t WHERE a = 4;");
        const otterbrix::session_id_t other;
        const auto seen = db.ints(other, "SELECT pg_stat_get_live_tuples('t'::regclass);");
        db.ok(session, "ROLLBACK;");
        CHECK(seen == std::vector<std::int64_t>{4});
    }
}
