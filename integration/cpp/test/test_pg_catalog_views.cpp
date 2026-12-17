#include "session_sql_fixture.hpp"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>

// pg_catalog's views of tables, views, materialized views, indexes and sequences, and pg_get_viewdef.

namespace {

    using strings = std::vector<std::string>;

} // namespace

TEST_CASE("integration::cpp::pg_catalog_views::tables_with_indexes") {
    session_sql::fixture_t db("test_pg_catalog_views/tables_with_indexes");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TABLE s.t (a bigint, b bigint);");
    db.ok(session, "CREATE TABLE s.u (a bigint);");
    db.ok(session, "CREATE INDEX t_a ON s.t (a);");
    db.ok(session, "CREATE INDEX t_b ON s.t USING hash (b);");

    const std::string tables = "SELECT tablename || ':' || CAST(hasindexes AS text) FROM pg_catalog.pg_tables WHERE "
                               "schemaname = 's' ORDER BY 1;";
    CHECK(db.strings(session, tables) == strings{"t:true", "u:false"});

    const std::string indexes = "SELECT tablename || ':' || indexname || ':' || indexdef FROM pg_catalog.pg_indexes "
                                "WHERE schemaname = 's' ORDER BY indexname;";
    const strings expected{"t:t_a:CREATE INDEX t_a ON s.t USING btree (a)",
                           "t:t_b:CREATE INDEX t_b ON s.t USING hash (b)"};
    CHECK(db.strings(session, indexes) == expected);

    SECTION("a dropped index is gone") {
        db.ok(session, "DROP INDEX s.t.t_a;");
        db.ok(session, "DROP INDEX s.t.t_b;");
        CHECK(db.strings(session, tables) == strings{"t:false", "u:false"});
    }
    SECTION("read with a call that reads the type names first") {
        CHECK(db.strings(session,
                         "SELECT format_type(20, NULL) || ':' || indexname FROM pg_catalog.pg_indexes WHERE "
                         "indexname = 't_a' AND indexdef IS NOT NULL;") == strings{"bigint:t_a"});
    }
    SECTION("restart") {
        db.restart();
        CHECK(db.strings(session, indexes) == expected);
    }
}

TEST_CASE("integration::cpp::pg_catalog_views::view_definitions") {
    session_sql::fixture_t db("test_pg_catalog_views/view_definitions");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TABLE s.t (a bigint, b bigint);");
    db.ok(session, "CREATE VIEW s.v AS SELECT a FROM s.t WHERE b > 1;");
    db.ok(session, "CREATE MATERIALIZED VIEW s.m AS SELECT b FROM s.t WITH NO DATA;");

    CHECK(
        db.strings(session, "SELECT viewname || ':' || definition FROM pg_catalog.pg_views WHERE schemaname = 's';") ==
        strings{"v:SELECT a FROM s.t WHERE b > 1"});
    CHECK(db.strings(session,
                     "SELECT matviewname || ':' || definition || ':' || CAST(hasindexes AS text) || ':' || "
                     "coalesce(CAST(ispopulated AS text), '-') FROM pg_catalog.pg_matviews WHERE schemaname = 's';") ==
          strings{"m:SELECT b FROM s.t:false:-"});
    CHECK(db.strings(session, "SELECT pg_get_viewdef(c.oid, true) FROM pg_catalog.pg_class c WHERE c.relname = 'v';") ==
          strings{"SELECT a FROM s.t WHERE b > 1"});
    CHECK(db.strings(session,
                     "SELECT coalesce(pg_get_viewdef(c.oid), 'none') FROM pg_catalog.pg_class c WHERE c.relname = "
                     "'t';") == strings{"none"});
}

TEST_CASE("integration::cpp::pg_catalog_views::sequences") {
    session_sql::fixture_t db("test_pg_catalog_views/sequences");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE SEQUENCE s.q START WITH 5 INCREMENT BY 3 MINVALUE 2 MAXVALUE 100;");

    CHECK(db.strings(session,
                     "SELECT sequencename || ':' || data_type || ':' || CAST(start_value AS text) || ':' || "
                     "CAST(min_value AS text) || ':' || CAST(max_value AS text) || ':' || CAST(increment_by AS text) "
                     "|| ':' || CAST(cycle AS text) || ':' || CAST(cache_size AS text) || ':' || "
                     "coalesce(CAST(last_value AS text), '-') FROM pg_catalog.pg_sequences WHERE schemaname = 's';") ==
          strings{"q:bigint:5:2:100:3:false:1:-"});
}
