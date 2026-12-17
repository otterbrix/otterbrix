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

// pg_class's derived columns come from the other catalogs: relnatts from pg_attribute, relchecks from the CHECK
// constraints, relhasindex from pg_index, relhasrules from a view's rule.
TEST_CASE("integration::cpp::pg_catalog_views::class_columns") {
    session_sql::fixture_t db("test_pg_catalog_views/class_columns");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TABLE s.t (a bigint, b bigint, c text, CHECK (a > 0), CHECK (b > 0));");
    db.ok(session, "CREATE TABLE s.u (x bigint);");
    db.ok(session, "CREATE INDEX t_a ON s.t (a);");
    db.ok(session, "CREATE VIEW s.v AS SELECT a FROM s.t;");

    const std::string classes =
        "SELECT relname || ':' || CAST(relnatts AS text) || ':' || CAST(relchecks AS text) || ':' || "
        "CAST(relhasindex AS text) || ':' || CAST(relhasrules AS text) || ':' || relpersistence || ':' || "
        "CAST(relowner AS text) FROM pg_catalog.pg_class WHERE relkind IN ('r', 'v') AND relnamespace = (SELECT oid "
        "FROM pg_catalog.pg_namespace WHERE nspname = 's') ORDER BY relname;";
    CHECK(db.strings(session, classes) ==
          strings{"t:3:2:true:false:p:10", "u:1:0:false:false:p:10", "v:1:0:false:true:p:10"});

    SECTION("a dropped column keeps its attnum, so it still counts") {
        db.ok(session, "ALTER TABLE s.u ADD COLUMN y bigint;");
        db.ok(session, "ALTER TABLE s.u DROP COLUMN y;");
        CHECK(db.strings(session, "SELECT CAST(relnatts AS text) FROM pg_catalog.pg_class WHERE relname = 'u';") ==
              strings{"2"});
    }
    SECTION("the catalogs themselves") {
        // One relation per catalog, as PostgreSQL's: the table's oid, the view's name and columns.
        CHECK(db.strings(session,
                         "SELECT relname || ':' || relkind || ':' || CAST(oid AS text) || ':' || CAST(relnatts AS "
                         "text) FROM pg_catalog.pg_class WHERE relname LIKE 'pg_class%' OR relname LIKE "
                         "'pg_attribute%' ORDER BY 1;") == strings{"pg_attribute:r:1249:25", "pg_class:r:1259:32"});
        CHECK(db.strings(session,
                         "SELECT attname FROM pg_catalog.pg_attribute WHERE attrelid = 1259 AND attnum IN (1, 32) "
                         "ORDER BY attnum;") == strings{"oid", "relstoragemode"});
        CHECK(db.oids(session, "SELECT 'pg_class'::regclass::oid;") ==
              std::vector<components::types::oid_t>{components::types::oid_t{1259}});
        CHECK(db.strings(session, "SELECT CAST(1249::regclass AS text);") == strings{"pg_attribute"});
        CHECK(db.strings(session, "SELECT CAST(CAST('pg_class'::regtype AS oid) AS text);") == strings{"83"});
        CHECK(db.strings(session, "SELECT relname FROM pg_class WHERE relname = 't';") == strings{"t"});
    }
    SECTION("restart") {
        db.restart();
        CHECK(db.strings(session, classes) ==
              strings{"t:3:2:true:false:p:10", "u:1:0:false:false:p:10", "v:1:0:false:true:p:10"});
    }
}

TEST_CASE("integration::cpp::pg_catalog_views::attribute_and_index_columns") {
    session_sql::fixture_t db("test_pg_catalog_views/attribute_and_index_columns");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TABLE s.t (a bigint, b text);");
    db.ok(session, "CREATE INDEX t_b ON s.t (b);");

    CHECK(db.strings(session,
                     "SELECT attname || ':' || CAST(attlen AS text) || ':' || CAST(attbyval AS text) || ':' || "
                     "attidentity || attgenerated || ':' || CAST(attislocal AS text) FROM pg_catalog.pg_attribute "
                     "WHERE attrelid = (SELECT oid FROM pg_catalog.pg_class WHERE relname = 't') AND attnum > 0 ORDER "
                     "BY attnum;") == strings{"a:8:true::true", "b:-1:false::true"});
    CHECK(db.strings(session,
                     "SELECT CAST(i.indnatts AS text) || ':' || CAST(i.indisunique AS text) || ':' || "
                     "CAST(i.indisprimary AS text) || ':' || CAST(i.indisready AS text) || ':' || "
                     "array_to_string(i.indkey, ',') FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid = "
                     "i.indexrelid WHERE c.relname = 't_b';") == strings{"1:false:false:true:2"});
}

// What psql's \d joins: every one is there, and has no rows.
TEST_CASE("integration::cpp::pg_catalog_views::catalogs_without_rows") {
    session_sql::fixture_t db("test_pg_catalog_views/catalogs_without_rows");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TABLE s.t (a bigint);");

    for (const char* catalog : {"pg_inherits",
                                "pg_trigger",
                                "pg_policy",
                                "pg_publication",
                                "pg_publication_rel",
                                "pg_publication_namespace",
                                "pg_statistic_ext"}) {
        INFO(catalog);
        CHECK(db.strings(session, std::string{"SELECT CAST(count(*) AS text) FROM pg_catalog."} + catalog + ";") ==
              strings{"0"});
    }
    CHECK(db.strings(session,
                     "SELECT c.relname FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_inherits i ON i.inhrelid = "
                     "c.oid LEFT JOIN pg_catalog.pg_trigger g ON g.tgrelid = c.oid WHERE c.relname = 't' AND "
                     "i.inhparent IS NULL AND g.tgname IS NULL;") == strings{"t"});
}
