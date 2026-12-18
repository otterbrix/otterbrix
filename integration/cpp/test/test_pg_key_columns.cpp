#include "session_sql_fixture.hpp"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>

// pg_constraint.conkey/confkey and pg_index.indkey as PostgreSQL shows them: the attnums of the key columns, in the
// order the key declares them.

namespace {

    using strings = std::vector<std::string>;

    std::string keys_of(const std::string& column, const std::string& contype, const std::string& relname) {
        return "SELECT array_to_string(" + column + ", ',') FROM pg_catalog.pg_constraint WHERE contype = '" + contype +
               "' AND conrelid = (SELECT oid FROM pg_catalog.pg_class WHERE relname = '" + relname + "');";
    }

    std::string indkey_of(const std::string& index_name) {
        return "SELECT array_to_string(indkey, ',') FROM pg_catalog.pg_index WHERE indexrelid = (SELECT oid FROM "
               "pg_catalog.pg_class WHERE relname = '" +
               index_name + "');";
    }

    void create_keyed_tables(session_sql::fixture_t& db, const otterbrix::session_id_t& session) {
        db.ok(session, "CREATE SCHEMA s;");
        db.ok(session, "CREATE TABLE s.p (a bigint, b bigint, c bigint, PRIMARY KEY (c, a));");
        db.ok(session, "CREATE TABLE s.f (x bigint, y bigint, z bigint, FOREIGN KEY (z, y) REFERENCES s.p (c, a));");
    }

} // namespace

TEST_CASE("integration::cpp::pg_key_columns::constraint_keys") {
    session_sql::fixture_t db("test_pg_key_columns/constraint_keys");
    const otterbrix::session_id_t session;
    create_keyed_tables(db, session);

    CHECK(db.strings(session, keys_of("conkey", "p", "p")) == strings{"3,1"});
    CHECK(db.strings(session, keys_of("conkey", "f", "f")) == strings{"3,2"});
    CHECK(db.strings(session, keys_of("confkey", "f", "f")) == strings{"3,1"});
    CHECK(db.strings(session,
                     "SELECT CAST(count(*) AS text) FROM pg_catalog.pg_constraint WHERE contype = 'p' AND confkey IS "
                     "NULL AND conrelid = (SELECT oid FROM pg_catalog.pg_class WHERE relname = 'p');") == strings{"1"});

    SECTION("the key columns by name, as clients look them up") {
        CHECK(db.strings(session,
                         "SELECT a.attname FROM pg_catalog.pg_constraint con JOIN pg_catalog.pg_attribute a ON "
                         "a.attrelid = con.conrelid AND a.attnum = ANY(con.conkey) WHERE con.contype = 'p' AND "
                         "con.conrelid = (SELECT oid FROM pg_catalog.pg_class WHERE relname = 'p') ORDER BY "
                         "array_position(con.conkey, a.attnum);") == strings{"c", "a"});
    }
    SECTION("restart") {
        db.restart();
        CHECK(db.strings(session, keys_of("conkey", "p", "p")) == strings{"3,1"});
        CHECK(db.strings(session, keys_of("confkey", "f", "f")) == strings{"3,1"});
    }
}

// An attnum is the column's for good: dropping an earlier column renumbers nothing.
TEST_CASE("integration::cpp::pg_key_columns::dropped_column") {
    session_sql::fixture_t db("test_pg_key_columns/dropped_column");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TABLE s.u (a bigint, b bigint, c bigint, UNIQUE (c));");
    db.ok(session, "ALTER TABLE s.u DROP COLUMN b;");

    CHECK(db.strings(session, keys_of("conkey", "u", "u")) == strings{"3"});
}

TEST_CASE("integration::cpp::pg_key_columns::index_keys") {
    session_sql::fixture_t db("test_pg_key_columns/index_keys");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TABLE s.t (a bigint, b bigint, c bigint);");
    db.ok(session, "CREATE INDEX t_c ON s.t (c);");
    db.ok(session, "CREATE INDEX t_b ON s.t (b);");

    CHECK(db.strings(session, indkey_of("t_c")) == strings{"3"});
    CHECK(db.strings(session, indkey_of("t_b")) == strings{"2"});
}
