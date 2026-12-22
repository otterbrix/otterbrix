#include "session_sql_fixture.hpp"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>

// A constraint declared without a name gets PostgreSQL's: table, then the key columns, then pkey / key / fkey /
// check, with 1, 2, ... after the label when the name is taken; 63 bytes at most.

namespace {

    using strings = std::vector<std::string>;

    std::string names_of(const std::string& relname) {
        return "SELECT conname FROM pg_catalog.pg_constraint WHERE conrelid = (SELECT oid FROM pg_catalog.pg_class "
               "WHERE relname = '" +
               relname + "') ORDER BY conname;";
    }

} // namespace

TEST_CASE("integration::cpp::constraint_names::create_table") {
    session_sql::fixture_t db("test_constraint_names/create_table");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session,
          "CREATE TABLE s.t (a bigint, b bigint, c bigint, PRIMARY KEY (a), CONSTRAINT t_b_key CHECK (b > 0), "
          "UNIQUE (b), CHECK (c > 0), CHECK (a > b));");
    db.ok(session, "CREATE TABLE s.p (a bigint, c bigint, PRIMARY KEY (c, a));");
    db.ok(session, "CREATE TABLE s.f (x bigint, y bigint, FOREIGN KEY (y, x) REFERENCES s.p (c, a));");

    CHECK(db.strings(session, names_of("t")) == strings{"t_b_key", "t_b_key1", "t_c_check", "t_check", "t_pkey"});
    CHECK(db.strings(session, names_of("f")) == strings{"f_y_x_fkey"});
}

TEST_CASE("integration::cpp::constraint_names::alter_table") {
    session_sql::fixture_t db("test_constraint_names/alter_table");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TABLE s.p (a bigint, PRIMARY KEY (a));");
    db.ok(session, "CREATE TABLE s.u (a bigint, b bigint, CONSTRAINT u_b_check CHECK (b < 100));");
    db.ok(session, "ALTER TABLE s.u ADD CHECK (b > 0);");
    db.ok(session, "ALTER TABLE s.u ADD PRIMARY KEY (b);");
    db.ok(session, "ALTER TABLE s.u ADD FOREIGN KEY (a) REFERENCES s.p (a);");

    CHECK(db.strings(session, names_of("u")) == strings{"u_a_fkey", "u_b_check", "u_b_check1", "u_pkey"});

    SECTION("dropped by the name it was given") {
        db.ok(session, "ALTER TABLE s.u DROP CONSTRAINT u_b_check1;");
        CHECK(db.strings(session, names_of("u")) == strings{"u_a_fkey", "u_b_check", "u_pkey"});
    }
}

// PostgreSQL's makeObjectName: the longer of the table and column names gives way until the name fits 63 bytes.
TEST_CASE("integration::cpp::constraint_names::long_names") {
    session_sql::fixture_t db("test_constraint_names/long_names");
    const otterbrix::session_id_t session;
    const std::string table(50, 't');
    const std::string column(20, 'c');
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TABLE s." + table + " (" + column + " bigint, UNIQUE (" + column + "));");

    const std::string expected = std::string(38, 't') + "_" + column + "_key";
    REQUIRE(expected.size() == 63);
    CHECK(db.strings(session, names_of(table)) == strings{expected});
}
