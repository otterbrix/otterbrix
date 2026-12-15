#include "session_sql_fixture.hpp"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>

namespace {

    using strings = std::vector<std::string>;
    using ints = std::vector<std::int64_t>;

    const std::string of_t =
        " WHERE adrelid = (SELECT oid FROM pg_catalog.pg_class WHERE relname = 't') ORDER BY adnum;";
    const std::string adnums = "SELECT CAST(adnum AS bigint) FROM pg_catalog.pg_attrdef" + of_t;
    const std::string attrdef_count = "SELECT CAST(count(*) AS bigint) FROM pg_catalog.pg_attrdef;";
    const std::string attrdef_edges = "SELECT CAST(count(*) AS bigint) FROM pg_catalog.pg_depend WHERE classid = 2604;";

} // namespace

TEST_CASE("integration::cpp::pg_attrdef::rows_follow_the_columns") {
    session_sql::fixture_t db("test_pg_attrdef/rows");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session,
          "CREATE TABLE s.t (id bigint, a bigint DEFAULT 7, b text DEFAULT 'x', c bigint DEFAULT NULL, d bigint);");
    db.ok(session, "INSERT INTO s.t (id) VALUES (1);");

    // PostgreSQL writes no pg_attrdef row for DEFAULT NULL, and atthasdefault follows the row.
    CHECK(db.ints(session, adnums) == ints{2, 3});
    CHECK(db.strings(session,
                     "SELECT attname FROM pg_catalog.pg_attribute WHERE attrelid = (SELECT oid FROM "
                     "pg_catalog.pg_class WHERE relname = 't') AND atthasdefault = true ORDER BY attnum;") ==
          strings{"a", "b"});
    CHECK(db.ints(session, attrdef_edges) == ints{4});
    CHECK(db.ints(session, "SELECT a FROM s.t;") == ints{7});
    CHECK(db.strings(session, "SELECT b FROM s.t;") == strings{"x"});
    CHECK(db.ints(session, "SELECT id FROM s.t WHERE c IS NULL;") == ints{1});

    SECTION("ADD COLUMN") {
        db.ok(session, "ALTER TABLE s.t ADD COLUMN e bigint DEFAULT 5;");
        CHECK(db.ints(session, adnums) == ints{2, 3, 6});
        CHECK(db.ints(session, "SELECT e FROM s.t;") == ints{5});
    }
    SECTION("DROP COLUMN") {
        db.ok(session, "ALTER TABLE s.t DROP COLUMN a;");
        CHECK(db.ints(session, adnums) == ints{3});
        CHECK(db.ints(session, attrdef_edges) == ints{2});
    }
    SECTION("DROP TABLE") {
        db.ok(session, "DROP TABLE s.t;");
        CHECK(db.ints(session, attrdef_count) == ints{0});
        CHECK(db.ints(session, attrdef_edges) == ints{0});
    }
    SECTION("restart") {
        db.restart();
        CHECK(db.ints(session, adnums) == ints{2, 3});
        db.ok(session, "INSERT INTO s.t (id) VALUES (2);");
        CHECK(db.ints(session, "SELECT a FROM s.t WHERE id = 2;") == ints{7});
        CHECK(db.strings(session, "SELECT b FROM s.t WHERE id = 2;") == strings{"x"});
    }
}
