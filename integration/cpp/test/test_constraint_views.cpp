#include "session_sql_fixture.hpp"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>

// information_schema's constraint views as PostgreSQL 18 shows them: table_constraints, key_column_usage and
// referential_constraints.

namespace {

    using strings = std::vector<std::string>;

    // p's key is (c, a); f's first foreign key names p's columns the other way round, its second references UNIQUE (b).
    void create_keyed_tables(session_sql::fixture_t& db, const otterbrix::session_id_t& session) {
        db.ok(session, "CREATE SCHEMA s;");
        db.ok(session,
              "CREATE TABLE s.p (a bigint, b bigint, c bigint, PRIMARY KEY (c, a), UNIQUE (b), CHECK (b > 0));");
        db.ok(session,
              "CREATE TABLE s.f (x bigint, y bigint, z bigint, FOREIGN KEY (y, z) REFERENCES s.p (a, c) ON DELETE "
              "CASCADE, FOREIGN KEY (x) REFERENCES s.p (b) MATCH FULL ON UPDATE RESTRICT);");
    }

    const char* table_constraints_query =
        "SELECT table_schema || '.' || table_name || ':' || constraint_name || ':' || constraint_type || ':' || "
        "coalesce(nulls_distinct, '-') FROM information_schema.table_constraints WHERE constraint_schema = 's' ORDER "
        "BY "
        "1;";

    const char* key_column_usage_query =
        "SELECT constraint_name || ':' || column_name || ':' || CAST(ordinal_position AS text) || ':' || "
        "coalesce(CAST(position_in_unique_constraint AS text), '-') FROM information_schema.key_column_usage WHERE "
        "table_schema = 's' ORDER BY constraint_name, ordinal_position;";

    const char* referential_constraints_query =
        "SELECT constraint_name || ':' || unique_constraint_schema || '.' || unique_constraint_name || ':' || "
        "match_option || ':' || update_rule || ':' || delete_rule FROM information_schema.referential_constraints "
        "WHERE constraint_schema = 's' ORDER BY 1;";

} // namespace

TEST_CASE("integration::cpp::constraint_views::table_constraints") {
    session_sql::fixture_t db("test_constraint_views/table_constraints");
    const otterbrix::session_id_t session;
    create_keyed_tables(db, session);

    const strings expected{"s.f:f_x_fkey:FOREIGN KEY:-",
                           "s.f:f_y_z_fkey:FOREIGN KEY:-",
                           "s.p:p_b_check:CHECK:-",
                           "s.p:p_b_key:UNIQUE:YES",
                           "s.p:p_pkey:PRIMARY KEY:-"};
    CHECK(db.strings(session, table_constraints_query) == expected);

    SECTION("a dropped constraint is gone") {
        db.ok(session, "ALTER TABLE s.p DROP CONSTRAINT p_b_check;");
        CHECK(db.strings(session,
                         "SELECT constraint_name FROM information_schema.table_constraints WHERE table_name = 'p' "
                         "ORDER BY 1;") == strings{"p_b_key", "p_pkey"});
    }
    SECTION("restart") {
        db.restart();
        CHECK(db.strings(session, table_constraints_query) == expected);
    }
}

TEST_CASE("integration::cpp::constraint_views::key_column_usage") {
    session_sql::fixture_t db("test_constraint_views/key_column_usage");
    const otterbrix::session_id_t session;
    create_keyed_tables(db, session);

    // y references a, the second column of p's key; z references c, its first.
    CHECK(db.strings(session, key_column_usage_query) == strings{"f_x_fkey:x:1:1",
                                                                 "f_y_z_fkey:y:1:2",
                                                                 "f_y_z_fkey:z:2:1",
                                                                 "p_b_key:b:1:-",
                                                                 "p_pkey:c:1:-",
                                                                 "p_pkey:a:2:-"});
}

TEST_CASE("integration::cpp::constraint_views::referential_constraints") {
    session_sql::fixture_t db("test_constraint_views/referential_constraints");
    const otterbrix::session_id_t session;
    create_keyed_tables(db, session);

    CHECK(db.strings(session, referential_constraints_query) ==
          strings{"f_x_fkey:s.p_b_key:FULL:RESTRICT:NO ACTION", "f_y_z_fkey:s.p_pkey:NONE:NO ACTION:CASCADE"});
}

TEST_CASE("integration::cpp::constraint_views::constraint_definitions") {
    session_sql::fixture_t db("test_constraint_views/constraint_definitions");
    const otterbrix::session_id_t session;
    create_keyed_tables(db, session);

    const std::string definitions = "SELECT conname || ' ' || pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint "
                                    "WHERE conrelid IN (SELECT oid FROM pg_catalog.pg_class WHERE relname IN ('p', "
                                    "'f')) ORDER BY 1;";
    const strings expected{"f_x_fkey FOREIGN KEY (x) REFERENCES s.p(b) MATCH FULL ON UPDATE RESTRICT",
                           "f_y_z_fkey FOREIGN KEY (y, z) REFERENCES s.p(a, c) ON DELETE CASCADE",
                           "p_b_check CHECK (b > 0)",
                           "p_b_key UNIQUE (b)",
                           "p_pkey PRIMARY KEY (c, a)"};
    CHECK(db.strings(session, definitions) == expected);

    SECTION("pretty prints the same") {
        CHECK(db.strings(session,
                         "SELECT pg_get_constraintdef(oid, true) FROM pg_catalog.pg_constraint WHERE conname = "
                         "'p_pkey';") == strings{"PRIMARY KEY (c, a)"});
    }
    SECTION("a renamed column is printed by its new name") {
        db.ok(session, "ALTER TABLE s.p RENAME COLUMN c TO \"Order\";");
        CHECK(db.strings(session,
                         "SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint WHERE conname = "
                         "'p_pkey';") == strings{"PRIMARY KEY (\"Order\", a)"});
    }
    SECTION("an oid of no constraint is NULL") {
        CHECK(db.strings(session,
                         "SELECT coalesce(pg_get_constraintdef(CAST(oid AS oid)), 'none') FROM pg_catalog.pg_class "
                         "WHERE relname = 'p';") == strings{"none"});
    }
    SECTION("restart") {
        db.restart();
        CHECK(db.strings(session, definitions) == expected);
    }
}

TEST_CASE("integration::cpp::constraint_views::index_definitions") {
    session_sql::fixture_t db("test_constraint_views/index_definitions");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TABLE s.t (a bigint, b bigint, c bigint);");
    db.ok(session, "CREATE INDEX t_c ON s.t (c);");
    db.ok(session, "CREATE INDEX t_a ON s.t USING hash (a);");

    const auto of_index = [](const std::string& call) {
        return "SELECT " + call +
               " FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid WHERE c.relname = "
               "'t_c';";
    };
    CHECK(db.strings(session, of_index("pg_get_indexdef(i.indexrelid)")) ==
          strings{"CREATE INDEX t_c ON s.t USING btree (c)"});
    CHECK(db.strings(session, of_index("pg_get_indexdef(i.indexrelid, 0, true)")) ==
          strings{"CREATE INDEX t_c ON s.t USING btree (c)"});
    CHECK(db.strings(session, of_index("pg_get_indexdef(i.indexrelid, 1, false)")) == strings{"c"});
    CHECK(db.strings(session, of_index("pg_get_indexdef(i.indexrelid, 2, false)")) == strings{""});
    CHECK(db.strings(session,
                     "SELECT pg_get_indexdef(i.indexrelid) FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class c ON "
                     "c.oid = i.indexrelid WHERE c.relname = 't_a';") ==
          strings{"CREATE INDEX t_a ON s.t USING hash (a)"});
}
