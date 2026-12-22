#include "session_sql_fixture.hpp"

#include <catch2/catch_test_macros.hpp>
#include <components/catalog/catalog_oids.hpp>
#include <components/catalog/ddl_metadata_builder.hpp>
#include <components/logical_plan/execution_plan.hpp>
#include <components/logical_plan/node_insert.hpp>
#include <components/logical_plan/node_sequence.hpp>
#include <components/logical_plan/param_storage.hpp>

#include <string>
#include <vector>

using namespace components;

namespace {

    using strings = std::vector<std::string>;
    using ints = std::vector<std::int64_t>;

    // The plan a host sends to add a role: one pg_authid row, its oid left to the statement's oid round.
    logical_plan::node_ptr role_write(std::pmr::memory_resource* resource,
                                      const std::string& name,
                                      catalog::oid_t oid = catalog::INVALID_OID) {
        auto insert = logical_plan::make_node_insert(resource, catalog::make_pg_authid_row(resource, oid, name, {}));
        insert->set_table_oid(catalog::well_known_oid::pg_authid_table);
        return insert;
    }

    cursor::cursor_t_ptr
    execute(session_sql::fixture_t& db, const otterbrix::session_id_t& session, logical_plan::node_ptr root) {
        auto* resource = db.dispatcher()->resource();
        logical_plan::execution_plan_t plan{resource, std::move(root), logical_plan::make_parameter_node(resource)};
        return db.dispatcher()->execute_plan(session, std::move(plan));
    }

    const std::string role_names = "SELECT rolname FROM pg_catalog.pg_authid ORDER BY rolname;";

} // namespace

TEST_CASE("integration::cpp::roles::bootstrap_role") {
    session_sql::fixture_t db("test_roles/bootstrap");
    const otterbrix::session_id_t session;

    CHECK(db.strings(session, role_names) == strings{"otterbrix"});
    CHECK(db.ints(session, "SELECT CAST(oid AS bigint) FROM pg_catalog.pg_authid;") == ints{10});
    CHECK(db.strings(session,
                     "SELECT rolname FROM pg_catalog.pg_roles WHERE rolsuper AND rolcanlogin AND rolbypassrls "
                     "AND rolconnlimit = -1 AND rolvaliduntil IS NULL;") == strings{"otterbrix"});
    CHECK(db.strings(session, "SELECT rolpassword FROM pg_catalog.pg_roles;") == strings{"********"});
}

TEST_CASE("integration::cpp::roles::catalog_write") {
    session_sql::fixture_t db("test_roles/catalog_write");
    const otterbrix::session_id_t session;
    auto* resource = db.dispatcher()->resource();

    {
        // Released here: a cursor must not outlive the engine a restart replaces.
        auto written = execute(db, session, role_write(resource, "reader"));
        INFO(session_sql::error_of(written));
        REQUIRE(written->is_success());
    }
    REQUIRE(execute(db, session, role_write(resource, "writer"))->is_success());

    CHECK(db.strings(session, role_names) == strings{"otterbrix", "reader", "writer"});
    // Each row took an oid of its own from the generator, past the built-in range.
    CHECK(db.ints(session,
                  "SELECT CAST(count(DISTINCT oid) AS bigint) FROM pg_catalog.pg_authid WHERE oid >= " +
                      std::to_string(static_cast<unsigned>(catalog::FIRST_USER_OID)) + ";") == ints{2});
    CHECK(db.strings(session, "SELECT rolname FROM pg_catalog.pg_roles WHERE NOT rolcanlogin ORDER BY rolname;") ==
          strings{"reader", "writer"});

    SECTION("a taken name") {
        CHECK(execute(db, session, role_write(resource, "reader"))->is_error());
        CHECK(execute(db, session, role_write(resource, "otterbrix"))->is_error());
        CHECK(db.strings(session, role_names) == strings{"otterbrix", "reader", "writer"});
    }

    SECTION("an oid written by the caller") {
        CHECK(execute(db, session, role_write(resource, "chosen", catalog::oid_t{70000}))->is_error());
        CHECK(db.strings(session, role_names) == strings{"otterbrix", "reader", "writer"});
    }

    SECTION("a catalog write that is not the statement") {
        auto sequence = boost::intrusive_ptr<logical_plan::node_t>(new logical_plan::node_sequence_t(resource));
        sequence->append_child(role_write(resource, "nested"));
        CHECK(execute(db, session, sequence)->is_error());
        CHECK(db.strings(session, role_names) == strings{"otterbrix", "reader", "writer"});
    }

    SECTION("a restart") {
        db.restart();
        CHECK(db.strings(session, role_names) == strings{"otterbrix", "reader", "writer"});
    }
}

TEST_CASE("integration::cpp::roles::create_role") {
    session_sql::fixture_t db("test_roles/create_role");
    const otterbrix::session_id_t session;

    db.ok(session, "CREATE ROLE analyst;");
    db.ok(session, "CREATE USER loader WITH CREATEDB CONNECTION LIMIT 5;");
    db.ok(session, "CREATE ROLE admin SUPERUSER NOINHERIT CREATEROLE REPLICATION LOGIN;");

    CHECK(db.strings(session, role_names) == strings{"admin", "analyst", "loader", "otterbrix"});
    CHECK(db.strings(session,
                     "SELECT rolname FROM pg_catalog.pg_roles WHERE NOT rolsuper AND rolinherit AND NOT rolcanlogin "
                     "AND NOT rolcreatedb AND rolconnlimit = -1;") == strings{"analyst"});
    CHECK(db.strings(session,
                     "SELECT rolname FROM pg_catalog.pg_roles WHERE rolcanlogin AND rolcreatedb AND NOT rolsuper AND "
                     "rolconnlimit = 5;") == strings{"loader"});
    CHECK(db.strings(session,
                     "SELECT rolname FROM pg_catalog.pg_roles WHERE rolsuper AND NOT rolinherit AND rolcreaterole AND "
                     "rolreplication AND rolcanlogin AND NOT rolcreatedb;") == strings{"admin"});

    CHECK(db.run(session, "CREATE ROLE analyst;")->is_error());
    CHECK(db.run(session, "CREATE ROLE secret PASSWORD 'x';")->is_error());
    CHECK(db.run(session, "CREATE ROLE member IN ROLE analyst;")->is_error());
    CHECK(db.run(session, "CREATE ROLE expiring VALID UNTIL '2030-01-01';")->is_error());
    CHECK(db.run(session, "INSERT INTO pg_catalog.pg_authid (rolname) VALUES ('smuggled');")->is_error());
    CHECK(db.strings(session, role_names) == strings{"admin", "analyst", "loader", "otterbrix"});
}

TEST_CASE("integration::cpp::roles::drop_role") {
    session_sql::fixture_t db("test_roles/drop_role");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE ROLE analyst;");
    db.ok(session, "CREATE ROLE loader;");

    db.ok(session, "DROP ROLE analyst;");
    CHECK(db.strings(session, role_names) == strings{"loader", "otterbrix"});

    CHECK(db.run(session, "DROP ROLE analyst;")->is_error());
    db.ok(session, "DROP ROLE IF EXISTS analyst;");
    CHECK(db.run(session, "DROP ROLE otterbrix;")->is_error());
    CHECK(db.run(session, "DROP ROLE loader, otterbrix;")->is_error());
    CHECK(db.strings(session, role_names) == strings{"loader", "otterbrix"});

    SECTION("a name freed by a drop is taken again") {
        db.ok(session, "DROP ROLE loader;");
        db.ok(session, "CREATE ROLE loader;");
        CHECK(db.strings(session, role_names) == strings{"loader", "otterbrix"});
    }

    SECTION("a rolled back transaction") {
        db.ok(session, "BEGIN;");
        db.ok(session, "DROP ROLE loader;");
        db.ok(session, "CREATE ROLE temporary;");
        CHECK(db.strings(session, role_names) == strings{"otterbrix", "temporary"});
        db.ok(session, "ROLLBACK;");
        CHECK(db.strings(session, role_names) == strings{"loader", "otterbrix"});
    }
}

// Two transactions add one name: the second cannot commit it, whichever of its statements finds the first.
TEST_CASE("integration::cpp::roles::concurrent_writes_of_one_name") {
    session_sql::fixture_t db("test_roles/concurrent");
    const otterbrix::session_id_t first;
    const otterbrix::session_id_t second;
    auto* resource = db.dispatcher()->resource();

    db.ok(first, "BEGIN;");
    db.ok(second, "BEGIN;");
    REQUIRE(execute(db, first, role_write(resource, "shared"))->is_success());
    auto rival = execute(db, second, role_write(resource, "shared"));
    db.ok(first, "COMMIT;");
    const bool refused = rival->is_error() || db.run(second, "COMMIT;")->is_error();
    CHECK(refused);
    if (!rival->is_error()) {
        db.run(second, "ROLLBACK;");
    }

    CHECK(db.strings(first, role_names) == strings{"otterbrix", "shared"});
}
