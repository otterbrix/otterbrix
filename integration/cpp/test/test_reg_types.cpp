#include "session_sql_fixture.hpp"

#include <catch2/catch_test_macros.hpp>

#include <components/compute/function.hpp>

#include <algorithm>
#include <string>
#include <vector>

namespace {

    using strings = std::vector<std::string>;
    using oids = std::vector<components::types::oid_t>;

    // A reg* result reaches the client as its text, as a driver reads it.
    void check_text_column(session_sql::fixture_t& db, const otterbrix::session_id_t& session, const std::string& sql) {
        auto cursor = db.ok(session, sql);
        REQUIRE(cursor->type_data().size() == 1);
        CHECK(cursor->type_data().front().type() == components::types::logical_type::TEXT);
    }

    using components::types::logical_type;

    core::error_t probe_exec(components::compute::kernel_context&,
                             const components::vector::data_chunk_t& inputs,
                             components::vector::vector_t& output) {
        auto* rows = output.data<int64_t>();
        for (uint64_t row = 0; row < inputs.size(); ++row) {
            rows[row] = 0;
        }
        return core::error_t::no_error();
    }

    // A function "probe" of one argument of `argument`; one per signature, as a host registers an overload.
    components::compute::function_ptr make_probe(std::pmr::memory_resource* resource, logical_type argument) {
        namespace compute = components::compute;
        compute::function_doc doc{resource, "probe", "probe", {"value"}, false};
        auto function = core::pmr::make_polymorphic_unique<compute::vector_function>(resource,
                                                                                     "probe",
                                                                                     compute::arity::unary(),
                                                                                     doc,
                                                                                     std::size_t{1},
                                                                                     compute::volatility_t::volatile_);
        compute::kernel_signature_t signature(compute::function_type_t::vector,
                                              {compute::parameter_type::exact(argument)},
                                              {compute::output_type::fixed(logical_type::BIGINT)});
        auto added = function->add_kernel(resource, compute::vector_kernel{std::move(signature), probe_exec});
        REQUIRE_FALSE(added.contains_error());
        return function;
    }

} // namespace

TEST_CASE("integration::cpp::reg_types::regclass") {
    session_sql::fixture_t db("test_reg_types/regclass");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TABLE t (a bigint);");
    db.ok(session, "CREATE TABLE s.t (a bigint, b text);");
    db.ok(session, "CREATE TABLE \"Mixed\" (a bigint);");

    check_text_column(db, session, "SELECT 'pg_class'::regclass;");
    CHECK(db.strings(session, "SELECT 'pg_class'::regclass;") == strings{"pg_class"});
    CHECK(db.strings(session, "SELECT 'pg_catalog.pg_class'::regclass;") == strings{"pg_class"});
    CHECK(db.oids(session, "SELECT 'pg_class'::regclass::oid;") == oids{components::types::oid_t{1259}});
    CHECK(db.strings(session, "SELECT 1259::regclass;") == strings{"pg_class"});
    CHECK(db.strings(session, "SELECT '1259'::regclass;") == strings{"pg_class"});
    CHECK(db.strings(session, "SELECT 'pg_class'::regclass::text;") == strings{"pg_class"});
    // An oid no relation has prints as its digits.
    CHECK(db.strings(session, "SELECT 4000000000::regclass;") == strings{"4000000000"});

    // Qualified only when the search path would not find it; quoted when its name needs it.
    CHECK(db.strings(session, "SELECT 't'::regclass;") == strings{"t"});
    CHECK(db.strings(session, "SELECT 's.t'::regclass;") == strings{"s.t"});
    CHECK(db.strings(session, "SELECT ' S . T '::regclass;") == strings{"s.t"});
    CHECK(db.strings(session, "SELECT '\"Mixed\"'::regclass;") == strings{"\"Mixed\""});
    CHECK(db.run(session, "SELECT 'Mixed'::regclass;")->is_error());
    CHECK(db.run(session, "SELECT 'missing'::regclass;")->is_error());
    CHECK(db.run(session, "SELECT 'a..b'::regclass;")->is_error());
    CHECK(db.strings(session, "SELECT to_regclass('missing');") == strings{"<null>"});
    CHECK(db.strings(session, "SELECT to_regclass('s.t');") == strings{"s.t"});

    // A reg* value meets an oid as one.
    CHECK(db.strings(session,
                     "SELECT attname FROM pg_catalog.pg_attribute WHERE attrelid = 's.t'::regclass AND attnum > 0 "
                     "ORDER BY attnum;") == strings{"a", "b"});
    CHECK(db.strings(session, "SELECT oid::regclass FROM pg_catalog.pg_class WHERE oid = 's.t'::regclass;") ==
          strings{"s.t"});
    CHECK(db.strings(session,
                     "SELECT CAST(c.oid AS regclass) FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON "
                     "n.oid = c.relnamespace WHERE n.nspname = 's';") == strings{"s.t"});
}

TEST_CASE("integration::cpp::reg_types::regtype") {
    session_sql::fixture_t db("test_reg_types/regtype");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TYPE s.pair_t AS (a integer, b text);");

    check_text_column(db, session, "SELECT 'int4'::regtype;");
    // The name format_type gives it, read back by either name.
    CHECK(db.strings(session, "SELECT 'int4'::regtype;") == strings{"integer"});
    CHECK(db.strings(session, "SELECT 'integer'::regtype;") == strings{"integer"});
    CHECK(db.strings(session, "SELECT 'double precision'::regtype;") == strings{"double precision"});
    CHECK(db.strings(session, "SELECT '_int4'::regtype;") == strings{"integer[]"});
    CHECK(db.strings(session, "SELECT 'integer[]'::regtype;") == strings{"integer[]"});
    CHECK(db.strings(session, "SELECT 23::regtype;") == strings{"integer"});
    CHECK(db.oids(session, "SELECT 'text'::regtype::oid;") == oids{components::types::oid_t{25}});
    CHECK(db.strings(session, "SELECT 's.pair_t'::regtype;") == strings{"s.pair_t"});
    CHECK(db.run(session, "SELECT 'nope'::regtype;")->is_error());
    CHECK(db.strings(session, "SELECT to_regtype('nope');") == strings{"<null>"});
    CHECK(db.strings(session, "SELECT typname FROM pg_catalog.pg_type WHERE oid = 'regclass'::regtype;") ==
          strings{"regclass"});
}

TEST_CASE("integration::cpp::reg_types::regnamespace") {
    session_sql::fixture_t db("test_reg_types/regnamespace");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE SCHEMA \"Odd\";");

    check_text_column(db, session, "SELECT 'pg_catalog'::regnamespace;");
    CHECK(db.strings(session, "SELECT 'pg_catalog'::regnamespace;") == strings{"pg_catalog"});
    CHECK(db.strings(session, "SELECT '\"Odd\"'::regnamespace;") == strings{"\"Odd\""});
    CHECK(db.oids(session, "SELECT 's'::regnamespace::oid;") ==
          db.oids(session, "SELECT oid FROM pg_catalog.pg_namespace WHERE nspname = 's';"));
    CHECK(db.strings(session,
                     "SELECT relname FROM pg_catalog.pg_class WHERE relnamespace = 'pg_catalog'::regnamespace "
                     "AND relname = 'pg_class';") == strings{"pg_class"});
    CHECK(db.run(session, "SELECT 'nope'::regnamespace;")->is_error());
    CHECK(db.run(session, "SELECT 'a.b'::regnamespace;")->is_error());
    CHECK(db.strings(session, "SELECT to_regnamespace('nope');") == strings{"<null>"});
}

TEST_CASE("integration::cpp::reg_types::regrole") {
    session_sql::fixture_t db("test_reg_types/regrole");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE ROLE analyst;");
    db.ok(session, "CREATE ROLE \"Odd\";");

    check_text_column(db, session, "SELECT 'otterbrix'::regrole;");
    CHECK(db.oids(session, "SELECT 'otterbrix'::regrole::oid;") == oids{components::types::oid_t{10}});
    CHECK(db.strings(session, "SELECT 10::regrole;") == strings{"otterbrix"});
    CHECK(db.strings(session, "SELECT '\"Odd\"'::regrole;") == strings{"\"Odd\""});
    CHECK(db.oids(session, "SELECT 'analyst'::regrole::oid;") ==
          db.oids(session, "SELECT oid FROM pg_catalog.pg_roles WHERE rolname = 'analyst';"));
    CHECK(db.strings(session, "SELECT oid::regrole FROM pg_catalog.pg_authid WHERE rolname = 'analyst';") ==
          strings{"analyst"});
    CHECK(db.strings(session, "SELECT 4000000000::regrole;") == strings{"4000000000"});
    CHECK(db.run(session, "SELECT 'nobody'::regrole;")->is_error());
    CHECK(db.run(session, "SELECT 'pg_catalog.analyst'::regrole;")->is_error());
    CHECK(db.strings(session, "SELECT to_regrole('nobody');") == strings{"<null>"});

    db.ok(session, "DROP ROLE analyst;");
    CHECK(db.strings(session, "SELECT to_regrole('analyst');") == strings{"<null>"});
}

TEST_CASE("integration::cpp::reg_types::regproc") {
    session_sql::fixture_t db("test_reg_types/regproc");
    const otterbrix::session_id_t session;
    auto* dispatcher = db.dispatcher();
    REQUIRE_FALSE(
        dispatcher->register_udf(session, make_probe(dispatcher->resource(), logical_type::BIGINT)).contains_error());

    const auto typeof_oid = db.oids(session, "SELECT oid FROM pg_catalog.pg_proc WHERE proname = 'pg_typeof';");
    REQUIRE(typeof_oid.size() == 1);
    check_text_column(db, session, "SELECT 'pg_typeof'::regproc;");
    CHECK(db.strings(session, "SELECT 'pg_typeof'::regproc;") == strings{"pg_typeof"});
    CHECK(db.oids(session, "SELECT 'pg_catalog.pg_typeof'::regproc::oid;") == typeof_oid);
    CHECK(db.strings(session, "SELECT " + std::to_string(static_cast<unsigned>(typeof_oid.front())) + "::regproc;") ==
          strings{"pg_typeof"});
    // sum has a row per argument type.
    CHECK(db.run(session, "SELECT 'sum'::regproc;")->is_error());
    CHECK(db.strings(session, "SELECT to_regproc('sum');") == strings{"<null>"});
    CHECK(db.strings(session, "SELECT 0::regproc;") == strings{"-"});
    CHECK(db.oids(session, "SELECT 'probe'::regproc::oid;") ==
          db.oids(session, "SELECT oid FROM pg_catalog.pg_proc WHERE proname = 'probe';"));
    CHECK(db.strings(session, "SELECT oid::regproc FROM pg_catalog.pg_proc WHERE proname = 'probe';") ==
          strings{"probe"});
    CHECK(db.run(session, "SELECT 'missing'::regproc;")->is_error());
    CHECK(db.run(session, "SELECT 'pg_catalog.probe'::regproc;")->is_error());
    CHECK(db.strings(session, "SELECT to_regproc('missing');") == strings{"<null>"});

    SECTION("two signatures of one name") {
        REQUIRE_FALSE(
            dispatcher->register_udf(session, make_probe(dispatcher->resource(), logical_type::TEXT)).contains_error());
        const auto schema = db.strings(session,
                                       "SELECT n.nspname FROM pg_catalog.pg_namespace n JOIN pg_catalog.pg_proc p ON "
                                       "p.pronamespace = n.oid WHERE p.proname = 'probe';");
        REQUIRE(schema.size() == 2);
        CHECK(db.run(session, "SELECT 'probe'::regproc;")->is_error());
        CHECK(db.run(session, "SELECT '" + schema.front() + ".probe'::regproc;")->is_error());
        CHECK(db.strings(session, "SELECT to_regproc('probe');") == strings{"<null>"});
        // The bare name finds neither, so each prints schema-qualified.
        CHECK(db.strings(session, "SELECT oid::regproc FROM pg_catalog.pg_proc WHERE proname = 'probe';") ==
              strings{schema.front() + ".probe", schema.back() + ".probe"});
    }
}

TEST_CASE("integration::cpp::reg_types::regprocedure") {
    session_sql::fixture_t db("test_reg_types/regprocedure");
    const otterbrix::session_id_t session;
    auto* dispatcher = db.dispatcher();
    REQUIRE_FALSE(
        dispatcher->register_udf(session, make_probe(dispatcher->resource(), logical_type::BIGINT)).contains_error());
    REQUIRE_FALSE(
        dispatcher->register_udf(session, make_probe(dispatcher->resource(), logical_type::TEXT)).contains_error());

    // Every function prints as text that reads back to it.
    CHECK(db.ok(session, "SELECT oid FROM pg_catalog.pg_proc;")->size() > 0);
    CHECK(db.ok(session, "SELECT oid FROM pg_catalog.pg_proc WHERE oid::regprocedure::text::regprocedure::oid <> oid;")
              ->size() == 0);

    check_text_column(db, session, "SELECT 'sum(bigint)'::regprocedure;");
    CHECK(db.strings(session, "SELECT 'sum(bigint)'::regprocedure;") == strings{"sum(bigint)"});
    CHECK(db.strings(session, "SELECT 'SUM( int8 )'::regprocedure;") == strings{"sum(bigint)"});
    CHECK(db.oids(session, "SELECT 'pg_catalog.sum(bigint)'::regprocedure::oid;") ==
          db.oids(session, "SELECT 'sum(bigint)'::regprocedure::oid;"));
    CHECK(db.oids(session, "SELECT 'sum(bigint)'::regprocedure::oid;") !=
          db.oids(session, "SELECT 'sum(integer)'::regprocedure::oid;"));
    CHECK(db.strings(session, "SELECT 'pg_typeof(\"any\")'::regprocedure;") == strings{"pg_typeof(\"any\")"});
    CHECK(db.strings(session, "SELECT 'pg_client_encoding()'::regprocedure;") == strings{"pg_client_encoding()"});
    // The arguments the executor binds are no argument of the function.
    CHECK(db.strings(session, "SELECT 'current_database()'::regprocedure;") == strings{"current_database()"});
    CHECK(db.oids(session, "SELECT '-'::regprocedure::oid;") == oids{components::types::oid_t{0}});
    CHECK(db.strings(session, "SELECT 0::regprocedure;") == strings{"-"});

    // Each overload of a user function by its argument types.
    const auto probes = db.oids(session, "SELECT oid FROM pg_catalog.pg_proc WHERE proname = 'probe' ORDER BY oid;");
    REQUIRE(probes.size() == 2);
    const auto by_bigint = db.oids(session, "SELECT 'probe(bigint)'::regprocedure::oid;");
    const auto by_text = db.oids(session, "SELECT 'probe(text)'::regprocedure::oid;");
    REQUIRE(by_bigint.size() == 1);
    REQUIRE(by_text.size() == 1);
    CHECK(by_bigint.front() != by_text.front());
    CHECK(std::find(probes.begin(), probes.end(), by_bigint.front()) != probes.end());
    CHECK(std::find(probes.begin(), probes.end(), by_text.front()) != probes.end());
    CHECK(db.strings(session, "SELECT 'probe(bigint)'::regprocedure;") == strings{"probe(bigint)"});

    CHECK(db.run(session, "SELECT 'sum'::regprocedure;")->is_error());
    CHECK(db.run(session, "SELECT 'sum(bigint'::regprocedure;")->is_error());
    CHECK(db.run(session, "SELECT 'sum(text)'::regprocedure;")->is_error());
    CHECK(db.run(session, "SELECT 'sum(no_such_type)'::regprocedure;")->is_error());
    CHECK(db.run(session, "SELECT 'pg_catalog.probe(bigint)'::regprocedure;")->is_error());
    CHECK(db.strings(session, "SELECT to_regprocedure('sum(text)');") == strings{"<null>"});
    CHECK(db.strings(session, "SELECT to_regprocedure('sum(no_such_type)');") == strings{"<null>"});
    CHECK(db.strings(session, "SELECT to_regprocedure('sum(bigint)');") == strings{"sum(bigint)"});
}

TEST_CASE("integration::cpp::reg_types::columns") {
    session_sql::fixture_t db("test_reg_types/columns");
    const otterbrix::session_id_t session;
    CHECK(db.run(session, "CREATE TABLE r (c regclass);")->is_error());
    CHECK(db.run(session, "CREATE TABLE r (c regtype[]);")->is_error());
    db.ok(session, "CREATE TABLE r (c bigint);");
    CHECK(db.run(session, "ALTER TABLE r ADD COLUMN d regnamespace;")->is_error());
    CHECK(db.run(session, "ALTER TABLE r ADD COLUMN e regprocedure;")->is_error());
}

// Wherever a reg* value reaches the result, it is its text; ORDER BY orders it as the oid it is.
TEST_CASE("integration::cpp::reg_types::results") {
    session_sql::fixture_t db("test_reg_types/results");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    // Created b then a: by oid b comes first, by name a.
    db.ok(session, "CREATE TABLE s.b (x bigint);");
    db.ok(session, "CREATE TABLE s.a (x bigint);");
    db.ok(session, "CREATE TABLE r (id bigint);");

    const std::string of_s = " FROM pg_catalog.pg_class WHERE relnamespace = 's'::regnamespace";
    CHECK(db.strings(session, "SELECT oid::regclass" + of_s + " ORDER BY 1;") == strings{"s.b", "s.a"});
    CHECK(db.strings(session, "SELECT oid::regclass AS c" + of_s + " ORDER BY c DESC;") == strings{"s.a", "s.b"});
    CHECK(db.strings(session, "SELECT c FROM (SELECT 's.a'::regclass AS c) q;") == strings{"s.a"});
    CHECK(db.strings(session, "SELECT * FROM (SELECT 's.a'::regclass AS c) q;") == strings{"s.a"});
    CHECK(db.strings(session, "SELECT 's.b'::regclass UNION ALL SELECT 's.a'::regclass;") == strings{"s.b", "s.a"});
    CHECK(db.strings(session, "INSERT INTO r VALUES (1) RETURNING 's.a'::regclass;") == strings{"s.a"});
    // A reg* value inside a subquery stays one: it meets an oid.
    CHECK(db.strings(session, "SELECT relname FROM pg_catalog.pg_class WHERE oid = (SELECT 's.a'::regclass);") ==
          strings{"a"});
}

// An untyped literal compared with a reg* value is read as one (PostgreSQL resolves 'name' to the reg* type).
TEST_CASE("integration::cpp::reg_types::untyped_literal") {
    session_sql::fixture_t db("test_reg_types/untyped_literal");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE SCHEMA s;");
    db.ok(session, "CREATE TABLE s.a (x bigint);");
    CHECK(db.strings(session, "SELECT relname FROM pg_catalog.pg_class WHERE oid::regclass = 's.a';") == strings{"a"});
    CHECK(db.strings(session, "SELECT relname FROM pg_catalog.pg_class WHERE 's.a' = oid::regclass;") == strings{"a"});
    CHECK(db.strings(session,
                     "SELECT typname FROM pg_catalog.pg_type WHERE oid::regtype IN ('integer', 'text') ORDER BY 1;") ==
          strings{"int4", "text"});
}

// regtype input reads a type as the grammar does: its SQL names, a modifier and array bounds.
TEST_CASE("integration::cpp::reg_types::regtype_sql_names") {
    session_sql::fixture_t db("test_reg_types/regtype_sql_names");
    const otterbrix::session_id_t session;
    CHECK(db.strings(session, "SELECT 'int'::regtype;") == strings{"integer"});
    CHECK(db.strings(session, "SELECT 'INT8'::regtype;") == strings{"bigint"});
    // A character type is text, as a column of it is.
    CHECK(db.strings(session, "SELECT 'varchar(10)'::regtype;") == strings{"text"});
    CHECK(db.strings(session, "SELECT 'float(10)'::regtype;") == strings{"real"});
    CHECK(db.strings(session, "SELECT 'pg_catalog.int4'::regtype;") == strings{"integer"});
    CHECK(db.run(session, "SELECT 'int['::regtype;")->is_error());
    CHECK(db.run(session, "SELECT 'int[] x'::regtype;")->is_error());
    CHECK(db.strings(session, "SELECT 'float'::regtype;") == strings{"double precision"});
    CHECK(db.strings(session, "SELECT 'timestamp with time zone'::regtype;") == strings{"timestamp with time zone"});
    CHECK(db.strings(session, "SELECT 'numeric(10, 2)'::regtype;") == strings{"numeric"});
    CHECK(db.strings(session, "SELECT 'int[]'::regtype;") == strings{"integer[]"});
    CHECK(db.strings(session, "SELECT 'decimal'::regtype;") == strings{"numeric"});
}

TEST_CASE("integration::cpp::reg_types::pg_typeof") {
    session_sql::fixture_t db("test_reg_types/pg_typeof");
    const otterbrix::session_id_t session;
    db.ok(session, "CREATE TYPE pair_t AS (a integer, b text);");
    db.ok(session, "CREATE TABLE t (i integer, n numeric(10, 2), p pair_t);");
    db.ok(session, "INSERT INTO t VALUES (1, 1.5, ROW(1, 'x'));");
    CHECK(db.strings(session, "SELECT pg_typeof(1::smallint);") == strings{"smallint"});
    CHECK(db.strings(session, "SELECT pg_typeof('a'::text);") == strings{"text"});
    CHECK(db.strings(session, "SELECT pg_typeof(i) FROM t;") == strings{"integer"});
    CHECK(db.strings(session, "SELECT pg_typeof(n) FROM t;") == strings{"numeric"});
    CHECK(db.strings(session, "SELECT pg_typeof(p) FROM t;") == strings{"pair_t"});
    CHECK(db.strings(session, "SELECT pg_typeof(ARRAY[i, i]) FROM t;") == strings{"integer[]"});
    CHECK(db.oids(session, "SELECT pg_typeof(i)::oid FROM t;") == oids{components::types::oid_t{23}});
    // A value whose type pg_type has no row for.
    CHECK(db.run(session, "SELECT pg_typeof('a');")->is_error());
}
