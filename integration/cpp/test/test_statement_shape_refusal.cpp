#include "integration_fixture_path.hpp"
#include "test_config.hpp"

#include <catch2/catch_test_macros.hpp>

#include <components/planner/view_expansion.hpp>
#include <core/pmr.hpp>

#include <string>

// parser.h's contract: raw_parser's list may be EMPTY (no statement) or hold MULTIPLE statements.
// No caller checked list_length() before linitial(): empty read past the end of the pmr::list,
// multi-statement silently ran only the first, and both reported success.

using namespace components;

namespace {
    std::string error_text(const cursor::cursor_t_ptr& cursor) { return std::string{cursor->get_error().what.c_str()}; }
} // namespace

TEST_CASE("integration::cpp::statement_shape::no_statement") {
    auto config = test_create_config(integration_fixture_path("test_statement_shape_w3/no_statement"));
    test_clear_directory(config);
    test_spaces space(config);
    auto* dispatcher = space.dispatcher();
    using session::transaction_status_t;

    const otterbrix::session_id_t session;
    const auto run = [&](const char* text) { return dispatcher->execute_sql(session, text); };
    const auto check_empty = [&](transaction_status_t status) {
        for (const char* text : {";", "", "   ", ";;", " ; ; ", "-- only a comment", "/* only a comment */;"}) {
            INFO("query: '" << text << "'");
            for (const auto& cursor : {run(text),
                                       dispatcher->execute_sql_with_params(session, text, {}),
                                       dispatcher->describe_sql(session, text, {})}) {
                REQUIRE(cursor->is_success());
                CHECK(cursor->size() == 0);
                CHECK(cursor->column_count() == 0);
                CHECK(cursor->parameter_types().empty());
                CHECK_FALSE(cursor->is_write());
                CHECK(cursor->transaction_status() == status);
            }
        }
    };

    check_empty(transaction_status_t::idle);
    REQUIRE(run("CREATE SCHEMA shapedb;")->is_success());
    REQUIRE(run("CREATE TABLE shapedb.t (id INT);")->is_success());

    REQUIRE(run("BEGIN;")->is_success());
    REQUIRE(run("INSERT INTO shapedb.t (id) VALUES (1);")->is_success());
    check_empty(transaction_status_t::in_transaction);
    REQUIRE(run("COMMIT;")->is_success());
    CHECK(run("SELECT id FROM shapedb.t;")->size() == 1);

    REQUIRE(run("BEGIN;")->is_success());
    REQUIRE(run("SELECT id FROM shapedb.missing;")->is_error());
    check_empty(transaction_status_t::failed);
    CHECK(run("SELECT id FROM shapedb.t;")->is_error());
    REQUIRE(run("ROLLBACK;")->is_success());
    check_empty(transaction_status_t::idle);

    // Statements beside empty ones still run.
    CHECK(run("; SELECT id FROM shapedb.t; ;")->size() == 1);
    CHECK(dispatcher->copy_from(session, ";", "1\n")->is_error());

    dispatcher->close_session(session);
    const otterbrix::session_id_t other;
    CHECK(dispatcher->execute_sql(other, ";")->is_success());
}

TEST_CASE("integration::cpp::statement_shape::multi_statement_is_refused_whole") {
    auto config = test_create_config(integration_fixture_path("test_statement_shape_w3/multi"));
    test_clear_directory(config);
    test_spaces space(config);
    auto* dispatcher = space.dispatcher();

    {
        auto session = otterbrix::session_id_t();
        REQUIRE(dispatcher->execute_sql(session, "CREATE SCHEMA shapedb;")->is_success());
    }
    {
        auto session = otterbrix::session_id_t();
        REQUIRE(dispatcher->execute_sql(session, "CREATE TABLE shapedb.t (id INT);")->is_success());
    }

    {
        auto session = otterbrix::session_id_t();
        auto cursor = dispatcher->execute_sql(session,
                                              "INSERT INTO shapedb.t (id) VALUES (1); "
                                              "INSERT INTO shapedb.t (id) VALUES (2);");
        // BEFORE: success — the FIRST insert ran, the second was silently dropped.
        REQUIRE_FALSE(cursor->is_success());
        CHECK(error_text(cursor).find("2 statements") != std::string::npos);
    }

    {
        auto session = otterbrix::session_id_t();
        auto cursor = dispatcher->execute_sql(session, "SELECT id FROM shapedb.t;");
        REQUIRE(cursor->is_success());
        CHECK(cursor->size() == 0);
    }

    {
        auto session = otterbrix::session_id_t();
        auto cursor = dispatcher->execute_sql_with_params(session,
                                                          "INSERT INTO shapedb.t (id) VALUES (1); "
                                                          "INSERT INTO shapedb.t (id) VALUES (2);",
                                                          {});
        REQUIRE_FALSE(cursor->is_success());
        CHECK(error_text(cursor).find("2 statements") != std::string::npos);
    }
}

// The third violator of the same contract, reached without an engine: the planner's view-body re-parse.
TEST_CASE("integration::cpp::statement_shape::view_body_reparse_checks_statement_count") {
    auto resource = core::pmr::otterbrix_resource();

    SECTION("a body with no statement in it is refused by name") {
        auto body = planner::expand_view_body(&resource, core::body_sql_t{";"});
        REQUIRE(body.has_error());
        CHECK(std::string{body.error().what}.find("no statement") != std::string::npos);
    }

    SECTION("a body with two statements is refused, not silently halved") {
        // BEFORE: the second statement was dropped and the first came back as the whole body -- success.
        auto body =
            planner::expand_view_body(&resource, core::body_sql_t{"SELECT id FROM vdb.vt; SELECT id FROM vdb.vt"});
        REQUIRE(body.has_error());
        CHECK(std::string{body.error().what}.find("2 statements") != std::string::npos);
    }
}
