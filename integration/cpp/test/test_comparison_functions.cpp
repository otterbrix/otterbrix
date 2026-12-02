#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <integration/cpp/connection.hpp>
#include <unistd.h>

#include <string>
#include <vector>

// num_nulls, num_nonnulls and IS [NOT] DISTINCT FROM, as PostgreSQL 18 answers them.

namespace {

    using otterbrix::connection_t;

    void require_ok(connection_t& session, const std::string& sql) {
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
    }

    // The texts of the first column of `sql`, row by row; "<null>" for NULL.
    std::vector<std::string> texts_of(connection_t& session, const std::string& sql) {
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        std::vector<std::string> texts;
        for (size_t row = 0; row < cursor->size(); row++) {
            auto null = cursor->is_null(0, row);
            REQUIRE_FALSE(null.has_error());
            if (null.value()) {
                texts.emplace_back("<null>");
                continue;
            }
            auto value = cursor->get<std::string_view>(0, row);
            REQUIRE_FALSE(value.has_error());
            texts.emplace_back(value.value());
        }
        return texts;
    }

    std::string number_of(connection_t& session, const std::string& expression) {
        const auto texts = texts_of(session, "SELECT CAST((" + expression + ") AS TEXT);");
        REQUIRE(texts.size() == 1);
        return texts.front();
    }

    // The boolean `expression` answers; never NULL here.
    bool holds(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        auto null = cursor->is_null(0, 0);
        REQUIRE_FALSE(null.has_error());
        REQUIRE_FALSE(null.value());
        auto value = cursor->get<bool>(0, 0);
        REQUIRE_FALSE(value.has_error());
        return value.value();
    }

    configuration::config fresh_config(const std::string& name) {
        auto config =
            test_create_config(integration_fixture_path("comparison_functions") / name / std::to_string(::getpid()));
        test_clear_directory(config);
        config.log.level = log_t::level::off;
        return config;
    }

} // namespace

TEST_CASE("integration::cpp::comparison_functions::num_nulls") {
    auto instance = test_make_otterbrix(fresh_config("num_nulls"));
    connection_t session(instance);

    CHECK(number_of(session, "num_nonnulls(1, NULL, 2)") == "2");
    CHECK(number_of(session, "num_nulls(1, NULL, 2)") == "1");
    // each argument keeps its own type
    CHECK(number_of(session, "num_nulls(1, 'a', NULL, ARRAY[1, 2], 2.5)") == "1");
    CHECK(number_of(session, "num_nonnulls(NULL, NULL)") == "0");
    CHECK(session.execute("SELECT num_nulls();")->is_error());

    require_ok(session, "CREATE SCHEMA db;");
    require_ok(session, "CREATE TABLE db.t (id BIGINT, x BIGINT, s TEXT);");
    require_ok(session, "INSERT INTO db.t (id, x, s) VALUES (1, 1, 'a'), (2, NULL, 'b'), (3, NULL, NULL);");
    CHECK(texts_of(session, "SELECT CAST(num_nulls(x, s) AS TEXT) FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"0", "1", "2"});
    CHECK(texts_of(session, "SELECT CAST(id AS TEXT) FROM db.t WHERE num_nonnulls(x, s) = 1;") ==
          std::vector<std::string>{"2"});
}

TEST_CASE("integration::cpp::comparison_functions::is_distinct_from") {
    auto instance = test_make_otterbrix(fresh_config("is_distinct_from"));
    connection_t session(instance);

    CHECK(holds(session, "1 IS DISTINCT FROM 2"));
    CHECK_FALSE(holds(session, "1 IS DISTINCT FROM 1"));
    CHECK(holds(session, "1 IS DISTINCT FROM NULL"));
    CHECK_FALSE(holds(session, "NULL IS DISTINCT FROM NULL"));
    CHECK_FALSE(holds(session, "1 IS NOT DISTINCT FROM NULL"));
    CHECK(holds(session, "NULL IS NOT DISTINCT FROM NULL"));
    CHECK(holds(session, "2 IS NOT DISTINCT FROM 2.0"));
    CHECK_FALSE(holds(session, "'a' IS DISTINCT FROM 'a'"));
    // the internal function is not callable by name
    CHECK(session.execute("SELECT is_distinct_from(1, 2);")->is_error());

    require_ok(session, "CREATE SCHEMA db;");
    require_ok(session, "CREATE TABLE db.t (id BIGINT, x BIGINT, y BIGINT);");
    require_ok(session,
               "INSERT INTO db.t (id, x, y) VALUES (1, 1, 1), (2, 1, 2), (3, NULL, 2), (4, NULL, NULL), (5, 3, NULL);");
    CHECK(texts_of(session, "SELECT CAST(id AS TEXT) FROM db.t WHERE x IS DISTINCT FROM y ORDER BY id;") ==
          std::vector<std::string>{"2", "3", "5"});
    CHECK(texts_of(session, "SELECT CAST(id AS TEXT) FROM db.t WHERE x IS NOT DISTINCT FROM y ORDER BY id;") ==
          std::vector<std::string>{"1", "4"});
    CHECK(texts_of(session, "SELECT CAST(id AS TEXT) FROM db.t WHERE x IS DISTINCT FROM 1 ORDER BY id;") ==
          std::vector<std::string>{"3", "4", "5"});
    CHECK(texts_of(session, "SELECT CAST(x IS DISTINCT FROM y AS TEXT) FROM db.t ORDER BY id;") ==
          texts_of(session,
                   "SELECT CAST(CASE WHEN id IN (2, 3, 5) THEN true ELSE false END AS TEXT) FROM db.t ORDER BY id;"));
}
