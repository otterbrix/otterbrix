#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <integration/cpp/connection.hpp>
#include <unistd.h>

#include <string>
#include <vector>

// enum_first, enum_last and enum_range, as PostgreSQL 18 answers them, and an enum's cast to its label.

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

    std::string text_of(connection_t& session, const std::string& expression) {
        const auto texts = texts_of(session, "SELECT CAST((" + expression + ") AS TEXT);");
        REQUIRE(texts.size() == 1);
        return texts.front();
    }

    bool refused(connection_t& session, const std::string& expression) {
        return session.execute("SELECT " + expression + ";")->is_error();
    }

    configuration::config fresh_config(const std::string& name) {
        auto config =
            test_create_config(integration_fixture_path("enum_functions") / name / std::to_string(::getpid()));
        test_clear_directory(config);
        config.log.level = log_t::level::off;
        return config;
    }

    void create_rainbow(connection_t& session) {
        require_ok(session, "CREATE TYPE rainbow AS ENUM ('red', 'orange', 'yellow', 'green', 'blue', 'purple');");
    }

} // namespace

TEST_CASE("integration::cpp::enum_functions::first_and_last") {
    auto instance = test_make_otterbrix(fresh_config("first_and_last"));
    connection_t session(instance);
    create_rainbow(session);

    CHECK(text_of(session, "enum_first(NULL::rainbow) = 'red'::rainbow") == "true");
    CHECK(text_of(session, "enum_last(NULL::rainbow) = 'purple'::rainbow") == "true");
    CHECK(text_of(session, "enum_first('green'::rainbow) = 'red'::rainbow") == "true");
    CHECK(text_of(session, "enum_last('red'::rainbow) = 'purple'::rainbow") == "true");
    // the enum is not known from a NULL alone, nor is a number one
    CHECK(refused(session, "enum_first(NULL)"));
    CHECK(refused(session, "enum_last(1)"));
}

TEST_CASE("integration::cpp::enum_functions::range") {
    auto instance = test_make_otterbrix(fresh_config("range"));
    connection_t session(instance);
    create_rainbow(session);
    require_ok(session, "CREATE TYPE answer AS ENUM ('yes', 'no');");

    CHECK(text_of(session, "cardinality(enum_range(NULL::rainbow))") == "6");
    CHECK(text_of(session, "array_position(enum_range(NULL::rainbow), 'green'::rainbow)") == "4");
    CHECK(text_of(session, "cardinality(enum_range('orange'::rainbow, 'green'::rainbow))") == "3");
    CHECK(text_of(session, "array_position(enum_range('orange'::rainbow, 'green'::rainbow), 'orange'::rainbow)") ==
          "1");
    CHECK(text_of(session, "array_position(enum_range('orange'::rainbow, 'green'::rainbow), 'red'::rainbow)") ==
          "<null>");
    CHECK(text_of(session, "cardinality(enum_range(NULL, 'green'::rainbow))") == "4");
    CHECK(text_of(session, "cardinality(enum_range('orange'::rainbow, NULL))") == "5");
    CHECK(text_of(session, "cardinality(enum_range('green'::rainbow, 'orange'::rainbow))") == "0");
    CHECK(refused(session, "enum_range('red'::rainbow, 'yes'::answer)"));
    CHECK(refused(session, "enum_range(NULL, NULL)"));
}

TEST_CASE("integration::cpp::enum_functions::labels") {
    auto instance = test_make_otterbrix(fresh_config("labels"));
    connection_t session(instance);
    create_rainbow(session);

    CHECK(text_of(session, "enum_first(NULL::rainbow)") == "red");
    CHECK(text_of(session, "enum_last(NULL::rainbow)") == "purple");
    CHECK(texts_of(session, "SELECT array_to_string(enum_range(NULL::rainbow), ',');") ==
          std::vector<std::string>{"red,orange,yellow,green,blue,purple"});
    CHECK(texts_of(session, "SELECT array_to_string(enum_range('orange'::rainbow, 'green'::rainbow), ',');") ==
          std::vector<std::string>{"orange,yellow,green"});

    require_ok(session, "CREATE SCHEMA db;");
    require_ok(session, "CREATE TABLE db.t (id BIGINT, c rainbow);");
    require_ok(session, "INSERT INTO db.t (id, c) VALUES (1, 'yellow'), (2, NULL), (3, 'blue');");
    CHECK(texts_of(session, "SELECT CAST(c AS TEXT) FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"yellow", "<null>", "blue"});
    CHECK(texts_of(session, "SELECT CAST(id AS TEXT) FROM db.t WHERE CAST(c AS TEXT) LIKE 'b%';") ==
          std::vector<std::string>{"3"});
}

TEST_CASE("integration::cpp::enum_functions::columns") {
    auto instance = test_make_otterbrix(fresh_config("columns"));
    connection_t session(instance);
    create_rainbow(session);
    require_ok(session, "CREATE SCHEMA db;");
    require_ok(session, "CREATE TABLE db.t (id BIGINT, c rainbow);");
    require_ok(session, "INSERT INTO db.t (id, c) VALUES (1, 'yellow'), (2, NULL), (3, 'blue');");

    CHECK(texts_of(session, "SELECT CAST(enum_first(c) = 'red'::rainbow AS TEXT) FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"true", "true", "true"});
    CHECK(texts_of(session, "SELECT CAST(cardinality(enum_range(c, NULL)) AS TEXT) FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"4", "6", "2"});
}
