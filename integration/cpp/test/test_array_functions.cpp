#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <integration/cpp/connection.hpp>
#include <unistd.h>

#include <string>
#include <vector>

// The array functions, as PostgreSQL 18 answers them for arrays of one dimension and lower bound 1.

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
        const auto texts = texts_of(session, "SELECT " + expression + ";");
        REQUIRE(texts.size() == 1);
        return texts.front();
    }

    // An integer answer as text.
    std::string number_of(connection_t& session, const std::string& expression) {
        return text_of(session, "CAST((" + expression + ") AS TEXT)");
    }

    // An array answer as its elements joined by commas, NULL ones spelled NULL.
    std::string elements_of(connection_t& session, const std::string& expression) {
        return text_of(session, "array_to_string(" + expression + ", ',', 'NULL')");
    }

    bool refused(connection_t& session, const std::string& expression) {
        return session.execute("SELECT " + expression + ";")->is_error();
    }

    configuration::config fresh_config(const std::string& name) {
        auto config =
            test_create_config(integration_fixture_path("array_functions") / name / std::to_string(::getpid()));
        test_clear_directory(config);
        config.log.level = log_t::level::off;
        return config;
    }

} // namespace

TEST_CASE("integration::cpp::array_functions::shape") {
    auto instance = test_make_otterbrix(fresh_config("shape"));
    connection_t session(instance);

    CHECK(text_of(session, "array_dims(ARRAY[1, 2, 3])") == "[1:3]");
    CHECK(number_of(session, "array_ndims(ARRAY[1, 2])") == "1");
    CHECK(number_of(session, "array_length(ARRAY[1, 2, 3], 1)") == "3");
    CHECK(number_of(session, "array_length(ARRAY[1, 2, 3], 2)") == "<null>");
    CHECK(number_of(session, "array_lower(ARRAY[1, 2], 1)") == "1");
    CHECK(number_of(session, "array_upper(ARRAY[1, 8, 3, 7], 1)") == "4");
    CHECK(number_of(session, "cardinality(ARRAY[1, 2, 3])") == "3");
}

TEST_CASE("integration::cpp::array_functions::building") {
    auto instance = test_make_otterbrix(fresh_config("building"));
    connection_t session(instance);

    CHECK(elements_of(session, "array_append(ARRAY[1, 2], 3)") == "1,2,3");
    CHECK(elements_of(session, "array_prepend(1, ARRAY[2, 3])") == "1,2,3");
    CHECK(elements_of(session, "array_cat(ARRAY[1, 2, 3], ARRAY[4, 5])") == "1,2,3,4,5");
    CHECK(elements_of(session, "array_append(ARRAY[1, 2], NULL)") == "1,2,NULL");
    CHECK(elements_of(session, "array_fill(11, ARRAY[3])") == "11,11,11");
    CHECK(elements_of(session, "array_fill(7, ARRAY[2], ARRAY[1])") == "7,7");
    CHECK(elements_of(session, "trim_array(ARRAY[1, 2, 3, 4, 5, 6], 2)") == "1,2,3,4");
    CHECK(refused(session, "trim_array(ARRAY[1, 2, 3], 4)"));
    CHECK(refused(session, "trim_array(ARRAY[1, 2, 3], -1)"));
    // one dimension, lower bound 1
    CHECK(refused(session, "array_fill(7, ARRAY[3, 3])"));
    CHECK(refused(session, "array_fill(7, ARRAY[3], ARRAY[2])"));
}

TEST_CASE("integration::cpp::array_functions::elements") {
    auto instance = test_make_otterbrix(fresh_config("elements"));
    connection_t session(instance);

    CHECK(number_of(session, "array_position(ARRAY['sun', 'mon', 'tue', 'wed', 'thu', 'fri', 'sat'], 'mon')") == "2");
    CHECK(number_of(session, "array_position(ARRAY[1, 2, 3, 2], 2, 3)") == "4");
    CHECK(number_of(session, "array_position(ARRAY[1, 2, 3], 9)") == "<null>");
    CHECK(number_of(session, "array_position(ARRAY[1, NULL, 3], NULL)") == "2");
    CHECK(elements_of(session, "array_positions(ARRAY['A', 'A', 'B', 'A'], 'A')") == "1,2,4");
    CHECK(elements_of(session, "array_remove(ARRAY[1, 2, 3, 2], 2)") == "1,3");
    CHECK(elements_of(session, "array_replace(ARRAY[1, 2, 5, 4], 5, 3)") == "1,2,3,4");
    CHECK(elements_of(session, "array_replace(ARRAY[1, NULL, 3], NULL, 2)") == "1,2,3");
}

TEST_CASE("integration::cpp::array_functions::order") {
    auto instance = test_make_otterbrix(fresh_config("order"));
    connection_t session(instance);

    CHECK(elements_of(session, "array_reverse(ARRAY[1, 2, 3])") == "3,2,1");
    CHECK(elements_of(session, "array_sort(ARRAY[3, NULL, 1, 2])") == "1,2,3,NULL");
    CHECK(elements_of(session, "array_sort(ARRAY[3, NULL, 1, 2], true)") == "NULL,3,2,1");
    CHECK(elements_of(session, "array_sort(ARRAY[3, NULL, 1, 2], true, false)") == "3,2,1,NULL");
    CHECK(elements_of(session, "array_sort(ARRAY['b', 'c', 'a'])") == "a,b,c");
    CHECK(elements_of(session, "array_sort(array_shuffle(ARRAY[5, 3, 1, 4, 2]))") == "1,2,3,4,5");
    CHECK(number_of(session, "cardinality(array_sample(ARRAY[1, 2, 3, 4, 5, 6], 3))") == "3");
    CHECK(elements_of(session, "array_sort(array_sample(ARRAY[5, 3, 1, 4, 2], 5))") == "1,2,3,4,5");
    CHECK(refused(session, "array_sample(ARRAY[1, 2, 3], 4)"));
}

TEST_CASE("integration::cpp::array_functions::array_to_string") {
    auto instance = test_make_otterbrix(fresh_config("to_string"));
    connection_t session(instance);

    CHECK(text_of(session, "array_to_string(ARRAY[1, 2, 3, NULL, 5], ',', '*')") == "1,2,3,*,5");
    CHECK(text_of(session, "array_to_string(ARRAY[1, 2, 3, NULL, 5], ',')") == "1,2,3,5");
    CHECK(text_of(session, "array_to_string(ARRAY['a', 'b'], ' - ')") == "a - b");
}

TEST_CASE("integration::cpp::array_functions::unnest") {
    auto instance = test_make_otterbrix(fresh_config("unnest"));
    connection_t session(instance);

    CHECK(texts_of(session, "SELECT CAST(x AS TEXT) FROM unnest(ARRAY[1, 2, 3]) AS u(x);") ==
          std::vector<std::string>{"1", "2", "3"});
}

TEST_CASE("integration::cpp::array_functions::columns") {
    auto instance = test_make_otterbrix(fresh_config("columns"));
    connection_t session(instance);

    require_ok(session, "CREATE SCHEMA db;");
    require_ok(session, "CREATE TABLE db.t (id BIGINT, v INT[]);");
    require_ok(session, "INSERT INTO db.t (id, v) VALUES (1, ARRAY[3, 1, 2]);");
    require_ok(session, "INSERT INTO db.t (id, v) VALUES (2, NULL);");
    require_ok(session, "INSERT INTO db.t (id, v) VALUES (3, ARRAY[2, 2]);");

    // INT[] meets a BIGINT literal: both take BIGINT
    CHECK(texts_of(session, "SELECT array_to_string(array_append(v, 4), ',') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"3,1,2,4", "4", "2,2,4"});
    CHECK(texts_of(session, "SELECT CAST(array_position(v, 2) AS TEXT) FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"3", "<null>", "1"});
    CHECK(texts_of(session, "SELECT CAST(cardinality(v) AS TEXT) FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"3", "<null>", "2"});
    CHECK(texts_of(session, "SELECT array_to_string(array_sort(v), ',') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"1,2,3", "<null>", "2,2"});
    CHECK(texts_of(session, "SELECT array_to_string(array_cat(v, v), ',') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"3,1,2,3,1,2", "<null>", "2,2,2,2"});
    CHECK(
        texts_of(session, "SELECT array_to_string(array_remove(v, CAST(id AS INTEGER)), ',') FROM db.t ORDER BY id;") ==
        std::vector<std::string>{"3,2", "<null>", "2,2"});
    // each row's elements start where the previous row's end
    CHECK(texts_of(session, "SELECT array_to_string(array_positions(v, 2), ',') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"3", "<null>", "1,2"});
    CHECK(texts_of(session, "SELECT array_to_string(array_reverse(v), ',') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"2,1,3", "<null>", "2,2"});
    CHECK(texts_of(session, "SELECT array_to_string(array_replace(v, 2, 9), ',') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"3,1,9", "<null>", "9,9"});
    CHECK(texts_of(session, "SELECT array_to_string(array_sort(array_shuffle(v)), ',') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"1,2,3", "<null>", "2,2"});
    CHECK(texts_of(session,
                   "SELECT array_to_string(array_sort(array_sample(v, cardinality(v))), ',') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"1,2,3", "<null>", "2,2"});
    CHECK(texts_of(session, "SELECT array_to_string(trim_array(v, 1), ',') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"3,1", "<null>", "2"});
    CHECK(texts_of(session, "SELECT array_dims(v) FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"[1:3]", "<null>", "[1:2]"});
    CHECK(texts_of(session, "SELECT array_to_string(array_fill(id, ARRAY[id]), ',') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"1", "2,2", "3,3,3"});
}

// An argument computed per row (a cast of a column, a CASE) wherever a call stands, not only in the select list.
TEST_CASE("integration::cpp::array_functions::computed_arguments") {
    auto instance = test_make_otterbrix(fresh_config("computed_arguments"));
    connection_t session(instance);

    require_ok(session, "CREATE SCHEMA db;");
    require_ok(session, "CREATE TABLE db.t (id BIGINT, names TEXT);");
    require_ok(session, "INSERT INTO db.t (id, names) VALUES (1, '3,1,2'), (2, '2'), (3, '5,4');");
    require_ok(session, "CREATE TABLE db.u (n INT);");
    require_ok(session, "INSERT INTO db.u (n) VALUES (1), (2), (3), (4);");

    CHECK(texts_of(session,
                   "SELECT CAST(id AS TEXT) FROM db.t WHERE array_position(string_to_array(names, ','), CAST(id AS "
                   "TEXT)) IS NOT NULL ORDER BY id;") == std::vector<std::string>{"1", "2"});
    CHECK(texts_of(session,
                   "SELECT CAST(n AS TEXT) FROM db.u ORDER BY array_position(ARRAY['4', '2', '3', '1'], CAST(n AS "
                   "TEXT));") == std::vector<std::string>{"4", "2", "3", "1"});
    CHECK(texts_of(session,
                   "SELECT CAST(t.id AS TEXT) || ':' || CAST(u.n AS TEXT) FROM db.t t JOIN db.u u ON "
                   "array_position(string_to_array(t.names, ','), CAST(u.n AS TEXT)) IS NOT NULL ORDER BY t.id, "
                   "u.n;") == std::vector<std::string>{"1:1", "1:2", "1:3", "2:2", "3:4"});
    CHECK(texts_of(session,
                   "SELECT CAST(n AS TEXT) FROM db.u WHERE coalesce(CASE WHEN n > 2 THEN n END, 0) = 0 ORDER BY "
                   "n;") == std::vector<std::string>{"1", "2"});
}

// ARRAY[...] with elements computed per row.
TEST_CASE("integration::cpp::array_functions::constructor") {
    auto instance = test_make_otterbrix(fresh_config("constructor"));
    connection_t session(instance);
    require_ok(session, "CREATE SCHEMA db;");
    require_ok(session, "CREATE TABLE db.t (id BIGINT, n INTEGER);");
    require_ok(session, "INSERT INTO db.t (id, n) VALUES (1, 10), (2, NULL), (3, 30);");

    CHECK(texts_of(session, "SELECT array_to_string(ARRAY[id, id * 10], ',') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"1,10", "2,20", "3,30"});
    CHECK(texts_of(session, "SELECT array_to_string(ARRAY[0, id], ',') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"0,1", "0,2", "0,3"});
    // a NULL element is kept
    CHECK(texts_of(session, "SELECT array_to_string(ARRAY[id, n], ',', 'NULL') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"1,10", "2,NULL", "3,30"});
    CHECK(texts_of(session, "SELECT array_to_string(ARRAY[id, NULL], ',', 'NULL') FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"1,NULL", "2,NULL", "3,NULL"});
    // INTEGER and BIGINT elements meet at BIGINT
    CHECK(texts_of(session, "SELECT CAST(array_position(ARRAY[n, id], 3) AS TEXT) FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"<null>", "<null>", "2"});
    CHECK(texts_of(session, "SELECT CAST(id AS TEXT) FROM db.t WHERE array_position(ARRAY[id, 5], 3) = 1;") ==
          std::vector<std::string>{"3"});
    CHECK(texts_of(session, "SELECT CAST(cardinality(ARRAY[ARRAY[id], ARRAY[id]]) AS TEXT) FROM db.t ORDER BY id;") ==
          std::vector<std::string>{"2", "2", "2"});
    CHECK(session.execute("SELECT array_construct(1, 2);")->is_error());

    require_ok(session, "CREATE VIEW db.v AS SELECT id, ARRAY[id, n] AS pair FROM db.t;");
    CHECK(texts_of(session, "SELECT array_to_string(pair, ',', 'NULL') FROM db.v ORDER BY id;") ==
          std::vector<std::string>{"1,10", "2,NULL", "3,30"});
}

// Past one chunk: 2500 elements, 2500 rows.
TEST_CASE("integration::cpp::array_functions::sizes") {
    auto instance = test_make_otterbrix(fresh_config("sizes"));
    connection_t session(instance);

    CHECK(number_of(session, "cardinality(array_fill(7, ARRAY[2500]))") == "2500");
    // array_positions over 2500 equal elements is 1 .. 2500
    CHECK(number_of(session, "array_position(array_positions(array_fill(7, ARRAY[2500]), 7), 2500)") == "2500");
    // unnest in FROM takes a literal only
    std::string literal = "ARRAY[1";
    for (int element = 2; element <= 2500; element++) {
        literal += "," + std::to_string(element);
    }
    literal += "]";
    const auto elements = texts_of(session, "SELECT CAST(x AS TEXT) FROM unnest(" + literal + ") AS u(x);");
    REQUIRE(elements.size() == 2500);
    for (size_t row = 0; row < elements.size(); row++) {
        REQUIRE(elements[row] == std::to_string(row + 1));
    }
    CHECK(refused(session, "array_fill(1, ARRAY[134217728])"));

    // three rows of 1501 elements: every row's own last element is found at 1501
    require_ok(session, "CREATE SCHEMA db;");
    require_ok(session, "CREATE TABLE db.t (id BIGINT);");
    require_ok(session, "INSERT INTO db.t (id) VALUES (1), (2), (3);");
    CHECK(texts_of(session,
                   "SELECT CAST(array_position(array_append(array_fill(0, ARRAY[1500]), id), id) AS TEXT) "
                   "FROM db.t ORDER BY id;") == std::vector<std::string>{"1501", "1501", "1501"});
    CHECK(
        texts_of(session,
                 "SELECT CAST(array_position(array_reverse(array_append(array_fill(0, ARRAY[1500]), id)), id) AS TEXT) "
                 "FROM db.t ORDER BY id;") == std::vector<std::string>{"1", "1", "1"});
}
