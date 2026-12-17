#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <integration/cpp/connection.hpp>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <string>
#include <vector>

namespace {

    using otterbrix::connection_t;
    using list_t = std::vector<std::string>;

    template<typename T, typename Cursor>
    T cell(const Cursor& cursor, uint64_t column, uint64_t row) {
        auto value = cursor->template get<T>(column, row);
        REQUIRE_FALSE(value.has_error());
        return value.value();
    }

    template<typename Cursor>
    bool null_cell(const Cursor& cursor, uint64_t column, uint64_t row) {
        auto value = cursor->is_null(column, row);
        REQUIRE_FALSE(value.has_error());
        return value.value();
    }

    // The elements of a text[] cell; "<null>" for a NULL one.
    template<typename Cursor>
    list_t list_cell(const Cursor& cursor, uint64_t column, uint64_t row) {
        auto size = cursor->list_size(column, row);
        REQUIRE_FALSE(size.has_error());
        list_t elements;
        for (uint64_t index = 0; index < size.value(); ++index) {
            auto null = cursor->is_null(column, row, {index});
            REQUIRE_FALSE(null.has_error());
            if (null.value()) {
                elements.emplace_back("<null>");
                continue;
            }
            auto element = cursor->template get<std::string_view>(column, row, {index});
            REQUIRE_FALSE(element.has_error());
            elements.emplace_back(element.value());
        }
        return elements;
    }

    auto run(connection_t& session, const std::string& sql) {
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        return cursor;
    }

    bool near(double answer, double expected) {
        UNSCOPED_INFO(answer << " is not " << expected);
        return std::abs(answer - expected) <= 1e-9 * std::max(1.0, std::abs(expected));
    }

    configuration::config fresh_config(const std::string& name) {
        auto config =
            test_create_config(integration_fixture_path("aggregate_functions") / name / std::to_string(::getpid()));
        test_clear_directory(config);
        config.log.level = log_t::level::off;
        return config;
    }

    // id 1..4: g 'a', 'a', 'b', 'c'; n 12, 10, 7, NULL; flag true, false, true, NULL; s 'x', 'y', 'z', NULL
    void seed(connection_t& session) {
        run(session, "CREATE SCHEMA d;");
        run(session, "CREATE TABLE d.t (id BIGINT, g TEXT, n INTEGER, flag BOOLEAN, s TEXT);");
        run(session,
            "INSERT INTO d.t (id, g, n, flag, s) VALUES (1, 'a', 12, TRUE, 'x'), (2, 'a', 10, FALSE, 'y'), "
            "(3, 'b', 7, TRUE, 'z'), (4, 'c', NULL, NULL, NULL);");
    }

} // namespace

TEST_CASE("integration::cpp::aggregate_functions::general") {
    auto instance = test_make_otterbrix(fresh_config("general"));
    connection_t session(instance);
    seed(session);

    SECTION("by group") {
        auto cursor = run(session,
                          "SELECT g, bool_and(flag), bool_or(flag), every(flag), bit_and(n), bit_or(n), bit_xor(n), "
                          "any_value(s) FROM d.t GROUP BY g ORDER BY g;");
        REQUIRE(cursor->size() == 3);
        CHECK_FALSE(cell<bool>(cursor, 1, 0));
        CHECK(cell<bool>(cursor, 2, 0));
        CHECK_FALSE(cell<bool>(cursor, 3, 0));
        CHECK(cell<int32_t>(cursor, 4, 0) == 8);
        CHECK(cell<int32_t>(cursor, 5, 0) == 14);
        CHECK(cell<int32_t>(cursor, 6, 0) == 6);
        const auto any = cell<std::string_view>(cursor, 7, 0);
        CHECK((any == "x" || any == "y"));
        CHECK(cell<bool>(cursor, 1, 1));
        CHECK(cell<std::string_view>(cursor, 7, 1) == "z");
        for (uint64_t column = 1; column < 8; ++column) {
            INFO("column " << column);
            CHECK(null_cell(cursor, column, 2));
        }
    }
    SECTION("over no row") {
        auto cursor = run(session,
                          "SELECT bool_and(flag), bit_or(n), any_value(s), string_agg(s, ','), array_agg(s), "
                          "stddev(n), corr(n, n), regr_count(n, n) FROM d.t WHERE id > 100;");
        REQUIRE(cursor->size() == 1);
        for (uint64_t column = 0; column < 7; ++column) {
            INFO("column " << column);
            CHECK(null_cell(cursor, column, 0));
        }
        CHECK(cell<int64_t>(cursor, 7, 0) == 0);
    }
    SECTION("having, and an expression over an aggregate") {
        auto cursor = run(session, "SELECT g FROM d.t GROUP BY g HAVING bool_or(flag) AND bit_or(n) > 10;");
        REQUIRE(cursor->size() == 1);
        CHECK(cell<std::string_view>(cursor, 0, 0) == "a");
        auto longer = run(session, "SELECT upper(string_agg(s, '-')) FROM d.t WHERE g = 'a';");
        CHECK(cell<std::string_view>(longer, 0, 0) == "X-Y");
    }
    SECTION("a predicate as the argument") {
        auto cursor = run(session, "SELECT bool_and(n > 5), bool_or(n > 11) FROM d.t WHERE n IS NOT NULL;");
        CHECK(cell<bool>(cursor, 0, 0));
        CHECK(cell<bool>(cursor, 1, 0));
    }
    SECTION("filter and distinct") {
        auto cursor = run(session,
                          "SELECT bit_or(n) FILTER (WHERE id < 3), string_agg(DISTINCT g, ',') FILTER (WHERE g = 'a') "
                          "FROM d.t;");
        CHECK(cell<int32_t>(cursor, 0, 0) == 14);
        CHECK(cell<std::string_view>(cursor, 1, 0) == "a");
    }
    SECTION("an argument of another type") {
        for (const char* sql : {"SELECT bool_and(n) FROM d.t;",
                                "SELECT bit_or(s) FROM d.t;",
                                "SELECT string_agg(n, ',') FROM d.t;",
                                "SELECT stddev(s) FROM d.t;",
                                "SELECT string_agg(s) FROM d.t;",
                                "SELECT s FROM d.t WHERE bool_and(flag);"}) {
            INFO(sql);
            CHECK(session.execute(sql)->is_error());
        }
    }
}

TEST_CASE("integration::cpp::aggregate_functions::intervals") {
    auto instance = test_make_otterbrix(fresh_config("intervals"));
    connection_t session(instance);
    run(session, "CREATE SCHEMA d;");
    run(session, "CREATE TABLE d.t (g TEXT, v INTERVAL);");
    run(session,
        "INSERT INTO d.t VALUES ('a', '2 days'), ('a', '30 hours'), ('a', NULL), ('b', '1 month'), ('c', NULL);");

    auto cursor = run(session, "SELECT g, min(v), max(v) FROM d.t GROUP BY g ORDER BY g;");
    REQUIRE(cursor->size() == 3);
    CHECK(cell<core::date::interval_t>(cursor, 1, 0).time == std::chrono::hours{30});
    CHECK(cell<core::date::interval_t>(cursor, 2, 0).day.count() == 2);
    CHECK(cell<core::date::interval_t>(cursor, 1, 1).month.count() == 1);
    CHECK(null_cell(cursor, 1, 2));
    CHECK(null_cell(cursor, 2, 2));
}

TEST_CASE("integration::cpp::aggregate_functions::collecting") {
    auto instance = test_make_otterbrix(fresh_config("collecting"));
    connection_t session(instance);
    seed(session);

    auto cursor = run(session, "SELECT g, string_agg(s, ', '), array_agg(s) FROM d.t GROUP BY g ORDER BY g;");
    REQUIRE(cursor->size() == 3);
    CHECK(cell<std::string_view>(cursor, 1, 0) == "x, y");
    CHECK(list_cell(cursor, 2, 0) == list_t{"x", "y"});
    CHECK(cell<std::string_view>(cursor, 1, 1) == "z");
    CHECK(list_cell(cursor, 2, 1) == list_t{"z"});
    CHECK(null_cell(cursor, 1, 2));
    CHECK(list_cell(cursor, 2, 2) == list_t{"<null>"});

    auto numbers = run(session, "SELECT array_agg(n) FROM d.t WHERE g = 'a';");
    auto first = numbers->get<int32_t>(0, 0, {0});
    REQUIRE_FALSE(first.has_error());
    CHECK(first.value() == 12);

    SECTION("more groups and rows than a chunk holds") {
        run(session, "CREATE TABLE d.wide (k BIGINT, v TEXT);");
        constexpr uint64_t rows = 3000;
        constexpr uint64_t keys = 1500;
        std::string insert = "INSERT INTO d.wide (k, v) VALUES ";
        for (uint64_t row = 0; row < rows; ++row) {
            insert += (row > 0 ? ", (" : "(") + std::to_string(row % keys) + ", 'v" + std::to_string(row) + "')";
        }
        run(session, insert + ";");
        auto grouped = run(session, "SELECT k, array_agg(v), string_agg(v, '+') FROM d.wide GROUP BY k ORDER BY k;");
        REQUIRE(grouped->size() == keys);
        for (uint64_t key = 0; key < keys; ++key) {
            INFO("key " << key);
            const auto first_value = "v" + std::to_string(key);
            const auto second_value = "v" + std::to_string(key + keys);
            REQUIRE(list_cell(grouped, 1, key) == list_t{first_value, second_value});
            REQUIRE(cell<std::string_view>(grouped, 2, key) == first_value + "+" + second_value);
        }
        auto whole = run(session, "SELECT array_agg(v) FROM d.wide;");
        auto size = whole->list_size(0, 0);
        REQUIRE_FALSE(size.has_error());
        CHECK(size.value() == rows);
    }
}

TEST_CASE("integration::cpp::aggregate_functions::ordered") {
    auto instance = test_make_otterbrix(fresh_config("ordered"));
    connection_t session(instance);
    seed(session);

    SECTION("directions and NULL placement") {
        auto ascending = run(session,
                             "SELECT array_agg(s ORDER BY n), string_agg(s, ',' ORDER BY n) FILTER (WHERE id < 3), "
                             "upper(string_agg(s, '-' ORDER BY n)) FROM d.t;");
        REQUIRE(ascending->size() == 1);
        CHECK(list_cell(ascending, 0, 0) == list_t{"z", "y", "x", "<null>"});
        CHECK(cell<std::string_view>(ascending, 1, 0) == "y,x");
        CHECK(cell<std::string_view>(ascending, 2, 0) == "Z-Y-X");
        CHECK(list_cell(run(session, "SELECT array_agg(s ORDER BY n DESC) FROM d.t;"), 0, 0) ==
              list_t{"<null>", "x", "y", "z"});
        CHECK(list_cell(run(session, "SELECT array_agg(s ORDER BY n NULLS FIRST) FROM d.t;"), 0, 0) ==
              list_t{"<null>", "z", "y", "x"});
        CHECK(list_cell(run(session, "SELECT array_agg(s ORDER BY g DESC, n DESC) FROM d.t;"), 0, 0) ==
              list_t{"<null>", "z", "x", "y"});
    }
    SECTION("over an alias, a WHERE and a join") {
        auto filtered = run(session, "SELECT string_agg(x.s, ',' ORDER BY x.n) FROM d.t AS x WHERE x.id > 1;");
        CHECK(cell<std::string_view>(filtered, 0, 0) == "z,y");
        run(session, "CREATE TABLE d.u (id BIGINT, w INTEGER);");
        run(session, "INSERT INTO d.u (id, w) VALUES (1, 3), (2, 1), (3, 2);");
        auto joined = run(session, "SELECT string_agg(t.s, ',' ORDER BY u.w) FROM d.t JOIN d.u ON t.id = u.id;");
        CHECK(cell<std::string_view>(joined, 0, 0) == "y,z,x");
    }
    SECTION("two orders in one SELECT") {
        CHECK(session.execute("SELECT array_agg(s ORDER BY n), array_agg(s ORDER BY n DESC) FROM d.t;")->is_error());
    }
    SECTION("grouped, and in HAVING") {
        auto grouped = run(session, "SELECT g, string_agg(s, ',' ORDER BY n) FROM d.t GROUP BY g ORDER BY g;");
        REQUIRE(grouped->size() == 3);
        CHECK(cell<std::string_view>(grouped, 1, 0) == "y,x");
        CHECK(cell<std::string_view>(grouped, 1, 1) == "z");
        auto having = run(session, "SELECT g FROM d.t GROUP BY g HAVING string_agg(s, ',' ORDER BY n) = 'y,x';");
        REQUIRE(having->size() == 1);
        CHECK(cell<std::string_view>(having, 0, 0) == "a");
    }
    SECTION("more rows than a chunk holds") {
        run(session, "CREATE TABLE d.wide (k BIGINT, o BIGINT, v TEXT);");
        constexpr uint64_t rows = 2500;
        constexpr uint64_t keys = 7;
        // o is a permutation of 0..rows-1 unrelated to insertion order: 7919 and 2500 share no factor.
        struct ordered_value_t {
            uint64_t order;
            std::string value;
        };
        std::vector<std::vector<ordered_value_t>> by_key(keys);
        std::vector<ordered_value_t> all;
        std::string insert = "INSERT INTO d.wide (k, o, v) VALUES ";
        for (uint64_t row = 0; row < rows; ++row) {
            const uint64_t order = (row * 7919) % rows;
            const auto value = "v" + std::to_string(row);
            insert += (row > 0 ? ", (" : "(") + std::to_string(row % keys) + ", " + std::to_string(order) + ", '" +
                      value + "')";
            by_key[row % keys].push_back({order, value});
            all.push_back({order, value});
        }
        run(session, insert + ";");
        const auto joined = [](std::vector<ordered_value_t> entries, bool descending) {
            std::sort(entries.begin(), entries.end(), [](const ordered_value_t& left, const ordered_value_t& right) {
                return left.order < right.order;
            });
            if (descending) {
                std::reverse(entries.begin(), entries.end());
            }
            std::string text;
            for (const auto& entry : entries) {
                text += (text.empty() ? "" : ",") + entry.value;
            }
            return text;
        };
        auto grouped = run(session, "SELECT k, string_agg(v, ',' ORDER BY o DESC) FROM d.wide GROUP BY k ORDER BY k;");
        REQUIRE(grouped->size() == keys);
        for (uint64_t key = 0; key < keys; ++key) {
            INFO("key " << key);
            CHECK(cell<std::string_view>(grouped, 1, key) == joined(by_key[key], true));
        }
        auto whole = run(session, "SELECT string_agg(v, ',' ORDER BY o) FROM d.wide;");
        CHECK(cell<std::string_view>(whole, 0, 0) == joined(all, false));
    }
}

TEST_CASE("integration::cpp::aggregate_functions::statistics") {
    auto instance = test_make_otterbrix(fresh_config("statistics"));
    connection_t session(instance);
    run(session, "CREATE SCHEMA d;");
    run(session, "CREATE TABLE d.t (y INTEGER, x DOUBLE PRECISION, p DECIMAL(10,2));");
    run(session,
        "INSERT INTO d.t (y, x, p) VALUES (1, 1.0, 2.00), (3, 2.0, 4.00), (4, 3.0, 4.00), (8, 4.0, 6.00), "
        "(NULL, 9.0, NULL), (9, NULL, NULL);");

    SECTION("spread") {
        auto cursor = run(session,
                          "SELECT var_pop(p), var_samp(p), variance(p), stddev_pop(p), stddev_samp(p), stddev(p) "
                          "FROM d.t;");
        CHECK(near(cell<double>(cursor, 0, 0), 2.0));
        CHECK(near(cell<double>(cursor, 1, 0), 8.0 / 3));
        CHECK(near(cell<double>(cursor, 2, 0), 8.0 / 3));
        CHECK(near(cell<double>(cursor, 3, 0), std::sqrt(2.0)));
        CHECK(near(cell<double>(cursor, 4, 0), std::sqrt(8.0 / 3)));
        CHECK(near(cell<double>(cursor, 5, 0), std::sqrt(8.0 / 3)));
    }
    SECTION("pairs") {
        auto cursor = run(session,
                          "SELECT regr_count(y, x), covar_pop(y, x), covar_samp(y, x), corr(y, x), regr_slope(y, x), "
                          "regr_intercept(y, x), regr_r2(y, x), regr_avgx(y, x), regr_avgy(y, x), regr_sxx(y, x), "
                          "regr_syy(y, x), regr_sxy(y, x) FROM d.t;");
        CHECK(cell<int64_t>(cursor, 0, 0) == 4);
        CHECK(near(cell<double>(cursor, 1, 0), 2.75));
        CHECK(near(cell<double>(cursor, 2, 0), 11.0 / 3));
        CHECK(near(cell<double>(cursor, 3, 0), 11.0 / std::sqrt(130.0)));
        CHECK(near(cell<double>(cursor, 4, 0), 2.2));
        CHECK(near(cell<double>(cursor, 5, 0), -1.5));
        CHECK(near(cell<double>(cursor, 6, 0), 121.0 / 130));
        CHECK(near(cell<double>(cursor, 7, 0), 2.5));
        CHECK(near(cell<double>(cursor, 8, 0), 4.0));
        CHECK(near(cell<double>(cursor, 9, 0), 5.0));
        CHECK(near(cell<double>(cursor, 10, 0), 26.0));
        CHECK(near(cell<double>(cursor, 11, 0), 11.0));
    }
    SECTION("a sample of one") {
        auto cursor = run(session, "SELECT stddev(y), stddev_pop(y), covar_samp(y, x) FROM d.t WHERE y = 3;");
        CHECK(null_cell(cursor, 0, 0));
        CHECK(near(cell<double>(cursor, 1, 0), 0.0));
        CHECK(null_cell(cursor, 2, 0));
    }
}
