// Positional column name lists on subqueries (`FROM (...) AS x(k, n)`) and views (`CREATE VIEW v(k, n)`).

#include "integration_fixture_path.hpp"
#include "test_config.hpp"

#include <catch2/catch_test_macros.hpp>

#include <string>
#include <vector>

using namespace test_helpers;
using components::cursor::cursor_t_ptr;

namespace {
    configuration::config config_for(const char* leaf) {
        auto config = make_test_config(integration_fixture_path(std::string("test_derived_column_names/") + leaf));
        config.log.level = log_t::level::off;
        return config;
    }

    std::string error_text(const cursor_t_ptr& cur) {
        return cur->is_error() ? std::string{cur->get_error().what} : std::string{};
    }

    std::vector<std::string> column_names(const cursor_t_ptr& cur) {
        std::vector<std::string> out;
        if (!cur->chunks().empty()) {
            for (const auto& column : cur->chunks().front().data) {
                out.push_back(std::string{column.type().alias()});
            }
        }
        return out;
    }

    void seed(otterbrix::wrapper_dispatcher_t* d) {
        REQUIRE(ok(d, "CREATE DATABASE g;"));
        REQUIRE(ok(d, "CREATE SCHEMA g;"));
        REQUIRE(ok(d, "CREATE TABLE g.t (g INT, v INT);"));
        REQUIRE(ok(d, "INSERT INTO g.t (g, v) VALUES (1, 10), (1, 11), (2, 20);"));
        REQUIRE(ok(d, "CREATE TABLE g.l (supp INT, price DECIMAL(15,2), disc DECIMAL(15,2));"));
        REQUIRE(
            ok(d,
               "INSERT INTO g.l (supp, price, disc) VALUES (1, 100.00, 0.05), (1, 200.00, 0.10), (2, 50.00, 0.00);"));
    }

    struct case_t {
        const char* sql;
        std::vector<std::string> names;
        const char* error;
    };

    // Verify output column names for both explicit keys and star expansion.
    void run_cases(otterbrix::wrapper_dispatcher_t* d, const std::vector<case_t>& cases) {
        for (const auto& c : cases) {
            INFO("statement: " << c.sql);
            auto cur = exec(d, c.sql);
            INFO("error: " << error_text(cur));
            if (c.error != nullptr) {
                REQUIRE(cur->is_error());
                CHECK(error_text(cur).find(c.error) != std::string::npos);
            } else {
                REQUIRE(cur->is_success());
                CHECK(column_names(cur) == c.names);
            }
        }
    }
} // namespace

TEST_CASE("integration::cpp::test_derived_column_names::subquery_list") {
    test_spaces space(config_for("subquery_list"));
    auto* d = space.dispatcher();
    seed(d);

    run_cases(d,
              {
                  // The full list, resolved by the new names and named so in the output.
                  {"SELECT x.k, x.n FROM (SELECT 1 AS a, 2 AS b) AS x (k, n);", {"k", "n"}, nullptr},
                  {"SELECT * FROM (SELECT 1 AS a, 2 AS b) AS x (k, n);", {"k", "n"}, nullptr},
                  {"SELECT x.* FROM (SELECT 1 AS a, 2 AS b) AS x (k, n);", {"k", "n"}, nullptr},
                  // A partial list renames the first columns; the rest keep their names.
                  {"SELECT x.k, x.b FROM (SELECT 1 AS a, 2 AS b) AS x (k);", {"k", "b"}, nullptr},
                  {"SELECT * FROM (SELECT 1 AS a) AS x (k);", {"k"}, nullptr},
                  // The inner name is hidden: only the new one resolves.
                  {"SELECT x.a FROM (SELECT 1 AS a) AS x (k);", {}, "column x.a does not exist"},
                  // More names than columns is a refusal before any execution (DuckDB's wording).
                  {"SELECT * FROM (SELECT 1 AS a) AS x (k, m);",
                   {},
                   "table \"x\" has 1 columns available but 2 columns specified"},
                  // Unnamed output (count without AS) takes its name from the column list.
                  {"SELECT x.c_count FROM (SELECT g, COUNT(v) FROM g.t GROUP BY g) AS x (c_custkey, c_count);",
                   {"c_count"},
                   nullptr},
                  // A star inside fans out first, the list renames positionally over the expansion.
                  {"SELECT * FROM (SELECT * FROM g.t) AS x (k, n);", {"k", "n"}, nullptr},
                  // The renamed star keeps the values in their positions — the name follows the column, not the
                  // other way round.
                  {"SELECT * FROM (SELECT 'one' AS a, 'two' AS b) AS x (k, n);", {"k", "n"}, nullptr},
                  // Two lists in a JOIN resolve each by its own alias.
                  {"SELECT l.k, r.n FROM (SELECT 1 AS a) AS l (k) JOIN (SELECT 2 AS b) AS r (n) ON l.k = r.n - 1;",
                   {"k", "n"},
                   nullptr},
                  // Correlated LATERAL reference reads the renamed schema.
                  {"SELECT y.n FROM (SELECT 1 AS a) AS x (k), LATERAL (SELECT x.k + 1 AS z) AS y (n);", {"n"}, nullptr},
                  // The same shape without lists stays as it was.
                  {"SELECT x.a, y.z FROM (SELECT 1 AS a) AS x, LATERAL (SELECT x.a AS z) AS y;", {"a", "z"}, nullptr},
                  // Outer GROUP BY reads the renamed column.
                  {"SELECT c_count, COUNT(*) AS custdist FROM (SELECT g AS c_custkey, COUNT(v) FROM g.t GROUP BY g) AS "
                   "c_orders (c_custkey, c_count) GROUP BY c_count ORDER BY custdist DESC, c_count DESC;",
                   {"c_count", "custdist"},
                   nullptr},
                  // VALUES keeps its own path (the transformer renames the chunks and checks the count).
                  {"SELECT x.k, x.m FROM (VALUES (1, 2)) AS x (k, m);", {"k", "m"}, nullptr},
              });

    // The values the renamed columns carry, read out of a derived table that introduces both columns itself:
    // group 1 counts two v's, group 2 one.
    auto cur = exec(d,
                    "SELECT CAST(c_count AS TEXT) AS cc, CAST(custdist AS TEXT) AS cd FROM (SELECT c_count, "
                    "COUNT(*) AS custdist FROM (SELECT g AS c_custkey, COUNT(v) FROM g.t GROUP BY g) AS c_orders "
                    "(c_custkey, c_count) GROUP BY c_count) AS out ORDER BY cc;");
    REQUIRE(cur->is_success());
    REQUIRE(cur->size() == 2);
    CHECK(std::string(cur->chunks().front().get_value<std::string_view>(0, 0)) == "1");
    CHECK(std::string(cur->chunks().front().get_value<std::string_view>(1, 0)) == "1");
    CHECK(std::string(cur->chunks().front().get_value<std::string_view>(0, 1)) == "2");
    CHECK(std::string(cur->chunks().front().get_value<std::string_view>(1, 1)) == "1");

    // The star row's values sit in the columns their names renamed onto.
    auto star = exec(d, "SELECT * FROM (SELECT 'one' AS a, 'two' AS b) AS x (k, n);");
    REQUIRE(star->is_success());
    CHECK(std::string(star->chunks().front().get_value<std::string_view>(0, 0)) == "one");
    CHECK(std::string(star->chunks().front().get_value<std::string_view>(1, 0)) == "two");

    // The lateral row reads x.k through the list and names its own output by its list.
    auto lateral = exec(d, "SELECT y.n FROM (SELECT 1 AS a) AS x (k), LATERAL (SELECT x.k + 1 AS z) AS y (n);");
    REQUIRE(lateral->is_success());
    REQUIRE(lateral->size() == 1);
    CHECK(lateral->chunks().front().get_value<std::int64_t>(0, 0) == 2);
}

TEST_CASE("integration::cpp::test_derived_column_names::view_list") {
    test_spaces space(config_for("view_list"));
    auto* d = space.dispatcher();
    seed(d);

    REQUIRE(ok(d, "CREATE VIEW g.v0 AS SELECT 1 AS a, 2 AS b;"));
    REQUIRE(ok(d, "CREATE VIEW g.v1 (k, n) AS SELECT 1 AS a, 2 AS b;"));
    REQUIRE(ok(d, "CREATE VIEW g.v2 (k) AS SELECT 1 AS a, 2 AS b;"));
    REQUIRE(ok(d, "CREATE VIEW g.v4 (k) AS SELECT 1;"));
    // Standard view with a column name list.
    REQUIRE(ok(d,
               "CREATE VIEW g.revenue0 (supplier_no, total_revenue) AS SELECT supp AS supplier_no, SUM(price * disc) "
               "AS total_revenue FROM g.l GROUP BY supp;"));

    run_cases(d,
              {
                  // A view without a list keeps its body's names — the wrapper is only for lists.
                  {"SELECT a, b FROM g.v0;", {"a", "b"}, nullptr},
                  {"SELECT k, n FROM g.v1;", {"k", "n"}, nullptr},
                  // A partial list: the first column renamed, the second keeps its name.
                  {"SELECT k, b FROM g.v2;", {"k", "b"}, nullptr},
                  // The body's own name is hidden behind the list.
                  {"SELECT a FROM g.v1;", {}, "column \"a\" does not exist"},
                  // More names than the body answers is a refusal, as for a subquery.
                  {"CREATE VIEW g.v3 (k, n, m) AS SELECT 1 AS a;",
                   {},
                   "table \"v3\" has 1 columns available but 3 columns specified"},
                  // An unnamed output takes its name from the list.
                  {"SELECT k FROM g.v4;", {"k"}, nullptr},
                  {"SELECT supplier_no, total_revenue FROM g.revenue0 ORDER BY supplier_no;",
                   {"supplier_no", "total_revenue"},
                   nullptr},
              });
    auto revenue = exec(d, "SELECT supplier_no FROM g.revenue0 ORDER BY supplier_no;");
    REQUIRE(revenue->is_success());
    REQUIRE(revenue->size() == 2);
}

TEST_CASE("integration::cpp::test_derived_column_names::view_list_survives_restart") {
    auto config = config_for("view_list_survives_restart");
    {
        test_spaces space(config);
        auto* d = space.dispatcher();
        seed(d);
        REQUIRE(ok(d, "CREATE VIEW g.v1 (k, n) AS SELECT 1 AS a, 2 AS b;"));
        // A name the stored wrapper has to quote to stay re-parseable.
        REQUIRE(ok(d, "CREATE VIEW g.\"v s\" (k, n) AS SELECT 1 AS a, 2 AS b;"));
        REQUIRE(ok(d, "CHECKPOINT;"));
    }
    INFO("restart: the stored definition answers the same names, quoted ones included");
    {
        test_spaces space(config);
        auto* d = space.dispatcher();
        run_cases(d,
                  {
                      {"SELECT k, n FROM g.v1;", {"k", "n"}, nullptr},
                      {"SELECT a FROM g.v1;", {}, "column \"a\" does not exist"},
                      {"SELECT k, n FROM g.\"v s\";", {"k", "n"}, nullptr},
                  });
    }
}

// A table function's single column name is its own path, untouched by the subquery list.
TEST_CASE("integration::cpp::test_derived_column_names::table_function_regression") {
    test_spaces space(config_for("table_function_regression"));
    auto* d = space.dispatcher();
    REQUIRE(ok(d, "CREATE DATABASE g;"));
    REQUIRE(ok(d, "CREATE SCHEMA g;"));
    run_cases(d,
              {
                  {"SELECT CAST(x AS TEXT) AS t FROM unnest(ARRAY[1, 2, 3]) AS u (x);", {"t"}, nullptr},
              });
    auto cur = exec(d, "SELECT CAST(x AS TEXT) AS t FROM unnest(ARRAY[1, 2, 3]) AS u (x);");
    REQUIRE(cur->is_success());
    REQUIRE(cur->size() == 3);
}
