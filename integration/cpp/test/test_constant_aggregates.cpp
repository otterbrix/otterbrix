#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <string>
#include <vector>

// count(1) / sum(<literal>): the literal becomes a plan parameter, so the aggregate's only input is a constant slot.

namespace {
    using test_helpers::exec;
    using test_helpers::ok;
    // Cells as text, so a failing CHECK prints the values; "NULL" for a null cell.
    using L = std::vector<std::string>;

    template<typename D>
    L col(D* d, const std::string& sql, uint64_t column = 0) {
        auto c = exec(d, sql);
        REQUIRE(c);
        INFO(sql);
        REQUIRE(c->is_success());
        L out;
        for (uint64_t r = 0; r < c->size(); ++r) {
            auto cell0 = c->is_null(column, r);
            REQUIRE_FALSE(cell0.has_error());
            if (cell0.value()) {
                out.push_back(std::string{"NULL"});
            } else {
                auto cell0v = c->template get<int64_t>(column, r);
                REQUIRE_FALSE(cell0v.has_error());
                out.push_back(std::to_string(cell0v.value()));
            }
        }
        return out;
    }

    template<typename D>
    void seed(D* d) {
        REQUIRE(ok(d, "CREATE SCHEMA m;"));
        REQUIRE(ok(d, "CREATE TABLE m.t (id BIGINT, g BIGINT);"));
        REQUIRE(ok(d, "INSERT INTO m.t (id, g) VALUES (1,1),(2,1),(3,2);"));
        REQUIRE(ok(d, "CREATE TABLE m.e (id BIGINT);"));
    }
} // namespace

TEST_CASE("integration::cpp::constant_aggregates::scalar") {
    auto config = test_helpers::make_test_config(integration_fixture_path("constant_aggregates/scalar"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);

    CHECK(col(d, "SELECT count(1) FROM m.t;") == L{"3"});
    CHECK(col(d, "SELECT count('x') FROM m.t;") == L{"3"});
    CHECK(col(d, "SELECT sum(2) FROM m.t;") == L{"6"});
    CHECK(col(d, "SELECT count(1) FROM m.t WHERE id > 1;") == L{"2"});
    CHECK(col(d, "SELECT count(DISTINCT 1) FROM m.t;") == L{"1"});
    CHECK(col(d, "SELECT count(1);") == L{"1"});
    CHECK(col(d, "SELECT sum(1);") == L{"1"});
}

TEST_CASE("integration::cpp::constant_aggregates::mixed_case_branches_refuse") {
    auto config = test_helpers::make_test_config(integration_fixture_path("constant_aggregates/mixed_case"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);
    auto result = exec(d, "SELECT CASE WHEN id > 1 THEN 'big' ELSE 1 END FROM m.t;");
    REQUIRE(result);
    CHECK_FALSE(result->is_success());
    CHECK(result->get_error().what.find("CASE branches have different type families") != std::string::npos);
    auto boolean = exec(d, "SELECT CASE WHEN id > 1 THEN true ELSE 1 END FROM m.t;");
    REQUIRE(boolean);
    CHECK_FALSE(boolean->is_success());
    CHECK(boolean->get_error().what.find("CASE branches have different type families") != std::string::npos);
}

TEST_CASE("integration::cpp::constant_aggregates::group_by") {
    auto config = test_helpers::make_test_config(integration_fixture_path("constant_aggregates/group_by"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);

    const std::string sql = "SELECT g, count(1) AS c, sum(1) AS s FROM m.t GROUP BY g ORDER BY g;";
    CHECK(col(d, sql, 0) == L{"1", "2"});
    CHECK(col(d, sql, 1) == L{"2", "1"});
    CHECK(col(d, sql, 2) == L{"2", "1"});
}

TEST_CASE("integration::cpp::constant_aggregates::many_chunks") {
    auto config = test_helpers::make_test_config(integration_fixture_path("constant_aggregates/many_chunks"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(ok(d, "CREATE SCHEMA m;"));
    REQUIRE(ok(d, "CREATE TABLE m.big (id BIGINT);"));
    auto seeded =
        test_helpers::seed_rows(d, "m.big", "id", 2500, [](unsigned i) { return "(" + std::to_string(i) + ")"; });
    REQUIRE(seeded);
    REQUIRE(seeded->is_success());

    CHECK(col(d, "SELECT count(1) FROM m.big;") == L{"2500"});
    CHECK(col(d, "SELECT sum(1) FROM m.big;") == L{"2500"});
}

TEST_CASE("integration::cpp::constant_aggregates::empty_input") {
    auto config = test_helpers::make_test_config(integration_fixture_path("constant_aggregates/empty_input"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);

    CHECK(col(d, "SELECT count(1) FROM m.e;") == L{"0"});
    CHECK(col(d, "SELECT sum(1) FROM m.e;") == L{"NULL"});
    CHECK(col(d, "SELECT count(1) FROM m.t WHERE id > 100;") == L{"0"});
    CHECK(col(d, "SELECT sum(1) FROM m.t WHERE id > 100;") == L{"NULL"});
}

// A NULL argument counts no row, whatever builds it: a bare NULL (a vector of type NA), a typed null
// constant, a CASE no arm claims, a column holding only nulls (PostgreSQL answers 0 for each).
TEST_CASE("integration::cpp::constant_aggregates::count_of_null") {
    auto config = test_helpers::make_test_config(integration_fixture_path("constant_aggregates/count_of_null"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);
    REQUIRE(ok(d, "CREATE TABLE m.n (id BIGINT, x BIGINT);"));
    REQUIRE(ok(d, "INSERT INTO m.n (id, x) VALUES (1, NULL),(2, NULL);"));

    CHECK(col(d, "SELECT count(NULL) FROM m.t;") == L{"0"});
    CHECK(col(d, "SELECT count(NULL);") == L{"0"});
    CHECK(col(d, "SELECT count(DISTINCT NULL) FROM m.t;") == L{"0"});
    CHECK(col(d, "SELECT count(NULL), count(*) FROM m.t;", 1) == L{"3"});
    CHECK(col(d, "SELECT g, count(NULL) FROM m.t GROUP BY g ORDER BY g;", 1) == L{"0", "0"});
    CHECK(col(d, "SELECT count(NULL::int) FROM m.t;") == L{"0"});
    CHECK(col(d, "SELECT count(CASE WHEN id < 0 THEN 1 END) FROM m.t;") == L{"0"});
    CHECK(col(d, "SELECT count(x) FROM m.n;") == L{"0"});
    CHECK(col(d, "SELECT count(*) FROM m.n;") == L{"2"});
    CHECK(col(d, "SELECT count(1) FROM m.n;") == L{"2"});
    CHECK(col(d, "SELECT count(id) FROM m.n;") == L{"2"});
}

// A comparison (or cast) over an aggregate is a post-aggregation expression (a count(*) != 0 test wrapper).
TEST_CASE("integration::cpp::constant_aggregates::comparison_and_cast_over_aggregate") {
    auto config = test_helpers::make_test_config(integration_fixture_path("constant_aggregates/comparison"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);

    {
        auto c = exec(d, "SELECT count(*) != 0 AS x FROM m.t;");
        REQUIRE(c);
        REQUIRE(c->is_success());
        REQUIRE(c->size() == 1);
        auto v = c->get<bool>(0, 0);
        REQUIRE_FALSE(v.has_error());
        CHECK(v.value());
    }
    {
        auto c = exec(d, "SELECT CAST(count(*) AS BIGINT) AS x FROM m.t;");
        REQUIRE(c);
        REQUIRE(c->is_success());
        auto v = c->get<int64_t>(0, 0);
        REQUIRE_FALSE(v.has_error());
        CHECK(v.value() == 3);
    }
    {
        auto c = exec(d, "SELECT g, count(*) AS c FROM m.t GROUP BY g HAVING count(*) > 0 ORDER BY g;");
        REQUIRE(c);
        REQUIRE(c->is_success());
        REQUIRE(c->size() == 2);
        auto c1 = c->get<int64_t>(1, 0);
        auto c2 = c->get<int64_t>(1, 1);
        REQUIRE_FALSE(c1.has_error());
        REQUIRE_FALSE(c2.has_error());
        CHECK(c1.value() == 2);
        CHECK(c2.value() == 1);
    }
    {
        auto c = exec(d, "SELECT g FROM m.t GROUP BY g ORDER BY count(*) != 0, g;");
        REQUIRE(c);
        REQUIRE(c->is_success());
        CHECK(c->size() == 2);
    }
    {
        auto c = exec(d, "SELECT g, count(*) != 0 FROM m.t GROUP BY g;");
        REQUIRE(c);
        REQUIRE(c->is_success());
        CHECK(c->size() == 2);
    }
    {
        auto c = exec(d, "SELECT g, count(*) > 1 AS many FROM m.t GROUP BY g HAVING count(*) > 0 ORDER BY g;");
        REQUIRE(c);
        INFO("error: " << (c->is_error() ? c->get_error().what : "none"));
        REQUIRE(c->is_success());
        CHECK(c->size() == 2);
    }
    {
        std::vector<std::pair<size_t, components::vector::vector_t>> params{
            {1, components::vector::make_scalar(d->resource(), static_cast<int64_t>(0))}};
        auto c = d->execute_sql_with_params(otterbrix::session_id_t(), "SELECT count(*) != $1 FROM m.t;", params);
        REQUIRE(c);
        INFO("error: " << (c->is_error() ? c->get_error().what : "none"));
        REQUIRE(c->is_success());
        auto v = c->get<bool>(0, 0);
        REQUIRE_FALSE(v.has_error());
        CHECK(v.value());
    }
    auto refused = [&](const std::string& sql) {
        auto c = exec(d, sql);
        REQUIRE(c);
        REQUIRE(c->is_error());
        return std::string(c->get_error().what);
    };
    CHECK(refused("SELECT g, id > 1 FROM m.t GROUP BY g;")
              .find("must appear in a GROUP BY clause or be used in an aggregate function") != std::string::npos);
    CHECK_FALSE(refused("SELECT g, count(*) > 'abc' FROM m.t GROUP BY g;").empty());
    CHECK_FALSE(refused("SELECT g, count(*) > 'abc' FROM m.t GROUP BY g HAVING count(*) > 0;").empty());
    {
        auto c = exec(d, "SELECT (id + 1) > 1 FROM m.t GROUP BY id + 1;");
        REQUIRE(c);
        INFO("error: " << (c->is_error() ? c->get_error().what : "none"));
        REQUIRE(c->is_success());
    }
    CHECK(refused("SELECT g, CAST(id AS BIGINT) FROM m.t GROUP BY g;")
              .find("must appear in a GROUP BY clause or be used in an aggregate function") != std::string::npos);
}

// `||` (NULL-propagating), concat() (NULL-skipping) and md5(), self-contained.
TEST_CASE("integration::cpp::constant_aggregates::posix_regex_operators") {
    auto config = test_helpers::make_test_config(integration_fixture_path("constant_aggregates/regex"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    auto boolean = [&](const std::string& sql) {
        auto c = exec(d, sql);
        REQUIRE(c);
        INFO(sql << ": " << (c->is_error() ? c->get_error().what : "ok"));
        REQUIRE(c->is_success());
        auto value = c->get<bool>(0, 0);
        REQUIRE_FALSE(value.has_error());
        return value.value();
    };
    CHECK(boolean("SELECT 'abc' ~ 'b';"));
    CHECK_FALSE(boolean("SELECT 'abc' ~ '^b';"));
    CHECK(boolean("SELECT 'abc' !~ 'b';") == false);
    CHECK(boolean("SELECT 'abc' ~* 'B';"));
    CHECK(boolean("SELECT 'abc' !~* 'B';") == false);
    {
        auto c = exec(d, "SELECT 'abc' !~ NULL;");
        REQUIRE(c);
        REQUIRE(c->is_success());
        auto cell = c->is_null(0, 0);
        REQUIRE_FALSE(cell.has_error());
        CHECK(cell.value());
    }
    auto null = exec(d, "SELECT 'abc' ~ NULL;");
    REQUIRE(null);
    REQUIRE(null->is_success());
    auto cell = null->is_null(0, 0);
    REQUIRE_FALSE(cell.has_error());
    CHECK(cell.value());
}

TEST_CASE("integration::cpp::constant_aggregates::catalog_functions") {
    auto config = test_helpers::make_test_config(integration_fixture_path("constant_aggregates/catalog_functions"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    auto boolean = [&](const std::string& sql) {
        auto c = exec(d, sql);
        REQUIRE(c);
        INFO(sql << ": " << (c->is_error() ? c->get_error().what : "ok"));
        REQUIRE(c->is_success());
        auto value = c->get<bool>(0, 0);
        REQUIRE_FALSE(value.has_error());
        return value.value();
    };
    CHECK(boolean("SELECT current_user = 'otterbrix';"));
    CHECK(boolean("SELECT has_schema_privilege('otterbrix', 'public', 'usage');"));
    CHECK(boolean("SELECT has_table_privilege('otterbrix', 'local.public.t', 'select');"));
    CHECK(boolean("SELECT has_any_column_privilege('otterbrix', 'local.public.t', 'update');"));
    CHECK(boolean("SELECT lower('ABC') LIKE 'a%';"));
    CHECK(boolean("SELECT concat('a', 'b') LIKE 'ab%';"));
    REQUIRE(ok(d, "CREATE SCHEMA m;"));
    REQUIRE(ok(d, "CREATE TABLE m.names (name TEXT);"));
    REQUIRE(ok(d, "INSERT INTO m.names (name) VALUES ('Alice'), ('Bob'), ('anna');"));
    CHECK(col(d, "SELECT count(*) FROM m.names WHERE lower(name) LIKE 'a%';") == L{"2"});
    // A client's serial-column probe reads every DEFAULT's text.
    REQUIRE(ok(d, "CREATE TABLE m.defaults (id bigint DEFAULT 7, name text DEFAULT 'x');"));
    CHECK(col(d,
              "SELECT count(*) FROM pg_catalog.pg_attrdef ad WHERE pg_get_expr(ad.adbin, ad.adrelid) LIKE "
              "'%nextval(%';") == L{"0"});
    CHECK(col(d,
              "SELECT count(*) FROM pg_catalog.pg_attrdef ad WHERE pg_get_expr(ad.adbin, ad.adrelid) IS NOT "
              "NULL;") == L{"2"});
    {
        auto tables = col(d, "SELECT count(*) FROM pg_catalog.pg_tables;");
        REQUIRE(tables.size() == 1);
        CHECK(std::stoll(tables.front()) >= 0);
    }
    CHECK(col(d, "SELECT count(*) FROM pg_catalog.pg_matviews;") == L{"0"});
    // The owner pg_tables reports is the role current_user names.
    CHECK(col(d, "SELECT count(*) FROM pg_catalog.pg_tables WHERE tableowner <> current_user;") == L{"0"});
    CHECK(col(d, "SELECT count(*) FROM pg_catalog.pg_tables WHERE tableowner = 'otterbrix';") ==
          col(d, "SELECT count(*) FROM pg_catalog.pg_tables;"));
    // Text that is no stored expression is refused, not passed through as if it were the deparsed catalog value.
    auto text = exec(d, "SELECT pg_get_expr('now()'::text, 1);");
    REQUIRE(text);
    CHECK(text->is_error());
    auto text_null = exec(d, "SELECT pg_get_expr(NULL::text, 1);");
    REQUIRE(text_null);
    REQUIRE(text_null->is_success());
    auto text_null_cell = text_null->is_null(0, 0);
    REQUIRE_FALSE(text_null_cell.has_error());
    CHECK(text_null_cell.value());
}

TEST_CASE("integration::cpp::constant_aggregates::current_schemas_first") {
    auto config = test_helpers::make_test_config(integration_fixture_path("constant_aggregates/current_schemas"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    auto text = [&](const std::string& sql) {
        auto c = exec(d, sql);
        REQUIRE(c);
        INFO(sql << ": " << (c->is_error() ? c->get_error().what : "ok"));
        REQUIRE(c->is_success());
        auto value = c->get<std::string_view>(0, 0);
        REQUIRE_FALSE(value.has_error());
        return std::string{value.value()};
    };
    CHECK(text("SELECT (current_schemas(true))[1];") == "pg_catalog");
    CHECK(text("SELECT (current_schemas(false))[1];") == "public");
    CHECK(text("SELECT replace((pg_catalog.current_schemas(true))[1], 'pg_temp_', 'x');") == "pg_catalog");
    CHECK(text("SELECT replace('a_b', '_', '-');") == "a-b");
    auto schemas = exec(d,
                        "SELECT nspname FROM pg_catalog.pg_namespace WHERE nspname <> 'pg_toast' AND "
                        "(nspname !~ '^pg_temp_' OR nspname = (pg_catalog.current_schemas(true))[1]) AND "
                        "(nspname !~ '^pg_toast_temp_' OR nspname = replace((pg_catalog.current_schemas(true))[1], "
                        "'pg_temp_', 'pg_toast_temp_')) ORDER BY nspname;");
    REQUIRE(schemas);
    INFO("getSchemas: " << (schemas->is_error() ? schemas->get_error().what : "ok"));
    REQUIRE(schemas->is_success());
    {
        auto refused = exec(d, "SELECT (current_schemas(true))[2];");
        REQUIRE(refused);
        INFO("error: " << (refused->is_error() ? refused->get_error().what : "none"));
        REQUIRE(refused->is_error());
        CHECK(std::string{refused->get_error().what}.find("only [1]") != std::string::npos);
    }
}

TEST_CASE("integration::cpp::constant_aggregates::insert_select_types_the_source_literal") {
    auto config = test_helpers::make_test_config(integration_fixture_path("constant_aggregates/insert_select"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    seed(d);
    REQUIRE(ok(d, "CREATE TABLE m.b (k TEXT, n BIGINT);"));
    REQUIRE(ok(d, "CREATE TABLE m.d (d DATE);"));

    CHECK(ok(d, "INSERT INTO m.b SELECT 'x', count(*) FROM m.t;"));
    CHECK(col(d, "SELECT n FROM m.b;") == L{"3"});
    auto text = exec(d, "SELECT k FROM m.b;");
    REQUIRE(text);
    REQUIRE(text->is_success());
    auto cell = text->get<std::string_view>(0, 0);
    REQUIRE_FALSE(cell.has_error());
    CHECK(cell.value() == "x");

    CHECK(ok(d, "INSERT INTO m.d SELECT '2024-01-01' FROM m.t LIMIT 1;"));
    auto date = exec(d, "SELECT d FROM m.d;");
    REQUIRE(date);
    REQUIRE(date->is_success());
    REQUIRE(date->size() == 1);

    CHECK(ok(d, "INSERT INTO m.b SELECT 42, count(*) FROM m.t;"));
    CHECK(col(d, "SELECT n FROM m.b ORDER BY n;") == L{"3", "3"});

    CHECK(ok(d, "INSERT INTO m.b SELECT NULL, count(*) FROM m.t;"));
    auto null = exec(d, "SELECT k FROM m.b WHERE k IS NULL;");
    REQUIRE(null);
    REQUIRE(null->is_success());
    CHECK(null->size() == 1);

    REQUIRE(ok(d, "CREATE TABLE m.o (a BIGINT, b TEXT);"));
    CHECK(ok(d, "INSERT INTO m.o (b, a) SELECT 'y', count(*) FROM m.t;"));
    auto ordered = exec(d, "SELECT a, b FROM m.o;");
    REQUIRE(ordered);
    REQUIRE(ordered->is_success());
    REQUIRE(ordered->size() == 1);
    auto ordered_n = ordered->get<int64_t>(0, 0);
    auto ordered_b = ordered->get<std::string_view>(1, 0);
    REQUIRE_FALSE(ordered_n.has_error());
    REQUIRE_FALSE(ordered_b.has_error());
    CHECK(ordered_n.value() == 3);
    CHECK(ordered_b.value() == "y");

    REQUIRE(ok(d, "CREATE TABLE m.f (d DOUBLE);"));
    REQUIRE(ok(d, "CREATE TABLE m.i (i INTEGER);"));
    CHECK(ok(d, "INSERT INTO m.f SELECT 2.5 FROM m.t LIMIT 1;"));
    CHECK(ok(d, "INSERT INTO m.i SELECT d FROM m.f;"));
    auto widened = exec(d, "SELECT i FROM m.i;");
    REQUIRE(widened);
    REQUIRE(widened->is_success());
    REQUIRE(widened->size() == 1);
}

TEST_CASE("integration::cpp::constant_aggregates::concat_and_md5") {
    auto config = test_helpers::make_test_config(integration_fixture_path("constant_aggregates/concat"));
    test_spaces space(config);
    auto* d = space.dispatcher();

    const auto text = [&](const std::string& sql) -> std::string {
        auto c = exec(d, sql);
        REQUIRE(c);
        INFO(sql);
        REQUIRE(c->is_success());
        REQUIRE(c->size() == 1);
        auto v = c->get<std::string_view>(0, 0);
        REQUIRE_FALSE(v.has_error());
        return std::string{v.value()};
    };
    const auto is_null = [&](const std::string& sql) {
        auto c = exec(d, sql);
        REQUIRE(c);
        REQUIRE(c->is_success());
        REQUIRE(c->size() == 1);
        auto cell = c->is_null(0, 0);
        REQUIRE_FALSE(cell.has_error());
        return cell.value();
    };

    CHECK(text("SELECT 'a' || 'b';") == "ab");
    CHECK(is_null("SELECT 'a' || NULL::text;"));
    CHECK(is_null("SELECT NULL::text || 'b';"));
    CHECK(text("SELECT concat('a', NULL::text, 'b');") == "ab");
    CHECK(text("SELECT md5('abc');") == "900150983cd24fb0d6963f7d28e17f72");
    CHECK(text("SELECT md5('');") == "d41d8cd98f00b204e9800998ecf8427e");
    CHECK(text("SELECT concat(1);") == "1");
    CHECK(text("SELECT concat('a');") == "a");
    CHECK(text("SELECT concat(1, 2);") == "12");
    CHECK(text("SELECT concat(1.5, 'x');") == "1.5x");
    CHECK(text("SELECT concat(DATE '2020-01-15');") == "2020-01-15");
    CHECK(text("SELECT concat(1, NULL);") == "1");
    // Like PostgreSQL, || joins text: two integers have no || (use concat for those).
    CHECK_FALSE(exec(d, "SELECT 1 || 2;")->is_success());
    CHECK(text("SELECT concat('a','b','c','d','e','f','g');") == "abcdefg");
    CHECK(text("SELECT concat('0','1','2','3','4','5','6','7','8','9','0','1','2','3','4','5','6','7','8','9');") ==
          "01234567890123456789");
    REQUIRE(ok(d, "CREATE SCHEMA c;"));
    REQUIRE(ok(d, "CREATE TABLE c.t (name text, g bigint);"));
    REQUIRE(ok(d, "INSERT INTO c.t (name, g) VALUES ('a', 1), ('b', 1);"));
    CHECK(text("SELECT max(name) || 'x' FROM c.t;") == "bx");
    CHECK(text("SELECT name || 'x' FROM c.t GROUP BY name ORDER BY name LIMIT 1;") == "ax");
}
