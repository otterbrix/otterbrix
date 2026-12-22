#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <optional>
#include <string>
#include <vector>

// Two independent 3VL defects in CASE evaluation: NOT inside a WHEN was folded like union_or
// (so a NULL operand's UNKNOWN collapsed to FALSE before NOT could resurrect it), and a plain
// projection typed its output from row 0's first THEN, bad_alloc'ing when that value was NULL.

namespace {
    using test_helpers::exec;
    using opt = std::optional<int64_t>;
    using L = std::vector<opt>;

    template<typename D>
    bool okq(D* d, const std::string& sql) {
        auto c = exec(d, sql);
        return c && c->is_success();
    }

    // Column 0 of every row as optional<int64> (nullopt == NULL), in result order.
    template<typename D>
    std::vector<opt> coli(D* d, const std::string& sql) {
        auto c = exec(d, sql);
        REQUIRE(c);
        INFO(sql);
        const std::string why = c->is_error() ? std::string{c->get_error().what.c_str()} : std::string{};
        INFO(why);
        REQUIRE(c->is_success());
        std::vector<opt> out;
        for (uint64_t r = 0; r < c->size(); ++r) {
            auto cell0 = c->is_null(0, r);
            REQUIRE_FALSE(cell0.has_error());
            if (cell0.value()) {
                out.push_back(opt{});
            } else {
                auto cell0v = c->template get<int64_t>(0, r);
                REQUIRE_FALSE(cell0v.has_error());
                out.push_back(opt{cell0v.value()});
            }
        }
        return out;
    }
} // namespace

TEST_CASE("integration::cpp::case3vl::not_in_when") {
    auto config = test_helpers::make_test_config(integration_fixture_path("case3vl/not_in_when"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT, x BIGINT);"));
    REQUIRE(okq(d, "INSERT INTO m.t (id, x) VALUES (1, 5), (2, NULL), (3, 0), (4, 10);"));

    CHECK(coli(d, "SELECT CASE WHEN NOT (x = 5) THEN 1 ELSE 0 END FROM m.t ORDER BY id;") == L{0, 0, 1, 1});
    CHECK(coli(d, "SELECT CASE WHEN NOT (x > 0) THEN 1 ELSE 0 END FROM m.t ORDER BY id;") == L{0, 0, 1, 0});
    CHECK(coli(d, "SELECT CASE WHEN NOT (x = 5 OR x = 10) THEN 1 ELSE 0 END FROM m.t ORDER BY id;") == L{0, 0, 1, 0});
    CHECK(coli(d, "SELECT CASE WHEN NOT (x = 0 AND id = 3) THEN 1 ELSE 0 END FROM m.t ORDER BY id;") == L{1, 1, 0, 1});
    CHECK(coli(d, "SELECT CASE WHEN x = 5 THEN 1 ELSE 0 END FROM m.t ORDER BY id;") == L{1, 0, 0, 0});
    CHECK(coli(d, "SELECT CASE WHEN x > 0 THEN 1 ELSE 0 END FROM m.t ORDER BY id;") == L{1, 0, 0, 1});
}

TEST_CASE("integration::cpp::case3vl::projection_null_row0") {
    auto config = test_helpers::make_test_config(integration_fixture_path("case3vl/proj"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT, x BIGINT);"));
    // Row 0 (id=1) is the NULL row, so the first THEN (x) is NULL at row 0.
    REQUIRE(okq(d, "INSERT INTO m.t (id, x) VALUES (1, NULL), (2, 5), (3, 0);"));

    CHECK(coli(d, "SELECT CASE WHEN x >= 0 THEN x ELSE 99 END FROM m.t ORDER BY id;") == L{99, 5, 0});
    CHECK(coli(d, "SELECT CASE WHEN x = 5 THEN x END FROM m.t ORDER BY id;") == L{opt{}, 5, opt{}});
    CHECK(coli(d, "SELECT CASE WHEN x = 5 THEN x ELSE id END FROM m.t ORDER BY id;") == L{1, 5, 3});
    CHECK(coli(d, "SELECT CASE WHEN x = 777 THEN x END FROM m.t ORDER BY id;") == L{opt{}, opt{}, opt{}});
}

// A CASE whose WHEN is the same for every row is a constant: every row reads it, not row 0 alone.
TEST_CASE("integration::cpp::case3vl::constant_condition_over_rows") {
    auto config = test_helpers::make_test_config(integration_fixture_path("case3vl/constant_condition"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT);"));
    REQUIRE(okq(d, "INSERT INTO m.t (id) VALUES (1), (2), (3), (4), (5);"));

    CHECK(coli(d, "SELECT CASE WHEN abs(-1) = 1 THEN 1 ELSE 2 END FROM m.t;") == L{1, 1, 1, 1, 1});
    CHECK(coli(d, "SELECT CASE WHEN abs(-1) = 2 THEN 1 ELSE 2 END FROM m.t;") == L{2, 2, 2, 2, 2});
    CHECK(coli(d, "SELECT CASE WHEN current_connection() = '' THEN 1 ELSE 2 END FROM m.t;") == L{1, 1, 1, 1, 1});
    CHECK(coli(d, "SELECT length(CASE WHEN abs(-1) = 1 THEN 'ab' ELSE 'b' END) FROM m.t;") == L{2, 2, 2, 2, 2});

    auto texts = exec(d, "SELECT CASE WHEN current_connection() = '' THEN 'ab' ELSE 'b' END FROM m.t;");
    REQUIRE(texts->is_success());
    REQUIRE(texts->size() == 5);
    for (uint64_t row = 0; row < texts->size(); ++row) {
        auto value = texts->get<std::string_view>(0, row);
        REQUIRE_FALSE(value.has_error());
        CHECK(value.value() == "ab");
    }
}

// An arm is computed over the rows that chose it, and no others.
TEST_CASE("integration::cpp::case3vl::arms_over_their_rows") {
    auto config = test_helpers::make_test_config(integration_fixture_path("case3vl/arms"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT, x BIGINT, s TEXT);"));
    REQUIRE(okq(d, "INSERT INTO m.t (id, x, s) VALUES (1, 0, 'a'), (2, 5, '7'), (3, -1, NULL), (4, NULL, 'b');"));

    SECTION("a constant arm") {
        CHECK(coli(d, "SELECT CASE WHEN x > 0 THEN 2 + 3 END FROM m.t ORDER BY id;") == L{opt{}, 5, opt{}, opt{}});
        CHECK(coli(d, "SELECT CASE WHEN x > 0 THEN length('abc') ELSE -id END FROM m.t ORDER BY id;") ==
              L{-1, 3, -3, -4});
        CHECK(coli(d, "SELECT CASE WHEN x > 100 THEN 1 / 0 ELSE 7 END FROM m.t;") == L{7, 7, 7, 7});
        REQUIRE_FALSE(okq(d, "SELECT CASE WHEN x > 0 THEN 1 / 0 ELSE 7 END FROM m.t;"));
    }
    SECTION("a constant condition") {
        CHECK(coli(d, "SELECT CASE WHEN abs(-1) = 1 THEN 10 + id END FROM m.t ORDER BY id;") == L{11, 12, 13, 14});
        CHECK(coli(d, "SELECT CASE WHEN abs(-1) = 2 THEN 10 / (id - id) ELSE id END FROM m.t ORDER BY id;") ==
              L{1, 2, 3, 4});
    }
    SECTION("a function and a cast") {
        CHECK(coli(d, "SELECT CASE WHEN x > 0 THEN CAST(ln(x) AS BIGINT) ELSE id END FROM m.t ORDER BY id;") ==
              L{1, 2, 3, 4});
        CHECK(coli(d, "SELECT CASE WHEN x > 0 THEN CAST(s AS BIGINT) ELSE id END FROM m.t ORDER BY id;") ==
              L{1, 7, 3, 4});
        CHECK(coli(d, "SELECT length(CASE WHEN x > 0 THEN repeat(s, 3) ELSE s END) FROM m.t ORDER BY id;") ==
              L{1, 3, opt{}, 1});
        REQUIRE_FALSE(okq(d, "SELECT CASE WHEN x >= 0 THEN ln(x) END FROM m.t;"));
    }
    SECTION("a nested CASE") {
        CHECK(coli(d,
                   "SELECT CASE WHEN x > 0 THEN CASE WHEN id = 1 THEN 1 / (x - 5) ELSE 10 + x END ELSE 5 END "
                   "FROM m.t ORDER BY id;") == L{5, 15, 5, 5});
        CHECK(coli(d,
                   "SELECT CASE WHEN x <> 0 THEN CASE WHEN abs(-1) = 1 THEN 10 / x END ELSE 99 END "
                   "FROM m.t ORDER BY id;") == L{99, 2, -10, 99});
    }
    SECTION("an aggregate inside an arm") {
        CHECK(coli(d,
                   "SELECT CASE WHEN id = 2 THEN sum(x + 1) ELSE sum(id + 10) END FROM m.t GROUP BY id ORDER BY id;") ==
              L{11, 6, 13, 14});
        CHECK(coli(d, "SELECT CASE WHEN count(*) > 9 THEN 1 / 0 ELSE sum(id + 1) END FROM m.t;") == L{14});
        CHECK(coli(d, "SELECT sum(CASE WHEN x <> 0 THEN 10 / x ELSE 100 END) FROM m.t;") == L{192});
    }
}

// More rows than one chunk holds, the first of a chunk and the last of the other choosing different arms.
TEST_CASE("integration::cpp::case3vl::arms_over_chunks") {
    auto config = test_helpers::make_test_config(integration_fixture_path("case3vl/chunks"));
    test_spaces space(config);
    auto* d = space.dispatcher();

    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (g BIGINT);"));
    std::string numbers;
    for (int64_t number = 1; number <= 3001; ++number) {
        numbers += (number == 1 ? "(" : ", (") + std::to_string(number) + ")";
    }
    REQUIRE(okq(d, "INSERT INTO m.t (g) VALUES " + numbers + ";"));

    const auto values = coli(d,
                             "SELECT CASE WHEN g % 3 = 0 THEN 2 + 3 WHEN g > 2000 THEN length(repeat('a', g % 7)) "
                             "ELSE 12 / (g % 3) END FROM m.t ORDER BY g;");
    REQUIRE(values.size() == 3001);
    for (int64_t number = 1; number <= 3001; ++number) {
        const int64_t expected = number % 3 == 0 ? 5 : (number > 2000 ? number % 7 : 12 / (number % 3));
        REQUIRE(values[static_cast<size_t>(number - 1)] == opt{expected});
    }
}

// Text made per row by a function, a cast and a unary operator in the arms, over chunks the sort holds until the
// last one arrives: each row keeps its own text.
TEST_CASE("integration::cpp::case3vl::text_arms_over_chunks") {
    auto config = test_helpers::make_test_config(integration_fixture_path("case3vl/text_chunks"));
    test_spaces space(config);
    auto* d = space.dispatcher();

    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (g BIGINT);"));
    constexpr int64_t rows = 3001;
    std::string numbers;
    for (int64_t number = 1; number <= rows; ++number) {
        numbers += (number == 1 ? "(" : ", (") + std::to_string(number) + ")";
    }
    REQUIRE(okq(d, "INSERT INTO m.t (g) VALUES " + numbers + ";"));

    auto cursor = exec(d,
                       "SELECT CASE WHEN g % 3 = 0 THEN upper('r' || CAST(g AS TEXT)) WHEN g % 3 = 1 THEN CAST(-g AS "
                       "TEXT) END FROM m.t ORDER BY g DESC;");
    REQUIRE(cursor);
    REQUIRE(cursor->is_success());
    REQUIRE(cursor->size() == static_cast<uint64_t>(rows));
    for (int64_t number = rows; number >= 1; --number) {
        const auto row = static_cast<uint64_t>(rows - number);
        INFO("g = " << number);
        auto null = cursor->is_null(0, row);
        REQUIRE_FALSE(null.has_error());
        if (number % 3 == 2) {
            REQUIRE(null.value());
            continue;
        }
        REQUIRE_FALSE(null.value());
        auto text = cursor->get<std::string_view>(0, row);
        REQUIRE_FALSE(text.has_error());
        const std::string expected = number % 3 == 0 ? "R" + std::to_string(number) : "-" + std::to_string(number);
        REQUIRE(std::string{text.value()} == expected);
    }
}

TEST_CASE("integration::cpp::case3vl::boolean_constants") {
    auto config = test_helpers::make_test_config(integration_fixture_path("case3vl/constants"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT, b BOOLEAN);"));
    REQUIRE(okq(d, "INSERT INTO m.t (id, b) VALUES (1, true), (2, false), (3, NULL);"));
    const auto as_number = [&](const std::string& condition) {
        return coli(d,
                    "SELECT CASE WHEN " + condition + " THEN 1 WHEN NOT (" + condition +
                        ") THEN 0 END FROM m.t ORDER BY id;");
    };

    CHECK(as_number("b AND true") == L{1, 0, opt{}});
    CHECK(as_number("b AND false") == L{0, 0, 0});
    CHECK(as_number("b OR true") == L{1, 1, 1});
    CHECK(as_number("false OR b") == L{1, 0, opt{}});
    CHECK(as_number("NOT true") == L{0, 0, 0});
    CHECK(as_number("(b AND true) = b") == L{1, 1, opt{}});
    CHECK(coli(d, "SELECT CASE WHEN true THEN id END FROM m.t ORDER BY id;") == L{1, 2, 3});
    CHECK(coli(d, "SELECT CASE WHEN false THEN id END FROM m.t ORDER BY id;") == L{opt{}, opt{}, opt{}});
    CHECK(coli(d, "SELECT id FROM m.t GROUP BY id HAVING count(*) > 0 AND true ORDER BY id;") == L{1, 2, 3});
    CHECK(coli(d, "SELECT id FROM m.t GROUP BY id HAVING id > 2 OR false;") == L{3});
    CHECK(coli(d, "SELECT l.id FROM m.t l JOIN m.t r ON l.id = r.id AND true ORDER BY l.id;") == L{1, 2, 3});
}

TEST_CASE("integration::cpp::case3vl::in_list_operands") {
    auto config = test_helpers::make_test_config(integration_fixture_path("case3vl/in_list"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT, x BIGINT, s TEXT);"));
    REQUIRE(okq(d, "INSERT INTO m.t (id, x, s) VALUES (1, -5, 'a'), (2, 2, 'B'), (3, NULL, NULL);"));

    CHECK(coli(d, "SELECT id FROM m.t WHERE abs(x) IN (5, 6);") == L{1});
    CHECK(coli(d, "SELECT id FROM m.t WHERE abs(x) NOT IN (5, 6);") == L{2});
    CHECK(coli(d, "SELECT id FROM m.t WHERE abs(x) NOT IN (5, NULL);").empty());
    CHECK(coli(d, "SELECT id FROM m.t WHERE upper(s) IN ('A', 'B') ORDER BY id;") == L{1, 2});
    CHECK(coli(d, "SELECT id FROM m.t WHERE x IN (id, 1 - 6) ORDER BY id;") == L{1, 2});
    CHECK(coli(d, "SELECT id FROM m.t WHERE CAST(id AS BIGINT) + 1 IN (4);") == L{3});
    CHECK(coli(d, "SELECT id FROM m.t WHERE 2 IN (id, x);") == L{2});
    CHECK(coli(d, "SELECT id FROM m.t WHERE abs(x) IN (SELECT 5);") == L{1});
    CHECK(coli(d, "SELECT id FROM m.t WHERE abs(x) NOT IN (SELECT 5);") == L{2});
    CHECK(coli(d, "SELECT id FROM m.t WHERE id + 1 > ALL (SELECT 3);") == L{3});
    CHECK(coli(d, "SELECT id FROM m.t GROUP BY id HAVING max(x) IN (2, 3);") == L{2});
    CHECK(coli(d, "SELECT id FROM m.t GROUP BY id HAVING max(x) + id IN (-4, 7);") == L{1});
    CHECK(coli(d, "SELECT id FROM m.t GROUP BY id HAVING NOT (max(x) = 2);") == L{1});
    CHECK(coli(d, "SELECT id FROM m.t GROUP BY id HAVING NOT (max(x) IN (2) OR id = 3);") == L{1});
}

TEST_CASE("integration::cpp::case3vl::case_operand") {
    auto config = test_helpers::make_test_config(integration_fixture_path("case3vl/operand"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT, x BIGINT, s TEXT);"));
    REQUIRE(okq(d, "INSERT INTO m.t (id, x, s) VALUES (1, 5, 'a'), (2, NULL, 'B'), (3, 0, NULL);"));

    CHECK(coli(d, "SELECT CASE x + 1 WHEN 6 THEN 1 WHEN id - 2 THEN 2 ELSE 0 END FROM m.t ORDER BY id;") == L{1, 0, 2});
    CHECK(coli(d, "SELECT CASE upper(s) WHEN 'A' THEN 1 WHEN lower('B') THEN 2 END FROM m.t ORDER BY id;") ==
          L{1, opt{}, opt{}});
    CHECK(coli(d, "SELECT CASE x WHEN NULL THEN 1 ELSE 2 END FROM m.t;") == L{2, 2, 2});
    CHECK(coli(d, "SELECT CASE (SELECT 3) WHEN id THEN x ELSE -1 END FROM m.t ORDER BY id;") == L{-1, -1, 0});
    CHECK(coli(d, "SELECT sum(CASE id % 2 WHEN 1 THEN id ELSE 10 END) FROM m.t;") == L{14});
    CHECK(coli(d, "SELECT CASE max(x) WHEN 5 THEN 1 ELSE 2 END FROM m.t;") == L{1});
    CHECK(coli(d, "SELECT CASE id + 1 WHEN 2 THEN count(*) ELSE 9 END FROM m.t GROUP BY id + 1 ORDER BY id + 1;") ==
          L{1, 9, 9});
    CHECK(coli(d, "SELECT id FROM m.t WHERE CASE id + 1 WHEN 2 THEN true ELSE false END;") == L{1});
}

TEST_CASE("integration::cpp::case3vl::projection_over_aggregates") {
    auto config = test_helpers::make_test_config(integration_fixture_path("case3vl/over_aggregates"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT, x BIGINT);"));
    REQUIRE(okq(d, "INSERT INTO m.t (id, x) VALUES (1, 2), (1, 3), (2, 5), (3, NULL);"));
    // The single boolean column of `sql`, as 1 and 0.
    const auto booleans = [&](const std::string& sql) {
        auto cursor = exec(d, sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        L values;
        for (uint64_t row = 0; row < cursor->size(); ++row) {
            auto null = cursor->is_null(0, row);
            REQUIRE_FALSE(null.has_error());
            if (null.value()) {
                values.push_back(opt{});
                continue;
            }
            auto value = cursor->template get<bool>(0, row);
            REQUIRE_FALSE(value.has_error());
            values.push_back(opt{value.value() ? 1 : 0});
        }
        return values;
    };

    SECTION("a comparison, a cast and a COALESCE") {
        CHECK(booleans("SELECT max(x) = 5 FROM m.t;") == L{1});
        CHECK(booleans("SELECT max(x) = 5, id FROM m.t GROUP BY id ORDER BY id;") == L{0, 1, opt{}});
        CHECK(booleans("SELECT max(x) = 5 AND true FROM m.t;") == L{1});
        CHECK(booleans("SELECT NOT (max(x) = 5) FROM m.t;") == L{0});
        CHECK(booleans("SELECT max(x) IS NULL, id FROM m.t GROUP BY id ORDER BY id;") == L{0, 0, 1});
        CHECK(booleans("SELECT max(x) IN (3, 4), id FROM m.t GROUP BY id ORDER BY id;") == L{1, 0, opt{}});
        CHECK(booleans("SELECT max(x) BETWEEN 1 AND 4, id FROM m.t GROUP BY id ORDER BY id;") == L{1, 0, opt{}});
        CHECK(booleans("SELECT id = 2 FROM m.t GROUP BY id ORDER BY id;") == L{0, 1, 0});
        CHECK(coli(d, "SELECT coalesce(max(x), -1) AS v, id FROM m.t GROUP BY id ORDER BY id;") == L{3, 5, -1});
        CHECK(coli(d, "SELECT CAST(CAST(max(x) AS TEXT) AS BIGINT), count(*) FROM m.t;") == L{5});
        CHECK(coli(d, "SELECT id FROM (SELECT id, max(x) > 4 AS big FROM m.t GROUP BY id) q WHERE big;") == L{2});
        REQUIRE_FALSE(okq(d, "SELECT x = 5 FROM m.t GROUP BY id;"));
    }
    SECTION("HAVING beside an expression over the same aggregate") {
        CHECK(booleans("SELECT max(x) = 5 AS v FROM m.t GROUP BY id HAVING max(x) > 1 ORDER BY v;") == L{0, 1});
        CHECK(coli(d, "SELECT max(x) + 1 AS v FROM m.t GROUP BY id HAVING max(x) > 1 ORDER BY v;") == L{4, 6});
    }
    SECTION("HAVING tells aggregates over different expressions apart") {
        CHECK(coli(d, "SELECT sum(x) FROM m.t GROUP BY id HAVING sum(x * 100) > 5 ORDER BY 1;") == L{5, 5});
        CHECK(coli(d, "SELECT sum(x + 1) FROM m.t GROUP BY id HAVING sum(x * 100) > 100 ORDER BY 1;") == L{6, 7});
        CHECK(coli(d, "SELECT sum(x * 100) FROM m.t GROUP BY id HAVING sum(x * 10) = 50 ORDER BY 1;") == L{500, 500});
        CHECK(coli(d, "SELECT sum(x + (SELECT 1)) FROM m.t GROUP BY id HAVING sum(x + (SELECT 100)) > 106;") == L{7});
        CHECK(coli(d, "SELECT max(x), max(id) FROM m.t GROUP BY id HAVING max(id) = 2;") == L{5});
        CHECK(coli(d, "SELECT id AS max, max(x) FROM m.t GROUP BY id HAVING max(x) = 5;") == L{2});
        CHECK(coli(d, "SELECT count(x) FROM m.t GROUP BY id HAVING count(*) = 2;") == L{2});
    }
}

TEST_CASE("integration::cpp::case3vl::aggregate_case_not") {
    auto config = test_helpers::make_test_config(integration_fixture_path("case3vl/agg"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT, x BIGINT);"));
    REQUIRE(okq(d, "INSERT INTO m.t (id, x) VALUES (1, 5), (2, NULL), (3, 0), (4, 10);"));

    CHECK(coli(d, "SELECT SUM(CASE WHEN NOT (x = 5) THEN 1 ELSE 0 END) FROM m.t;") == L{2});
    CHECK(coli(d, "SELECT SUM(CASE WHEN NOT (x > 0) THEN 1 ELSE 0 END) FROM m.t;") == L{1});
}
