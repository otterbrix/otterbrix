#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <optional>
#include <string>
#include <vector>

// An aggregate folds only the rows its FILTER marks TRUE; UNKNOWN excludes the row.

namespace {
    using test_helpers::exec;
    using opt = std::optional<int64_t>;
    using L = std::vector<opt>;

    template<typename D>
    bool okq(D* d, const std::string& sql) {
        auto c = exec(d, sql);
        return c && c->is_success();
    }

    template<typename D>
    std::vector<opt> coli(D* d, const std::string& sql) {
        auto c = exec(d, sql);
        REQUIRE(c);
        INFO(sql);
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

// Distinguishes correct 3VL NOT semantics from a NOT-as-OR bug, which would sum the g=1 rows instead.
TEST_CASE("integration::cpp::aggregate_filter::scalar") {
    auto config = test_helpers::make_test_config(integration_fixture_path("aggregate_filter/scalar"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT, x BIGINT, g INT);"));
    REQUIRE(okq(d, "INSERT INTO m.t (id, x, g) VALUES (1,10,0),(2,20,1),(3,30,0),(4,NULL,1),(5,40,0);"));

    CHECK(coli(d, "SELECT SUM(x) FILTER (WHERE g = 0) FROM m.t;") == L{80});
    CHECK(coli(d, "SELECT COUNT(*) FILTER (WHERE g = 0) FROM m.t;") == L{3});
    CHECK(coli(d, "SELECT COUNT(x) FILTER (WHERE g = 1) FROM m.t;") == L{1});
    CHECK(coli(d, "SELECT MIN(x) FILTER (WHERE g = 0) FROM m.t;") == L{10});
    CHECK(coli(d, "SELECT MAX(x) FILTER (WHERE g = 0) FROM m.t;") == L{40});
    CHECK(coli(d, "SELECT SUM(x) FILTER (WHERE x > 15) FROM m.t;") == L{90});
    CHECK(coli(d, "SELECT SUM(x) FILTER (WHERE g = 0 AND x > 10) FROM m.t;") == L{70});
    CHECK(coli(d, "SELECT SUM(x) FILTER (WHERE NOT (g = 1)) FROM m.t;") == L{80});
    CHECK(coli(d, "SELECT SUM(x) FILTER (WHERE NOT (g = 0 AND x > 10)) FROM m.t;") == L{30});
}

// A NULL operand makes the filter UNKNOWN, which excludes the row.
TEST_CASE("integration::cpp::aggregate_filter::three_valued") {
    auto config = test_helpers::make_test_config(integration_fixture_path("aggregate_filter/tvl"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT, x BIGINT);"));
    REQUIRE(okq(d, "INSERT INTO m.t (id, x) VALUES (1,10),(2,NULL),(3,30);"));

    CHECK(coli(d, "SELECT COUNT(*) FILTER (WHERE x = 10) FROM m.t;") == L{1});
    CHECK(coli(d, "SELECT COUNT(*) FILTER (WHERE x > 5) FROM m.t;") == L{2});
    CHECK(coli(d, "SELECT SUM(x) FILTER (WHERE x > 5) FROM m.t;") == L{40});
    CHECK(coli(d, "SELECT COUNT(*) FILTER (WHERE x = 999) FROM m.t;") == L{0});
    CHECK(coli(d, "SELECT SUM(x) FILTER (WHERE x = 999) FROM m.t;") == L{opt{}});
}

// The result column must be typed from the argument (BIGINT), not row 0's NULL probe value, or the
// output vector gets built with the unsized NA sentinel type.
TEST_CASE("integration::cpp::aggregate_filter::first_row_null") {
    auto config = test_helpers::make_test_config(integration_fixture_path("aggregate_filter/frn"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT, x BIGINT, g INT);"));
    REQUIRE(okq(d, "INSERT INTO m.t (id, x, g) VALUES (1,NULL,0),(2,20,0),(3,NULL,1),(4,40,0);"));

    CHECK(coli(d, "SELECT SUM(x) FILTER (WHERE g = 0) FROM m.t;") == L{60});
    CHECK(coli(d, "SELECT COUNT(x) FILTER (WHERE g = 0) FROM m.t;") == L{2});
    CHECK(coli(d, "SELECT SUM(x) FILTER (WHERE g = 999) FROM m.t;") == L{opt{}});
    CHECK(coli(d, "SELECT MAX(x) FILTER (WHERE x > 25) FROM m.t;") == L{40});
}

// The filter applies per group, independently of the grouping.
TEST_CASE("integration::cpp::aggregate_filter::group_by") {
    auto config = test_helpers::make_test_config(integration_fixture_path("aggregate_filter/group"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (g INT, x BIGINT, flag INT);"));
    REQUIRE(okq(d, "INSERT INTO m.t (g, x, flag) VALUES (1,10,1),(1,20,0),(2,30,1),(2,40,1);"));

    CHECK(coli(d, "SELECT SUM(x) FILTER (WHERE flag = 1) FROM m.t GROUP BY g ORDER BY g;") == L{10, 70});
    CHECK(coli(d, "SELECT COUNT(*) FILTER (WHERE flag = 1) FROM m.t GROUP BY g ORDER BY g;") == L{1, 2});
}

// A row the FILTER drops is left out, not folded as a NULL: array_agg keeps the NULLs its input holds.
TEST_CASE("integration::cpp::aggregate_filter::rows_left_out") {
    auto config = test_helpers::make_test_config(integration_fixture_path("aggregate_filter/left_out"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id INT, x BIGINT);"));
    REQUIRE(okq(d, "INSERT INTO m.t (id, x) VALUES (1,10),(2,NULL),(3,30),(4,40),(5,40);"));

    auto collected = exec(d, "SELECT array_agg(x) FILTER (WHERE id <> 3) FROM m.t;");
    REQUIRE(collected);
    REQUIRE(collected->is_success());
    auto size = collected->list_size(0, 0);
    REQUIRE_FALSE(size.has_error());
    REQUIRE(size.value() == 4);
    L elements;
    for (uint64_t index = 0; index < size.value(); ++index) {
        auto null = collected->is_null(0, 0, {index});
        REQUIRE_FALSE(null.has_error());
        if (null.value()) {
            elements.push_back(opt{});
            continue;
        }
        auto element = collected->get<int64_t>(0, 0, {index});
        REQUIRE_FALSE(element.has_error());
        elements.push_back(opt{element.value()});
    }
    CHECK(elements == L{10, opt{}, 40, 40});

    CHECK(coli(d, "SELECT COUNT(DISTINCT x) FILTER (WHERE id > 1) FROM m.t;") == L{2});
    CHECK(coli(d, "SELECT SUM(x) FILTER (WHERE TRUE) FROM m.t;") == L{120});
    CHECK(coli(d, "SELECT SUM(x) FILTER (WHERE FALSE) FROM m.t;") == L{opt{}});
    CHECK(coli(d, "SELECT COUNT(*) FILTER (WHERE FALSE) FROM m.t;") == L{0});
    CHECK_FALSE(okq(d, "SELECT abs(x) FILTER (WHERE id > 1) FROM m.t;"));
    CHECK_FALSE(okq(d, "SELECT SUM(x) FILTER (WHERE COUNT(*) > 1) FROM m.t;"));
}

// Each chunk's mask is its own: the rows a FILTER keeps are counted in their groups across chunks.
TEST_CASE("integration::cpp::aggregate_filter::across_chunks") {
    auto config = test_helpers::make_test_config(integration_fixture_path("aggregate_filter/chunks"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(okq(d, "CREATE SCHEMA m;"));
    REQUIRE(okq(d, "CREATE TABLE m.t (id BIGINT, g BIGINT);"));
    constexpr int64_t rows = 2500;
    constexpr int64_t groups = 7;
    std::string insert = "INSERT INTO m.t (id, g) VALUES ";
    L expected(groups, opt{0});
    for (int64_t id = 0; id < rows; ++id) {
        insert += (id > 0 ? ", (" : "(") + std::to_string(id) + ", " + std::to_string(id % groups) + ")";
        if (id % 3 == 0) {
            expected[static_cast<size_t>(id % groups)] = *expected[static_cast<size_t>(id % groups)] + id;
        }
    }
    REQUIRE(okq(d, insert + ";"));
    CHECK(coli(d, "SELECT SUM(id) FILTER (WHERE id % 3 = 0) FROM m.t GROUP BY g ORDER BY g;") == expected);
}
