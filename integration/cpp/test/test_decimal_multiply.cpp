#include "integration_fixture_path.hpp"
#include "test_config.hpp"

#include <catch2/catch_test_macros.hpp>

#include <cstdio>
#include <sstream>
#include <string>
#include <vector>

// DECIMAL multiplication preserves both operand scales: DECIMAL(min(38, w1+w2), s1+s2),
// overflow returns numeric_value_out_of_range; plain fractional literals parse as exact DECIMAL.

namespace {
    std::string cell(const components::cursor::cursor_t_ptr& c) {
        using components::types::logical_type;
        const auto& type = c->type_data().front();
        REQUIRE_FALSE(c->is_null(0, 0).has_error());
        auto is_null = c->is_null(0, 0);
        REQUIRE_FALSE(is_null.has_error());
        REQUIRE_FALSE(is_null.value());
        char buffer[64];
        switch (type.type()) {
            case logical_type::BOOLEAN: {
                auto value = c->get<bool>(0, 0);
                REQUIRE_FALSE(value.has_error());
                return value.value() ? "bool:true" : "bool:false";
            }
            case logical_type::DOUBLE: {
                auto value = c->get<double>(0, 0);
                REQUIRE_FALSE(value.has_error());
                std::snprintf(buffer, sizeof(buffer), "f64:%.17g", value.value());
                return buffer;
            }
            case logical_type::BIGINT: {
                auto value = c->get<int64_t>(0, 0);
                REQUIRE_FALSE(value.has_error());
                return "i64:" + std::to_string(value.value());
            }
            case logical_type::DECIMAL: {
                auto value = c->get<components::types::int128_t>(0, 0);
                REQUIRE_FALSE(value.has_error());
                const auto* decimal = type.extension_as<components::types::decimal_logical_type_extension>();
                std::ostringstream out;
                out << "dec(" << int{decimal->width()} << "," << int{decimal->scale()} << "):" << value.value();
                return out.str();
            }
            default:
                FAIL("cell: unexpected type #" << static_cast<int>(type.type()));
                return {};
        }
    }

    std::string one(otterbrix::wrapper_dispatcher_t* d, const std::string& sql) {
        INFO(sql);
        auto c = test_helpers::exec(d, sql);
        REQUIRE_FALSE(c->is_error());
        REQUIRE(c->type_data().size() == 1);
        REQUIRE(c->size() == 1);
        return cell(c);
    }

    std::vector<std::string> column(otterbrix::wrapper_dispatcher_t* d, const std::string& sql) {
        INFO(sql);
        auto c = test_helpers::exec(d, sql);
        INFO((c->is_error() ? std::string{c->get_error().what} : std::string{}));
        REQUIRE_FALSE(c->is_error());
        REQUIRE(c->type_data().size() == 1);
        std::vector<std::string> out;
        for (uint64_t row = 0; row < c->size(); ++row) {
            REQUIRE_FALSE(c->is_null(0, row).has_error());
            const auto& type = c->type_data().front();
            if (type.type() == components::types::logical_type::DECIMAL) {
                auto value = c->get<components::types::int128_t>(0, row);
                REQUIRE_FALSE(value.has_error());
                const auto* decimal = type.extension_as<components::types::decimal_logical_type_extension>();
                std::ostringstream printed;
                printed << "dec(" << int{decimal->width()} << "," << int{decimal->scale()} << "):" << value.value();
                out.push_back(printed.str());
            } else {
                REQUIRE(c->size() <= 1);
                out.push_back(cell(c));
            }
        }
        return out;
    }

    void refused(otterbrix::wrapper_dispatcher_t* d, const std::string& sql, const std::string& what) {
        INFO(sql);
        auto c = test_helpers::exec(d, sql);
        REQUIRE(c->is_error());
        CHECK(c->get_error().type == core::error_code_t::numeric_value_out_of_range);
        CHECK(std::string(c->get_error().what) == what);
    }
} // namespace

TEST_CASE("integration::cpp::decimal_multiply::exact_scale_and_literals") {
    auto config = test_helpers::make_test_config(integration_fixture_path("test_decimal_multiply/exact"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(test_helpers::ok(d, "CREATE DATABASE g;"));
    REQUIRE(test_helpers::ok(d, "CREATE SCHEMA g;"));
    REQUIRE(test_helpers::ok(d, "CREATE TABLE g.t (v DECIMAL(15,2), k INTEGER, u DECIMAL(9,3));"));
    REQUIRE(test_helpers::ok(
        d,
        "INSERT INTO g.t (v, k, u) VALUES (24710.35, 2, 1.25), (-13.30, -3, -0.125), (0.05, 1, 0.500), "
        "(0.06, 1, 0.600), (0.07, 1, 0.700), (0.04, 1, 0.400), (0.08, 1, 0.800);"));

    const struct {
        const char* sql;
        const char* cell;
    } exact[] = {
        // Product: scales add, width is clamped to 38.
        {"SELECT 24710.35::DECIMAL(15,2) * 0.96::DECIMAL(15,2);", "dec(30,4):237219360"},
        {"SELECT 24710.35::DECIMAL(15,2) * -0.96::DECIMAL(15,2);", "dec(30,4):-237219360"},
        {"SELECT -24710.35::DECIMAL(15,2) * -0.96::DECIMAL(15,2);", "dec(30,4):237219360"},
        {"SELECT 24710.35::DECIMAL(15,2) * 0.96::DECIMAL(15,2) * 1.05::DECIMAL(15,2);", "dec(38,6):24908032800"},
        {"SELECT 24710.35::DECIMAL(15,2) * 0.0001::DECIMAL(15,4);", "dec(30,6):2471035"},
        // Width boundary: 19 + 19 = 38 fits in DECIMAL(38,0).
        {"SELECT 9999999999999999999::DECIMAL(19,0) * 9999999999999999999::DECIMAL(19,0);",
         "dec(38,0):99999999999999999980000000000000000001"},
        // Plain fractional literals are exact DECIMAL.
        {"SELECT 0.06;", "dec(3,2):6"},
        {"SELECT .06;", "dec(2,2):6"},
        {"SELECT 0.06 + 0.01;", "dec(3,2):7"},
        {"SELECT 0.06 - 0.01;", "dec(3,2):5"},
        {"SELECT 0.10 = 0.1;", "bool:true"},
        // Exponent notation and explicit DOUBLE stay DOUBLE.
        {"SELECT 1e-2;", "f64:0.01"},
        {"SELECT CAST(0.06 AS DOUBLE);", "f64:0.059999999999999998"},
        // Integer paired with DECIMAL adds no fractional scale.
        {"SELECT v * k FROM g.t WHERE v = 24710.35;", "dec(25,2):4942070"},
        {"SELECT k * v FROM g.t WHERE v = 24710.35;", "dec(25,2):4942070"},
        {"SELECT v * CAST(0.3 AS DOUBLE) FROM g.t WHERE v = 24710.35;", "f64:7413.1049999999996"},
        // Addition/subtraction of different scales uses common type.
        {"SELECT v + u FROM g.t WHERE v = 24710.35;", "dec(16,3):24711600"},
        {"SELECT v - u FROM g.t WHERE v = 24710.35;", "dec(16,3):24709100"},
    };
    for (const auto& c : exact) {
        CHECK(one(d, c.sql) == c.cell);
    }

    // Exact BETWEEN bounds: 0.05, 0.06, 0.07 match.
    CHECK(column(d, "SELECT v FROM g.t WHERE v BETWEEN 0.06 - 0.01 AND 0.06 + 0.01 ORDER BY v;") ==
          std::vector<std::string>{"dec(15,2):5", "dec(15,2):6", "dec(15,2):7"});
    CHECK(column(d, "SELECT v FROM g.t WHERE u BETWEEN 0.500 AND 0.700 ORDER BY v;") ==
          std::vector<std::string>{"dec(15,2):5", "dec(15,2):6", "dec(15,2):7"});

    // Refusals: scale > 38 and value overflow of both signs.
    refused(d,
            "SELECT 0.12345678901234567890::DECIMAL(20,20) * 0.1::DECIMAL(20,20);",
            "multiply needs scale 40, which DECIMAL(38) cannot hold: cast to DOUBLE or a lower scale");
    refused(d, "SELECT 99999999999999999999::DECIMAL(20,0) * 99999999999999999999::DECIMAL(20,0);", "decimal overflow");
    refused(d,
            "SELECT -99999999999999999999::DECIMAL(20,0) * 99999999999999999999::DECIMAL(20,0);",
            "decimal overflow");
    refused(d,
            "SELECT 0.1234567890123456789012345678901234567890;",
            "decimal literal out of range: 0.1234567890123456789012345678901234567890 needs 41 digits");
}

TEST_CASE("integration::cpp::decimal_multiply::insert_and_cast_paths") {
    auto config = test_helpers::make_test_config(integration_fixture_path("test_decimal_multiply/insert"));
    test_spaces space(config);
    auto* d = space.dispatcher();
    REQUIRE(test_helpers::ok(d, "CREATE DATABASE g;"));
    REQUIRE(test_helpers::ok(d, "CREATE SCHEMA g;"));
    REQUIRE(test_helpers::ok(d, "CREATE TABLE g.ins (x DECIMAL(10,3));"));
    REQUIRE(test_helpers::ok(d, "INSERT INTO g.ins VALUES (0.062), (-0.001), (.5);"));
    CHECK(column(d, "SELECT x FROM g.ins ORDER BY x;") ==
          std::vector<std::string>{"dec(10,3):-1", "dec(10,3):62", "dec(10,3):500"});
    // Explicit CAST from exact fractional literal and comparison with it.
    CHECK(one(d, "SELECT CAST(0.062 AS DECIMAL(10,4));") == "dec(10,4):620");
    CHECK(one(d, "SELECT x = 0.062 FROM g.ins WHERE x = 0.062;") == "bool:true");

    // Dynamic-schema INSERT with mixed DECIMAL widths/scales promotes to a common DECIMAL.
    REQUIRE(test_helpers::ok(d, "CREATE TABLE g.dyn ();"));
    REQUIRE(test_helpers::ok(d, "INSERT INTO g.dyn (v) VALUES (0.1), (10.1), (0.005);"));
    CHECK(column(d, "SELECT * FROM g.dyn;") ==
          std::vector<std::string>{"dec(5,3):100", "dec(5,3):10100", "dec(5,3):5"});
}
