#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <integration/cpp/connection.hpp>
#include <unistd.h>

#include <cmath>
#include <cstdint>
#include <numbers>
#include <set>
#include <string>

// Math functions. Halves round away from zero, in every numeric type.

namespace {

    using otterbrix::connection_t;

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

    void require_ok(connection_t& session, const std::string& sql) {
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
    }

    // The one value `expression` answers, as text.
    std::string text_of(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT (" + expression + ")::text;";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        REQUIRE_FALSE(null_cell(cursor, 0, 0));
        return std::string{cell<std::string_view>(cursor, 0, 0)};
    }

    // The one double precision `expression` answers.
    double number_of(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        REQUIRE_FALSE(null_cell(cursor, 0, 0));
        return cell<double>(cursor, 0, 0);
    }

    bool is(connection_t& session, const std::string& expression, double expected) {
        const double answer = number_of(session, expression);
        UNSCOPED_INFO(expression << " = " << answer);
        return std::abs(answer - expected) <= 1e-12 * std::max(1.0, std::abs(expected));
    }

    // To the last bit.
    bool is_exactly(connection_t& session, const std::string& expression, double expected) {
        const double answer = number_of(session, expression);
        UNSCOPED_INFO(expression << " = " << answer);
        return answer <= expected && answer >= expected;
    }

    bool is_null(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        return null_cell(cursor, 0, 0);
    }

    bool refused(connection_t& session, const std::string& expression) {
        return session.execute("SELECT " + expression + ";")->is_error();
    }

    configuration::config fresh_config(const std::string& name) {
        auto config =
            test_create_config(integration_fixture_path("math_functions") / name / std::to_string(::getpid()));
        test_clear_directory(config);
        config.log.level = log_t::level::off;
        return config;
    }

} // namespace

TEST_CASE("integration::cpp::math_functions::rounding") {
    auto instance = test_make_otterbrix(fresh_config("rounding"));
    connection_t session(instance);

    SECTION("double precision") {
        CHECK(is_exactly(session, "ceil(42.2::double precision)", 43));
        CHECK(is_exactly(session, "ceiling((-42.8)::double precision)", -42));
        CHECK(is_exactly(session, "floor((-42.8)::double precision)", -43));
        CHECK(is_exactly(session, "trunc((-42.8)::double precision)", -42));
        CHECK(is_exactly(session, "round(2.5::double precision)", 3));
        CHECK(is_exactly(session, "round((-2.5)::double precision)", -3));
        CHECK(is_exactly(session, "round(2.4::double precision)", 2));
        CHECK(is_exactly(session, "round(42.4382::double precision, 2)", 42.44));
        CHECK(is_exactly(session, "round(1234.56::double precision, -1)", 1230));
        CHECK(is_exactly(session, "trunc(42.4382::double precision, 2)", 42.43));
        CHECK(is_exactly(session, "trunc((-42.4382)::double precision, 2)", -42.43));
        CHECK(is_exactly(session, "round(1.5::double precision, 400)", 1.5));
        CHECK(is_exactly(session, "round(1.5::double precision, -400)", 0));
        CHECK(is_exactly(session, "round(1e300::double precision, 20)", 1e300));
        CHECK(is_exactly(session, "sign((-8.4)::double precision)", -1));
        CHECK(is_exactly(session, "sign(0::double precision)", 0));
    }
    SECTION("decimal") {
        CHECK(text_of(session, "ceil(1.21::decimal(5,2))") == "2");
        CHECK(text_of(session, "ceil((-1.21)::decimal(5,2))") == "-1");
        CHECK(text_of(session, "floor(1.21::decimal(5,2))") == "1");
        CHECK(text_of(session, "floor((-1.21)::decimal(5,2))") == "-2");
        CHECK(text_of(session, "trunc((-1.99)::decimal(5,2))") == "-1");
        CHECK(text_of(session, "round(1.49::decimal(5,2))") == "1");
        CHECK(text_of(session, "round(1.50::decimal(5,2))") == "2");
        CHECK(text_of(session, "round((-1.50)::decimal(5,2))") == "-2");
        // The carry needs a digit the argument's type does not have.
        CHECK(text_of(session, "round(9.99::decimal(3,2))") == "10");
        CHECK(text_of(session, "ceil(0.99::decimal(2,2))") == "1");
        CHECK(text_of(session, "round(9.99::decimal(3,2), 1)") == "10.00");
        CHECK(text_of(session, "round(1.256::decimal(5,3), 2)") == "1.260");
        CHECK(text_of(session, "trunc(1.256::decimal(5,3), 2)") == "1.250");
        CHECK(text_of(session, "round(1.256::decimal(5,3), 9)") == "1.256");
        CHECK(text_of(session, "round(95::decimal(2,0), -1)") == "100");
        CHECK(text_of(session, "round(95::decimal(2,0), -50)") == "0");
        CHECK(text_of(session, "round(7::decimal(5,0))") == "7");
        CHECK(text_of(session, "ceil(12345678901234567890123456789012345.678::decimal(38,3))") ==
              "12345678901234567890123456789012346");
        CHECK(refused(session, "round(99999999999999999999999999999999999999::decimal(38,0), -1)"));
        CHECK(text_of(session, "sign((-0.99)::decimal(2,2))") == "-1");
        CHECK(text_of(session, "sign(0::decimal(2,2))") == "0");
    }
    SECTION("integers") {
        CHECK(text_of(session, "ceil(9007199254740993)") == "9007199254740993");
        CHECK(text_of(session, "round(1234)") == "1234");
        CHECK(text_of(session, "round(1250, -2)") == "1300");
        CHECK(text_of(session, "round(-1250, -2)") == "-1300");
        CHECK(text_of(session, "trunc(-1299, -2)") == "-1200");
        CHECK(text_of(session, "round(1250, 2)") == "1250");
        CHECK(text_of(session, "round(1250, -60)") == "0");
        CHECK(refused(session, "round(120::tinyint, -2) + round(127::tinyint, -1)"));
        CHECK(refused(session, "round(9223372036854775807, -1)"));
        CHECK(text_of(session, "trunc(9223372036854775807, -1)") == "9223372036854775800");
        CHECK(text_of(session, "sign(-5)") == "-1");
        CHECK(text_of(session, "sign(5::uinteger)") == "1");
    }
    SECTION("NULL") {
        CHECK(is_null(session, "round(NULL)"));
        CHECK(is_null(session, "round(1.5, NULL)"));
        CHECK(is_null(session, "round(NULL, 1)"));
        CHECK(is_null(session, "sign(NULL)"));
        CHECK(is_null(session, "ceil(NULL::decimal(5,2))"));
    }
}

TEST_CASE("integration::cpp::math_functions::integer division") {
    auto instance = test_make_otterbrix(fresh_config("division"));
    connection_t session(instance);

    CHECK(text_of(session, "mod(9, 4)") == "1");
    CHECK(text_of(session, "mod(-9, 4)") == "-1");
    CHECK(text_of(session, "div(9, 4)") == "2");
    CHECK(text_of(session, "div(-9, 4)") == "-2");
    CHECK(text_of(session, "mod(9::uinteger, 4::uinteger)") == "1");
    CHECK(is_exactly(session, "mod(5.5::double precision, 2::double precision)", 1.5));
    CHECK(is_exactly(session, "div((-5.5)::double precision, 2::double precision)", -2));
    CHECK(text_of(session, "mod((-9223372036854775807 - 1)::bigint, -1)") == "0");
    CHECK(refused(session, "div((-9223372036854775807 - 1)::bigint, -1::bigint)"));
    CHECK(refused(session, "mod(1, 0)"));
    CHECK(refused(session, "div(1, 0)"));
    CHECK(refused(session, "mod(1.0::double precision, 0::double precision)"));
    CHECK(is_null(session, "mod(NULL, 2)"));
    CHECK(is_null(session, "div(2, NULL)"));

    CHECK(text_of(session, "gcd(1071, 462)") == "21");
    CHECK(text_of(session, "gcd(-12, 18)") == "6");
    CHECK(text_of(session, "gcd(0, 0)") == "0");
    CHECK(text_of(session, "gcd(0, 5)") == "5");
    CHECK(text_of(session, "lcm(1071, 462)") == "23562");
    CHECK(text_of(session, "lcm(-4, 6)") == "12");
    CHECK(text_of(session, "lcm(0, 5)") == "0");
    CHECK(refused(session, "lcm(9223372036854775807, 9223372036854775806)"));
    CHECK(refused(session, "lcm(2147483647::integer, 2::integer)"));
    CHECK(refused(session, "gcd((-2147483647 - 1)::integer, 0::integer)"));
    CHECK(is_null(session, "gcd(NULL, 5)"));
}

TEST_CASE("integration::cpp::math_functions::exponents") {
    auto instance = test_make_otterbrix(fresh_config("exponents"));
    connection_t session(instance);

    CHECK(is(session, "power(9, 3)", 729));
    CHECK(is(session, "exp(1.0)", std::numbers::e));
    CHECK(is(session, "ln(2.0)", std::numbers::ln2));
    CHECK(is_exactly(session, "log(100)", 2));
    CHECK(is_exactly(session, "log10(1000)", 3));
    CHECK(is_exactly(session, "log(2.0, 64.0)", 6));
    CHECK(is_exactly(session, "log(10, 1000)", 3));
    CHECK(is(session, "log(3, 81)", 4));
    CHECK(is_exactly(session, "pi()", std::numbers::pi));
    CHECK(is(session, "degrees(0.5)", 28.64788975654116));
    CHECK(is(session, "radians(45.0)", std::numbers::pi / 4));
    CHECK(is(session, "exp(2.50::decimal(5,2))", std::exp(2.5)));

    CHECK(is(session, "erf(1.0)", 0.8427007929497149));
    CHECK(is(session, "erfc(1.0)", 0.15729920705028513));
    CHECK(is(session, "gamma(5)", 24));
    CHECK(is(session, "lgamma(1000)", 5905.220423209181));

    for (const char* call : {"ln(0)",
                             "ln(-1)",
                             "log(0)",
                             "log10(-1)",
                             "log(1, 5)",
                             "log(-2, 8)",
                             "exp(1000)",
                             "gamma(-1)",
                             "gamma(1000)",
                             "lgamma(-1)"}) {
        INFO(call);
        CHECK(refused(session, call));
    }
    CHECK(is_exactly(session, "exp(-1000)", 0));
    CHECK(is_null(session, "ln(NULL)"));
    CHECK(is_null(session, "log(NULL, 2)"));
}

TEST_CASE("integration::cpp::math_functions::decimal scale and buckets") {
    auto instance = test_make_otterbrix(fresh_config("scale"));
    connection_t session(instance);

    CHECK(text_of(session, "scale(8.4100::decimal(10,4))") == "4");
    CHECK(text_of(session, "min_scale(8.4100::decimal(10,4))") == "2");
    CHECK(text_of(session, "min_scale(8::decimal(10,4))") == "0");
    CHECK(text_of(session, "min_scale(0::decimal(10,4))") == "0");
    CHECK(text_of(session, "scale(8::decimal(10,0))") == "0");
    CHECK(is_null(session, "scale(NULL::decimal(10,4))"));
    CHECK(is_null(session, "scale(NULL)"));

    CHECK(text_of(session, "width_bucket(5.35, 0.024, 10.06, 5)") == "3");
    CHECK(text_of(session, "width_bucket(-1, 0, 10, 5)") == "0");
    CHECK(text_of(session, "width_bucket(0, 0, 10, 5)") == "1");
    CHECK(text_of(session, "width_bucket(10, 0, 10, 5)") == "6");
    CHECK(text_of(session, "width_bucket(9.999999999999999, 0, 10, 5)") == "5");
    CHECK(text_of(session, "width_bucket(9, 10, 0, 5)") == "1");
    CHECK(text_of(session, "width_bucket(0, 10, 0, 5)") == "6");
    CHECK(text_of(session, "width_bucket(0, -1.7e308, 1.7e308, 4)") == "3");
    CHECK(refused(session, "width_bucket(1, 0, 10, 0)"));
    CHECK(refused(session, "width_bucket(1, 5, 5, 3)"));
}

TEST_CASE("integration::cpp::math_functions::trigonometry") {
    auto instance = test_make_otterbrix(fresh_config("trigonometry"));
    connection_t session(instance);

    CHECK(is(session, "sin(1)", 0.8414709848078965));
    CHECK(is(session, "cos(1)", 0.5403023058681398));
    CHECK(is(session, "tan(1)", 1.5574077246549023));
    CHECK(is(session, "cot(0.5)", 1.830487721712452));
    CHECK(is(session, "asin(1)", std::numbers::pi / 2));
    CHECK(is(session, "acos(1)", 0));
    CHECK(is(session, "atan(1)", std::numbers::pi / 4));
    CHECK(is(session, "atan2(1, 0)", std::numbers::pi / 2));
    CHECK(is(session, "sinh(1)", 1.1752011936438014));
    CHECK(is(session, "cosh(0)", 1));
    CHECK(is(session, "tanh(1)", 0.7615941559557649));
    CHECK(is(session, "asinh(1)", 0.881373587019543));
    CHECK(is(session, "acosh(1)", 0));
    CHECK(is(session, "atanh(0.5)", 0.5493061443340548));
    for (const char* call : {"asin(2)", "acos(-2)", "acosh(0)", "atanh(2)", "asind(2)", "acosd(2)", "sinh(1000)"}) {
        INFO(call);
        CHECK(refused(session, call));
    }

    struct exact_t {
        const char* call;
        double answer;
    };
    for (const auto& [call, answer] :
         {exact_t{"sind(0)", 0},       exact_t{"sind(30)", 0.5},       exact_t{"sind(90)", 1},
          exact_t{"sind(150)", 0.5},   exact_t{"sind(180)", 0},        exact_t{"sind(210)", -0.5},
          exact_t{"sind(270)", -1},    exact_t{"sind(360)", 0},        exact_t{"sind(-30)", -0.5},
          exact_t{"sind(750)", 0.5},   exact_t{"cosd(0)", 1},          exact_t{"cosd(60)", 0.5},
          exact_t{"cosd(90)", 0},      exact_t{"cosd(120)", -0.5},     exact_t{"cosd(180)", -1},
          exact_t{"cosd(270)", 0},     exact_t{"cosd(300)", 0.5},      exact_t{"cosd(-60)", 0.5},
          exact_t{"tand(0)", 0},       exact_t{"tand(45)", 1},         exact_t{"tand(135)", -1},
          exact_t{"tand(180)", 0},     exact_t{"tand(225)", 1},        exact_t{"tand(-45)", -1},
          exact_t{"cotd(45)", 1},      exact_t{"cotd(90)", 0},         exact_t{"asind(0.5)", 30},
          exact_t{"asind(-1)", -90},   exact_t{"acosd(0.5)", 60},      exact_t{"acosd(-0.5)", 120},
          exact_t{"acosd(0)", 90},     exact_t{"atand(1)", 45},        exact_t{"atand(-1)", -45},
          exact_t{"atan2d(1, 0)", 90}, exact_t{"atan2d(-1, -1)", -135}}) {
        CHECK(is_exactly(session, call, answer));
    }
    CHECK(std::isinf(number_of(session, "tand(90)")));
    CHECK(std::isinf(number_of(session, "cot(0)")));
    CHECK(std::isinf(number_of(session, "atanh(1)")));
    CHECK(is_null(session, "sin(NULL)"));
    CHECK(is_null(session, "atan2(1, NULL)"));
}

TEST_CASE("integration::cpp::math_functions::random") {
    auto instance = test_make_otterbrix(fresh_config("random"));
    connection_t session(instance);
    constexpr uint64_t rows = 1500;

    SECTION("a value per row") {
        auto cursor = session.execute("SELECT random() FROM generate_series(1, 1500);");
        INFO((cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == rows);
        std::set<double> distinct;
        for (uint64_t row = 0; row < rows; ++row) {
            const double value = cell<double>(cursor, 0, row);
            REQUIRE(value >= 0.0);
            REQUIRE(value < 1.0);
            distinct.insert(value);
        }
        CHECK(distinct.size() == rows);
    }
    SECTION("a value per call") {
        auto cursor = session.execute("SELECT random() AS first, random() AS second FROM generate_series(1, 1500);");
        REQUIRE(cursor->is_success());
        uint64_t equal = 0;
        for (uint64_t row = 0; row < rows; ++row) {
            const double first = cell<double>(cursor, 0, row);
            const double second = cell<double>(cursor, 1, row);
            equal += first <= second && first >= second ? 1 : 0;
        }
        CHECK(equal == 0);
    }
    SECTION("an expression over it") {
        auto cursor = session.execute("SELECT floor(random() * 6) + 1 FROM generate_series(1, 1500);");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == rows);
        std::set<double> faces;
        for (uint64_t row = 0; row < rows; ++row) {
            faces.insert(cell<double>(cursor, 0, row));
        }
        CHECK(faces == std::set<double>{1, 2, 3, 4, 5, 6});
    }
    SECTION("predicate") {
        // A value per row keeps some rows and drops some; one for the chunk keeps or drops them all.
        auto cursor = session.execute("SELECT * FROM generate_series(1, 1000) WHERE random() < 0.5;");
        REQUIRE(cursor->is_success());
        CHECK(cursor->size() > 0);
        CHECK(cursor->size() < 1000);
        auto between = session.execute("SELECT * FROM generate_series(1, 1000) WHERE random(1, 2) = 1;");
        REQUIRE(between->is_success());
        CHECK(between->size() > 0);
        CHECK(between->size() < 1000);
    }
    SECTION("a value per statement") {
        std::set<double> distinct;
        for (int run = 0; run < 5; ++run) {
            distinct.insert(number_of(session, "random()"));
        }
        CHECK(distinct.size() == 5);
    }
    SECTION("a range") {
        auto cursor = session.execute("SELECT random(1, 6) FROM generate_series(1, 1500);");
        REQUIRE(cursor->is_success());
        std::set<int64_t> faces;
        for (uint64_t row = 0; row < rows; ++row) {
            faces.insert(cell<int64_t>(cursor, 0, row));
        }
        CHECK(faces == std::set<int64_t>{1, 2, 3, 4, 5, 6});
        CHECK(text_of(session, "random(7, 7)") == "7");
        CHECK(refused(session, "random(2, 1)"));
        CHECK(is_null(session, "random(NULL, 1)"));
    }
    SECTION("a normal distribution") {
        auto cursor = session.execute("SELECT random_normal(100, 2) FROM generate_series(1, 1500);");
        REQUIRE(cursor->is_success());
        double total = 0.0;
        std::set<double> distinct;
        for (uint64_t row = 0; row < rows; ++row) {
            total += cell<double>(cursor, 0, row);
            distinct.insert(cell<double>(cursor, 0, row));
        }
        CHECK(distinct.size() == rows);
        // 20 standard errors of the mean
        CHECK(std::abs(total / static_cast<double>(rows) - 100.0) < 1.1);
        CHECK(is_exactly(session, "random_normal(5, 0)", 5));
        CHECK(std::isfinite(number_of(session, "random_normal()")));
    }
}

TEST_CASE("integration::cpp::math_functions::columns") {
    auto instance = test_make_otterbrix(fresh_config("columns"));
    connection_t session(instance);

    require_ok(session, "CREATE SCHEMA d;");
    require_ok(session, "CREATE TABLE d.t (id BIGINT, n INTEGER, x DOUBLE PRECISION, p DECIMAL(10,3));");
    constexpr uint64_t rows = 1500;
    std::string insert = "INSERT INTO d.t (id, n, x, p) VALUES ";
    for (uint64_t id = 0; id < rows; ++id) {
        const auto text = std::to_string(id);
        insert += (id > 0 ? ", (" : "(") + text + ", " +
                  (id % 3 == 0 ? std::string{"NULL, NULL, NULL"} : text + ", " + text + ".75, " + text + ".125") + ")";
    }
    require_ok(session, insert + ";");

    SECTION("projection") {
        auto cursor = session.execute("SELECT mod(n, 7), floor(x), round(p, 2)::text, sind(n) FROM d.t ORDER BY id;");
        INFO((cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == rows);
        for (uint64_t row = 0; row < rows; ++row) {
            INFO("row " << row);
            if (row % 3 == 0) {
                for (uint64_t column = 0; column < 4; ++column) {
                    REQUIRE(null_cell(cursor, column, row));
                }
                continue;
            }
            REQUIRE(cell<int64_t>(cursor, 0, row) == static_cast<int64_t>(row % 7));
            REQUIRE(std::abs(cell<double>(cursor, 1, row) - static_cast<double>(row)) < 1e-9);
            REQUIRE(cell<std::string_view>(cursor, 2, row) == std::to_string(row) + ".130");
            REQUIRE(std::abs(cell<double>(cursor, 3, row) -
                             std::sin(static_cast<double>(row) * std::numbers::pi / 180.0)) < 1e-9);
        }
    }
    SECTION("predicate") {
        auto cursor = session.execute("SELECT id FROM d.t WHERE ceil(p) = 1001;");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        REQUIRE(cell<int64_t>(cursor, 0, 0) == 1000);
    }
    SECTION("group key") {
        auto cursor = session.execute("SELECT mod(n, 5) AS bucket, count(*) FROM d.t WHERE n IS NOT NULL "
                                      "GROUP BY mod(n, 5) ORDER BY bucket;");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 5);
        for (uint64_t row = 0; row < 5; ++row) {
            REQUIRE(cell<int64_t>(cursor, 0, row) == static_cast<int64_t>(row));
            REQUIRE(cell<int64_t>(cursor, 1, row) == 200);
        }
    }
}
