#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <integration/cpp/connection.hpp>
#include <unistd.h>

#include <string>

// to_char, to_date, to_timestamp and to_number, as PostgreSQL 18 answers them.

namespace {

    using otterbrix::connection_t;

    void require_ok(connection_t& session, const std::string& sql) {
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
    }

    // The one text `expression` answers; "<null>" for NULL.
    std::string text_of(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        auto null = cursor->is_null(0, 0);
        REQUIRE_FALSE(null.has_error());
        if (null.value()) {
            return "<null>";
        }
        auto value = cursor->get<std::string_view>(0, 0);
        REQUIRE_FALSE(value.has_error());
        return std::string{value.value()};
    }

    bool holds(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        auto value = cursor->get<bool>(0, 0);
        REQUIRE_FALSE(value.has_error());
        return value.value();
    }

    bool refused(connection_t& session, const std::string& expression) {
        return session.execute("SELECT " + expression + ";")->is_error();
    }

    configuration::config fresh_config(const std::string& name) {
        auto config =
            test_create_config(integration_fixture_path("formatting_functions") / name / std::to_string(::getpid()));
        test_clear_directory(config);
        config.log.level = log_t::level::off;
        return config;
    }

    struct shown_t {
        const char* value;
        const char* format;
        const char* text;
    };

} // namespace

TEST_CASE("integration::cpp::formatting_functions::numbers as text") {
    auto instance = test_make_otterbrix(fresh_config("numbers"));
    connection_t session(instance);

    for (const auto& [value, format, text] :
         {shown_t{"125", "999", " 125"},
          shown_t{"125.8::real", "999D9", " 125.8"},
          shown_t{"(-125.8)::decimal(5,1)", "999D99S", "125.80-"},
          shown_t{"(-0.1)::decimal(3,1)", "99.99", "  -.10"},
          shown_t{"(-0.1)::decimal(3,1)", "FM9.99", "-.1"},
          shown_t{"(-0.1)::decimal(3,1)", "FM90.99", "-0.1"},
          shown_t{"0.1::decimal(3,1)", "0.9", " 0.1"},
          shown_t{"12", "9990999.9", "    0012.0"},
          shown_t{"12", "FM9990999.9", "0012."},
          shown_t{"485", "999", " 485"},
          shown_t{"(-485)", "999", "-485"},
          shown_t{"485", "9 9 9", " 4 8 5"},
          shown_t{"1485", "9,999", " 1,485"},
          shown_t{"1485", "9G999", " 1,485"},
          shown_t{"148.5::decimal(5,1)", "999.999", " 148.500"},
          shown_t{"148.5::decimal(5,1)", "FM999.999", "148.5"},
          shown_t{"148.5::decimal(5,1)", "FM999.990", "148.500"},
          shown_t{"148.5::double precision", "999D999", " 148.500"},
          shown_t{"3148.5::decimal(6,1)", "9G999D999", " 3,148.500"},
          shown_t{"(-485)", "999S", "485-"},
          shown_t{"(-485)", "999MI", "485-"},
          shown_t{"485", "999MI", "485 "},
          shown_t{"485", "FM999MI", "485"},
          shown_t{"485", "PL999", "+ 485"},
          shown_t{"(-485)", "PL999", " -485"},
          shown_t{"485", "SG999", "+485"},
          shown_t{"(-485)", "SG999", "-485"},
          shown_t{"(-485)", "9SG99", "4-85"},
          shown_t{"(-485)", "999PR", "<485>"},
          shown_t{"485", "RN", "        CDLXXXV"},
          shown_t{"485", "FMRN", "CDLXXXV"},
          shown_t{"5.2::decimal(3,1)", "FMRN", "V"},
          shown_t{"482", "999th", " 482nd"},
          shown_t{"485", "\"Good number:\"999", "Good number: 485"},
          shown_t{"485.8::decimal(5,1)", "\"Pre:\"999\" Post:\" .999", "Pre: 485 Post: .800"},
          shown_t{"12", "99V999", " 12000"},
          shown_t{"12.4::decimal(5,1)", "99V999", " 12400"},
          shown_t{"12.45::decimal(5,2)", "99V9", " 125"},
          shown_t{"0.0004859::decimal(9,7)", "9.99EEEE", " 4.86e-04"},
          shown_t{"0.0004859::double precision", "9.99EEEE", " 4.86e-04"},
          shown_t{"(-12345)", "9.99EEEE", "-1.23e+04"},
          shown_t{"9996", "9.99EEEE", " 1.00e+04"},
          shown_t{"0", "9.9EEEE", " 0.0e+00"},
          shown_t{"1234", "999", " ###"},
          shown_t{"1234.5::decimal(6,1)", "999.9", " ###.#"},
          shown_t{"4000", "FMRN", "###############"},
          shown_t{"7", "000", " 007"},
          shown_t{"(-7)", "FM000", "-007"},
          shown_t{"0", "FM999", "0"},
          shown_t{"0.5::decimal(2,1)", "9", " 1"},
          shown_t{"(-0.4)::decimal(2,1)", "9", " 0"},
          shown_t{"1234567::uinteger", "9,999,999", " 1,234,567"},
          shown_t{"42", "fm99", "42"}}) {
        INFO(value << " " << format);
        CHECK(text_of(session, "to_char(" + std::string{value} + ", '" + format + "')") == text);
    }
    CHECK(text_of(session,
                  "to_char(99999999999999999999999999999999999999::decimal(38,0), 'FM" + std::string(38, '9') + "')") ==
          std::string(38, '9'));
    for (const char* format : {"9.9.9", "9SS", "S9MI", "9.9EEEE9", "9PR9", "9V9.9", "FM9EEEE"}) {
        INFO(format);
        CHECK(refused(session, "to_char(1, '" + std::string{format} + "')"));
    }
    CHECK(text_of(session, "to_char(NULL::integer, '999')") == "<null>");
    CHECK(text_of(session, "to_char(1, NULL)") == "<null>");
    CHECK(text_of(session, "to_char(1, '')") == "");
}

TEST_CASE("integration::cpp::formatting_functions::dates and times as text") {
    auto instance = test_make_otterbrix(fresh_config("dates"));
    connection_t session(instance);

    const std::string stamp = "'2002-04-20 17:31:12.66'::timestamp";
    for (const auto& [value, format, text] :
         {shown_t{"", "HH12:MI:SS", "05:31:12"},
          shown_t{"", "HH24:MI:SS.MS", "17:31:12.660"},
          shown_t{"", "HH:MI AM", "05:31 PM"},
          shown_t{"", "hh:mi a.m.", "05:31 p.m."},
          shown_t{"", "US FF1 FF3 FF6", "660000 6 660 660000"},
          shown_t{"", "SSSS SSSSS", "63072 63072"},
          shown_t{"", "YYYY-MM-DD", "2002-04-20"},
          shown_t{"", "Y,YYY YYY YY Y", "2,002 002 02 2"},
          shown_t{"", "IYYY-IW-ID IDDD", "2002-16-6 111"},
          shown_t{"", "Day, DD  HH12:MI:SS", "Saturday , 20  05:31:12"},
          shown_t{"", "FMDay, FMDD  HH12:MI:SS", "Saturday, 20  05:31:12"},
          shown_t{"", "DAY|day|DY|Dy|dy", "SATURDAY |saturday |SAT|Sat|sat"},
          shown_t{"", "MONTH|Month|FMmonth|MON|Mon|mon", "APRIL    |April    |april|APR|Apr|apr"},
          shown_t{"", "DDD D W WW Q CC J", "110 7 3 16 2 21 2452385"},
          shown_t{"", "RM|FMrm", "IV  |iv"},
          shown_t{"", "FMDDth \"of\" FMMonth", "20th of April"},
          shown_t{"", "FMDDTH", "20TH"},
          shown_t{"", "AD B.C. bc", "AD A.D. ad"},
          shown_t{"", "\"quoted YYYY\" YYYY", "quoted YYYY 2002"},
          shown_t{"", "\\\"YYYY Month\\\"", "\"2002 April    \""},
          shown_t{"", "TZ|OF|TZH:TZM", "|+00|+00:00"}}) {
        INFO(format);
        CHECK(text_of(session, "to_char(" + stamp + ", '" + format + "')") == text);
    }
    CHECK(text_of(session, "to_char('2026-01-01'::date, 'FMDay, FMDDth Mon YYYY')") == "Thursday, 1st Jan 2026");
    CHECK(text_of(session, "to_char('2026-01-01'::date, 'IYYY-IW-ID')") == "2026-01-4");
    CHECK(text_of(session, "to_char('2027-01-01'::date, 'IYYY-IW-ID')") == "2026-53-5");
    CHECK(text_of(session, "to_char(make_date(-44, 3, 15), 'YYYY-MM-DD BC')") == "0044-03-15 BC");
    CHECK(text_of(session, "to_char('00:05:09'::time, 'HH12:MI:SS')") == "12:05:09");
    CHECK(text_of(session, "to_char(INTERVAL '15 hours 2 minutes 12 seconds', 'HH24:MI:SS')") == "15:02:12");
    CHECK(text_of(session, "to_char(make_interval(1, 2, 0, 3, 100), 'YYYY MM DD HH24')") == "0001 02 03 100");
    CHECK(text_of(session, "to_char(make_interval(0, 0, 0, -1, -2), 'DD HH24')") == "-1 -02");
    CHECK(refused(session, "to_char(INTERVAL '1 day', 'Month')"));
    CHECK(refused(session, "to_char(INTERVAL '1 day', 'TZ')"));
    CHECK(text_of(session, "to_char(NULL::timestamp, 'YYYY')") == "<null>");

    SECTION("the session's zone") {
        require_ok(session, "SET TIME ZONE 'Europe/Berlin';");
        const std::string instant = "'2026-07-15 10:00:00+00'::timestamptz";
        CHECK(text_of(session, "to_char(" + instant + ", 'HH24:MI OF')") == "12:00 +02");
        CHECK(text_of(session, "to_char(" + instant + ", 'TZH:TZM')") == "+02:00");
        CHECK(text_of(session, "to_char('2026-01-15'::date, 'OF')") == "+01");
    }
    SECTION("a template per row") {
        require_ok(session, "CREATE SCHEMA d;");
        require_ok(session, "CREATE TABLE d.t (id BIGINT, at TIMESTAMP, shape TEXT);");
        require_ok(session,
                   "INSERT INTO d.t (id, at, shape) VALUES (1, '2026-01-02 03:04:05', 'YYYY'), "
                   "(2, '2026-01-02 03:04:05', 'HH24:MI'), (3, NULL, 'YYYY'), (4, '2026-01-02 03:04:05', NULL);");
        auto cursor = session.execute("SELECT to_char(at, shape) FROM d.t ORDER BY id;");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 4);
        auto first = cursor->get<std::string_view>(0, 0);
        auto second = cursor->get<std::string_view>(0, 1);
        REQUIRE_FALSE(first.has_error());
        REQUIRE_FALSE(second.has_error());
        CHECK(first.value() == "2026");
        CHECK(second.value() == "03:04");
        for (uint64_t row = 2; row < 4; ++row) {
            auto null = cursor->is_null(0, row);
            REQUIRE_FALSE(null.has_error());
            CHECK(null.value());
        }
        auto grouped = session.execute("SELECT to_char(at, 'YYYY-MM'), count(*) FROM d.t WHERE at IS NOT NULL "
                                       "GROUP BY to_char(at, 'YYYY-MM');");
        INFO((grouped->is_error() ? grouped->get_error().what : ""));
        REQUIRE(grouped->is_success());
        CHECK(grouped->size() == 1);
    }
}

TEST_CASE("integration::cpp::formatting_functions::text as dates and times") {
    auto instance = test_make_otterbrix(fresh_config("parsing"));
    connection_t session(instance);

    const auto is_date = [&](const std::string& text, const std::string& format, const std::string& expected) {
        INFO(text << " " << format);
        return holds(session, "to_date('" + text + "', '" + format + "') = '" + expected + "'::date");
    };
    CHECK(is_date("05 Dec 2000", "DD Mon YYYY", "2000-12-05"));
    CHECK(is_date("2000-12-05", "YYYY-MM-DD", "2000-12-05"));
    CHECK(is_date("20001205", "YYYYMMDD", "2000-12-05"));
    CHECK(is_date("2000   JUN", "YYYY MON", "2000-06-01"));
    CHECK(is_date("december 5, 2000", "Month DD, YYYY", "2000-12-05"));
    CHECK(is_date("Saturday 20 April 2002", "Day DD Month YYYY", "2002-04-20"));
    CHECK(is_date("12th of May 2026", "DDth \"of\" Month YYYY", "2026-05-12"));
    CHECK(is_date("95-03-01", "YY-MM-DD", "1995-03-01"));
    CHECK(is_date("17-03-01", "YY-MM-DD", "2017-03-01"));
    CHECK(is_date("2,026-01-02", "Y,YYY-MM-DD", "2026-01-02"));
    CHECK(is_date("2026-045", "YYYY-DDD", "2026-02-14"));
    CHECK(is_date("2006-42-4", "IYYY-IW-ID", "2006-10-19"));
    CHECK(is_date("2006-291", "IYYY-IDDD", "2006-10-19"));
    CHECK(is_date("2452385", "J", "2002-04-20"));
    CHECK(is_date("XII 2000", "RM YYYY", "2000-12-01"));
    CHECK(is_date("2026/01/02", "YYYY-MM-DD", "2026-01-02"));
    CHECK(is_date("2026-01-02 trailing", "YYYY-MM-DD", "2026-01-02"));
    CHECK(holds(session, "to_date('0044-03-15 BC', 'YYYY-MM-DD BC') = make_date(-44, 3, 15)"));

    const auto is_instant = [&](const std::string& text, const std::string& format, const std::string& expected) {
        INFO(text << " " << format);
        return holds(session, "to_timestamp('" + text + "', '" + format + "') = '" + expected + "'::timestamptz");
    };
    CHECK(is_instant("05 Dec 2000 13:14:15", "DD Mon YYYY HH24:MI:SS", "2000-12-05 13:14:15+00"));
    CHECK(is_instant("2026-01-02 01:30 PM", "YYYY-MM-DD HH12:MI PM", "2026-01-02 13:30:00+00"));
    CHECK(is_instant("2026-01-02 12:30 a.m.", "YYYY-MM-DD HH:MI a.m.", "2026-01-02 00:30:00+00"));
    CHECK(is_instant("2026-01-02 12.3", "YYYY-MM-DD SS.MS", "2026-01-02 00:00:12.3+00"));
    CHECK(is_instant("2026-01-02 12.003", "YYYY-MM-DD SS.MS", "2026-01-02 00:00:12.003+00"));
    CHECK(is_instant("2026-01-02 12.000456", "YYYY-MM-DD SS.US", "2026-01-02 00:00:12.000456+00"));
    CHECK(is_instant("2026-01-02 12:00 +05:30", "YYYY-MM-DD HH24:MI TZH:TZM", "2026-01-02 06:30:00+00"));
    CHECK(is_instant("2026-01-02 12:00 -08", "YYYY-MM-DD HH24:MI OF", "2026-01-02 20:00:00+00"));
    CHECK(is_instant("2026-01-02 12:00 -08:30", "YYYY-MM-DD HH24:MI TZH:TZM", "2026-01-02 20:30:00+00"));
    CHECK(is_instant("2026-01-02 12:00-08", "YYYY-MM-DD HH24:MITZH", "2026-01-02 20:00:00+00"));
    CHECK(is_instant("2026-01-02 3661", "YYYY-MM-DD SSSS", "2026-01-02 01:01:01+00"));
    CHECK(is_instant("2026-01-02 3661 05", "YYYY-MM-DD SSSS HH24", "2026-01-02 05:01:01+00"));
    SECTION("the session's zone") {
        require_ok(session, "SET TIME ZONE 'Europe/Berlin';");
        CHECK(is_instant("2026-07-15 12:00", "YYYY-MM-DD HH24:MI", "2026-07-15 10:00:00+00"));
    }
    for (const char* call : {"to_date('2026-02-30', 'YYYY-MM-DD')",
                             "to_date('2026-13-01', 'YYYY-MM-DD')",
                             "to_date('abcd', 'YYYY')",
                             "to_date('2026 Foo', 'YYYY Mon')",
                             "to_date('2026 1', 'YYYY IW')",
                             "to_date('2026 2025', 'YYYY YYYY')",
                             "to_date('99999999999', 'YYYY')",
                             "to_date('045', 'DDD')",
                             "to_timestamp('2026-01-02 25:00', 'YYYY-MM-DD HH24:MI')",
                             "to_timestamp('2026-01-02 13:00', 'YYYY-MM-DD HH12:MI')",
                             "to_timestamp('2026-01-02 CET', 'YYYY-MM-DD TZ')"}) {
        INFO(call);
        CHECK(refused(session, call));
    }
    CHECK(text_of(session, "to_date(NULL, 'YYYY')::text") == "<null>");
    CHECK(text_of(session, "to_timestamp('2026', NULL)::text") == "<null>");
    CHECK(holds(session,
                "to_char(to_timestamp('2026-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS'), 'YYYYMMDDHH24MISS') = "
                "'20260102030405'"));
}

TEST_CASE("integration::cpp::formatting_functions::text as numbers") {
    auto instance = test_make_otterbrix(fresh_config("to_number"));
    connection_t session(instance);

    const auto is_number = [&](const std::string& text, const std::string& format, const std::string& expected) {
        INFO(text << " " << format);
        return holds(session, "to_number('" + text + "', '" + format + "') = " + expected + "::decimal(38,10)");
    };
    CHECK(is_number("12,454.8-", "99G999D9S", "(-12454.8)"));
    CHECK(is_number("-34,338,492", "99G999G999", "(-34338492)"));
    CHECK(is_number("-34,338,492.654,878", "99G999G999D999G999", "(-34338492.654878)"));
    CHECK(is_number("<564646.654564>", "999999.999999PR", "(-564646.654564)"));
    CHECK(is_number("0.00001-", "9.999999S", "(-0.00001)"));
    CHECK(is_number("5.01-", "FM9.999999S", "(-5.01)"));
    CHECK(is_number("5.01-", "FM9.999999MI", "(-5.01)"));
    CHECK(is_number("5 4 4 4 4 8 . 7 8", "9 9 9 9 9 9 . 9 9", "544448.78"));
    CHECK(is_number(".01", "FM9.99", "0.01"));
    CHECK(is_number(".0", "99999999.99999999", "0"));
    CHECK(is_number("0", "99.99", "0"));
    CHECK(is_number("34,50", "999,99", "3450"));
    CHECK(is_number("123,000", "999G", "123"));
    CHECK(is_number("$1234.56", "L9999.99", "1234.56"));
    CHECK(is_number("42nd", "99th", "42"));
    CHECK(is_number("+42", "99", "42"));
    CHECK(is_number("1a2", "999", "12"));
    CHECK(is_number("12000", "99V999", "12"));
    CHECK(is_number("CDLXXXV", "RN", "485"));
    CHECK(is_number("1.23456789014", "9.99999999999", "1.2345678901"));
    for (const char* call : {"to_number('abc', '999')",
                             "to_number('', '999')",
                             "to_number('IIII', 'RN')",
                             "to_number('1e3', '9EEEE')",
                             "to_number('99999999999999999999999999999', '99999999999999999999999999999')"}) {
        INFO(call);
        CHECK(refused(session, call));
    }
    CHECK(text_of(session, "to_number(NULL, '999')::text") == "<null>");
}
