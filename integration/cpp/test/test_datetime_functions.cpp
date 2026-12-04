#include "integration_fixture_path.hpp"
#include "test_config.hpp"
#include <catch2/catch_test_macros.hpp>
#include <integration/cpp/connection.hpp>
#include <unistd.h>

#include <core/date/date_types.hpp>

#include <chrono>
#include <cmath>
#include <cstdint>
#include <string>
#include <thread>

// timezone() / AT TIME ZONE, date_trunc() and date_part() / EXTRACT, as PostgreSQL 18 answers them, daylight saving
// time included.

namespace {

    using otterbrix::connection_t;

    void require_ok(connection_t& session, const std::string& sql) {
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
    }

    // The one boolean `expression` answers.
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

    // Whether the one double precision `expression` answers is `expected`.
    bool is(connection_t& session, const std::string& expression, double expected) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        auto value = cursor->get<double>(0, 0);
        REQUIRE_FALSE(value.has_error());
        INFO(sql << " = " << value.value());
        return std::abs(value.value() - expected) < 1e-6;
    }

    bool refused(connection_t& session, const std::string& expression) {
        return session.execute("SELECT " + expression + ";")->is_error();
    }

    configuration::config fresh_config(const std::string& name) {
        auto config =
            test_create_config(integration_fixture_path("datetime_functions") / name / std::to_string(::getpid()));
        test_clear_directory(config);
        config.log.level = log_t::level::off;
        return config;
    }

    const std::string moment = "'2026-07-15 13:45:30.123456'::timestamp";

    template<typename T>
    T value_of(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        auto value = cursor->get<T>(0, 0);
        REQUIRE_FALSE(value.has_error());
        return value.value();
    }

    bool is_null(connection_t& session, const std::string& expression) {
        const std::string sql = "SELECT " + expression + ";";
        auto cursor = session.execute(sql);
        INFO(sql << " error: " << (cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        auto null = cursor->is_null(0, 0);
        REQUIRE_FALSE(null.has_error());
        return null.value();
    }

    // Field by field: 1 month and 30 days are equal as intervals.
    bool is_interval(connection_t& session, const std::string& expression, int months, int days, int64_t micros) {
        const auto value = value_of<core::date::interval_t>(session, expression);
        UNSCOPED_INFO(expression << " = " << value.month.count() << " months " << value.day.count() << " days "
                                 << value.time.count() << " us");
        return value.month.count() == months && value.day.count() == days && value.time.count() == micros;
    }

    constexpr int64_t second_us = 1'000'000;
    constexpr int64_t hour_us = 3600 * second_us;

} // namespace

TEST_CASE("integration::cpp::datetime_functions::timezone") {
    auto instance = test_make_otterbrix(fresh_config("timezone"));
    connection_t session(instance);

    SECTION("a timestamp read as a zone's wall time") {
        CHECK(holds(session,
                    "timezone('Europe/Berlin', '2026-07-01 10:00:00'::timestamp) = "
                    "'2026-07-01 08:00:00+00'::timestamptz"));
        CHECK(holds(session,
                    "'2026-01-01 10:00:00'::timestamp AT TIME ZONE 'Europe/Berlin' = "
                    "'2026-01-01 09:00:00+00'::timestamptz"));
        CHECK(holds(session,
                    "'2026-01-01 10:00:00'::timestamp AT TIME ZONE 'europe/berlin' = "
                    "'2026-01-01 09:00:00+00'::timestamptz"));
    }
    SECTION("an instant as a zone's wall time") {
        CHECK(holds(session,
                    "('2026-07-01 08:00:00+00'::timestamptz AT TIME ZONE 'Europe/Berlin') = "
                    "'2026-07-01 10:00:00'::timestamp"));
        CHECK(holds(session,
                    "('2026-01-01 08:00:00+00'::timestamptz AT TIME ZONE 'America/New_York') = "
                    "'2026-01-01 03:00:00'::timestamp"));
    }
    SECTION("a time a transition skips or repeats") {
        // Spring forward 02:00 -> 03:00: 02:30 reads in the offset before it. Fall back 03:00 -> 02:00: 02:30 is
        // the later of its two instants.
        CHECK(holds(session,
                    "timezone('Europe/Berlin', '2026-03-29 02:30:00'::timestamp) = "
                    "'2026-03-29 01:30:00+00'::timestamptz"));
        CHECK(holds(session,
                    "timezone('Europe/Berlin', '2026-10-25 02:30:00'::timestamp) = "
                    "'2026-10-25 01:30:00+00'::timestamptz"));
    }
    SECTION("an interval and an abbreviation are fixed offsets") {
        CHECK(holds(session,
                    "timezone(INTERVAL '05:00:00', '2026-01-01 10:00:00'::timestamp) = "
                    "'2026-01-01 05:00:00+00'::timestamptz"));
        CHECK(holds(session,
                    "timezone(INTERVAL '05:00:00', '2026-01-01 05:00:00+00'::timestamptz) = "
                    "'2026-01-01 10:00:00'::timestamp"));
        CHECK(holds(session,
                    "timezone('CEST', '2026-01-01 10:00:00'::timestamp) = '2026-01-01 08:00:00+00'::timestamptz"));
    }
    SECTION("a time with time zone") {
        CHECK(holds(session, "timezone(INTERVAL '03:00:00', '10:00:00+00'::timetz) = '13:00:00+03'::timetz"));
        CHECK(holds(session, "timezone('UTC', '10:00:00+03'::timetz) = '07:00:00+00'::timetz"));
    }
    SECTION("what names no zone") {
        CHECK(refused(session, "timezone('Mars/Phobos', '2026-01-01 10:00:00'::timestamp)"));
        CHECK(refused(session, "timezone(INTERVAL '1 day', '2026-01-01 10:00:00'::timestamp)"));
    }
}

TEST_CASE("integration::cpp::datetime_functions::date_trunc") {
    auto instance = test_make_otterbrix(fresh_config("date_trunc"));
    connection_t session(instance);

    SECTION("every unit of a timestamp") {
        const auto truncated = [&](const std::string& unit, const std::string& expected) {
            INFO(unit);
            CHECK(holds(session, "date_trunc('" + unit + "', " + moment + ") = '" + expected + "'::timestamp"));
        };
        truncated("microseconds", "2026-07-15 13:45:30.123456");
        truncated("milliseconds", "2026-07-15 13:45:30.123");
        truncated("second", "2026-07-15 13:45:30");
        truncated("minute", "2026-07-15 13:45:00");
        truncated("hour", "2026-07-15 13:00:00");
        truncated("day", "2026-07-15 00:00:00");
        truncated("week", "2026-07-13 00:00:00");
        truncated("month", "2026-07-01 00:00:00");
        truncated("quarter", "2026-07-01 00:00:00");
        truncated("year", "2026-01-01 00:00:00");
        truncated("decade", "2020-01-01 00:00:00");
        truncated("century", "2001-01-01 00:00:00");
        truncated("millennium", "2001-01-01 00:00:00");
        truncated("HOURS", "2026-07-15 13:00:00");
    }
    SECTION("an instant is truncated in the session's zone") {
        require_ok(session, "SET TIME ZONE 'Europe/Berlin';");
        CHECK(
            holds(session,
                  "date_trunc('day', '2026-07-15 23:30:00+00'::timestamptz) = '2026-07-15 22:00:00+00'::timestamptz"));
        // 30 October is CET, 1 October CEST: a day or more reads the zone's offset again.
        CHECK(holds(session,
                    "date_trunc('month', '2026-10-30 12:00:00+00'::timestamptz) = "
                    "'2026-09-30 22:00:00+00'::timestamptz"));
        CHECK(holds(session,
                    "date_trunc('hour', '2026-10-25 00:30:00+00'::timestamptz) = "
                    "'2026-10-25 00:00:00+00'::timestamptz"));
        CHECK(holds(session,
                    "date_trunc('day', '2026-07-15 23:30:00+00'::timestamptz, 'Asia/Tokyo') = "
                    "'2026-07-15 15:00:00+00'::timestamptz"));
        CHECK(holds(session, "date_trunc('month', '2026-07-15'::date) = '2026-06-30 22:00:00+00'::timestamptz"));
    }
    SECTION("an interval") {
        CHECK(holds(session, "date_trunc('hour', INTERVAL '1 day 03:25:00') = INTERVAL '1 day 03:00:00'"));
        CHECK(holds(session, "date_trunc('year', INTERVAL '14 months 3 days') = INTERVAL '1 year'"));
    }
    SECTION("a unit that is none, or not one for the type") {
        CHECK(refused(session, "date_trunc('fortnight', " + moment + ")"));
        CHECK(refused(session, "date_trunc('dow', " + moment + ")"));
        CHECK(refused(session, "date_trunc('week', INTERVAL '3 days')"));
        CHECK(refused(session, "date_trunc('day', '2026-07-15 23:30:00+00'::timestamptz, 'Mars/Phobos')"));
    }
}

TEST_CASE("integration::cpp::datetime_functions::extract") {
    auto instance = test_make_otterbrix(fresh_config("extract"));
    connection_t session(instance);
    const std::string timestamp = "'2026-07-15 13:45:30.5'::timestamp";

    SECTION("every field of a timestamp") {
        const auto field = [&](const std::string& name, double expected) {
            INFO(name);
            CHECK(is(session, "EXTRACT(" + name + " FROM " + timestamp + ")", expected));
        };
        field("year", 2026);
        field("quarter", 3);
        field("month", 7);
        field("week", 29);
        field("day", 15);
        field("hour", 13);
        field("minute", 45);
        field("second", 30.5);
        field("milliseconds", 30500);
        field("microseconds", 30500000);
        field("dow", 3);
        field("isodow", 3);
        field("doy", 196);
        field("isoyear", 2026);
        field("decade", 202);
        field("century", 21);
        field("millennium", 3);
        field("epoch", 1784123130.5);
        CHECK(is(session, "date_part('day', " + timestamp + ")", 15));
    }
    SECTION("an instant's fields are those of the session's zone") {
        require_ok(session, "SET TIME ZONE 'Europe/Berlin';");
        CHECK(is(session, "EXTRACT(hour FROM '2026-07-15 10:00:00+00'::timestamptz)", 12));
        CHECK(is(session, "EXTRACT(hour FROM '2026-01-15 10:00:00+00'::timestamptz)", 11));
        CHECK(is(session, "EXTRACT(timezone FROM '2026-07-15 10:00:00+00'::timestamptz)", 7200));
        CHECK(is(session, "EXTRACT(timezone_hour FROM '2026-01-15 10:00:00+00'::timestamptz)", 1));
        CHECK(is(session, "EXTRACT(epoch FROM '2026-07-15 10:00:00+00'::timestamptz)", 1784109600));
    }
    SECTION("a date, a time and an interval") {
        CHECK(is(session, "EXTRACT(doy FROM '2026-03-01'::date)", 60));
        CHECK(is(session, "EXTRACT(minute FROM '13:45:30'::time)", 45));
        CHECK(is(session, "EXTRACT(epoch FROM '13:45:30'::time)", 49530));
        CHECK(is(session, "EXTRACT(epoch FROM INTERVAL '1 day 01:00:00')", 90000));
        CHECK(is(session, "EXTRACT(hour FROM INTERVAL '25:00:00')", 25));
        CHECK(is(session, "EXTRACT(year FROM INTERVAL '14 months')", 1));
    }
    SECTION("a field that is none, or not one for the type") {
        CHECK(refused(session, "EXTRACT(fortnight FROM " + timestamp + ")"));
        CHECK(refused(session, "EXTRACT(timezone FROM " + timestamp + ")"));
        CHECK(refused(session, "EXTRACT(dow FROM '13:45:30'::time)"));
        CHECK(refused(session, "EXTRACT(week FROM INTERVAL '3 days')"));
    }
}

TEST_CASE("integration::cpp::datetime_functions::clock") {
    using core::date::timestamptz_t;
    auto instance = test_make_otterbrix(fresh_config("clock"));
    connection_t session(instance);

    SECTION("the wall clock") {
        const auto before = core::date::utc_now();
        for (const char* call : {"now()",
                                 "transaction_timestamp()",
                                 "statement_timestamp()",
                                 "clock_timestamp()",
                                 "CURRENT_TIMESTAMP",
                                 "pg_catalog.now()"}) {
            INFO(call);
            const auto value = value_of<timestamptz_t>(session, call);
            CHECK(value >= before);
            CHECK(value <= core::date::utc_now());
        }
        CHECK(is(session, "EXTRACT(epoch FROM now()) - EXTRACT(epoch FROM statement_timestamp())", 0));
    }
    SECTION("a transaction stands still") {
        require_ok(session, "BEGIN;");
        const auto began = value_of<timestamptz_t>(session, "now()");
        const auto statement = value_of<timestamptz_t>(session, "statement_timestamp()");
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
        CHECK(value_of<timestamptz_t>(session, "now()") == began);
        CHECK(value_of<timestamptz_t>(session, "CURRENT_TIMESTAMP") == began);
        CHECK(value_of<timestamptz_t>(session, "statement_timestamp()") > statement);
        require_ok(session, "COMMIT;");
        CHECK(value_of<timestamptz_t>(session, "now()") > began);
    }
    SECTION("a statement stands still") {
        auto cursor = session.execute("SELECT now(), statement_timestamp() FROM generate_series(1, 1500);");
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1500);
        for (uint64_t column = 0; column < 2; ++column) {
            auto first = cursor->get<timestamptz_t>(column, 0);
            auto last = cursor->get<timestamptz_t>(column, 1499);
            REQUIRE_FALSE(first.has_error());
            REQUIRE_FALSE(last.has_error());
            CHECK(first.value() == last.value());
        }
    }
    SECTION("the session's zone") {
        require_ok(session, "SET TIME ZONE '+03:00';");
        require_ok(session, "BEGIN;");
        CHECK(holds(session, "CURRENT_DATE = now()::date"));
        CHECK(holds(session, "LOCALTIMESTAMP = now()::timestamp"));
        CHECK(holds(session, "LOCALTIME = now()::time"));
        CHECK(holds(session, "CURRENT_TIME = now()::timetz"));
        CHECK(holds(session, "LOCALTIMESTAMP = timezone('UTC', now()) + INTERVAL '3 hours'"));
        require_ok(session, "COMMIT;");
        CHECK(holds(session, "timeofday() LIKE '% +03'"));
    }
    SECTION("a precision") {
        require_ok(session, "BEGIN;");
        CHECK(holds(session, "CURRENT_TIMESTAMP(6) = now()"));
        CHECK(holds(session, "LOCALTIMESTAMP(6) = LOCALTIMESTAMP"));
        require_ok(session, "COMMIT;");
        for (const char* call : {"CURRENT_TIMESTAMP(0)", "CURRENT_TIMESTAMP(3)"}) {
            INFO(call);
            const int64_t unit = std::string{call}.find('0') != std::string::npos ? second_us : 1000;
            CHECK(value_of<timestamptz_t>(session, call).value.count() % unit == 0);
        }
        CHECK(value_of<core::date::time_t>(session, "LOCALTIME(0)").value.count() % second_us == 0);
    }
    SECTION("in every clause") {
        require_ok(session, "CREATE SCHEMA d;");
        require_ok(session, "CREATE TABLE d.t (id BIGINT, at TIMESTAMPTZ, CHECK (at <= now() + INTERVAL '1 hour'));");
        require_ok(session, "INSERT INTO d.t (id, at) SELECT 1, now();");
        require_ok(session, "INSERT INTO d.t (id, at) VALUES (2, '2001-01-01 00:00:00+00');");
        auto recent = session.execute("SELECT id FROM d.t WHERE at > now() - INTERVAL '1 day' AND at <= now();");
        REQUIRE(recent->is_success());
        REQUIRE(recent->size() == 1);
        require_ok(session, "UPDATE d.t SET at = now() WHERE at < CURRENT_DATE;");
        auto all = session.execute("SELECT id FROM d.t WHERE at > now() - INTERVAL '1 day';");
        REQUIRE(all->is_success());
        CHECK(all->size() == 2);
        // Judged by the statement's clock.
        CHECK(session.execute("INSERT INTO d.t (id, at) SELECT 3, now() + INTERVAL '2 hours';")->is_error());
        auto subquery = session.execute("SELECT id FROM d.t WHERE at <= (SELECT now());");
        REQUIRE(subquery->is_success());
        CHECK(subquery->size() == 2);
    }
}

TEST_CASE("integration::cpp::datetime_functions::construction") {
    auto instance = test_make_otterbrix(fresh_config("construction"));
    connection_t session(instance);

    CHECK(holds(session, "make_date(2013, 7, 15) = '2013-07-15'::date"));
    CHECK(holds(session, "make_date(2024, 2, 29) = '2024-02-29'::date"));
    CHECK(value_of<core::date::date_t>(session, "make_date(-1, 1, 1)").value.count() ==
          value_of<core::date::date_t>(session, "make_date(1, 1, 1)").value.count() - 366);
    CHECK(holds(session, "make_time(8, 15, 0) = '08:15'::time"));
    CHECK(holds(session, "make_timestamp(2013, 7, 15, 8, 15, 0) = '2013-07-15 08:15'::timestamp"));
    CHECK(holds(session, "'2013-07-15 08:15+02'::timestamptz = '2013-07-15 06:15:00+00'::timestamptz"));
    CHECK(session.execute("SELECT '08:15x'::time;")->is_error());
    CHECK(session.execute("SELECT '08:'::time;")->is_error());
    CHECK(holds(session, "make_time(8, 15, 23.5) = '08:15:23.5'::time"));
    CHECK(value_of<core::date::time_t>(session, "make_time(24, 0, 0)").value.count() == 24 * hour_us);
    CHECK(holds(session, "make_timestamp(2013, 7, 15, 8, 15, 23.5) = '2013-07-15 08:15:23.5'::timestamp"));
    CHECK(
        holds(session,
              "make_timestamptz(2013, 7, 15, 8, 15, 23.5, 'Europe/Berlin') = '2013-07-15 06:15:23.5+00'::timestamptz"));
    CHECK(holds(session, "to_timestamp(1284352323.5) = '2010-09-13 04:32:03.5+00'::timestamptz"));
    CHECK(holds(session, "to_timestamp(0) = '1970-01-01 00:00:00+00'::timestamptz"));
    CHECK(is_interval(session, "make_interval()", 0, 0, 0));
    CHECK(is_interval(session, "make_interval(1, 2)", 14, 0, 0));
    CHECK(
        is_interval(session, "make_interval(0, 0, 2, 3, 4, 5, 6.5)", 0, 17, 4 * hour_us + 300 * second_us + 6'500'000));
    CHECK(is_interval(session, "make_interval(-1, 0, 0, -10)", -12, -10, 0));

    SECTION("the session's zone") {
        require_ok(session, "SET TIME ZONE 'Europe/Berlin';");
        CHECK(holds(session, "make_timestamptz(2026, 1, 15, 12, 0, 0) = '2026-01-15 11:00:00+00'::timestamptz"));
        CHECK(holds(session, "make_timestamptz(2026, 7, 15, 12, 0, 0) = '2026-07-15 10:00:00+00'::timestamptz"));
    }
    for (const char* call : {"make_date(2013, 2, 30)",
                             "make_date(0, 1, 1)",
                             "make_date(2013, 13, 1)",
                             "make_date(99999999, 1, 1)",
                             "make_time(25, 0, 0)",
                             "make_time(24, 0, 1)",
                             "make_time(1, 60, 0)",
                             "make_time(1, 1, -1)",
                             "make_timestamp(2013, 2, 30, 0, 0, 0)",
                             "make_timestamptz(2013, 7, 15, 8, 15, 23.5, 'Mars/Phobos')",
                             "make_interval(2147483647, 1)",
                             "make_interval(0, 0, 0, 0, 9223372036854775807)",
                             "to_timestamp(1e300)"}) {
        INFO(call);
        CHECK(refused(session, call));
    }
    CHECK(is_null(session, "make_date(2013, NULL, 15)"));
    CHECK(is_null(session, "to_timestamp(NULL)"));
    CHECK(is_null(session, "make_interval(NULL)"));
}

TEST_CASE("integration::cpp::datetime_functions::computation") {
    auto instance = test_make_otterbrix(fresh_config("computation"));
    connection_t session(instance);

    SECTION("age") {
        CHECK(is_interval(session, "age('2001-04-10'::timestamp, '1957-06-13'::timestamp)", 43 * 12 + 9, 27, 0));
        CHECK(is_interval(session, "age('1957-06-13'::timestamp, '2001-04-10'::timestamp)", -(43 * 12 + 9), -27, 0));
        CHECK(is_interval(session, "age('2026-03-01'::date, '2026-01-31'::date)", 1, 1, 0));
        CHECK(is_interval(session,
                          "age('2026-01-02 01:00:00'::timestamp, '2026-01-01 23:30:00'::timestamp)",
                          0,
                          0,
                          hour_us + hour_us / 2));
        CHECK(is_interval(session, "age('2026-01-01'::timestamp, '2026-01-01'::timestamp)", 0, 0, 0));
        CHECK(is_interval(session, "age(CURRENT_DATE)", 0, 0, 0));
        CHECK(is_null(session, "age(NULL, '2026-01-01'::timestamp)"));
        require_ok(session, "SET TIME ZONE 'Europe/Berlin';");
        // Both at 12:00 of the zone's wall time, either side of daylight saving time.
        CHECK(is_interval(session,
                          "age('2026-07-15 10:00:00+00'::timestamptz, '2026-01-15 11:00:00+00'::timestamptz)",
                          6,
                          0,
                          0));
    }
    SECTION("date_add and date_subtract") {
        CHECK(holds(session,
                    "date_add('2021-10-31 00:00:00+02'::timestamptz, INTERVAL '1 day', 'Europe/Warsaw') = "
                    "'2021-10-31 23:00:00+00'::timestamptz"));
        CHECK(holds(session,
                    "date_subtract('2021-11-01 00:00:00+01'::timestamptz, INTERVAL '1 day', 'Europe/Warsaw') = "
                    "'2021-10-30 22:00:00+00'::timestamptz"));
        CHECK(holds(session,
                    "date_add('2021-10-31 00:00:00+02'::timestamptz, INTERVAL '24 hours', 'Europe/Warsaw') = "
                    "'2021-10-31 22:00:00+00'::timestamptz"));
        CHECK(holds(session,
                    "date_add('2026-01-31 12:00:00+00'::timestamptz, INTERVAL '1 month') = "
                    "'2026-02-28 12:00:00+00'::timestamptz"));
        CHECK(holds(session,
                    "date_subtract('2026-01-15 12:00:00+00'::timestamptz, INTERVAL '14 months') = "
                    "'2024-11-15 12:00:00+00'::timestamptz"));
        CHECK(refused(session, "date_add('2026-01-31 12:00:00+00'::timestamptz, INTERVAL '1 day', 'Mars/Phobos')"));
        CHECK(refused(session, "date_add('2026-01-31 12:00:00+00'::timestamptz, make_interval(100000))"));
        CHECK(is_null(session, "date_add(NULL, INTERVAL '1 day')"));
    }
    SECTION("date_bin") {
        CHECK(holds(session,
                    "date_bin(INTERVAL '15 minutes', '2020-02-11 15:44:17'::timestamp, '2001-01-01'::timestamp) = "
                    "'2020-02-11 15:30:00'::timestamp"));
        CHECK(holds(session,
                    "date_bin(INTERVAL '15 minutes', '2020-02-11 15:44:17'::timestamp, "
                    "'2001-01-01 00:02:30'::timestamp) = '2020-02-11 15:32:30'::timestamp"));
        CHECK(holds(session,
                    "date_bin(INTERVAL '1 day', '1999-12-31 18:00:00+00'::timestamptz, "
                    "'2000-01-01 00:00:00+00'::timestamptz) = '1999-12-31 00:00:00+00'::timestamptz"));
        CHECK(refused(session, "date_bin(INTERVAL '1 month', " + moment + ", " + moment + ")"));
        CHECK(refused(session, "date_bin(make_interval(), " + moment + ", " + moment + ")"));
        CHECK(refused(session, "date_bin(make_interval(0, 0, 0, -1), " + moment + ", " + moment + ")"));
        CHECK(is_null(session, "date_bin(INTERVAL '1 day', NULL, " + moment + ")"));
    }
    SECTION("justify") {
        CHECK(is_interval(session, "justify_days(make_interval(0, 0, 0, 65))", 2, 5, 0));
        CHECK(is_interval(session, "justify_days(make_interval(0, 1, 0, -1))", 0, 29, 0));
        CHECK(is_interval(session,
                          "justify_hours(make_interval(0, 0, 0, 0, 50, 10))",
                          0,
                          2,
                          2 * hour_us + 600 * second_us));
        CHECK(is_interval(session, "justify_hours(make_interval(0, 0, 0, 1, -1))", 0, 0, 23 * hour_us));
        CHECK(is_interval(session, "justify_interval(make_interval(0, 1, 0, 0, -1))", 0, 29, 23 * hour_us));
        CHECK(is_interval(session, "justify_interval(make_interval(0, 0, 0, 35, 25))", 1, 6, hour_us));
        CHECK(is_null(session, "justify_interval(NULL)"));
    }
    SECTION("isfinite") {
        CHECK(holds(session, "isfinite('2026-01-01'::date)"));
        CHECK(holds(session, "isfinite(" + moment + ")"));
        CHECK(holds(session, "isfinite(INTERVAL '1 day')"));
        CHECK(is_null(session, "isfinite(NULL::timestamp)"));
    }
    SECTION("AT LOCAL") {
        require_ok(session, "SET TIME ZONE 'Europe/Berlin';");
        CHECK(holds(session, "('2026-07-15 10:00:00+00'::timestamptz AT LOCAL) = '2026-07-15 12:00:00'::timestamp"));
        CHECK(holds(session, "('2026-01-15 12:00:00'::timestamp AT LOCAL) = '2026-01-15 11:00:00+00'::timestamptz"));
    }
}

TEST_CASE("integration::cpp::datetime_functions::overlaps") {
    auto instance = test_make_otterbrix(fresh_config("overlaps"));
    connection_t session(instance);

    CHECK(holds(session, "('2001-02-16'::date, '2001-12-21'::date) OVERLAPS ('2001-10-30'::date, '2002-10-30'::date)"));
    CHECK_FALSE(
        holds(session, "('2001-02-16'::date, INTERVAL '100 days') OVERLAPS ('2001-10-30'::date, '2002-10-30'::date)"));
    CHECK_FALSE(
        holds(session, "('2001-10-29'::date, INTERVAL '1 day') OVERLAPS ('2001-10-30'::date, INTERVAL '1 day')"));
    CHECK(holds(session, "('2001-10-30'::date, '2001-10-30'::date) OVERLAPS ('2001-10-30'::date, '2001-10-31'::date)"));
    CHECK(holds(session, "('2001-10-30'::date, '2002-10-30'::date) OVERLAPS ('2001-12-21'::date, INTERVAL '1 month')"));
    // Either end may come first.
    CHECK(holds(session, "('10:00:00'::time, '08:00:00'::time) OVERLAPS ('09:00:00'::time, '12:00:00'::time)"));
    CHECK_FALSE(holds(session, "('08:00:00'::time, '09:00:00'::time) OVERLAPS ('09:00:00'::time, '12:00:00'::time)"));
    CHECK(holds(session,
                "('2026-01-01 00:00:00+00'::timestamptz, '2026-01-02 00:00:00+00'::timestamptz) OVERLAPS "
                "('2026-01-01 12:00:00+00'::timestamptz, INTERVAL '1 hour')"));
    SECTION("a NULL end") {
        CHECK(holds(session, "('2001-01-01'::date, NULL::date) OVERLAPS ('2000-01-01'::date, '2002-01-01'::date)"));
        CHECK(is_null(session, "('2001-01-01'::date, NULL::date) OVERLAPS ('2002-01-01'::date, '2003-01-01'::date)"));
        CHECK(is_null(session, "(NULL::date, NULL::date) OVERLAPS ('2002-01-01'::date, '2003-01-01'::date)"));
    }
    SECTION("over columns") {
        require_ok(session, "CREATE SCHEMA d;");
        require_ok(session, "CREATE TABLE d.t (id BIGINT, a TIMESTAMP, b TIMESTAMP);");
        require_ok(
            session,
            "INSERT INTO d.t (id, a, b) VALUES (1, '2026-01-01', '2026-02-01'), (2, '2026-03-01', '2026-04-01');");
        auto cursor = session.execute(
            "SELECT id FROM d.t WHERE (a, b) OVERLAPS ('2026-01-15'::timestamp, '2026-01-20'::timestamp);");
        INFO((cursor->is_error() ? cursor->get_error().what : ""));
        REQUIRE(cursor->is_success());
        REQUIRE(cursor->size() == 1);
        auto id = cursor->get<int64_t>(0, 0);
        REQUIRE_FALSE(id.has_error());
        CHECK(id.value() == 1);
    }
}
