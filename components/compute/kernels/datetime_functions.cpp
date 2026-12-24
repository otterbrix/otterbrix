#include "../function.hpp"
#include "../kernel_utils.hpp"

#include <core/date/date_to_string.hpp>
#include <core/date/date_types.hpp>
#include <core/date/time_zone.hpp>

#include <absl/time/civil_time.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <cctype>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <initializer_list>
#include <limits>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <vector>

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

namespace {

    constexpr int64_t micros_per_second = 1'000'000;
    // 2000-01-01 00:00:00 UTC, the epoch timestamp_t / timestamptz_t count from, in unix seconds.
    constexpr int64_t pg_epoch_unix_seconds = 946'684'800;
    // MySQL 8.4 CONVERT_TZ: an offset is [+|-]HH:MM in [-13:59, +14:00].
    constexpr int32_t min_offset_seconds = -(13 * 3600 + 59 * 60);
    constexpr int32_t max_offset_seconds = 14 * 3600;
    // A value whose UTC instant is outside TIMESTAMP's range, [1970-01-01 00:00:01, 2038-01-19 03:14:07], is not
    // converted (MySQL 8.4 CONVERT_TZ).
    constexpr int64_t first_converted_second = 1;
    constexpr int64_t last_converted_second = 2'147'483'647;

    bool parse_two_digits(std::string_view digits, int32_t* value) {
        if (digits.empty() || digits.size() > 2) {
            return false;
        }
        int32_t parsed = 0;
        for (const char digit : digits) {
            if (digit < '0' || digit > '9') {
                return false;
            }
            parsed = parsed * 10 + (digit - '0');
        }
        *value = parsed;
        return true;
    }

    // [+|-]H[H]:MM, as seconds east of UTC.
    bool parse_offset(std::string_view text, int32_t* seconds) {
        if (text.empty() || (text.front() != '+' && text.front() != '-')) {
            return false;
        }
        const auto colon = text.find(':');
        if (colon == std::string_view::npos || text.size() - colon != 3) {
            return false;
        }
        int32_t hours = 0;
        int32_t minutes = 0;
        if (!parse_two_digits(text.substr(1, colon - 1), &hours) ||
            !parse_two_digits(text.substr(colon + 1), &minutes) || minutes > 59) {
            return false;
        }
        const int32_t magnitude = hours * 3600 + minutes * 60;
        const int32_t offset = text.front() == '-' ? -magnitude : magnitude;
        if (offset < min_offset_seconds || offset > max_offset_seconds) {
            return false;
        }
        *seconds = offset;
        return true;
    }

    // An offset, or a zone of the IANA database; false for any other text, as MySQL answers NULL for it.
    bool load_zone(std::string_view name, core::date::time_zone_t* zone) {
        int32_t offset = 0;
        if (parse_offset(name, &offset)) {
            *zone = core::date::time_zone_t::fixed(core::date::timezone_offset_t{offset});
            return true;
        }
        return core::date::named_time_zone(name, zone);
    }

    // The zone a row names, loaded once for a run of rows naming the same one.
    struct zone_cache_t {
        std::string name;
        core::date::time_zone_t zone;
        bool loaded{false};
        bool valid{false};

        bool load(std::string_view requested) {
            if (!loaded || requested != name) {
                name.assign(requested);
                valid = load_zone(requested, &zone);
                loaded = true;
            }
            return valid;
        }
    };

    int64_t unix_seconds_of(core::date::timestamptz_t instant) noexcept {
        int64_t seconds = instant.value.count() / micros_per_second;
        if (instant.value.count() % micros_per_second < 0) {
            seconds -= 1;
        }
        return seconds + pg_epoch_unix_seconds;
    }

    core::date::timestamp_t convert_wall_time(core::date::timestamp_t value,
                                              const core::date::time_zone_t& from,
                                              const core::date::time_zone_t& to) {
        const auto instant = from.to_utc(value);
        const int64_t unix_seconds = unix_seconds_of(instant);
        if (unix_seconds < first_converted_second || unix_seconds > last_converted_second) {
            return value;
        }
        return to.to_local(instant);
    }

    // CONVERT_TZ(dt, from_tz, to_tz): the wall time `dt` of from_tz as the wall time of to_tz; NULL when an argument
    // is NULL or names no zone.
    core::error_t vector_convert_tz(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        const auto& values = inputs.data[0];
        const auto& from_names = inputs.data[1];
        const auto& to_names = inputs.data[2];
        const auto* source = values.data<core::date::timestamp_t>();
        const auto* from_source = from_names.data<std::string_view>();
        const auto* to_source = to_names.data<std::string_view>();
        auto* destination = output.data<core::date::timestamp_t>();
        const bool all_valid = all_inputs_valid(inputs);
        zone_cache_t from;
        zone_cache_t to;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && (values.is_null(row) || from_names.is_null(row) || to_names.is_null(row))) {
                output.set_null(row, true);
                continue;
            }
            if (!from.load(from_source[row]) || !to.load(to_source[row])) {
                output.set_null(row, true);
                continue;
            }
            destination[row] = convert_wall_time(source[row], from.zone, to.zone);
        }
        return core::error_t::no_error();
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_convert_tz_func(std::pmr::memory_resource* resource) {
        function_doc doc{resource,
                         "Converts a timestamp from one time zone to another",
                         "convert_tz(timestamp, from_tz text, to_tz text) -> timestamp; a zone is an IANA name or "
                         "[+|-]HH:MM in [-13:59, +14:00]; NULL when an argument is NULL or names no zone",
                         {"dt", "from_tz", "to_tz"},
                         false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      "convert_tz",
                                                                      arity::ternary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::immutable);
        kernel_signature_t sig(function_type_t::vector,
                               {parameter_type::exact(logical_type::TIMESTAMP),
                                parameter_type::exact(logical_type::TEXT),
                                parameter_type::exact(logical_type::TEXT)},
                               {output_type::fixed(logical_type::TIMESTAMP)});
        vector_kernel k(std::move(sig), vector_convert_tz);
        [[maybe_unused]] const auto added = fn->add_kernel(resource, std::move(k));
        assert(!added.contains_error() && "datetime kernel must fit the declared slots and arity");
        return fn;
    }

    // ── PostgreSQL 18 timestamp.c: timezone(), date_trunc(), date_part() ─────────────────────────────────────

    constexpr std::string_view timestamp_name = "timestamp without time zone";
    constexpr std::string_view timestamptz_name = "timestamp with time zone";
    constexpr std::string_view time_name = "time without time zone";
    constexpr std::string_view interval_name = "interval";

    const absl::CivilSecond civil_epoch{2000, 1, 1, 0, 0, 0};
    constexpr int64_t micros_per_minute = 60 * micros_per_second;
    constexpr int64_t micros_per_hour = 60 * micros_per_minute;
    constexpr int64_t seconds_per_day = 86'400;
    // Julian day number of 2000-01-01.
    constexpr int64_t julian_epoch_day = 2'451'545;

    std::string lowered(std::string_view text) {
        std::string out(text);
        for (auto& symbol : out) {
            symbol = static_cast<char>(std::tolower(static_cast<unsigned char>(symbol)));
        }
        return out;
    }

    // The units of PostgreSQL 18 deltatktbl / datetktbl that date_trunc and date_part read.
    enum class unit_t : uint8_t
    {
        invalid,
        microseconds,
        milliseconds,
        second,
        minute,
        hour,
        day,
        week,
        month,
        quarter,
        year,
        decade,
        century,
        millennium,
        epoch,
        dow,
        isodow,
        doy,
        isoyear,
        julian,
        timezone,
        timezone_hour,
        timezone_minute
    };

    struct unit_name_t {
        std::string_view name;
        unit_t unit;
    };

    constexpr unit_name_t unit_names[] = {{"microsecond", unit_t::microseconds},
                                          {"microseconds", unit_t::microseconds},
                                          {"microsecon", unit_t::microseconds},
                                          {"us", unit_t::microseconds},
                                          {"usec", unit_t::microseconds},
                                          {"usecs", unit_t::microseconds},
                                          {"useconds", unit_t::microseconds},
                                          {"millisecond", unit_t::milliseconds},
                                          {"milliseconds", unit_t::milliseconds},
                                          {"millisecon", unit_t::milliseconds},
                                          {"ms", unit_t::milliseconds},
                                          {"msec", unit_t::milliseconds},
                                          {"msecs", unit_t::milliseconds},
                                          {"mseconds", unit_t::milliseconds},
                                          {"second", unit_t::second},
                                          {"seconds", unit_t::second},
                                          {"s", unit_t::second},
                                          {"sec", unit_t::second},
                                          {"secs", unit_t::second},
                                          {"minute", unit_t::minute},
                                          {"minutes", unit_t::minute},
                                          {"m", unit_t::minute},
                                          {"min", unit_t::minute},
                                          {"mins", unit_t::minute},
                                          {"hour", unit_t::hour},
                                          {"hours", unit_t::hour},
                                          {"h", unit_t::hour},
                                          {"hr", unit_t::hour},
                                          {"hrs", unit_t::hour},
                                          {"day", unit_t::day},
                                          {"days", unit_t::day},
                                          {"d", unit_t::day},
                                          {"week", unit_t::week},
                                          {"weeks", unit_t::week},
                                          {"w", unit_t::week},
                                          {"month", unit_t::month},
                                          {"months", unit_t::month},
                                          {"mon", unit_t::month},
                                          {"mons", unit_t::month},
                                          {"quarter", unit_t::quarter},
                                          {"qtr", unit_t::quarter},
                                          {"year", unit_t::year},
                                          {"years", unit_t::year},
                                          {"y", unit_t::year},
                                          {"yr", unit_t::year},
                                          {"yrs", unit_t::year},
                                          {"decade", unit_t::decade},
                                          {"decades", unit_t::decade},
                                          {"dec", unit_t::decade},
                                          {"decs", unit_t::decade},
                                          {"century", unit_t::century},
                                          {"centuries", unit_t::century},
                                          {"c", unit_t::century},
                                          {"cent", unit_t::century},
                                          {"millennium", unit_t::millennium},
                                          {"millennia", unit_t::millennium},
                                          {"mil", unit_t::millennium},
                                          {"mils", unit_t::millennium},
                                          {"epoch", unit_t::epoch},
                                          {"dow", unit_t::dow},
                                          {"isodow", unit_t::isodow},
                                          {"doy", unit_t::doy},
                                          {"isoyear", unit_t::isoyear},
                                          {"julian", unit_t::julian},
                                          {"j", unit_t::julian},
                                          {"timezone", unit_t::timezone},
                                          {"timezone_h", unit_t::timezone_hour},
                                          {"timezone_hour", unit_t::timezone_hour},
                                          {"timezone_m", unit_t::timezone_minute},
                                          {"timezone_minute", unit_t::timezone_minute}};

    unit_t unit_of(std::string_view text) {
        const auto name = lowered(text);
        for (const auto& entry : unit_names) {
            if (entry.name == name) {
                return entry.unit;
            }
        }
        return unit_t::invalid;
    }

    core::error_t
    unit_refusal(std::pmr::memory_resource* resource, std::string_view unit, std::string_view type, bool recognized) {
        std::pmr::string what{"unit \"", resource};
        what.append(unit);
        what.append(recognized ? "\" not supported for type " : "\" not recognized for type ");
        what.append(type);
        return core::error_t{recognized ? core::error_code_t::unimplemented_yet : core::error_code_t::invalid_parameter,
                             std::move(what)};
    }

    core::error_t zone_refusal(std::pmr::memory_resource* resource, std::string_view zone) {
        std::pmr::string what{"time zone \"", resource};
        what.append(zone);
        what.append("\" not recognized");
        return core::error_t{core::error_code_t::invalid_parameter, std::move(what)};
    }

    core::error_t no_settings(std::pmr::memory_resource* resource) {
        return core::error_t{
            core::error_code_t::internal_error,
            std::pmr::string{"a session-zone function ran without the statement's settings", resource}};
    }

    // The unit a run of rows names, read once.
    struct unit_cache_t {
        std::string name;
        unit_t unit{unit_t::invalid};
        bool loaded{false};

        unit_t load(std::string_view requested) {
            if (!loaded || requested != name) {
                name.assign(requested);
                unit = unit_of(requested);
                loaded = true;
            }
            return unit;
        }
    };

    // The zone timezone() / date_trunc(..., zone) names, read once for a run of rows naming the same one.
    struct conversion_zone_cache_t {
        std::string name;
        core::date::time_zone_t zone;
        bool loaded{false};
        bool valid{false};

        bool load(std::string_view requested) {
            if (!loaded || requested != name) {
                name.assign(requested);
                valid = core::date::conversion_time_zone(requested, &zone);
                loaded = true;
            }
            return valid;
        }
    };

    struct civil_t {
        absl::CivilSecond second;
        int64_t fraction;
    };

    civil_t civil_of(int64_t micros) {
        int64_t seconds = micros / micros_per_second;
        int64_t fraction = micros % micros_per_second;
        if (fraction < 0) {
            seconds -= 1;
            fraction += micros_per_second;
        }
        return {civil_epoch + seconds, fraction};
    }

    int64_t micros_of(const absl::CivilSecond& second, int64_t fraction) {
        return (second - civil_epoch) * micros_per_second + fraction;
    }

    // Monday 0 .. Sunday 6.
    int weekday_from_monday(absl::CivilDay day) {
        switch (absl::GetWeekday(day)) {
            case absl::Weekday::monday:
                return 0;
            case absl::Weekday::tuesday:
                return 1;
            case absl::Weekday::wednesday:
                return 2;
            case absl::Weekday::thursday:
                return 3;
            case absl::Weekday::friday:
                return 4;
            case absl::Weekday::saturday:
                return 5;
            case absl::Weekday::sunday:
                return 6;
        }
        return 0;
    }

    struct iso_week_t {
        int64_t year;
        int64_t week;
    };

    // The ISO 8601 week a day is in: the week of its Thursday.
    iso_week_t iso_week_of(absl::CivilDay day) {
        const absl::CivilDay thursday = day + (3 - weekday_from_monday(day));
        return {thursday.year(), (absl::GetYearDay(thursday) - 1) / 7 + 1};
    }

    bool is_truncation_unit(unit_t unit) {
        switch (unit) {
            case unit_t::microseconds:
            case unit_t::milliseconds:
            case unit_t::second:
            case unit_t::minute:
            case unit_t::hour:
            case unit_t::day:
            case unit_t::week:
            case unit_t::month:
            case unit_t::quarter:
            case unit_t::year:
            case unit_t::decade:
            case unit_t::century:
            case unit_t::millennium:
                return true;
            default:
                return false;
        }
    }

    // A unit whose truncation moves the wall time across days, so a zone's offset is read again (redotz).
    bool truncates_to_a_day(unit_t unit) {
        switch (unit) {
            case unit_t::day:
            case unit_t::week:
            case unit_t::month:
            case unit_t::quarter:
            case unit_t::year:
            case unit_t::decade:
            case unit_t::century:
            case unit_t::millennium:
                return true;
            default:
                return false;
        }
    }

    // timestamp_trunc on a wall time; `unit` is a truncation unit.
    int64_t truncate_wall_time(unit_t unit, int64_t micros) {
        auto [civil, fraction] = civil_of(micros);
        if (unit == unit_t::week) {
            const absl::CivilDay day{civil};
            return micros_of(absl::CivilSecond{day - weekday_from_monday(day)}, 0);
        }
        int64_t year = civil.year();
        int month = civil.month();
        int day = civil.day();
        int hour = civil.hour();
        int minute = civil.minute();
        int second = civil.second();
        switch (unit) {
            case unit_t::millennium:
                year = year > 0 ? ((year + 999) / 1000) * 1000 - 999 : -((999 - (year - 1)) / 1000) * 1000 + 1;
                [[fallthrough]];
            case unit_t::century:
                year = year > 0 ? ((year + 99) / 100) * 100 - 99 : -((99 - (year - 1)) / 100) * 100 + 1;
                [[fallthrough]];
            case unit_t::decade:
                if (unit == unit_t::decade) {
                    year = year > 0 ? (year / 10) * 10 : -((8 - (year - 1)) / 10) * 10;
                }
                [[fallthrough]];
            case unit_t::year:
                month = 1;
                [[fallthrough]];
            case unit_t::quarter:
                month = 3 * ((month - 1) / 3) + 1;
                [[fallthrough]];
            case unit_t::month:
                day = 1;
                [[fallthrough]];
            case unit_t::day:
                hour = 0;
                [[fallthrough]];
            case unit_t::hour:
                minute = 0;
                [[fallthrough]];
            case unit_t::minute:
                second = 0;
                [[fallthrough]];
            case unit_t::second:
                fraction = 0;
                break;
            case unit_t::milliseconds:
                fraction = (fraction / 1000) * 1000;
                break;
            default:
                break;
        }
        return micros_of(absl::CivilSecond{year, month, day, hour, minute, second}, fraction);
    }

    // timestamptz_trunc_internal: truncated as the zone's wall time; a day or more reads the zone's offset again.
    core::date::timestamptz_t
    truncate_instant(unit_t unit, core::date::timestamptz_t instant, const core::date::time_zone_t& zone) {
        const auto offset = std::chrono::duration_cast<core::date::microseconds>(zone.offset_at(instant));
        const int64_t truncated = truncate_wall_time(unit, (instant.value + offset).count());
        if (truncates_to_a_day(unit)) {
            return zone.to_utc(core::date::timestamp_t{core::date::microseconds{truncated}});
        }
        return core::date::timestamptz_t{core::date::microseconds{truncated} - offset};
    }

    // timezone(zone, value): a timestamp read as the zone's wall time is an instant, an instant is the zone's wall
    // time.
    template<bool from_timestamp>
    core::error_t vector_timezone_named(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto& zones = inputs.data[0];
        const auto& values = inputs.data[1];
        const auto* zone_source = zones.data<std::string_view>();
        const bool all_valid = all_inputs_valid(inputs);
        conversion_zone_cache_t zone;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && (zones.is_null(row) || values.is_null(row))) {
                output.set_null(row, true);
                continue;
            }
            if (!zone.load(zone_source[row])) {
                return zone_refusal(ctx.exec_context().resource(), zone_source[row]);
            }
            if constexpr (from_timestamp) {
                output.data<core::date::timestamptz_t>()[row] =
                    zone.zone.to_utc(values.data<core::date::timestamp_t>()[row]);
            } else {
                output.data<core::date::timestamp_t>()[row] =
                    zone.zone.to_local(values.data<core::date::timestamptz_t>()[row]);
            }
        }
        return core::error_t::no_error();
    }

    // timezone(interval, value): the interval's time is the offset east of UTC; months or days are refused.
    template<bool from_timestamp>
    core::error_t vector_timezone_interval(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto& zones = inputs.data[0];
        const auto& values = inputs.data[1];
        const bool all_valid = all_inputs_valid(inputs);
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && (zones.is_null(row) || values.is_null(row))) {
                output.set_null(row, true);
                continue;
            }
            const auto zone = zones.get_value<core::date::interval_t>(row);
            if (zone.month.count() != 0 || zone.day.count() != 0) {
                std::pmr::string what{"interval time zone \"", ctx.exec_context().resource()};
                what.append(core::date::to_string(zone));
                what.append("\" must not include months or days");
                return core::error_t{core::error_code_t::invalid_parameter, std::move(what)};
            }
            const core::date::microseconds offset{(zone.time.count() / micros_per_second) * micros_per_second};
            if constexpr (from_timestamp) {
                output.data<core::date::timestamptz_t>()[row] =
                    core::date::timestamptz_t{values.data<core::date::timestamp_t>()[row].value - offset};
            } else {
                output.data<core::date::timestamp_t>()[row] =
                    core::date::timestamp_t{values.data<core::date::timestamptz_t>()[row].value + offset};
            }
        }
        return core::error_t::no_error();
    }

    constexpr int64_t micros_per_day = seconds_per_day * micros_per_second;

    // timetz_zone / timetz_izone: the same instant's time of day at the offset `zone_offset`, wrapped into the day.
    core::date::timetz_t shift_timetz(core::date::timetz_t value, int64_t zone_offset) {
        int64_t time = value.time.count() + (zone_offset - int64_t{value.zone.count()}) * micros_per_second;
        time %= micros_per_day;
        if (time < 0) {
            time += micros_per_day;
        }
        return core::date::timetz_t{core::date::microseconds{time},
                                    core::date::timezone_offset_t{static_cast<int32_t>(zone_offset)}};
    }

    // timezone(zone, timetz): a zone's offset is the one in effect now (PostgreSQL 18 timetz_zone), so the
    // function is volatile.
    core::error_t vector_timezone_timetz_named(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto& zones = inputs.data[0];
        const auto& values = inputs.data[1];
        const auto* zone_source = zones.data<std::string_view>();
        const bool all_valid = all_inputs_valid(inputs);
        conversion_zone_cache_t zone;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && (zones.is_null(row) || values.is_null(row))) {
                output.set_null(row, true);
                continue;
            }
            if (!zone.load(zone_source[row])) {
                return zone_refusal(ctx.exec_context().resource(), zone_source[row]);
            }
            output.set_value(
                row,
                shift_timetz(values.get_value<core::date::timetz_t>(row), int64_t{zone.zone.current_offset().count()}));
        }
        return core::error_t::no_error();
    }

    core::error_t vector_timezone_timetz_interval(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto& zones = inputs.data[0];
        const auto& values = inputs.data[1];
        const bool all_valid = all_inputs_valid(inputs);
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && (zones.is_null(row) || values.is_null(row))) {
                output.set_null(row, true);
                continue;
            }
            const auto zone = zones.get_value<core::date::interval_t>(row);
            if (zone.month.count() != 0 || zone.day.count() != 0) {
                std::pmr::string what{"interval time zone \"", ctx.exec_context().resource()};
                what.append(core::date::to_string(zone));
                what.append("\" must not include months or days");
                return core::error_t{core::error_code_t::invalid_parameter, std::move(what)};
            }
            output.set_value(
                row,
                shift_timetz(values.get_value<core::date::timetz_t>(row), zone.time.count() / micros_per_second));
        }
        return core::error_t::no_error();
    }

    core::error_t vector_date_trunc_timestamp(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto& units = inputs.data[0];
        const auto& values = inputs.data[1];
        const auto* unit_source = units.data<std::string_view>();
        const auto* source = values.data<core::date::timestamp_t>();
        auto* destination = output.data<core::date::timestamp_t>();
        const bool all_valid = all_inputs_valid(inputs);
        unit_cache_t unit;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && (units.is_null(row) || values.is_null(row))) {
                output.set_null(row, true);
                continue;
            }
            const auto parsed = unit.load(unit_source[row]);
            if (!is_truncation_unit(parsed)) {
                return unit_refusal(ctx.exec_context().resource(),
                                    unit_source[row],
                                    timestamp_name,
                                    parsed != unit_t::invalid);
            }
            destination[row] = core::date::timestamp_t{
                core::date::microseconds{truncate_wall_time(parsed, source[row].value.count())}};
        }
        return core::error_t::no_error();
    }

    // date_trunc(unit, timestamptz[, zone]): truncated in the session's zone, or the one named.
    template<bool named_zone>
    core::error_t vector_date_trunc_timestamptz(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto& units = inputs.data[0];
        const auto& values = inputs.data[1];
        const auto* unit_source = units.data<std::string_view>();
        const auto* source = values.data<core::date::timestamptz_t>();
        auto* destination = output.data<core::date::timestamptz_t>();
        const auto* settings = ctx.exec_context().settings();
        if constexpr (!named_zone) {
            if (settings == nullptr) {
                return no_settings(resource);
            }
        }
        const std::string_view* zone_source = nullptr;
        if constexpr (named_zone) {
            zone_source = inputs.data[2].data<std::string_view>();
        }
        const bool all_valid = all_inputs_valid(inputs);
        unit_cache_t unit;
        conversion_zone_cache_t zone;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid &&
                (units.is_null(row) || values.is_null(row) || (named_zone && inputs.data[2].is_null(row)))) {
                output.set_null(row, true);
                continue;
            }
            const auto parsed = unit.load(unit_source[row]);
            if (!is_truncation_unit(parsed)) {
                return unit_refusal(resource, unit_source[row], timestamptz_name, parsed != unit_t::invalid);
            }
            if constexpr (named_zone) {
                if (!zone.load(zone_source[row])) {
                    return zone_refusal(resource, zone_source[row]);
                }
                destination[row] = truncate_instant(parsed, source[row], zone.zone);
            } else {
                destination[row] = truncate_instant(parsed, source[row], settings->timezone_offset);
            }
        }
        return core::error_t::no_error();
    }

    // date_trunc(unit, date): the date is its midnight in the session's zone, as PostgreSQL 18 reaches
    // date_trunc(text, timestamptz) through the implicit date -> timestamptz cast.
    core::error_t vector_date_trunc_date(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* settings = ctx.exec_context().settings();
        if (settings == nullptr) {
            return no_settings(resource);
        }
        const auto& units = inputs.data[0];
        const auto& values = inputs.data[1];
        const auto* unit_source = units.data<std::string_view>();
        const auto* source = values.data<core::date::date_t>();
        auto* destination = output.data<core::date::timestamptz_t>();
        const bool all_valid = all_inputs_valid(inputs);
        unit_cache_t unit;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && (units.is_null(row) || values.is_null(row))) {
                output.set_null(row, true);
                continue;
            }
            const auto parsed = unit.load(unit_source[row]);
            if (!is_truncation_unit(parsed)) {
                return unit_refusal(resource, unit_source[row], timestamptz_name, parsed != unit_t::invalid);
            }
            const core::date::timestamp_t midnight{
                core::date::microseconds{int64_t{source[row].value.count()} * micros_per_day}};
            destination[row] =
                truncate_instant(parsed, settings->timezone_offset.to_utc(midnight), settings->timezone_offset);
        }
        return core::error_t::no_error();
    }

    struct interval_fields_t {
        int64_t year;
        int64_t month;
        int64_t day;
        int64_t hour;
        int64_t minute;
        int64_t second;
        int64_t fraction;
    };

    // interval2tm: each field truncated toward zero, so a negative interval has negative fields.
    interval_fields_t fields_of(const core::date::interval_t& value) {
        const int64_t months = value.month.count();
        int64_t time = value.time.count();
        interval_fields_t fields{};
        fields.year = months / 12;
        fields.month = months % 12;
        fields.day = value.day.count();
        fields.hour = time / micros_per_hour;
        time -= fields.hour * micros_per_hour;
        fields.minute = time / micros_per_minute;
        time -= fields.minute * micros_per_minute;
        fields.second = time / micros_per_second;
        fields.fraction = time - fields.second * micros_per_second;
        return fields;
    }

    core::error_t vector_date_trunc_interval(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto& units = inputs.data[0];
        const auto& values = inputs.data[1];
        const auto* unit_source = units.data<std::string_view>();
        const bool all_valid = all_inputs_valid(inputs);
        unit_cache_t unit;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && (units.is_null(row) || values.is_null(row))) {
                output.set_null(row, true);
                continue;
            }
            const auto parsed = unit.load(unit_source[row]);
            if (!is_truncation_unit(parsed) || parsed == unit_t::week) {
                return unit_refusal(ctx.exec_context().resource(),
                                    unit_source[row],
                                    interval_name,
                                    parsed != unit_t::invalid);
            }
            auto fields = fields_of(values.get_value<core::date::interval_t>(row));
            switch (parsed) {
                case unit_t::millennium:
                    fields.year = (fields.year / 1000) * 1000;
                    [[fallthrough]];
                case unit_t::century:
                    fields.year = (fields.year / 100) * 100;
                    [[fallthrough]];
                case unit_t::decade:
                    fields.year = (fields.year / 10) * 10;
                    [[fallthrough]];
                case unit_t::year:
                    fields.month = 0;
                    [[fallthrough]];
                case unit_t::quarter:
                    fields.month = 3 * (fields.month / 3);
                    [[fallthrough]];
                case unit_t::month:
                    fields.day = 0;
                    [[fallthrough]];
                case unit_t::day:
                    fields.hour = 0;
                    [[fallthrough]];
                case unit_t::hour:
                    fields.minute = 0;
                    [[fallthrough]];
                case unit_t::minute:
                    fields.second = 0;
                    [[fallthrough]];
                case unit_t::second:
                    fields.fraction = 0;
                    break;
                case unit_t::milliseconds:
                    fields.fraction = (fields.fraction / 1000) * 1000;
                    break;
                default:
                    break;
            }
            core::date::interval_t truncated{};
            truncated.month = core::date::months{static_cast<int32_t>(fields.year * 12 + fields.month)};
            truncated.day = core::date::days{static_cast<int32_t>(fields.day)};
            truncated.time =
                core::date::microseconds{fields.hour * micros_per_hour + fields.minute * micros_per_minute +
                                         fields.second * micros_per_second + fields.fraction};
            output.set_value(row, std::move(truncated));
        }
        return core::error_t::no_error();
    }

    // timestamp_part_common over a wall time; false for a unit the wall time has no field for.
    bool wall_time_field(unit_t unit, int64_t micros, double* field) {
        const auto [civil, fraction] = civil_of(micros);
        const absl::CivilDay day{civil};
        const int64_t year = civil.year();
        switch (unit) {
            case unit_t::microseconds:
                *field = static_cast<double>(civil.second() * micros_per_second + fraction);
                return true;
            case unit_t::milliseconds:
                *field = civil.second() * 1000.0 + static_cast<double>(fraction) / 1000.0;
                return true;
            case unit_t::second:
                *field = civil.second() + static_cast<double>(fraction) / 1'000'000.0;
                return true;
            case unit_t::minute:
                *field = civil.minute();
                return true;
            case unit_t::hour:
                *field = civil.hour();
                return true;
            case unit_t::day:
                *field = civil.day();
                return true;
            case unit_t::month:
                *field = civil.month();
                return true;
            case unit_t::quarter:
                *field = (civil.month() - 1) / 3 + 1;
                return true;
            case unit_t::week:
                *field = static_cast<double>(iso_week_of(day).week);
                return true;
            case unit_t::year:
                *field = static_cast<double>(year > 0 ? year : year - 1);
                return true;
            case unit_t::decade:
                *field = static_cast<double>(year >= 0 ? year / 10 : -((8 - (year - 1)) / 10));
                return true;
            case unit_t::century:
                *field = static_cast<double>(year > 0 ? (year + 99) / 100 : -((99 - (year - 1)) / 100));
                return true;
            case unit_t::millennium:
                *field = static_cast<double>(year > 0 ? (year + 999) / 1000 : -((999 - (year - 1)) / 1000));
                return true;
            case unit_t::julian: {
                const int64_t seconds_of_day = civil.hour() * 3600 + civil.minute() * 60 + civil.second();
                *field = static_cast<double>(julian_epoch_day + (day - absl::CivilDay{2000, 1, 1})) +
                         (static_cast<double>(seconds_of_day) + static_cast<double>(fraction) / 1'000'000.0) /
                             static_cast<double>(seconds_per_day);
                return true;
            }
            case unit_t::isoyear: {
                const int64_t iso_year = iso_week_of(day).year;
                *field = static_cast<double>(iso_year > 0 ? iso_year : iso_year - 1);
                return true;
            }
            case unit_t::dow:
                *field = (weekday_from_monday(day) + 1) % 7;
                return true;
            case unit_t::isodow:
                *field = weekday_from_monday(day) + 1;
                return true;
            case unit_t::doy:
                *field = absl::GetYearDay(day);
                return true;
            default:
                return false;
        }
    }

    double epoch_of(int64_t micros) {
        return static_cast<double>(micros) / 1'000'000.0 + static_cast<double>(pg_epoch_unix_seconds);
    }

    // date_part over a timestamp, and a date read as its midnight (PostgreSQL 18 date_part(text, date) casts it).
    template<typename Value>
    core::error_t vector_date_part_wall_time(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto& units = inputs.data[0];
        const auto& values = inputs.data[1];
        const auto* unit_source = units.data<std::string_view>();
        const auto* source = values.data<Value>();
        auto* destination = output.data<double>();
        const bool all_valid = all_inputs_valid(inputs);
        unit_cache_t unit;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && (units.is_null(row) || values.is_null(row))) {
                output.set_null(row, true);
                continue;
            }
            int64_t micros = 0;
            if constexpr (std::is_same_v<Value, core::date::date_t>) {
                micros = int64_t{source[row].value.count()} * seconds_per_day * micros_per_second;
            } else {
                micros = source[row].value.count();
            }
            const auto parsed = unit.load(unit_source[row]);
            if (parsed == unit_t::epoch) {
                destination[row] = epoch_of(micros);
                continue;
            }
            if (!wall_time_field(parsed, micros, &destination[row])) {
                return unit_refusal(ctx.exec_context().resource(),
                                    unit_source[row],
                                    timestamp_name,
                                    parsed != unit_t::invalid);
            }
        }
        return core::error_t::no_error();
    }

    // date_part over an instant: its fields in the session's zone, its offset, and its epoch.
    core::error_t vector_date_part_timestamptz(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* settings = ctx.exec_context().settings();
        if (settings == nullptr) {
            return no_settings(resource);
        }
        const auto& units = inputs.data[0];
        const auto& values = inputs.data[1];
        const auto* unit_source = units.data<std::string_view>();
        const auto* source = values.data<core::date::timestamptz_t>();
        auto* destination = output.data<double>();
        const bool all_valid = all_inputs_valid(inputs);
        unit_cache_t unit;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && (units.is_null(row) || values.is_null(row))) {
                output.set_null(row, true);
                continue;
            }
            const auto parsed = unit.load(unit_source[row]);
            const auto offset = settings->timezone_offset.offset_at(source[row]).count();
            switch (parsed) {
                case unit_t::epoch:
                    destination[row] = epoch_of(source[row].value.count());
                    continue;
                case unit_t::timezone:
                    destination[row] = offset;
                    continue;
                case unit_t::timezone_hour:
                    destination[row] = offset / 3600;
                    continue;
                case unit_t::timezone_minute:
                    destination[row] = (offset / 60) % 60;
                    continue;
                default:
                    break;
            }
            const int64_t local = source[row].value.count() + int64_t{offset} * micros_per_second;
            if (!wall_time_field(parsed, local, &destination[row])) {
                return unit_refusal(resource, unit_source[row], timestamptz_name, parsed != unit_t::invalid);
            }
        }
        return core::error_t::no_error();
    }

    core::error_t vector_date_part_time(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto& units = inputs.data[0];
        const auto& values = inputs.data[1];
        const auto* unit_source = units.data<std::string_view>();
        const auto* source = values.data<core::date::time_t>();
        auto* destination = output.data<double>();
        const bool all_valid = all_inputs_valid(inputs);
        unit_cache_t unit;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && (units.is_null(row) || values.is_null(row))) {
                output.set_null(row, true);
                continue;
            }
            const int64_t micros = source[row].value.count();
            const int64_t of_minute = micros % micros_per_minute;
            const auto parsed = unit.load(unit_source[row]);
            switch (parsed) {
                case unit_t::microseconds:
                    destination[row] = static_cast<double>(of_minute);
                    break;
                case unit_t::milliseconds:
                    destination[row] = static_cast<double>(of_minute) / 1000.0;
                    break;
                case unit_t::second:
                    destination[row] = static_cast<double>(of_minute) / 1'000'000.0;
                    break;
                case unit_t::minute:
                    destination[row] = static_cast<double>((micros / micros_per_minute) % 60);
                    break;
                case unit_t::hour:
                    destination[row] = static_cast<double>(micros / micros_per_hour);
                    break;
                case unit_t::epoch:
                    destination[row] = static_cast<double>(micros) / 1'000'000.0;
                    break;
                default:
                    return unit_refusal(ctx.exec_context().resource(),
                                        unit_source[row],
                                        time_name,
                                        parsed != unit_t::invalid);
            }
        }
        return core::error_t::no_error();
    }

    core::error_t vector_date_part_interval(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        constexpr double days_per_year = 365.25;
        constexpr double days_per_month = 30.0;
        const auto& units = inputs.data[0];
        const auto& values = inputs.data[1];
        const auto* unit_source = units.data<std::string_view>();
        auto* destination = output.data<double>();
        const bool all_valid = all_inputs_valid(inputs);
        unit_cache_t unit;
        for (uint64_t row = 0; row < inputs.size(); row++) {
            if (!all_valid && (units.is_null(row) || values.is_null(row))) {
                output.set_null(row, true);
                continue;
            }
            const auto value = values.get_value<core::date::interval_t>(row);
            const auto fields = fields_of(value);
            const auto parsed = unit.load(unit_source[row]);
            switch (parsed) {
                case unit_t::microseconds:
                    destination[row] = static_cast<double>(fields.second * micros_per_second + fields.fraction);
                    break;
                case unit_t::milliseconds:
                    destination[row] =
                        static_cast<double>(fields.second) * 1000.0 + static_cast<double>(fields.fraction) / 1000.0;
                    break;
                case unit_t::second:
                    destination[row] =
                        static_cast<double>(fields.second) + static_cast<double>(fields.fraction) / 1'000'000.0;
                    break;
                case unit_t::minute:
                    destination[row] = static_cast<double>(fields.minute);
                    break;
                case unit_t::hour:
                    destination[row] = static_cast<double>(fields.hour);
                    break;
                case unit_t::day:
                    destination[row] = static_cast<double>(fields.day);
                    break;
                case unit_t::month:
                    destination[row] = static_cast<double>(fields.month);
                    break;
                case unit_t::quarter:
                    destination[row] = static_cast<double>(fields.month / 3 + 1);
                    break;
                case unit_t::year:
                    destination[row] = static_cast<double>(fields.year);
                    break;
                case unit_t::decade:
                    destination[row] = static_cast<double>(fields.year / 10);
                    break;
                case unit_t::century:
                    destination[row] = static_cast<double>(fields.year / 100);
                    break;
                case unit_t::millennium:
                    destination[row] = static_cast<double>(fields.year / 1000);
                    break;
                case unit_t::epoch:
                    destination[row] =
                        days_per_year * static_cast<double>(seconds_per_day) * static_cast<double>(fields.year) +
                        days_per_month * static_cast<double>(seconds_per_day) * static_cast<double>(fields.month) +
                        static_cast<double>(seconds_per_day) * static_cast<double>(fields.day) +
                        static_cast<double>(value.time.count()) / 1'000'000.0;
                    break;
                default:
                    return unit_refusal(ctx.exec_context().resource(),
                                        unit_source[row],
                                        interval_name,
                                        parsed != unit_t::invalid);
            }
        }
        return core::error_t::no_error();
    }

    template<typename Function>
    void add(std::pmr::memory_resource* resource,
             Function& fn,
             std::pmr::vector<parameter_type> inputs,
             logical_type result,
             vector_exec_fn exec) {
        kernel_signature_t sig(function_type_t::vector, std::move(inputs), {output_type::fixed(result)});
        [[maybe_unused]] const auto added = fn->add_kernel(resource, vector_kernel{std::move(sig), exec});
        assert(!added.contains_error() && "datetime kernel must fit the declared slots and arity");
    }

    parameter_type exact(logical_type type) { return parameter_type::exact(type); }

    core::pmr::polymorphic_unique_ptr<vector_function> make_timezone_func(std::pmr::memory_resource* resource) {
        function_doc doc{resource,
                         "Converts between a timestamp and an instant in a time zone",
                         "timezone(zone, timestamp) -> timestamptz; timezone(zone, timestamptz) -> timestamp; zone a "
                         "name, an abbreviation, an offset, or an interval; what AT TIME ZONE lowers to",
                         {"zone", "value"},
                         false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      "timezone",
                                                                      arity::binary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{5},
                                                                      volatility_t::immutable);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::TIMESTAMP)}, resource},
            logical_type::TIMESTAMP_TZ,
            vector_timezone_named<true>);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::TIMESTAMP_TZ)}, resource},
            logical_type::TIMESTAMP,
            vector_timezone_named<false>);
        add(resource,
            fn,
            {{exact(logical_type::INTERVAL), exact(logical_type::TIMESTAMP)}, resource},
            logical_type::TIMESTAMP_TZ,
            vector_timezone_interval<true>);
        add(resource,
            fn,
            {{exact(logical_type::INTERVAL), exact(logical_type::TIMESTAMP_TZ)}, resource},
            logical_type::TIMESTAMP,
            vector_timezone_interval<false>);
        add(resource,
            fn,
            {{exact(logical_type::INTERVAL), exact(logical_type::TIME_TZ)}, resource},
            logical_type::TIME_TZ,
            vector_timezone_timetz_interval);
        return fn;
    }

    // timezone(text, timetz) reads the zone's offset now: volatile, unlike the other forms, so a builtin of its own.
    core::pmr::polymorphic_unique_ptr<vector_function> make_timezone_timetz_func(std::pmr::memory_resource* resource) {
        function_doc doc{resource,
                         "Converts a time with time zone to a time zone",
                         "timezone(zone text, timetz) -> timetz at the offset the zone has now; what AT TIME ZONE "
                         "lowers to",
                         {"zone", "value"},
                         false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      "timezone",
                                                                      arity::binary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility_t::volatile_);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::TIME_TZ)}, resource},
            logical_type::TIME_TZ,
            vector_timezone_timetz_named);
        return fn;
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_date_trunc_func(std::pmr::memory_resource* resource) {
        function_doc doc{resource,
                         "Truncates a timestamp or an interval to a unit",
                         "date_trunc(unit, timestamp | timestamptz [, zone] | date | interval); a timestamptz, and a "
                         "date as its midnight, is truncated in the session's time zone, or the zone named",
                         {"unit", "value", "zone"},
                         false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      "date_trunc",
                                                                      arity::var_args(2),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{5},
                                                                      volatility_t::stable);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::TIMESTAMP)}, resource},
            logical_type::TIMESTAMP,
            vector_date_trunc_timestamp);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::TIMESTAMP_TZ)}, resource},
            logical_type::TIMESTAMP_TZ,
            vector_date_trunc_timestamptz<false>);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::TIMESTAMP_TZ), exact(logical_type::TEXT)}, resource},
            logical_type::TIMESTAMP_TZ,
            vector_date_trunc_timestamptz<true>);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::INTERVAL)}, resource},
            logical_type::INTERVAL,
            vector_date_trunc_interval);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::DATE)}, resource},
            logical_type::TIMESTAMP_TZ,
            vector_date_trunc_date);
        return fn;
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_date_part_func(std::pmr::memory_resource* resource) {
        function_doc doc{resource,
                         "A field of a timestamp, a date, a time or an interval",
                         "date_part(unit, timestamp | timestamptz | date | time | interval) -> double precision; a "
                         "timestamptz's fields are read in the session's time zone; what EXTRACT lowers to",
                         {"unit", "value"},
                         false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      "date_part",
                                                                      arity::binary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{5},
                                                                      volatility_t::stable);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::TIMESTAMP)}, resource},
            logical_type::DOUBLE,
            vector_date_part_wall_time<core::date::timestamp_t>);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::TIMESTAMP_TZ)}, resource},
            logical_type::DOUBLE,
            vector_date_part_timestamptz);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::DATE)}, resource},
            logical_type::DOUBLE,
            vector_date_part_wall_time<core::date::date_t>);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::TIME)}, resource},
            logical_type::DOUBLE,
            vector_date_part_time);
        add(resource,
            fn,
            {{exact(logical_type::TEXT), exact(logical_type::INTERVAL)}, resource},
            logical_type::DOUBLE,
            vector_date_part_interval);
        return fn;
    }

    // ── The clock ────────────────────────────────────────────────────────────────────────────────────────────

    core::error_t out_of_range(std::pmr::memory_resource* resource, std::string_view type) {
        std::pmr::string what{type, resource};
        what.append(" out of range");
        return core::error_t{core::error_code_t::numeric_value_out_of_range, std::move(what)};
    }

    enum class beginning_t : uint8_t
    {
        transaction,
        statement
    };

    template<beginning_t beginning>
    core::error_t vector_statement_clock(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto* settings = ctx.exec_context().settings();
        if (settings == nullptr) {
            return no_settings(ctx.exec_context().resource());
        }
        std::fill_n(output.data<core::date::timestamptz_t>(),
                    inputs.size(),
                    beginning == beginning_t::transaction ? settings->transaction_time : settings->statement_time);
        return core::error_t::no_error();
    }

    core::error_t vector_clock_timestamp(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        auto* destination = output.data<core::date::timestamptz_t>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            destination[row] = core::date::utc_now();
        }
        return core::error_t::no_error();
    }

    // As clock_timestamp(), spelled "Wed Feb 26 14:28:07.269000 2026 +01" in the session's zone.
    core::error_t vector_timeofday(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        constexpr std::string_view weekdays[] = {"Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"};
        constexpr std::string_view months[] =
            {"Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"};
        const auto* settings = ctx.exec_context().settings();
        if (settings == nullptr) {
            return no_settings(ctx.exec_context().resource());
        }
        for (uint64_t row = 0; row < inputs.size(); row++) {
            const auto instant = core::date::utc_now();
            const auto [civil, fraction] = civil_of(settings->timezone_offset.to_local(instant).value.count());
            const auto offset = settings->timezone_offset.offset_at(instant).count();
            const auto magnitude = offset < 0 ? -offset : offset;
            std::array<char, 64> text;
            int written = std::snprintf(text.data(),
                                        text.size(),
                                        "%s %s %02d %02d:%02d:%02d.%06d %04d %c%02d",
                                        weekdays[weekday_from_monday(absl::CivilDay{civil})].data(),
                                        months[civil.month() - 1].data(),
                                        civil.day(),
                                        civil.hour(),
                                        civil.minute(),
                                        civil.second(),
                                        static_cast<int>(fraction),
                                        static_cast<int>(civil.year()),
                                        offset < 0 ? '-' : '+',
                                        static_cast<int>(magnitude / 3600));
            if (magnitude % 3600 != 0) {
                written += std::snprintf(text.data() + written,
                                         text.size() - static_cast<size_t>(written),
                                         ":%02d",
                                         static_cast<int>(magnitude % 3600 / 60));
            }
            output.set_value(row, std::string_view{text.data(), static_cast<size_t>(written)});
        }
        return core::error_t::no_error();
    }

    // `micros` to `digits` digits of a second, halves away from zero.
    int64_t round_to_precision(int64_t micros, int64_t digits) {
        if (digits >= 6) {
            return micros;
        }
        int64_t unit = micros_per_second;
        for (int64_t digit = 0; digit < digits; digit++) {
            unit /= 10;
        }
        const int64_t half = micros < 0 ? -unit / 2 : unit / 2;
        return (micros + half) / unit * unit;
    }

    enum class wall_t : uint8_t
    {
        date,
        time,
        timetz,
        timestamp,
        timestamptz
    };

    // CURRENT_DATE, LOCALTIME [(n)], CURRENT_TIME [(n)], LOCALTIMESTAMP [(n)] and CURRENT_TIMESTAMP (n): when the
    // transaction began, as the session's zone reads it.
    template<wall_t wall>
    core::error_t vector_wall_clock(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* settings = ctx.exec_context().settings();
        if (settings == nullptr) {
            return no_settings(resource);
        }
        const auto& zone = settings->timezone_offset;
        const auto instant = settings->transaction_time;
        const auto local = zone.to_local(instant).value;
        // plain variables, not a structured binding: clang 15 cannot capture a binding in a lambda
        const auto parts = core::date::split_timestamp(local);
        const auto day = parts.first;
        const auto time = parts.second;
        const int64_t* digits = inputs.column_count() > 0 ? inputs.data[0].data<int64_t>() : nullptr;
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const int64_t precision = digits == nullptr ? 6 : digits[row];
            if (precision < 0) {
                return core::error_t{core::error_code_t::invalid_parameter,
                                     std::pmr::string{"a time precision must not be negative", resource}};
            }
            const auto rounded = [precision](core::date::microseconds value) {
                return core::date::microseconds{round_to_precision(value.count(), precision)};
            };
            if constexpr (wall == wall_t::date) {
                output.data<core::date::date_t>()[row] = core::date::date_t{day};
            } else if constexpr (wall == wall_t::time) {
                output.data<core::date::time_t>()[row] = core::date::time_t{rounded(time)};
            } else if constexpr (wall == wall_t::timetz) {
                output.set_value(row, core::date::timetz_t{rounded(time), zone.offset_at(instant)});
            } else if constexpr (wall == wall_t::timestamp) {
                output.data<core::date::timestamp_t>()[row] = core::date::timestamp_t{rounded(local)};
            } else {
                output.data<core::date::timestamptz_t>()[row] = core::date::timestamptz_t{rounded(instant.value)};
            }
            return core::error_t::no_error();
        });
    }

    // timezone(value), what AT LOCAL lowers to: timezone(zone, value) with the session's zone.
    template<wall_t from>
    core::error_t vector_timezone_local(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto* settings = ctx.exec_context().settings();
        if (settings == nullptr) {
            return no_settings(ctx.exec_context().resource());
        }
        const auto& zone = settings->timezone_offset;
        const auto& values = inputs.data.front();
        return for_each_strict(inputs, output, [&](uint64_t row) {
            if constexpr (from == wall_t::timestamp) {
                output.data<core::date::timestamptz_t>()[row] =
                    zone.to_utc(values.data<core::date::timestamp_t>()[row]);
            } else if constexpr (from == wall_t::timestamptz) {
                output.data<core::date::timestamp_t>()[row] =
                    zone.to_local(values.data<core::date::timestamptz_t>()[row]);
            } else {
                output.set_value(row,
                                 shift_timetz(values.get_value<core::date::timetz_t>(row),
                                              int64_t{zone.offset_at(settings->transaction_time).count()}));
            }
        });
    }

    // ── Construction ─────────────────────────────────────────────────────────────────────────────────────────

    // The years std::chrono, and so the text form of a date, can name.
    constexpr int64_t first_year = -4712;
    constexpr int64_t last_year = 32'767;

    // A negative year is BC; there is no year 0.
    bool day_of_fields(int64_t year, int64_t month, int64_t day, int64_t* days) {
        if (year == 0 || year < first_year - 1 || year > last_year || month < 1 || month > 12 || day < 1 || day > 31) {
            return false;
        }
        const absl::CivilDay civil{year < 0 ? year + 1 : year, month, day};
        if (civil.month() != month) {
            return false;
        }
        *days = civil - absl::CivilDay{civil_epoch};
        return true;
    }

    // 24:00:00 is the end of a day, and second 60 the start of the next minute.
    bool micros_of_fields(int64_t hour, int64_t minute, double second, int64_t* micros) {
        if (hour < 0 || hour > 24 || minute < 0 || minute > 59 || !(second >= 0.0 && second <= 60.0)) {
            return false;
        }
        *micros = hour * micros_per_hour + minute * micros_per_minute +
                  std::llround(second * static_cast<double>(micros_per_second));
        return *micros <= micros_per_day;
    }

    core::error_t vector_make_date(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto* years = inputs.data[0].data<int64_t>();
        const auto* months = inputs.data[1].data<int64_t>();
        const auto* days = inputs.data[2].data<int64_t>();
        auto* destination = output.data<core::date::date_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            int64_t day = 0;
            if (!day_of_fields(years[row], months[row], days[row], &day)) {
                return out_of_range(ctx.exec_context().resource(), "date field value");
            }
            destination[row] = core::date::date_t{core::date::days{static_cast<int32_t>(day)}};
            return core::error_t::no_error();
        });
    }

    core::error_t vector_make_time(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const auto* hours = inputs.data[0].data<int64_t>();
        const auto* minutes = inputs.data[1].data<int64_t>();
        const auto* seconds = inputs.data[2].data<double>();
        auto* destination = output.data<core::date::time_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            int64_t micros = 0;
            if (!micros_of_fields(hours[row], minutes[row], seconds[row], &micros)) {
                return out_of_range(ctx.exec_context().resource(), "time field value");
            }
            destination[row] = core::date::time_t{core::date::microseconds{micros}};
            return core::error_t::no_error();
        });
    }

    // make_timestamp(year, month, day, hour, minute, second); make_timestamptz(... [, zone])
    template<bool with_zone>
    core::error_t vector_make_timestamp(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* settings = ctx.exec_context().settings();
        const auto* zones = inputs.column_count() > 6 ? inputs.data[6].data<std::string_view>() : nullptr;
        if (with_zone && zones == nullptr && settings == nullptr) {
            return no_settings(resource);
        }
        const auto field = [&inputs](size_t column, uint64_t row) { return inputs.data[column].data<int64_t>()[row]; };
        conversion_zone_cache_t zone;
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            int64_t day = 0;
            int64_t micros = 0;
            if (!day_of_fields(field(0, row), field(1, row), field(2, row), &day) ||
                !micros_of_fields(field(3, row), field(4, row), inputs.data[5].data<double>()[row], &micros)) {
                return out_of_range(resource, "date/time field value");
            }
            const core::date::timestamp_t local{core::date::microseconds{day * micros_per_day + micros}};
            if constexpr (with_zone) {
                if (zones != nullptr && !zone.load(zones[row])) {
                    return zone_refusal(resource, zones[row]);
                }
                output.data<core::date::timestamptz_t>()[row] =
                    (zones != nullptr ? zone.zone : settings->timezone_offset).to_utc(local);
            } else {
                output.data<core::date::timestamp_t>()[row] = local;
            }
            return core::error_t::no_error();
        });
    }

    bool narrow(int64_t value, int32_t* narrowed) {
        if (value < std::numeric_limits<int32_t>::min() || value > std::numeric_limits<int32_t>::max()) {
            return false;
        }
        *narrowed = static_cast<int32_t>(value);
        return true;
    }

    bool add_scaled(int64_t value, int64_t scale, int64_t* total) {
        int64_t scaled = 0;
        return !__builtin_mul_overflow(value, scale, &scaled) && !__builtin_add_overflow(*total, scaled, total);
    }

    core::date::interval_t interval_of(int32_t months, int32_t days, int64_t micros) {
        return {core::date::microseconds{micros}, core::date::days{days}, core::date::months{months}};
    }

    // make_interval([years [, months [, weeks [, days [, hours [, mins [, secs]]]]]]])
    core::error_t vector_make_interval(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto field = [&inputs](size_t column, uint64_t row) -> int64_t {
            return column < inputs.column_count() ? inputs.data[column].data<int64_t>()[row] : 0;
        };
        // The double of the nearest microseconds within int64.
        constexpr double limit = 9.2e18;
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            int64_t months = 0;
            int64_t days = 0;
            int64_t micros = 0;
            int32_t month_count = 0;
            int32_t day_count = 0;
            const double seconds = inputs.column_count() > 6 ? inputs.data[6].data<double>()[row] : 0.0;
            const double seconds_in_micros = seconds * static_cast<double>(micros_per_second);
            if (!add_scaled(field(0, row), 12, &months) || !add_scaled(field(1, row), 1, &months) ||
                !add_scaled(field(2, row), 7, &days) || !add_scaled(field(3, row), 1, &days) ||
                !add_scaled(field(4, row), micros_per_hour, &micros) ||
                !add_scaled(field(5, row), micros_per_minute, &micros) || !narrow(months, &month_count) ||
                !narrow(days, &day_count) || !(std::abs(seconds_in_micros) < limit) ||
                !add_scaled(std::llround(seconds_in_micros), 1, &micros)) {
                return out_of_range(resource, interval_name);
            }
            output.set_value(row, interval_of(month_count, day_count, micros));
            return core::error_t::no_error();
        });
    }

    // Seconds since 1970-01-01 00:00:00 UTC.
    core::error_t vector_to_timestamp(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        // 4713 BC and the last year.
        constexpr double first_second = -210'866'803'200.0;
        constexpr double last_second = 971'890'963'199.0;
        const auto* source = inputs.data.front().data<double>();
        auto* destination = output.data<core::date::timestamptz_t>();
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            if (!(source[row] >= first_second && source[row] <= last_second)) {
                return out_of_range(ctx.exec_context().resource(), "timestamp");
            }
            const double seconds = source[row] - static_cast<double>(pg_epoch_unix_seconds);
            destination[row] = core::date::timestamptz_t{
                core::date::microseconds{std::llround(seconds * static_cast<double>(micros_per_second))}};
            return core::error_t::no_error();
        });
    }

    // ── Computation ──────────────────────────────────────────────────────────────────────────────────────────

    // The type of the arguments that are no NULL; NA when every one is.
    logical_type common_type(const data_chunk_t& inputs, std::initializer_list<size_t> columns) {
        for (const auto column : columns) {
            if (inputs.data[column].type().type() != logical_type::NA) {
                return inputs.data[column].type().type();
            }
        }
        return logical_type::NA;
    }

    // A date, a time, a timestamp or an instant as its microseconds; a date as its midnight.
    int64_t micros_at(const vector_t& values, logical_type type, uint64_t row) {
        switch (type) {
            case logical_type::DATE:
                return int64_t{values.data<core::date::date_t>()[row].value.count()} * micros_per_day;
            case logical_type::TIME:
                return values.data<core::date::time_t>()[row].value.count();
            case logical_type::TIMESTAMP:
                return values.data<core::date::timestamp_t>()[row].value.count();
            default:
                return values.data<core::date::timestamptz_t>()[row].value.count();
        }
    }

    int64_t local_micros(int64_t micros, logical_type type, const core::date::time_zone_t& zone) {
        return type == logical_type::TIMESTAMP_TZ
                   ? zone.to_local(core::date::timestamptz_t{core::date::microseconds{micros}}).value.count()
                   : micros;
    }

    int days_of_month(int64_t year, int month) {
        const absl::CivilMonth civil{year, month};
        return static_cast<int>(absl::CivilDay{civil + 1} - absl::CivilDay{civil});
    }

    // timestamp_age: the difference in years, months and days, then time.
    core::date::interval_t age_between(int64_t later, int64_t earlier) {
        const bool negative = later < earlier;
        const auto [first, first_fraction] = civil_of(later);
        const auto [second, second_fraction] = civil_of(earlier);
        const int64_t sign = negative ? -1 : 1;
        int64_t micros =
            sign *
            (first_fraction - second_fraction + (first.second() - second.second()) * micros_per_second +
             (first.minute() - second.minute()) * micros_per_minute + (first.hour() - second.hour()) * micros_per_hour);
        int64_t days = sign * (first.day() - second.day());
        int64_t months = sign * ((first.year() - second.year()) * 12 + first.month() - second.month());
        while (micros < 0) {
            micros += micros_per_day;
            --days;
        }
        while (days < 0) {
            days +=
                negative ? days_of_month(first.year(), first.month()) : days_of_month(second.year(), second.month());
            --months;
        }
        return interval_of(static_cast<int32_t>(sign * months), static_cast<int32_t>(sign * days), sign * micros);
    }

    // age(later, earlier); age(value) counts from midnight of the transaction's day.
    core::error_t vector_age(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        const bool from_today = inputs.column_count() == 1;
        const auto type = from_today ? common_type(inputs, {0}) : common_type(inputs, {0, 1});
        const auto* settings = ctx.exec_context().settings();
        if (settings == nullptr) {
            return no_settings(ctx.exec_context().resource());
        }
        const auto& zone = settings->timezone_offset;
        const auto [today, time] = core::date::split_timestamp(zone.to_local(settings->transaction_time).value);
        const int64_t midnight = int64_t{today.count()} * micros_per_day;
        return for_each_strict(inputs, output, [&](uint64_t row) {
            const auto first = local_micros(micros_at(inputs.data[0], type, row), type, zone);
            output.set_value(row,
                             from_today
                                 ? age_between(midnight, first)
                                 : age_between(first, local_micros(micros_at(inputs.data[1], type, row), type, zone)));
        });
    }

    // The interval's months and days are added to the wall time of `zone`, its time to the instant.
    bool add_interval(int64_t instant,
                      const core::date::interval_t& interval,
                      int sign,
                      const core::date::time_zone_t* zone,
                      int64_t* sum) {
        const auto span = interval.time.count();
        int64_t shifted = instant;
        if (interval.month.count() != 0 || interval.day.count() != 0) {
            auto local = core::date::microseconds{instant};
            if (zone != nullptr) {
                local = zone->to_local(core::date::timestamptz_t{local}).value;
            }
            const auto [civil, fraction] = civil_of(local.count());
            const int64_t month = civil.year() * 12 + civil.month() - 1 + int64_t{sign} * interval.month.count();
            const int64_t year = month >= 0 ? month / 12 : -((11 - month) / 12);
            const int month_of_year = static_cast<int>(month - year * 12) + 1;
            if (year < first_year || year > last_year) {
                return false;
            }
            const int day = std::min(civil.day(), days_of_month(year, month_of_year));
            const absl::CivilDay moved =
                absl::CivilDay{year, month_of_year, day} + int64_t{sign} * interval.day.count();
            if (moved.year() < first_year || moved.year() > last_year) {
                return false;
            }
            const auto time_of_day = absl::CivilSecond{civil} - absl::CivilSecond{absl::CivilDay{civil}};
            const core::date::timestamp_t target{core::date::microseconds{
                micros_of(absl::CivilSecond{moved}, fraction) + time_of_day * micros_per_second}};
            shifted = zone != nullptr ? zone->to_utc(target).value.count() : target.value.count();
        }
        return !(sign > 0 ? __builtin_add_overflow(shifted, span, sum) : __builtin_sub_overflow(shifted, span, sum));
    }

    // date_add / date_subtract (timestamptz, interval [, zone])
    template<int sign>
    core::error_t vector_date_add(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* settings = ctx.exec_context().settings();
        const auto* zones = inputs.column_count() > 2 ? inputs.data[2].data<std::string_view>() : nullptr;
        if (zones == nullptr && settings == nullptr) {
            return no_settings(resource);
        }
        const auto* source = inputs.data[0].data<core::date::timestamptz_t>();
        auto* destination = output.data<core::date::timestamptz_t>();
        conversion_zone_cache_t zone;
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            if (zones != nullptr && !zone.load(zones[row])) {
                return zone_refusal(resource, zones[row]);
            }
            int64_t sum = 0;
            if (!add_interval(source[row].value.count(),
                              inputs.data[1].get_value<core::date::interval_t>(row),
                              sign,
                              zones != nullptr ? &zone.zone : &settings->timezone_offset,
                              &sum)) {
                return out_of_range(resource, "timestamp");
            }
            destination[row] = core::date::timestamptz_t{core::date::microseconds{sum}};
            return core::error_t::no_error();
        });
    }

    // date_bin(stride, source, origin): the start of the bin of width `stride`, counted from `origin`, source is in.
    core::error_t vector_date_bin(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto type = common_type(inputs, {1, 2});
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto stride = inputs.data[0].get_value<core::date::interval_t>(row);
            if (stride.month.count() != 0) {
                return core::error_t{
                    core::error_code_t::unimplemented_yet,
                    std::pmr::string{"timestamps cannot be binned into intervals containing months or years",
                                     resource}};
            }
            int64_t width = stride.time.count();
            if (!add_scaled(stride.day.count(), micros_per_day, &width)) {
                return out_of_range(resource, interval_name);
            }
            if (width <= 0) {
                return core::error_t{core::error_code_t::numeric_value_out_of_range,
                                     std::pmr::string{"stride must be greater than zero", resource}};
            }
            const auto origin = micros_at(inputs.data[2], type, row);
            int64_t distance = 0;
            int64_t start = 0;
            if (__builtin_sub_overflow(micros_at(inputs.data[1], type, row), origin, &distance)) {
                return out_of_range(resource, interval_name);
            }
            const int64_t remainder = distance % width;
            distance -= remainder;
            if (__builtin_add_overflow(origin, distance, &start) ||
                (remainder < 0 && __builtin_sub_overflow(start, width, &start))) {
                return out_of_range(resource, "timestamp");
            }
            if (type == logical_type::TIMESTAMP) {
                output.data<core::date::timestamp_t>()[row] = core::date::timestamp_t{core::date::microseconds{start}};
            } else {
                output.data<core::date::timestamptz_t>()[row] =
                    core::date::timestamptz_t{core::date::microseconds{start}};
            }
            return core::error_t::no_error();
        });
    }

    // No date, timestamp or interval is infinite.
    core::error_t vector_isfinite(kernel_context&, const data_chunk_t& inputs, vector_t& output) {
        auto* destination = output.data<bool>();
        return for_each_strict(inputs, output, [&](uint64_t row) { destination[row] = true; });
    }

    enum class justify_t : uint8_t
    {
        hours,
        days,
        interval
    };

    // Moves the whole `unit`s of `small` into `large`.
    void carry(int64_t unit, int64_t* small, int64_t* large) {
        *large += *small / unit;
        *small %= unit;
    }

    // Gives `small` the sign of `large`.
    void align(int64_t unit, int64_t* small, int64_t* large) {
        if (*large > 0 && *small < 0) {
            *small += unit;
            --*large;
        } else if (*large < 0 && *small > 0) {
            *small -= unit;
            ++*large;
        }
    }

    template<justify_t kind>
    core::error_t vector_justify(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        constexpr int64_t days_of_a_month = 30;
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            const auto value = inputs.data.front().get_value<core::date::interval_t>(row);
            int64_t micros = value.time.count();
            int64_t days = value.day.count();
            int64_t months = value.month.count();
            if constexpr (kind == justify_t::hours) {
                carry(micros_per_day, &micros, &days);
                align(micros_per_day, &micros, &days);
            } else if constexpr (kind == justify_t::days) {
                carry(days_of_a_month, &days, &months);
                align(days_of_a_month, &days, &months);
            } else {
                carry(micros_per_day, &micros, &days);
                carry(days_of_a_month, &days, &months);
                if (months > 0 && (days < 0 || (days == 0 && micros < 0))) {
                    days += days_of_a_month;
                    --months;
                } else if (months < 0 && (days > 0 || (days == 0 && micros > 0))) {
                    days -= days_of_a_month;
                    ++months;
                }
                align(micros_per_day, &micros, &days);
            }
            int32_t month_count = 0;
            int32_t day_count = 0;
            if (!narrow(months, &month_count) || !narrow(days, &day_count)) {
                return out_of_range(ctx.exec_context().resource(), interval_name);
            }
            output.set_value(row, interval_of(month_count, day_count, micros));
            return core::error_t::no_error();
        });
    }

    // A period of OVERLAPS: its ends in order, and a NULL one last.
    struct period_t {
        int64_t start{0};
        int64_t end{0};
        bool start_known{false};
        bool end_known{false};

        // False when both ends are NULL.
        bool order() {
            if (!start_known) {
                if (!end_known) {
                    return false;
                }
                start = end;
                start_known = true;
                end_known = false;
            } else if (end_known && start > end) {
                std::swap(start, end);
            }
            return true;
        }
    };

    // overlaps(start, end, start, end), an end its instant or the length from its start; NULL when the ends that are
    // known decide nothing (PostgreSQL 18 overlaps_timestamp).
    core::error_t vector_overlaps(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* settings = ctx.exec_context().settings();
        if (settings == nullptr) {
            return no_settings(resource);
        }
        const bool lengths[] = {inputs.data[1].type().type() == logical_type::INTERVAL,
                                inputs.data[3].type().type() == logical_type::INTERVAL};
        logical_type type = common_type(inputs, {0, 2});
        for (size_t period = 0; period < 2 && type == logical_type::NA; period++) {
            if (!lengths[period]) {
                type = inputs.data[period * 2 + 1].type().type();
            }
        }
        const auto* zone = type == logical_type::TIMESTAMP_TZ ? &settings->timezone_offset : nullptr;
        auto* destination = output.data<bool>();
        for (uint64_t row = 0; row < inputs.size(); row++) {
            period_t periods[2];
            for (size_t index = 0; index < 2; index++) {
                const auto& starts = inputs.data[index * 2];
                const auto& ends = inputs.data[index * 2 + 1];
                auto& period = periods[index];
                period.start_known = !starts.is_null(row);
                if (period.start_known) {
                    period.start = micros_at(starts, type, row);
                }
                period.end_known = !ends.is_null(row) && (!lengths[index] || period.start_known);
                if (!period.end_known) {
                    continue;
                }
                if (!lengths[index]) {
                    period.end = micros_at(ends, type, row);
                } else if (!add_interval(period.start,
                                         ends.get_value<core::date::interval_t>(row),
                                         1,
                                         zone,
                                         &period.end)) {
                    return out_of_range(resource, "timestamp");
                }
            }
            if (!periods[0].order() || !periods[1].order()) {
                output.set_null(row, true);
                continue;
            }
            const bool second_first = periods[1].start < periods[0].start;
            const auto& early = second_first ? periods[1] : periods[0];
            const auto& late = second_first ? periods[0] : periods[1];
            if (early.start == late.start) {
                if (early.end_known && late.end_known) {
                    destination[row] = true;
                } else {
                    output.set_null(row, true);
                }
            } else if (!early.end_known) {
                output.set_null(row, true);
            } else if (late.start < early.end) {
                destination[row] = true;
            } else if (!late.end_known) {
                output.set_null(row, true);
            } else {
                destination[row] = false;
            }
        }
        return core::error_t::no_error();
    }

    core::result_wrapper_t<complex_logical_type> binned_type(std::pmr::memory_resource*,
                                                             const std::pmr::vector<complex_logical_type>& inputs) {
        return inputs[1].type() != logical_type::NA ? inputs[1] : inputs[2];
    }

    core::pmr::polymorphic_unique_ptr<vector_function> make_datetime_func(std::pmr::memory_resource* resource,
                                                                          std::string_view name,
                                                                          arity arguments,
                                                                          size_t kernels,
                                                                          std::string_view short_doc,
                                                                          std::string_view syntax,
                                                                          volatility_t volatility) {
        function_doc doc{resource, short_doc, syntax, {"arg"}, false};
        return core::pmr::make_polymorphic_unique<vector_function>(resource, name, arguments, doc, kernels, volatility);
    }

    void add_datetime_kernel(std::pmr::memory_resource* resource,
                             vector_function& fn,
                             std::initializer_list<parameter_type> inputs,
                             output_type result,
                             vector_exec_fn exec) {
        kernel_signature_t sig(function_type_t::vector,
                               std::pmr::vector<parameter_type>(inputs, resource),
                               std::pmr::vector<output_type>({std::move(result)}, resource));
        [[maybe_unused]] const auto added = fn.add_kernel(resource, vector_kernel{std::move(sig), exec});
        assert(!added.contains_error() && "datetime kernel must fit the declared slots and arity");
    }

} // namespace

namespace components::compute {

    bool shift_instant(core::date::timestamptz_t instant,
                       const core::date::interval_t& interval,
                       const core::date::time_zone_t& zone,
                       core::date::timestamptz_t* shifted) {
        int64_t sum = 0;
        if (!add_interval(instant.value.count(), interval, 1, &zone, &sum)) {
            return false;
        }
        *shifted = core::date::timestamptz_t{core::date::microseconds{sum}};
        return true;
    }

    // WARNING: the uids must mirror DEFAULT_FUNCTIONS entries 24..28 in function.hpp — a uid is the registration
    // order.
    void register_datetime_functions(function_registry_t& r) {
        r.add_builtin(make_convert_tz_func(r.resource()));
        r.add_builtin(make_timezone_func(r.resource()));
        r.add_builtin(make_date_trunc_func(r.resource()));
        r.add_builtin(make_date_part_func(r.resource()));
        r.add_builtin(make_timezone_timetz_func(r.resource()));
    }

    // WARNING: the uids must mirror the DEFAULT_FUNCTIONS entries now (153) .. overlaps (178) in function.hpp.
    void register_clock_functions(function_registry_t& r) {
        auto* resource = r.resource();
        constexpr auto immutable = volatility_t::immutable;
        constexpr auto stable = volatility_t::stable;
        constexpr auto changing = volatility_t::volatile_;
        const auto bigint = exact(logical_type::BIGINT);
        const auto number = exact(logical_type::DOUBLE);
        const auto text = exact(logical_type::TEXT);
        const auto interval = exact(logical_type::INTERVAL);
        const auto instant = exact(logical_type::TIMESTAMP_TZ);
        const auto to = [](logical_type type) { return output_type::fixed(type); };
        const auto one_of = [resource](std::initializer_list<logical_type> listed) {
            std::pmr::vector<complex_logical_type> types(resource);
            types.reserve(listed.size());
            for (const auto type : listed) {
                types.emplace_back(type);
            }
            return parameter_type::variable(0, std::move(types));
        };

        const auto clock = [&](std::string_view name,
                               std::string_view short_doc,
                               logical_type result,
                               vector_exec_fn exec,
                               volatility_t volatility) {
            auto fn = make_datetime_func(resource, name, arity::fixed_num(0), 1, short_doc, name, volatility);
            add_datetime_kernel(resource, *fn, {}, to(result), exec);
            r.add_builtin(std::move(fn));
        };
        const auto wall =
            [&](std::string_view name, std::string_view short_doc, logical_type result, vector_exec_fn exec) {
                auto fn = make_datetime_func(resource, name, arity::var_args(0), 2, short_doc, name, stable);
                add_datetime_kernel(resource, *fn, {}, to(result), exec);
                add_datetime_kernel(resource, *fn, {bigint}, to(result), exec);
                r.add_builtin(std::move(fn));
            };

        clock("now",
              "When the transaction began",
              logical_type::TIMESTAMP_TZ,
              vector_statement_clock<beginning_t::transaction>,
              stable);
        clock("transaction_timestamp",
              "When the transaction began",
              logical_type::TIMESTAMP_TZ,
              vector_statement_clock<beginning_t::transaction>,
              stable);
        clock("statement_timestamp",
              "When the statement began",
              logical_type::TIMESTAMP_TZ,
              vector_statement_clock<beginning_t::statement>,
              stable);
        clock("clock_timestamp", "The time", logical_type::TIMESTAMP_TZ, vector_clock_timestamp, changing);
        clock("timeofday", "The time, as text", logical_type::TEXT, vector_timeofday, changing);
        clock("current_date", "What CURRENT_DATE is", logical_type::DATE, vector_wall_clock<wall_t::date>, stable);
        wall("current_time", "What CURRENT_TIME is", logical_type::TIME_TZ, vector_wall_clock<wall_t::timetz>);
        wall("current_timestamp",
             "What CURRENT_TIMESTAMP is",
             logical_type::TIMESTAMP_TZ,
             vector_wall_clock<wall_t::timestamptz>);
        wall("localtime", "What LOCALTIME is", logical_type::TIME, vector_wall_clock<wall_t::time>);
        wall("localtimestamp", "What LOCALTIMESTAMP is", logical_type::TIMESTAMP, vector_wall_clock<wall_t::timestamp>);
        {
            auto fn = make_datetime_func(resource,
                                         "timezone",
                                         arity::unary(),
                                         3,
                                         "Converts between a timestamp and an instant in the session's time zone",
                                         "timezone(timestamp | timestamptz | timetz); what AT LOCAL lowers to",
                                         stable);
            add_datetime_kernel(resource,
                                *fn,
                                {exact(logical_type::TIMESTAMP)},
                                to(logical_type::TIMESTAMP_TZ),
                                vector_timezone_local<wall_t::timestamp>);
            add_datetime_kernel(resource,
                                *fn,
                                {instant},
                                to(logical_type::TIMESTAMP),
                                vector_timezone_local<wall_t::timestamptz>);
            add_datetime_kernel(resource,
                                *fn,
                                {exact(logical_type::TIME_TZ)},
                                to(logical_type::TIME_TZ),
                                vector_timezone_local<wall_t::timetz>);
            r.add_builtin(std::move(fn));
        }

        {
            auto fn = make_datetime_func(resource,
                                         "make_date",
                                         arity::ternary(),
                                         1,
                                         "A date of its fields; a negative year is BC",
                                         "make_date(year, month, day) -> date",
                                         immutable);
            add_datetime_kernel(resource, *fn, {bigint, bigint, bigint}, to(logical_type::DATE), vector_make_date);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_datetime_func(resource,
                                         "make_time",
                                         arity::ternary(),
                                         1,
                                         "A time of its fields",
                                         "make_time(hour, min, sec) -> time",
                                         immutable);
            add_datetime_kernel(resource, *fn, {bigint, bigint, number}, to(logical_type::TIME), vector_make_time);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_datetime_func(resource,
                                         "make_timestamp",
                                         arity::fixed_num(6),
                                         1,
                                         "A timestamp of its fields",
                                         "make_timestamp(year, month, day, hour, min, sec) -> timestamp",
                                         immutable);
            add_datetime_kernel(resource,
                                *fn,
                                {bigint, bigint, bigint, bigint, bigint, number},
                                to(logical_type::TIMESTAMP),
                                vector_make_timestamp<false>);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_datetime_func(resource,
                                         "make_timestamptz",
                                         arity::var_args(6),
                                         2,
                                         "An instant of its fields in a time zone, the session's unless named",
                                         "make_timestamptz(year, month, day, hour, min, sec [, zone]) -> timestamptz",
                                         stable);
            add_datetime_kernel(resource,
                                *fn,
                                {bigint, bigint, bigint, bigint, bigint, number},
                                to(logical_type::TIMESTAMP_TZ),
                                vector_make_timestamp<true>);
            add_datetime_kernel(resource,
                                *fn,
                                {bigint, bigint, bigint, bigint, bigint, number, text},
                                to(logical_type::TIMESTAMP_TZ),
                                vector_make_timestamp<true>);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn =
                make_datetime_func(resource,
                                   "make_interval",
                                   arity::var_args(0),
                                   8,
                                   "An interval of its fields, those left out 0",
                                   "make_interval([years [, months [, weeks [, days [, hours [, mins [, secs]]]]]]])",
                                   immutable);
            for (size_t count = 0; count <= 7; count++) {
                std::pmr::vector<parameter_type> fields(resource);
                fields.reserve(count);
                for (size_t field = 0; field < count; field++) {
                    fields.push_back(field < 6 ? bigint : number);
                }
                kernel_signature_t sig(
                    function_type_t::vector,
                    std::move(fields),
                    std::pmr::vector<output_type>({output_type::fixed(logical_type::INTERVAL)}, resource));
                [[maybe_unused]] const auto added =
                    fn->add_kernel(resource, vector_kernel{std::move(sig), vector_make_interval});
                assert(!added.contains_error() && "datetime kernel must fit the declared slots and arity");
            }
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_datetime_func(resource,
                                         "to_timestamp",
                                         arity::unary(),
                                         1,
                                         "An instant of its seconds since 1970",
                                         "to_timestamp(double precision) -> timestamptz",
                                         immutable);
            add_datetime_kernel(resource, *fn, {number}, to(logical_type::TIMESTAMP_TZ), vector_to_timestamp);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_datetime_func(resource,
                                         "age",
                                         arity::var_args(1),
                                         2,
                                         "The difference in years, months and days",
                                         "age(later, earlier); age(value), from midnight of the current date",
                                         stable);
            const auto moment = one_of({logical_type::TIMESTAMP, logical_type::TIMESTAMP_TZ, logical_type::DATE});
            add_datetime_kernel(resource, *fn, {moment}, to(logical_type::INTERVAL), vector_age);
            add_datetime_kernel(resource, *fn, {moment, moment}, to(logical_type::INTERVAL), vector_age);
            r.add_builtin(std::move(fn));
        }
        const auto shift =
            [&](std::string_view name, std::string_view short_doc, std::string_view syntax, vector_exec_fn exec) {
                auto fn = make_datetime_func(resource, name, arity::var_args(2), 2, short_doc, syntax, stable);
                add_datetime_kernel(resource, *fn, {instant, interval}, to(logical_type::TIMESTAMP_TZ), exec);
                add_datetime_kernel(resource, *fn, {instant, interval, text}, to(logical_type::TIMESTAMP_TZ), exec);
                r.add_builtin(std::move(fn));
            };
        shift("date_add",
              "Adds an interval in a time zone, the session's unless named",
              "date_add(timestamptz, interval [, zone]) -> timestamptz",
              vector_date_add<1>);
        shift("date_subtract",
              "Subtracts an interval in a time zone, the session's unless named",
              "date_subtract(timestamptz, interval [, zone]) -> timestamptz",
              vector_date_add<-1>);
        {
            auto fn = make_datetime_func(resource,
                                         "date_bin",
                                         arity::ternary(),
                                         1,
                                         "The start of the bin a timestamp is in",
                                         "date_bin(stride, source, origin)",
                                         immutable);
            const auto moment = one_of({logical_type::TIMESTAMP, logical_type::TIMESTAMP_TZ});
            add_datetime_kernel(resource,
                                *fn,
                                {interval, moment, moment},
                                output_type::computed(&binned_type),
                                vector_date_bin);
            r.add_builtin(std::move(fn));
        }
        {
            auto fn = make_datetime_func(resource,
                                         "isfinite",
                                         arity::unary(),
                                         1,
                                         "Whether a value is finite",
                                         "isfinite(date | timestamp | timestamptz | interval) -> boolean",
                                         immutable);
            add_datetime_kernel(
                resource,
                *fn,
                {one_of(
                    {logical_type::TIMESTAMP, logical_type::TIMESTAMP_TZ, logical_type::DATE, logical_type::INTERVAL})},
                to(logical_type::BOOLEAN),
                vector_isfinite);
            r.add_builtin(std::move(fn));
        }
        const auto justify =
            [&](std::string_view name, std::string_view short_doc, std::string_view syntax, vector_exec_fn exec) {
                auto fn = make_datetime_func(resource, name, arity::unary(), 1, short_doc, syntax, immutable);
                add_datetime_kernel(resource, *fn, {interval}, to(logical_type::INTERVAL), exec);
                r.add_builtin(std::move(fn));
            };
        justify("justify_days",
                "30 days become a month",
                "justify_days(interval) -> interval",
                vector_justify<justify_t::days>);
        justify("justify_hours",
                "24 hours become a day",
                "justify_hours(interval) -> interval",
                vector_justify<justify_t::hours>);
        justify("justify_interval",
                "30 days become a month and 24 hours a day, of one sign",
                "justify_interval(interval) -> interval",
                vector_justify<justify_t::interval>);
        {
            auto fn = make_datetime_func(resource,
                                         "overlaps",
                                         arity::fixed_num(4),
                                         5,
                                         "Whether two periods overlap",
                                         "(start, end | length) OVERLAPS (start, end | length)",
                                         stable);
            const auto moment = one_of({logical_type::TIMESTAMP, logical_type::TIMESTAMP_TZ, logical_type::DATE});
            const auto time = exact(logical_type::TIME);
            const auto add_form = [&](std::initializer_list<parameter_type> form) {
                add_datetime_kernel(resource, *fn, form, to(logical_type::BOOLEAN), vector_overlaps);
            };
            add_form({moment, moment, moment, moment});
            add_form({moment, interval, moment, moment});
            add_form({moment, moment, moment, interval});
            add_form({moment, interval, moment, interval});
            add_form({time, time, time, time});
            r.add_builtin(std::move(fn));
        }
    }

} // namespace components::compute
