#pragma once

#include "date_types.hpp"
#include "time_zone.hpp"
#include <algorithm>
#include <charconv>
#include <core/result_wrapper.hpp>
#include <limits>
#include <memory_resource>
#include <optional>
#include <string>
#include <string_view>

namespace core::date {
    namespace detail {
        // Parse exactly 'width' decimal digits at s[pos], advance pos.
        // Rejects the string if fewer than width digits are present.
        inline bool parse_digits(std::string_view s, size_t& pos, int width, int& out) {
            if (pos + static_cast<size_t>(width) > s.size())
                return false;
            auto [ptr, ec] = std::from_chars(s.data() + pos, s.data() + pos + width, out);
            if (ec != std::errc{} || ptr != s.data() + pos + width)
                return false;
            pos += static_cast<size_t>(width);
            return true;
        }

        // Parse one or two decimal digits at s[pos], advance pos.
        inline bool parse_1or2(std::string_view s, size_t& pos, int& out) {
            if (pos >= s.size())
                return false;
            auto [ptr, ec] = std::from_chars(s.data() + pos, s.data() + s.size(), out);
            if (ec != std::errc{})
                return false;
            pos = static_cast<size_t>(ptr - s.data());
            return true;
        }

        // Parse an unsigned decimal integer of arbitrary length, advance pos.
        inline bool parse_uint(std::string_view s, size_t& pos, int& out) {
            if (pos >= s.size() || s[pos] < '0' || s[pos] > '9')
                return false;
            auto [ptr, ec] = std::from_chars(s.data() + pos, s.data() + s.size(), out);
            if (ec != std::errc{})
                return false;
            pos = static_cast<size_t>(ptr - s.data());
            return true;
        }

        inline bool expect(std::string_view s, size_t& pos, char c) {
            if (pos >= s.size() || s[pos] != c)
                return false;
            ++pos;
            return true;
        }

        // Parse optional fractional seconds '.ddddddd' -> microseconds (first 6 digits only).
        inline microseconds parse_frac_us(std::string_view s, size_t& pos) {
            if (pos >= s.size() || s[pos] != '.')
                return microseconds{0};
            ++pos;
            size_t start = pos;
            while (pos < s.size() && s[pos] >= '0' && s[pos] <= '9') ++pos;
            size_t digits = pos - start;
            if (digits == 0)
                return microseconds{0};
            const size_t kept = std::min(digits, size_t{6});
            int64_t frac = 0;
            for (size_t i = start; i < start + kept; ++i) {
                frac = frac * 10 + (s[i] - '0');
            }
            int pad = 6 - static_cast<int>(kept);
            for (int i = 0; i < pad; ++i) frac *= 10;
            return microseconds{frac};
        }

        // The fraction after a decimal point, as part / whole.
        struct decimal_fraction_t {
            absl::int128 part{0};
            absl::int128 whole{1};
        };

        // Parse an optional '.ddd', advance pos; digits past the 18th are dropped.
        inline decimal_fraction_t parse_fraction(std::string_view s, size_t& pos) {
            decimal_fraction_t result;
            if (pos >= s.size() || s[pos] != '.')
                return result;
            const size_t start = ++pos;
            for (; pos < s.size() && s[pos] >= '0' && s[pos] <= '9'; ++pos) {
                if (pos - start < 18) {
                    result.part = result.part * 10 + (s[pos] - '0');
                    result.whole *= 10;
                }
            }
            return result;
        }

        // The fraction of a unit `unit_us` long, to the nearest microsecond (a half rounds down, as PostgreSQL's).
        inline absl::int128 fraction_of_time(const decimal_fraction_t& fraction, int64_t unit_us) {
            const absl::int128 scaled = fraction.part * unit_us;
            return scaled / fraction.whole + (scaled % fraction.whole * 2 > fraction.whole ? 1 : 0);
        }

        // The fraction of a year, to the nearest month (a half goes to the even one, as PostgreSQL's).
        inline absl::int128 fraction_of_year(const decimal_fraction_t& fraction) {
            const absl::int128 scaled = fraction.part * 12;
            const absl::int128 months_down = scaled / fraction.whole;
            const absl::int128 twice_left = scaled % fraction.whole * 2;
            const bool up = twice_left > fraction.whole || (twice_left == fraction.whole && months_down % 2 != 0);
            return months_down + (up ? 1 : 0);
        }

        inline bool has_tz_offset(std::string_view s, size_t pos) {
            return pos < s.size() && (s[pos] == '+' || s[pos] == '-');
        }

        // Parse timezone offset '+HH:MM' or '-HH:MM' into seconds east of UTC.
        inline timezone_offset_t parse_tz_offset(std::string_view s, size_t& pos) {
            if (pos >= s.size() || (s[pos] != '+' && s[pos] != '-'))
                return seconds_i32{0};
            char sign_ch = s[pos++];
            int hh = 0, mm = 0;
            if (!parse_1or2(s, pos, hh))
                return seconds_i32{0};
            if (pos < s.size() && s[pos] == ':')
                ++pos;
            if (pos < s.size() && s[pos] >= '0' && s[pos] <= '9')
                parse_1or2(s, pos, mm);
            int32_t secs = hh * 3600 + mm * 60;
            return seconds_i32{sign_ch == '+' ? secs : -secs};
        }

        // Parse 'HH:MM[:SS[.ffffff]]' into microseconds from midnight; only a blank or a zone may follow 'HH:MM'.
        inline std::optional<microseconds> parse_time_us(std::string_view s, size_t& pos) {
            int hh = 0, mm = 0, ss = 0;
            if (!parse_1or2(s, pos, hh))
                return std::nullopt;
            if (!expect(s, pos, ':'))
                return std::nullopt;
            if (!parse_1or2(s, pos, mm))
                return std::nullopt;
            if (pos == s.size() || s[pos] == '+' || s[pos] == '-' || s[pos] == 'Z' || s[pos] == ' ') {
                return microseconds{(int64_t(hh) * 60 + int64_t(mm)) * 60'000'000};
            }
            if (!expect(s, pos, ':'))
                return std::nullopt;
            if (!parse_1or2(s, pos, ss))
                return std::nullopt;
            auto frac = parse_frac_us(s, pos);
            int64_t total = (int64_t(hh) * 3600 + int64_t(mm) * 60 + int64_t(ss)) * 1'000'000 + frac.count();
            return microseconds{total};
        }

        // Try to match keyword kw at s[pos] (case-sensitive), advance pos.
        // Trailing 's' is consumed if present.
        inline bool try_keyword(std::string_view s, size_t& pos, std::string_view kw) {
            if (s.size() - pos < kw.size())
                return false;
            if (s.substr(pos, kw.size()) != kw)
                return false;
            pos += kw.size();
            if (pos < s.size() && s[pos] == 's')
                ++pos;
            return true;
        }
    } // namespace detail

    // --- Public parse functions ---
    // All functions accept only ISO 8601 / PostgreSQL standard formats.
    // The year field is required to be exactly 4 digits, which makes
    // ambiguous formats like DD-MM-YYYY and MM-DD-YYYY fail immediately.

    // DATE: 'YYYY-MM-DD'
    inline std::optional<date_t> parse_date(std::string_view s) {
        size_t pos = 0;
        int y = 0, m = 0, d = 0;
        if (!detail::parse_digits(s, pos, 4, y))
            return std::nullopt;
        if (!detail::expect(s, pos, '-'))
            return std::nullopt;
        if (!detail::parse_1or2(s, pos, m))
            return std::nullopt;
        if (!detail::expect(s, pos, '-'))
            return std::nullopt;
        if (!detail::parse_1or2(s, pos, d))
            return std::nullopt;
        auto ymd = std::chrono::year{y} / std::chrono::month{static_cast<unsigned>(m)} /
                   std::chrono::day{static_cast<unsigned>(d)};
        if (!ymd.ok())
            return std::nullopt;
        return from_sys_days(std::chrono::sys_days{ymd});
    }

    // TIME: 'HH:MM:SS[.ffffff]'
    inline std::optional<time_t> parse_time(std::string_view s) {
        size_t pos = 0;
        auto us = detail::parse_time_us(s, pos);
        if (!us)
            return std::nullopt;
        return time_t{*us};
    }

    // TIMETZ: 'HH:MM:SS[.ffffff][+HH:MM|-HH:MM]'; text that names no offset takes the offset `zone` (the session's)
    // has now (PostgreSQL 18 timetz_in).
    inline std::optional<timetz_t> parse_timetz(std::string_view s, const time_zone_t& zone) {
        size_t pos = 0;
        auto us = detail::parse_time_us(s, pos);
        if (!us)
            return std::nullopt;
        if (!detail::has_tz_offset(s, pos))
            return timetz_t{*us, zone.current_offset()};
        return timetz_t{*us, detail::parse_tz_offset(s, pos)};
    }

    // As above, text that names no offset read as UTC.
    inline std::optional<timetz_t> parse_timetz(std::string_view s) { return parse_timetz(s, time_zone_t{}); }

    namespace detail {
        // 'YYYY-MM-DD[[T ]HH:MM:SS[.ffffff]]' as its wall time; a date alone is its midnight, as PostgreSQL reads it.
        inline std::optional<timestamp_t> parse_wall_time(std::string_view s, size_t& pos) {
            int y = 0, mo = 0, d = 0;
            if (!parse_digits(s, pos, 4, y))
                return std::nullopt;
            if (!expect(s, pos, '-'))
                return std::nullopt;
            if (!parse_1or2(s, pos, mo))
                return std::nullopt;
            if (!expect(s, pos, '-'))
                return std::nullopt;
            if (!parse_1or2(s, pos, d))
                return std::nullopt;
            microseconds time_us{0};
            if (pos < s.size()) {
                if (s[pos] != ' ' && s[pos] != 'T')
                    return std::nullopt;
                ++pos;
                auto parsed = parse_time_us(s, pos);
                if (!parsed)
                    return std::nullopt;
                time_us = *parsed;
            }
            auto ymd = std::chrono::year{y} / std::chrono::month{static_cast<unsigned>(mo)} /
                       std::chrono::day{static_cast<unsigned>(d)};
            if (!ymd.ok())
                return std::nullopt;
            auto date_us = std::chrono::duration_cast<microseconds>(std::chrono::sys_days{ymd} - pg_epoch);
            return timestamp_t{date_us + time_us};
        }
    } // namespace detail

    // TIMESTAMP: 'YYYY-MM-DD[[T ]HH:MM:SS[.ffffff]]'
    inline std::optional<timestamp_t> parse_timestamp(std::string_view s) {
        size_t pos = 0;
        return detail::parse_wall_time(s, pos);
    }

    // TIMESTAMP WITH TIME ZONE: 'YYYY-MM-DD[[T ]HH:MM:SS[.ffffff]][+HH:MM|-HH:MM]'; text that names no offset is the
    // wall time of `zone` (the session's), read as the casts read it (time_zone_t::to_utc).
    inline std::optional<timestamptz_t> parse_timestamptz(std::string_view s, const time_zone_t& zone) {
        size_t pos = 0;
        auto local = detail::parse_wall_time(s, pos);
        if (!local)
            return std::nullopt;
        if (!detail::has_tz_offset(s, pos))
            return zone.to_utc(*local);
        auto offset = std::chrono::duration_cast<microseconds>(detail::parse_tz_offset(s, pos));
        return timestamptz_t{local->value - offset};
    }

    // As above, text that names no offset read as UTC.
    inline std::optional<timestamptz_t> parse_timestamptz(std::string_view s) {
        return parse_timestamptz(s, time_zone_t{});
    }

    // Whether timestamptz / timetz text names its own offset, so it reads the same in every zone.
    inline bool timestamptz_names_offset(std::string_view s) {
        size_t pos = 0;
        return detail::parse_wall_time(s, pos) && detail::has_tz_offset(s, pos);
    }

    inline bool timetz_names_offset(std::string_view s) {
        size_t pos = 0;
        return detail::parse_time_us(s, pos) && detail::has_tz_offset(s, pos);
    }

    inline core::error_t interval_out_of_range(std::pmr::memory_resource* resource, std::string_view literal) {
        return core::error_t{core::error_code_t::numeric_value_out_of_range,
                             std::pmr::string{"interval out of range: " + std::string(literal), resource}};
    }

    inline core::error_t invalid_interval_literal(std::pmr::memory_resource* resource, std::string_view literal) {
        return core::error_t{core::error_code_t::sql_parse_error,
                             std::pmr::string{"invalid INTERVAL literal: " + std::string(literal), resource}};
    }

    // INTERVAL: '[+-]N[.f] unit [[+-]N[.f] unit ...] [[+-]HH:MM:SS[.ffffff]] [ago]'
    // Supported units: year/yr, month/mon, week, day, hour, minute/min, second/sec
    // The fraction of a year is months; of a month (30 days), a week or a day it is days and then time.
    // A sign is of its own field only; a closing 'ago' turns the sign of the whole interval.
    inline core::result_wrapper_t<interval_t> parse_interval(std::pmr::memory_resource* resource, std::string_view s) {
        absl::int128 total_months = 0, total_days = 0, total_time = 0;
        size_t pos = 0;
        bool parsed_any = false;

        while (pos < s.size()) {
            while (pos < s.size() && s[pos] == ' ') ++pos;
            if (pos >= s.size())
                break;

            if (parsed_any && s.substr(pos, 3) == "ago") {
                if (s.find_first_not_of(' ', pos + 3) != std::string_view::npos)
                    return invalid_interval_literal(resource, s);
                total_months = -total_months;
                total_days = -total_days;
                total_time = -total_time;
                break;
            }

            int64_t sign = 1;
            if (s[pos] == '+' || s[pos] == '-') {
                sign = s[pos] == '-' ? -1 : 1;
                ++pos;
                while (pos < s.size() && s[pos] == ' ') ++pos;
            }
            if (pos >= s.size() || s[pos] < '0' || s[pos] > '9')
                return invalid_interval_literal(resource, s);

            int val = 0;
            size_t save = pos;
            if (!detail::parse_uint(s, pos, val))
                return interval_out_of_range(resource, s);
            const bool has_fraction = pos < s.size() && s[pos] == '.';
            const auto fraction = detail::parse_fraction(s, pos);

            while (pos < s.size() && s[pos] == ' ') ++pos;

            if (!has_fraction && pos < s.size() && s[pos] == ':') {
                pos = save;
                auto tu = detail::parse_time_us(s, pos);
                if (!tu)
                    return invalid_interval_literal(resource, s);
                total_time += sign * tu->count();
                parsed_any = true;
                continue;
            }

            const auto add_days = [&](int64_t whole_days, int64_t days_a_unit) {
                const absl::int128 scaled = fraction.part * days_a_unit;
                const detail::decimal_fraction_t of_day{scaled % fraction.whole, fraction.whole};
                total_days += sign * (whole_days + scaled / fraction.whole);
                total_time += sign * detail::fraction_of_time(of_day, 86'400'000'000);
            };
            const auto add_time = [&](int64_t unit_us) {
                total_time += sign * (absl::int128{val} * unit_us + detail::fraction_of_time(fraction, unit_us));
            };

            if (detail::try_keyword(s, pos, "year") || detail::try_keyword(s, pos, "yr")) {
                total_months += sign * (absl::int128{val} * 12 + detail::fraction_of_year(fraction));
            } else if (detail::try_keyword(s, pos, "month") || detail::try_keyword(s, pos, "mon")) {
                total_months += sign * val;
                add_days(0, 30);
            } else if (detail::try_keyword(s, pos, "week")) {
                add_days(int64_t{val} * 7, 7);
            } else if (detail::try_keyword(s, pos, "day")) {
                add_days(val, 1);
            } else if (detail::try_keyword(s, pos, "hour")) {
                add_time(3'600'000'000);
            } else if (detail::try_keyword(s, pos, "minute") || detail::try_keyword(s, pos, "min")) {
                add_time(60'000'000);
            } else if (detail::try_keyword(s, pos, "second") || detail::try_keyword(s, pos, "sec")) {
                add_time(1'000'000);
            } else {
                return invalid_interval_literal(resource, s);
            }
            parsed_any = true;
        }

        if (!parsed_any)
            return invalid_interval_literal(resource, s);
        // The bounds are symmetric, so every interval read from text can be negated.
        constexpr absl::int128 field_limit = std::numeric_limits<int32_t>::max();
        constexpr absl::int128 time_limit = std::numeric_limits<int64_t>::max();
        if (total_months > field_limit || total_months < -field_limit || total_days > field_limit ||
            total_days < -field_limit || total_time > time_limit || total_time < -time_limit) {
            return interval_out_of_range(resource, s);
        }
        return interval_t{microseconds{static_cast<int64_t>(total_time)},
                          days{static_cast<int32_t>(total_days)},
                          months{static_cast<int32_t>(total_months)}};
    }
} // namespace core::date
