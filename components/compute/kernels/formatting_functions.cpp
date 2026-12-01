/*-------------------------------------------------------------------------
*
* formatting_functions.cpp
*	  to_char(), to_date(), to_timestamp(text, text) and to_number(),
*	  derived from PostgreSQL 18
*
*
* Portions Copyright (c) 1999-2025, PostgreSQL Global Development Group
*
* src/backend/utils/adt/formatting.c
*
*-------------------------------------------------------------------------
*/
#include "../function.hpp"
#include "../kernel_utils.hpp"

#include <components/types/operations_helper.hpp>
#include <core/date/date_types.hpp>
#include <core/date/time_zone.hpp>

#include <absl/time/civil_time.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <cctype>
#include <cfloat>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <initializer_list>
#include <limits>
#include <string>
#include <string_view>
#include <vector>

using namespace components::compute;
using namespace components::types;
using namespace components::vector;

namespace {

    constexpr int64_t micros_per_second = 1'000'000;
    constexpr int64_t micros_per_minute = 60 * micros_per_second;
    constexpr int64_t micros_per_hour = 60 * micros_per_minute;
    constexpr int64_t micros_per_day = 24 * micros_per_hour;
    // Julian day number of 2000-01-01.
    constexpr int64_t julian_epoch_day = 2'451'545;
    // The years std::chrono, and so the text form of a date, can name.
    constexpr int64_t first_year = -4712;
    constexpr int64_t last_year = 32'767;
    // PostgreSQL's MaxAllocSize
    constexpr size_t max_text_size = 0x3fffffff;

    constexpr std::array<std::string_view, 12> month_names{"January",
                                                           "February",
                                                           "March",
                                                           "April",
                                                           "May",
                                                           "June",
                                                           "July",
                                                           "August",
                                                           "September",
                                                           "October",
                                                           "November",
                                                           "December"};
    // Sunday 0 .. Saturday 6.
    constexpr std::array<std::string_view, 7>
        day_names{"Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"};
    constexpr std::array<std::string_view, 12>
        roman_months{"I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"};

    char lowered(char symbol) noexcept { return static_cast<char>(std::tolower(static_cast<unsigned char>(symbol))); }
    char raised(char symbol) noexcept { return static_cast<char>(std::toupper(static_cast<unsigned char>(symbol))); }
    bool is_space(char symbol) noexcept { return std::isspace(static_cast<unsigned char>(symbol)) != 0; }
    bool is_digit(char symbol) noexcept { return symbol >= '0' && symbol <= '9'; }
    bool is_letter(char symbol) noexcept {
        return (symbol >= 'a' && symbol <= 'z') || (symbol >= 'A' && symbol <= 'Z');
    }
    bool is_separator(char symbol) noexcept {
        return symbol > 0x20 && symbol < 0x7F && !is_letter(symbol) && !is_digit(symbol);
    }

    // The bytes of the UTF-8 character at `at`.
    size_t character_length_at(std::string_view text, size_t at) noexcept {
        const auto lead = static_cast<unsigned char>(text[at]);
        size_t length = 1;
        if ((lead & 0xE0) == 0xC0) {
            length = 2;
        } else if ((lead & 0xF0) == 0xE0) {
            length = 3;
        } else if ((lead & 0xF8) == 0xF0) {
            length = 4;
        }
        return std::min(length, text.size() - at);
    }

    // `text` begins with `prefix`, in any case.
    bool begins_with(std::string_view text, std::string_view prefix) noexcept {
        return text.size() >= prefix.size() &&
               std::equal(prefix.begin(), prefix.end(), text.begin(), [](char left, char right) {
                   return lowered(left) == lowered(right);
               });
    }

    enum class letters_t : uint8_t
    {
        upper,
        capital,
        lower
    };

    void append_letters(std::string_view name, letters_t letters, std::pmr::string* out) {
        for (size_t index = 0; index < name.size(); ++index) {
            const bool upper = letters == letters_t::upper || (letters == letters_t::capital && index == 0);
            out->push_back(upper ? raised(name[index]) : lowered(name[index]));
        }
    }

    // The suffix of an ordinal: st, nd, rd or th.
    std::string_view ordinal_suffix(std::string_view digits) noexcept {
        if (digits.empty() || (digits.size() > 1 && digits[digits.size() - 2] == '1')) {
            return "th";
        }
        switch (digits.back()) {
            case '1':
                return "st";
            case '2':
                return "nd";
            case '3':
                return "rd";
            default:
                return "th";
        }
    }

    int weekday_of(absl::CivilDay day) noexcept {
        switch (absl::GetWeekday(day)) {
            case absl::Weekday::sunday:
                return 0;
            case absl::Weekday::monday:
                return 1;
            case absl::Weekday::tuesday:
                return 2;
            case absl::Weekday::wednesday:
                return 3;
            case absl::Weekday::thursday:
                return 4;
            case absl::Weekday::friday:
                return 5;
            case absl::Weekday::saturday:
                return 6;
        }
        return 0;
    }

    const absl::CivilDay epoch_day{2000, 1, 1};

    // The Monday of the ISO 8601 week `week` of `year`.
    absl::CivilDay monday_of(int64_t year, int64_t week) {
        const absl::CivilDay fourth{year, 1, 4};
        return fourth - (weekday_of(fourth) + 6) % 7 + (week - 1) * 7;
    }

    // ── Templates of dates and times ─────────────────────────────────────────────────────────────────────────

    enum class field_t : uint8_t
    {
        era,
        era_dotted,
        meridiem,
        meridiem_dotted,
        century,
        day_of_week,
        day_name,
        day_of_year,
        day_of_month,
        day_short,
        fraction,
        exact,
        hour24,
        hour12,
        iso_day_of_week,
        iso_day_of_year,
        iso_week,
        iso_year,
        iso_year3,
        iso_year2,
        iso_year1,
        julian,
        minute,
        month,
        month_name,
        month_short,
        milliseconds,
        zone_offset,
        quarter,
        month_roman,
        second_of_day,
        second,
        zone_hour,
        zone_minute,
        zone,
        microseconds,
        week_of_year,
        week_of_month,
        year_comma,
        year,
        year3,
        year2,
        year1
    };

    struct keyword_t {
        std::string_view text;
        field_t field;
        bool numeric;
        // The digits of a fraction.
        uint8_t digits{0};
        // Spelled with a capital too: Month.
        bool capital{false};
    };

    // Longer ones before their prefixes.
    constexpr keyword_t keywords[] = {{"Y,YYY", field_t::year_comma, true},
                                      {"SSSSS", field_t::second_of_day, true},
                                      {"MONTH", field_t::month_name, false, 0, true},
                                      {"A.D.", field_t::era_dotted, false},
                                      {"B.C.", field_t::era_dotted, false},
                                      {"A.M.", field_t::meridiem_dotted, false},
                                      {"P.M.", field_t::meridiem_dotted, false},
                                      {"HH24", field_t::hour24, true},
                                      {"HH12", field_t::hour12, true},
                                      {"IDDD", field_t::iso_day_of_year, true},
                                      {"IYYY", field_t::iso_year, true},
                                      {"SSSS", field_t::second_of_day, true},
                                      {"YYYY", field_t::year, true},
                                      {"DAY", field_t::day_name, false, 0, true},
                                      {"DDD", field_t::day_of_year, true},
                                      {"FF1", field_t::fraction, true, 1},
                                      {"FF2", field_t::fraction, true, 2},
                                      {"FF3", field_t::fraction, true, 3},
                                      {"FF4", field_t::fraction, true, 4},
                                      {"FF5", field_t::fraction, true, 5},
                                      {"FF6", field_t::fraction, true, 6},
                                      {"IYY", field_t::iso_year3, true},
                                      {"MON", field_t::month_short, false, 0, true},
                                      {"TZH", field_t::zone_hour, true},
                                      {"TZM", field_t::zone_minute, true},
                                      {"YYY", field_t::year3, true},
                                      {"AD", field_t::era, false},
                                      {"BC", field_t::era, false},
                                      {"AM", field_t::meridiem, false},
                                      {"PM", field_t::meridiem, false},
                                      {"CC", field_t::century, true},
                                      {"DD", field_t::day_of_month, true},
                                      {"DY", field_t::day_short, false, 0, true},
                                      {"FX", field_t::exact, false},
                                      {"HH", field_t::hour12, true},
                                      {"ID", field_t::iso_day_of_week, true},
                                      {"IW", field_t::iso_week, true},
                                      {"IY", field_t::iso_year2, true},
                                      {"MI", field_t::minute, true},
                                      {"MM", field_t::month, true},
                                      {"MS", field_t::milliseconds, true},
                                      {"OF", field_t::zone_offset, false},
                                      {"RM", field_t::month_roman, false},
                                      {"SS", field_t::second, true},
                                      {"TZ", field_t::zone, false},
                                      {"US", field_t::microseconds, true},
                                      {"WW", field_t::week_of_year, true},
                                      {"YY", field_t::year2, true},
                                      {"D", field_t::day_of_week, true},
                                      {"I", field_t::iso_year1, true},
                                      {"J", field_t::julian, true},
                                      {"Q", field_t::quarter, true},
                                      {"W", field_t::week_of_month, true},
                                      {"Y", field_t::year1, true}};

    bool is_spelled(std::string_view text, std::string_view keyword, letters_t letters) noexcept {
        if (text.size() < keyword.size()) {
            return false;
        }
        for (size_t index = 0; index < keyword.size(); ++index) {
            const bool upper = letters == letters_t::upper || (letters == letters_t::capital && index == 0);
            if (text[index] != (upper ? keyword[index] : lowered(keyword[index]))) {
                return false;
            }
        }
        return true;
    }

    enum class piece_t : uint8_t
    {
        field,
        space,
        separator,
        literal
    };

    enum class ordinal_t : uint8_t
    {
        none,
        upper,
        lower
    };

    struct node_t {
        piece_t piece{piece_t::literal};
        const keyword_t* keyword{nullptr};
        letters_t letters{letters_t::upper};
        bool fill{false};
        ordinal_t ordinal{ordinal_t::none};
        // Where a literal's bytes are in the template.
        size_t offset{0};
        size_t length{0};
    };

    // A template parsed once for a run of rows naming the same one.
    class datetime_template_t {
    public:
        explicit datetime_template_t(std::pmr::memory_resource* resource)
            : text_(resource)
            , nodes_(resource) {}

        void load(std::string_view text) {
            if (loaded_ && text == std::string_view{text_}) {
                return;
            }
            text_.assign(text);
            loaded_ = true;
            parse();
        }

        const std::pmr::vector<node_t>& nodes() const noexcept { return nodes_; }
        std::string_view literal(const node_t& node) const noexcept {
            return std::string_view{text_}.substr(node.offset, node.length);
        }

    private:
        bool match(size_t at, node_t* node) const {
            const auto rest = std::string_view{text_}.substr(at);
            for (const auto& keyword : keywords) {
                for (const auto letters : {letters_t::upper, letters_t::lower, letters_t::capital}) {
                    if ((letters != letters_t::capital || keyword.capital) && is_spelled(rest, keyword.text, letters)) {
                        node->piece = piece_t::field;
                        node->keyword = &keyword;
                        node->letters = letters;
                        node->length = keyword.text.size();
                        return true;
                    }
                }
            }
            return false;
        }

        void push_character(size_t at, bool quoted) {
            node_t node;
            node.offset = at;
            node.length = character_length_at(text_, at);
            if (!quoted && is_space(text_[at])) {
                node.piece = piece_t::space;
            } else if (!quoted && is_separator(text_[at])) {
                node.piece = piece_t::separator;
            }
            nodes_.push_back(node);
        }

        void parse() {
            nodes_.clear();
            const std::string_view text{text_};
            size_t at = 0;
            while (at < text.size()) {
                node_t node;
                for (const std::string_view prefix : {"FM", "fm", "TM", "tm"}) {
                    if (text.substr(at).starts_with(prefix)) {
                        node.fill = lowered(prefix.front()) == 'f';
                        at += prefix.size();
                        break;
                    }
                }
                if (at >= text.size()) {
                    break;
                }
                if (match(at, &node)) {
                    at += node.length;
                    if (text.substr(at).starts_with("TH")) {
                        node.ordinal = ordinal_t::upper;
                        at += 2;
                    } else if (text.substr(at).starts_with("th")) {
                        node.ordinal = ordinal_t::lower;
                        at += 2;
                    }
                    nodes_.push_back(node);
                    continue;
                }
                if (text[at] == '"') {
                    ++at;
                    while (at < text.size() && text[at] != '"') {
                        if (text[at] == '\\' && at + 1 < text.size()) {
                            ++at;
                        }
                        push_character(at, true);
                        at += nodes_.back().length;
                    }
                    ++at;
                    continue;
                }
                if (text[at] == '\\' && at + 1 < text.size() && text[at + 1] == '"') {
                    ++at;
                }
                push_character(at, false);
                at += nodes_.back().length;
            }
        }

        std::pmr::string text_;
        std::pmr::vector<node_t> nodes_;
        bool loaded_{false};
    };

    // ── to_char of a date, a time, a timestamp or an interval ────────────────────────────────────────────────

    struct moment_t {
        // Astronomical for a date: 0 is 1 BC.
        int64_t year{0};
        // 1 .. 12; 0 .. 11 of either sign in an interval.
        int64_t month{0};
        int64_t day{0};
        int64_t hour{0};
        int64_t minute{0};
        int64_t second{0};
        int64_t micros{0};
        int64_t day_of_year{0};
        absl::CivilDay civil{};
        bool interval{false};
        bool has_zone{false};
        int64_t offset{0};
    };

    void split_time(int64_t micros, moment_t* moment) {
        moment->hour = micros / micros_per_hour;
        moment->minute = micros % micros_per_hour / micros_per_minute;
        moment->second = micros % micros_per_minute / micros_per_second;
        moment->micros = micros % micros_per_second;
    }

    moment_t moment_of(int64_t local_micros) {
        const auto [day, time] = core::date::split_timestamp(core::date::microseconds{local_micros});
        moment_t moment;
        moment.civil = epoch_day + day.count();
        moment.year = moment.civil.year();
        moment.month = moment.civil.month();
        moment.day = moment.civil.day();
        moment.day_of_year = absl::GetYearDay(moment.civil);
        split_time(time.count(), &moment);
        return moment;
    }

    moment_t moment_of(const core::date::interval_t& interval) {
        moment_t moment;
        moment.interval = true;
        moment.year = interval.month.count() / 12;
        moment.month = interval.month.count() % 12;
        moment.day = interval.day.count();
        moment.day_of_year = int64_t{interval.month.count()} * 30 + moment.day;
        split_time(interval.time.count(), &moment);
        return moment;
    }

    // "%0*d"
    void append_number(int64_t value, int width, std::pmr::string* out) {
        std::array<char, 80> text{};
        const int written = std::snprintf(text.data(), text.size(), "%0*lld", width, static_cast<long long>(value));
        out->append(text.data(), static_cast<size_t>(written));
    }

    void append_padded(std::string_view name, letters_t letters, size_t width, std::pmr::string* out) {
        append_letters(name, letters, out);
        if (name.size() < width) {
            out->append(width - name.size(), ' ');
        }
    }

    void append_offset(int64_t offset, std::pmr::string* out) {
        const int64_t magnitude = offset < 0 ? -offset : offset;
        out->push_back(offset < 0 ? '-' : '+');
        append_number(magnitude / 3600, 2, out);
        if (magnitude % 3600 != 0) {
            out->push_back(':');
            append_number(magnitude % 3600 / 60, 2, out);
        }
    }

    // A field that names a calendar day or a zone, which an interval has none of.
    bool is_calendar_field(field_t field) noexcept {
        switch (field) {
            case field_t::era:
            case field_t::era_dotted:
            case field_t::day_name:
            case field_t::day_short:
            case field_t::day_of_week:
            case field_t::iso_day_of_week:
            case field_t::iso_day_of_year:
            case field_t::iso_week:
            case field_t::iso_year:
            case field_t::iso_year3:
            case field_t::iso_year2:
            case field_t::iso_year1:
            case field_t::month_name:
            case field_t::month_short:
            case field_t::zone:
            case field_t::zone_hour:
            case field_t::zone_minute:
            case field_t::zone_offset:
            case field_t::julian:
                return true;
            default:
                return false;
        }
    }

    int64_t shown_year(const moment_t& moment, int64_t year) noexcept {
        return moment.interval || year > 0 ? year : 1 - year;
    }

    void append_field(const node_t& node, const moment_t& moment, std::pmr::string* out) {
        const auto field = node.keyword->field;
        const auto letters = node.letters;
        const auto number = [&](int64_t value, int width) { append_number(value, node.fill ? 0 : width, out); };
        // A sign takes a place of its own.
        const auto signed_number = [&](int64_t value, int width) { number(value, value >= 0 ? width : width + 1); };
        const size_t begin = out->size();
        const auto iso_year = [&] { return int64_t{(moment.civil + (3 - (weekday_of(moment.civil) + 6) % 7)).year()}; };
        const int64_t afternoon = moment.hour % 24 >= 12 ? 1 : 0;
        switch (field) {
            case field_t::meridiem:
                append_letters(afternoon != 0 ? "PM" : "AM", letters, out);
                break;
            case field_t::meridiem_dotted:
                append_letters(afternoon != 0 ? "P.M." : "A.M.", letters, out);
                break;
            case field_t::era:
                append_letters(moment.year <= 0 ? "BC" : "AD", letters, out);
                break;
            case field_t::era_dotted:
                append_letters(moment.year <= 0 ? "B.C." : "A.D.", letters, out);
                break;
            case field_t::hour12:
                signed_number(moment.hour % 12 == 0 ? 12 : moment.hour % 12, 2);
                break;
            case field_t::hour24:
                signed_number(moment.hour, 2);
                break;
            case field_t::minute:
                signed_number(moment.minute, 2);
                break;
            case field_t::second:
                signed_number(moment.second, 2);
                break;
            case field_t::fraction: {
                int64_t unit = micros_per_second;
                for (uint8_t digit = 0; digit < node.keyword->digits; ++digit) {
                    unit /= 10;
                }
                append_number(moment.micros / unit, node.keyword->digits, out);
                break;
            }
            case field_t::milliseconds:
                append_number(moment.micros / 1000, 3, out);
                break;
            case field_t::microseconds:
                append_number(moment.micros, 6, out);
                break;
            case field_t::second_of_day:
                append_number(moment.hour * 3600 + moment.minute * 60 + moment.second, 0, out);
                break;
            case field_t::zone:
                if (moment.has_zone) {
                    append_offset(moment.offset, out);
                }
                break;
            case field_t::zone_offset:
                append_offset(moment.offset, out);
                break;
            case field_t::zone_hour:
                out->push_back(moment.offset < 0 ? '-' : '+');
                append_number((moment.offset < 0 ? -moment.offset : moment.offset) / 3600, 2, out);
                break;
            case field_t::zone_minute:
                append_number((moment.offset < 0 ? -moment.offset : moment.offset) % 3600 / 60, 2, out);
                break;
            case field_t::month_name:
                append_padded(month_names[static_cast<size_t>(moment.month - 1)], letters, node.fill ? 0 : 9, out);
                break;
            case field_t::month_short:
                append_letters(month_names[static_cast<size_t>(moment.month - 1)].substr(0, 3), letters, out);
                break;
            case field_t::month:
                signed_number(moment.month, 2);
                break;
            case field_t::month_roman: {
                if (moment.month == 0 && moment.year == 0) {
                    break;
                }
                const int64_t index = (moment.month + 11) % 12;
                append_padded(roman_months[static_cast<size_t>(index < 0 ? index + 12 : index)],
                              letters,
                              node.fill ? 0 : 4,
                              out);
                break;
            }
            case field_t::day_name:
                append_padded(day_names[static_cast<size_t>(weekday_of(moment.civil))],
                              letters,
                              node.fill ? 0 : 9,
                              out);
                break;
            case field_t::day_short:
                append_letters(day_names[static_cast<size_t>(weekday_of(moment.civil))].substr(0, 3), letters, out);
                break;
            case field_t::day_of_year:
                number(moment.day_of_year, 3);
                break;
            case field_t::iso_day_of_year:
                number(moment.civil - monday_of(iso_year(), 1) + 1, 3);
                break;
            case field_t::day_of_month:
                number(moment.day, 2);
                break;
            case field_t::day_of_week:
                append_number(weekday_of(moment.civil) + 1, 0, out);
                break;
            case field_t::iso_day_of_week:
                append_number((weekday_of(moment.civil) + 6) % 7 + 1, 0, out);
                break;
            case field_t::week_of_year:
                number((moment.day_of_year - 1) / 7 + 1, 2);
                break;
            case field_t::iso_week:
                number((moment.civil - monday_of(iso_year(), 1)) / 7 + 1, 2);
                break;
            case field_t::quarter:
                if (moment.month != 0) {
                    append_number((moment.month - 1) / 3 + 1, 0, out);
                }
                break;
            case field_t::century: {
                int64_t century = 0;
                if (moment.interval) {
                    century = moment.year / 100;
                } else if (moment.year > 0) {
                    century = (moment.year - 1) / 100 + 1;
                } else {
                    century = moment.year / 100 - 1;
                }
                if (century <= 99 && century >= -99) {
                    signed_number(century, 2);
                } else {
                    append_number(century, 0, out);
                }
                break;
            }
            case field_t::year_comma: {
                const auto year = shown_year(moment, moment.year);
                append_number(year / 1000, 0, out);
                out->push_back(',');
                append_number(year % 1000, 3, out);
                break;
            }
            case field_t::year:
                signed_number(shown_year(moment, moment.year), 4);
                break;
            case field_t::iso_year:
                signed_number(shown_year(moment, iso_year()), 4);
                break;
            case field_t::year3:
                signed_number(shown_year(moment, moment.year) % 1000, 3);
                break;
            case field_t::iso_year3:
                signed_number(shown_year(moment, iso_year()) % 1000, 3);
                break;
            case field_t::year2:
                signed_number(shown_year(moment, moment.year) % 100, 2);
                break;
            case field_t::iso_year2:
                signed_number(shown_year(moment, iso_year()) % 100, 2);
                break;
            case field_t::year1:
                number(shown_year(moment, moment.year) % 10, 1);
                break;
            case field_t::iso_year1:
                number(shown_year(moment, iso_year()) % 10, 1);
                break;
            case field_t::week_of_month:
                append_number((moment.day - 1) / 7 + 1, 0, out);
                break;
            case field_t::julian:
                append_number(moment.civil - epoch_day + julian_epoch_day, 0, out);
                break;
            case field_t::exact:
                break;
        }
        if (node.ordinal != ordinal_t::none && node.keyword->numeric && out->size() > begin) {
            const auto suffix = ordinal_suffix(std::string_view{*out}.substr(begin));
            append_letters(suffix, node.ordinal == ordinal_t::upper ? letters_t::upper : letters_t::lower, out);
        }
    }

    core::error_t format_moment(std::pmr::memory_resource* resource,
                                const datetime_template_t& format,
                                const moment_t& moment,
                                std::pmr::string* out) {
        out->clear();
        for (const auto& node : format.nodes()) {
            if (node.piece != piece_t::field) {
                out->append(format.literal(node));
                continue;
            }
            if (moment.interval && is_calendar_field(node.keyword->field)) {
                std::pmr::string message{"invalid format specification for an interval value: \"", resource};
                message.append(node.keyword->text);
                message.push_back('"');
                return core::error_t{core::error_code_t::invalid_datetime_format, std::move(message)};
            }
            append_field(node, moment, out);
        }
        return core::error_t::no_error();
    }

    // ── Templates of numbers ─────────────────────────────────────────────────────────────────────────────────

    enum class number_key_t : uint8_t
    {
        literal,
        comma,
        point,
        zero,
        nine,
        blank,
        locale_point,
        exponent,
        fill,
        group,
        currency,
        minus,
        plus,
        bracket,
        roman,
        sign_either,
        sign,
        ordinal,
        multiply
    };

    struct number_keyword_t {
        std::string_view text;
        number_key_t key;
    };

    // Longer ones before their prefixes; in either case.
    constexpr number_keyword_t number_keywords[] = {{"EEEE", number_key_t::exponent},
                                                    {"FM", number_key_t::fill},
                                                    {"MI", number_key_t::minus},
                                                    {"PL", number_key_t::plus},
                                                    {"PR", number_key_t::bracket},
                                                    {"RN", number_key_t::roman},
                                                    {"SG", number_key_t::sign_either},
                                                    {"TH", number_key_t::ordinal},
                                                    {",", number_key_t::comma},
                                                    {".", number_key_t::point},
                                                    {"0", number_key_t::zero},
                                                    {"9", number_key_t::nine},
                                                    {"B", number_key_t::blank},
                                                    {"D", number_key_t::locale_point},
                                                    {"G", number_key_t::group},
                                                    {"L", number_key_t::currency},
                                                    {"S", number_key_t::sign},
                                                    {"V", number_key_t::multiply}};

    struct number_node_t {
        number_key_t key{number_key_t::literal};
        bool upper{true};
        size_t offset{0};
        size_t length{0};
    };

    enum class sign_place_t : uint8_t
    {
        none,
        before,
        after
    };

    // What the whole template says: NUMDesc.
    struct number_shape_t {
        int pre{0};
        int post{0};
        sign_place_t sign_place{sign_place_t::none};
        int pre_at_sign{0};
        int multi{0};
        int zero_start{0};
        int zero_end{0};
        bool decimal{false};
        bool zero{false};
        bool blank{false};
        bool fill{false};
        bool locale_sign{false};
        bool bracket{false};
        bool minus{false};
        bool plus{false};
        bool roman{false};
        bool multiplied{false};
        bool exponent{false};
    };

    class number_template_t {
    public:
        explicit number_template_t(std::pmr::memory_resource* resource)
            : resource_(resource)
            , text_(resource)
            , nodes_(resource) {}

        core::error_t load(std::string_view text) {
            if (loaded_ && text == std::string_view{text_}) {
                return core::error_t::no_error();
            }
            loaded_ = false;
            text_.assign(text);
            RETURN_IF_ERROR(parse());
            loaded_ = true;
            return core::error_t::no_error();
        }

        const std::pmr::vector<number_node_t>& nodes() const noexcept { return nodes_; }
        const number_shape_t& shape() const noexcept { return shape_; }
        std::string_view literal(const number_node_t& node) const noexcept {
            return std::string_view{text_}.substr(node.offset, node.length);
        }

    private:
        bool match(size_t at, number_node_t* node) const {
            const auto rest = std::string_view{text_}.substr(at);
            for (const auto& keyword : number_keywords) {
                if (is_spelled(rest, keyword.text, letters_t::upper) ||
                    is_spelled(rest, keyword.text, letters_t::lower)) {
                    node->key = keyword.key;
                    node->upper = rest.front() == keyword.text.front();
                    node->offset = at;
                    node->length = keyword.text.size();
                    return true;
                }
            }
            return false;
        }

        core::error_t parse() {
            nodes_.clear();
            shape_ = number_shape_t{};
            const std::string_view text{text_};
            size_t at = 0;
            while (at < text.size()) {
                number_node_t node;
                if (match(at, &node)) {
                    at += node.length;
                    RETURN_IF_ERROR(prepare(node.key));
                    nodes_.push_back(node);
                    continue;
                }
                if (text[at] == '"') {
                    ++at;
                    while (at < text.size() && text[at] != '"') {
                        if (text[at] == '\\' && at + 1 < text.size()) {
                            ++at;
                        }
                        push_character(at);
                        at += nodes_.back().length;
                    }
                    ++at;
                    continue;
                }
                if (text[at] == '\\' && at + 1 < text.size() && text[at + 1] == '"') {
                    ++at;
                }
                push_character(at);
                at += nodes_.back().length;
            }
            return core::error_t::no_error();
        }

        void push_character(size_t at) {
            number_node_t node;
            node.offset = at;
            node.length = character_length_at(text_, at);
            nodes_.push_back(node);
        }

        // NUMDesc_prepare
        core::error_t prepare(number_key_t key) {
            const char* refusal = nullptr;
            if (shape_.exponent && key != number_key_t::exponent) {
                refusal = "\"EEEE\" must be the last pattern used";
            }
            switch (key) {
                case number_key_t::nine:
                    if (shape_.bracket) {
                        refusal = "\"9\" must be ahead of \"PR\"";
                    } else if (shape_.multiplied) {
                        ++shape_.multi;
                    } else if (shape_.decimal) {
                        ++shape_.post;
                    } else {
                        ++shape_.pre;
                    }
                    break;
                case number_key_t::zero:
                    if (shape_.bracket) {
                        refusal = "\"0\" must be ahead of \"PR\"";
                        break;
                    }
                    if (!shape_.zero && !shape_.decimal) {
                        shape_.zero = true;
                        shape_.zero_start = shape_.pre + 1;
                    }
                    if (shape_.decimal) {
                        ++shape_.post;
                    } else {
                        ++shape_.pre;
                    }
                    shape_.zero_end = shape_.pre + shape_.post;
                    break;
                case number_key_t::blank:
                    shape_.blank = shape_.blank || (shape_.pre == 0 && shape_.post == 0 && !shape_.zero);
                    break;
                case number_key_t::locale_point:
                case number_key_t::point:
                    if (shape_.decimal) {
                        refusal = "multiple decimal points";
                    } else if (shape_.multiplied) {
                        refusal = "cannot use \"V\" and decimal point together";
                    }
                    shape_.decimal = true;
                    break;
                case number_key_t::fill:
                    shape_.fill = true;
                    break;
                case number_key_t::sign:
                    if (shape_.locale_sign) {
                        refusal = "cannot use \"S\" twice";
                    } else if (shape_.plus || shape_.minus || shape_.bracket) {
                        refusal = "cannot use \"S\" and \"PL\"/\"MI\"/\"SG\"/\"PR\" together";
                    }
                    if (!shape_.decimal) {
                        shape_.sign_place = sign_place_t::before;
                        shape_.pre_at_sign = shape_.pre;
                        shape_.locale_sign = true;
                    } else if (shape_.sign_place == sign_place_t::none) {
                        shape_.sign_place = sign_place_t::after;
                        shape_.locale_sign = true;
                    }
                    break;
                case number_key_t::minus:
                    if (shape_.locale_sign) {
                        refusal = "cannot use \"S\" and \"MI\" together";
                    }
                    shape_.minus = true;
                    break;
                case number_key_t::plus:
                    if (shape_.locale_sign) {
                        refusal = "cannot use \"S\" and \"PL\" together";
                    }
                    shape_.plus = true;
                    break;
                case number_key_t::sign_either:
                    if (shape_.locale_sign) {
                        refusal = "cannot use \"S\" and \"SG\" together";
                    }
                    shape_.minus = true;
                    shape_.plus = true;
                    break;
                case number_key_t::bracket:
                    if (shape_.locale_sign || shape_.plus || shape_.minus) {
                        refusal = "cannot use \"PR\" and \"S\"/\"PL\"/\"MI\"/\"SG\" together";
                    }
                    shape_.bracket = true;
                    break;
                case number_key_t::roman:
                    shape_.roman = true;
                    break;
                case number_key_t::multiply:
                    if (shape_.decimal) {
                        refusal = "cannot use \"V\" and decimal point together";
                    }
                    shape_.multiplied = true;
                    break;
                case number_key_t::exponent:
                    if (shape_.exponent) {
                        refusal = "cannot use \"EEEE\" twice";
                    } else if (shape_.blank || shape_.fill || shape_.locale_sign || shape_.bracket || shape_.minus ||
                               shape_.plus || shape_.roman || shape_.multiplied) {
                        refusal = "\"EEEE\" is incompatible with other formats";
                    }
                    shape_.exponent = true;
                    break;
                case number_key_t::comma:
                case number_key_t::group:
                case number_key_t::currency:
                case number_key_t::ordinal:
                case number_key_t::literal:
                    break;
            }
            if (refusal != nullptr) {
                return core::error_t{core::error_code_t::invalid_parameter, std::pmr::string{refusal, resource_}};
            }
            return core::error_t::no_error();
        }

        std::pmr::memory_resource* resource_;
        std::pmr::string text_;
        std::pmr::vector<number_node_t> nodes_;
        number_shape_t shape_;
        bool loaded_{false};
    };

    // ── to_char of a number ──────────────────────────────────────────────────────────────────────────────────

    // A number as its decimal digits: value = digits * 10^-scale.
    struct decimal_digits_t {
        std::string digits;
        int64_t scale{0};
        bool negative{false};
        bool finite{true};
    };

    template<typename Wide>
    void assign_digits(Wide magnitude, std::string* digits) {
        digits->clear();
        do {
            digits->push_back(static_cast<char>('0' + static_cast<int>(magnitude % Wide{10})));
            magnitude /= Wide{10};
        } while (magnitude != Wide{0});
        std::reverse(digits->begin(), digits->end());
    }

    void assign_signed(int128_t value, decimal_digits_t* number) {
        number->negative = value < 0;
        // The magnitude of the least int128 is no int128.
        const uint128_t magnitude =
            value < 0 ? uint128_t{0} - static_cast<uint128_t>(value) : static_cast<uint128_t>(value);
        assign_digits(magnitude, &number->digits);
    }

    // Adds one to the last digit.
    void increment(std::string* digits) {
        for (auto symbol = digits->rbegin(); symbol != digits->rend(); ++symbol) {
            if (*symbol != '9') {
                ++*symbol;
                return;
            }
            *symbol = '0';
        }
        digits->insert(digits->begin(), '1');
    }

    // Keeps `post` digits of the fraction, halves rounded away from zero, and writes the point.
    std::string rounded_text(const decimal_digits_t& number, int64_t post) {
        std::string digits = number.digits;
        int64_t scale = number.scale;
        if (scale < 0) {
            digits.append(static_cast<size_t>(-scale), '0');
            scale = 0;
        }
        if (static_cast<int64_t>(digits.size()) <= scale) {
            digits.insert(0, static_cast<size_t>(scale) - digits.size() + 1, '0');
        }
        if (scale > post) {
            const auto kept = digits.size() - static_cast<size_t>(scale - post);
            const bool away = digits[kept] >= '5';
            digits.resize(kept);
            if (away) {
                increment(&digits);
            }
        } else {
            digits.append(static_cast<size_t>(post - scale), '0');
        }
        const auto whole = digits.size() - static_cast<size_t>(post);
        const auto first = std::min(digits.find_first_not_of('0'), whole - 1);
        digits.erase(0, first);
        if (post > 0) {
            digits.insert(digits.size() - static_cast<size_t>(post), 1, '.');
        }
        return digits;
    }

    // "%.*e" of the digits.
    std::string scientific_text(const decimal_digits_t& number, int64_t post) {
        std::string digits = number.digits.substr(std::min(number.digits.find_first_not_of('0'), number.digits.size()));
        int64_t exponent = static_cast<int64_t>(digits.size()) - number.scale - 1;
        if (digits.empty()) {
            digits = "0";
            exponent = 0;
        }
        const auto wanted = static_cast<size_t>(post) + 1;
        if (digits.size() > wanted) {
            const bool away = digits[wanted] >= '5';
            digits.resize(wanted);
            if (away) {
                increment(&digits);
                if (digits.size() > wanted) {
                    digits.pop_back();
                    ++exponent;
                }
            }
        }
        digits.append(wanted - digits.size(), '0');
        if (post > 0) {
            digits.insert(1, 1, '.');
        }
        std::array<char, 32> suffix{};
        std::snprintf(suffix.data(), suffix.size(), "e%+03lld", static_cast<long long>(exponent));
        return digits + suffix.data();
    }

    std::string roman_text(int64_t value) {
        constexpr std::array<std::string_view, 9> ones{"I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX"};
        constexpr std::array<std::string_view, 9> tens{"X", "XX", "XXX", "XL", "L", "LX", "LXX", "LXXX", "XC"};
        constexpr std::array<std::string_view, 9> hundreds{"C", "CC", "CCC", "CD", "D", "DC", "DCC", "DCCC", "CM"};
        if (value < 1 || value > 3999) {
            return std::string(15, '#');
        }
        std::string text(static_cast<size_t>(value / 1000), 'M');
        for (const auto& [digit, names] :
             {std::pair{value / 100 % 10, hundreds}, std::pair{value / 10 % 10, tens}, std::pair{value % 10, ones}}) {
            if (digit > 0) {
                text += names[static_cast<size_t>(digit - 1)];
            }
        }
        return text;
    }

    // NUM_processor and NUM_numpart_to_char: writes the digits of `number` into the places of the template.
    class number_writer_t {
    public:
        number_writer_t(const number_template_t& format,
                        number_shape_t shape,
                        std::string_view number,
                        char sign,
                        int leading_spaces,
                        std::pmr::string* out)
            : format_(format)
            , shape_(shape)
            , number_(number)
            , sign_(sign)
            , leading_spaces_(leading_spaces)
            , out_(out) {}

        void write() {
            begin();
            for (const auto& node : format_.nodes()) {
                switch (node.key) {
                    case number_key_t::nine:
                    case number_key_t::zero:
                    case number_key_t::point:
                    case number_key_t::locale_point:
                        write_place(node.key);
                        break;
                    case number_key_t::comma:
                    case number_key_t::group:
                        if (in_number_) {
                            out_->push_back(',');
                        } else if (!shape_.fill) {
                            out_->push_back(' ');
                        }
                        break;
                    case number_key_t::currency:
                        out_->push_back(' ');
                        break;
                    case number_key_t::minus:
                        if (sign_ == '-') {
                            out_->push_back('-');
                        } else if (!shape_.fill) {
                            out_->push_back(' ');
                        }
                        break;
                    case number_key_t::plus:
                        if (sign_ == '+') {
                            out_->push_back('+');
                        } else if (!shape_.fill) {
                            out_->push_back(' ');
                        }
                        break;
                    case number_key_t::sign_either:
                        out_->push_back(sign_);
                        break;
                    case number_key_t::roman:
                        if (!shape_.fill && number_.size() < 15) {
                            out_->append(15 - number_.size(), ' ');
                        }
                        for (const char symbol : number_) {
                            out_->push_back(node.upper ? symbol : lowered(symbol));
                        }
                        break;
                    case number_key_t::ordinal:
                        if (!shape_.roman && number_.front() != '#' && sign_ != '-' && !shape_.decimal) {
                            append_letters(ordinal_suffix(number_),
                                           node.upper ? letters_t::upper : letters_t::lower,
                                           out_);
                        }
                        break;
                    case number_key_t::literal:
                        out_->append(format_.literal(node));
                        break;
                    case number_key_t::blank:
                    case number_key_t::exponent:
                    case number_key_t::fill:
                    case number_key_t::bracket:
                    case number_key_t::sign:
                    case number_key_t::multiply:
                        break;
                }
            }
        }

    private:
        static constexpr size_t none = std::string_view::npos;

        void begin() {
            if (shape_.zero_start > 0) {
                --shape_.zero_start;
            }
            if (shape_.roman) {
                const bool fill = shape_.fill;
                shape_ = number_shape_t{};
                shape_.fill = fill;
                shape_.roman = true;
                sign_written_ = true;
                return;
            }
            if (shape_.plus || shape_.minus) {
                sign_written_ = !(shape_.plus && !shape_.minus);
            } else {
                if (sign_ != '-' && shape_.fill) {
                    shape_.bracket = false;
                }
                sign_written_ = sign_ == '+' && shape_.fill && !shape_.locale_sign;
                if (shape_.sign_place == sign_place_t::before && shape_.pre == shape_.pre_at_sign) {
                    shape_.sign_place = sign_place_t::after;
                }
            }
            place_count_ = shape_.post + shape_.pre - 1;
            if (shape_.fill && shape_.decimal) {
                last_relevant_ = last_relevant_digit();
                if (last_relevant_ != none && shape_.zero_end > leading_spaces_) {
                    const auto last_zero =
                        std::min(static_cast<int>(number_.size()) - 1, shape_.zero_end - leading_spaces_);
                    last_relevant_ = std::max(last_relevant_, static_cast<size_t>(last_zero));
                }
            }
            if (!sign_written_ && leading_spaces_ == 0) {
                ++place_count_;
            }
        }

        // The last digit of the fraction that is no 0, or the point.
        size_t last_relevant_digit() const {
            const auto point = number_.find('.');
            if (point == none) {
                return none;
            }
            size_t last = point;
            for (size_t index = point + 1; index < number_.size(); ++index) {
                if (number_[index] != '0') {
                    last = index;
                }
            }
            return last;
        }

        char symbol_at(size_t index) const { return index < number_.size() ? number_[index] : '\0'; }
        bool ends_at_point() const { return last_relevant_ != none && symbol_at(last_relevant_) == '.'; }
        // The 0 before the point of a fraction, which "9.9" leaves blank.
        bool is_blank_zero() const { return !shape_.zero && at_ == 0 && symbol_at(0) == '0' && shape_.post != 0; }

        void write_sign() {
            if (shape_.locale_sign) {
                if (shape_.sign_place == sign_place_t::before) {
                    out_->push_back(sign_);
                    sign_written_ = true;
                }
            } else if (shape_.bracket) {
                out_->push_back(sign_ == '+' ? ' ' : '<');
                sign_written_ = true;
            } else if (sign_ == '+') {
                if (!shape_.fill) {
                    out_->push_back(' ');
                }
                sign_written_ = true;
            } else {
                out_->push_back('-');
                sign_written_ = true;
            }
        }

        void write_place(number_key_t key) {
            if (shape_.roman) {
                return;
            }
            in_number_ = false;
            if (!sign_written_ && (place_ >= leading_spaces_ || (shape_.zero && shape_.zero_start == place_)) &&
                (!is_blank_zero() || ends_at_point())) {
                write_sign();
            }
            if (place_ < leading_spaces_ && (shape_.zero_start > place_ || !shape_.zero)) {
                if (!shape_.fill) {
                    out_->push_back(' ');
                }
            } else if (shape_.zero && place_ < leading_spaces_ && shape_.zero_start <= place_) {
                out_->push_back('0');
                in_number_ = true;
            } else {
                if (symbol_at(at_) == '.') {
                    if (!ends_at_point() || shape_.fill) {
                        out_->push_back('.');
                    }
                } else if (last_relevant_ != none && at_ > last_relevant_ && key != number_key_t::zero) {
                    // A trailing 0 the fill mode drops.
                } else if (is_blank_zero()) {
                    if (!shape_.fill) {
                        out_->push_back(' ');
                    } else if (ends_at_point()) {
                        out_->push_back('0');
                    }
                } else if (at_ < number_.size()) {
                    out_->push_back(number_[at_]);
                    in_number_ = true;
                }
                if (at_ < number_.size()) {
                    ++at_;
                }
            }
            int end = place_count_ + (leading_spaces_ != 0 ? 1 : 0) + (shape_.decimal ? 1 : 0);
            if (last_relevant_ != none && last_relevant_ == at_) {
                end = place_;
            }
            if (place_ + 1 == end) {
                if (sign_written_ && shape_.bracket) {
                    out_->push_back(sign_ == '+' ? ' ' : '>');
                } else if (shape_.locale_sign && shape_.sign_place == sign_place_t::after) {
                    out_->push_back(sign_);
                }
            }
            ++place_;
        }

        const number_template_t& format_;
        number_shape_t shape_;
        std::string_view number_;
        char sign_;
        int leading_spaces_;
        std::pmr::string* out_;
        size_t at_{0};
        size_t last_relevant_{none};
        int place_{0};
        int place_count_{0};
        bool sign_written_{false};
        bool in_number_{false};
    };

    // `text` is the number without its sign, `pre` and `post` digits wide at most.
    void write_number(const number_template_t& format,
                      number_shape_t shape,
                      std::string text,
                      char sign,
                      std::pmr::string* out) {
        out->clear();
        int leading_spaces = 0;
        if (!shape.roman) {
            const auto whole = static_cast<int>(std::min(text.find('.'), text.size()));
            if (whole < shape.pre) {
                leading_spaces = shape.pre - whole;
            } else if (whole > shape.pre) {
                text.assign(static_cast<size_t>(shape.pre + shape.post + 1), '#');
                text[static_cast<size_t>(shape.pre)] = '.';
            }
        }
        number_writer_t{format, shape, text, sign, leading_spaces, out}.write();
    }

    void format_digits(const number_template_t& format, decimal_digits_t& number, std::pmr::string* out) {
        auto shape = format.shape();
        if (shape.exponent) {
            out->clear();
            if (!number.finite) {
                out->push_back(' ');
                out->append(static_cast<size_t>(shape.pre + shape.post + 5), '#');
                (*out)[static_cast<size_t>(shape.pre) + 1] = '.';
                return;
            }
            out->push_back(number.negative ? '-' : ' ');
            out->append(scientific_text(number, shape.post));
            return;
        }
        if (shape.roman) {
            int64_t value = 0;
            if (number.finite && !number.negative) {
                const auto whole = rounded_text(number, 0);
                value = whole.size() > 4 ? 0 : std::stoll(whole);
            }
            write_number(format, shape, roman_text(value), '+', out);
            return;
        }
        if (shape.multiplied) {
            number.scale -= shape.multi;
            shape.pre += shape.multi;
        }
        if (!number.finite) {
            write_number(format,
                         shape,
                         std::string(static_cast<size_t>(shape.pre) + 1, '9'),
                         number.negative ? '-' : '+',
                         out);
            return;
        }
        auto text = rounded_text(number, shape.post);
        const bool zero = text.find_first_not_of("0.") == std::string::npos;
        write_number(format, shape, std::move(text), number.negative && !zero ? '-' : '+', out);
    }

    // `digits10` digits of a binary number are its own.
    void format_floating(const number_template_t& format, double value, int digits10, std::pmr::string* out) {
        auto shape = format.shape();
        decimal_digits_t number;
        number.negative = std::signbit(value);
        number.finite = std::isfinite(value);
        if (!number.finite) {
            number.digits = "0";
            format_digits(format, number, out);
            return;
        }
        // "%.0f" of the largest double has 309 digits.
        std::array<char, 400> text{};
        if (shape.exponent) {
            out->clear();
            std::string scientific(static_cast<size_t>(shape.post) + 400, '\0');
            const int written =
                std::snprintf(scientific.data(), scientific.size(), "%+.*e", std::min(shape.post, 350), value);
            scientific.resize(static_cast<size_t>(written));
            if (scientific.front() == '+') {
                scientific.front() = ' ';
            }
            out->append(scientific);
            return;
        }
        if (shape.roman) {
            const double rounded = std::rint(value);
            write_number(format,
                         shape,
                         roman_text(rounded >= 1.0 && rounded <= 3999.0 ? static_cast<int64_t>(rounded) : 0),
                         '+',
                         out);
            return;
        }
        if (shape.multiplied) {
            value *= std::pow(10.0, static_cast<double>(shape.multi));
            shape.pre += shape.multi;
            if (!std::isfinite(value)) {
                number.finite = false;
                number.digits = "0";
                format_digits(format, number, out);
                return;
            }
        }
        const double magnitude = std::fabs(value);
        const int whole = std::snprintf(text.data(), text.size(), "%.0f", magnitude);
        if (whole >= digits10) {
            shape.post = 0;
        } else if (whole + shape.post > digits10) {
            shape.post = digits10 - whole;
        }
        const int written = std::snprintf(text.data(), text.size(), "%.*f", shape.post, magnitude);
        write_number(format,
                     shape,
                     std::string{text.data(), static_cast<size_t>(written)},
                     number.negative ? '-' : '+',
                     out);
    }

    // ── to_date and to_timestamp ─────────────────────────────────────────────────────────────────────────────

    enum class calendar_t : uint8_t
    {
        any,
        gregorian,
        iso
    };

    calendar_t calendar_of(field_t field) noexcept {
        switch (field) {
            case field_t::iso_day_of_week:
            case field_t::iso_day_of_year:
            case field_t::iso_week:
            case field_t::iso_year:
            case field_t::iso_year3:
            case field_t::iso_year2:
            case field_t::iso_year1:
                return calendar_t::iso;
            case field_t::day_of_week:
            case field_t::day_name:
            case field_t::day_short:
            case field_t::day_of_year:
            case field_t::day_of_month:
            case field_t::month:
            case field_t::month_name:
            case field_t::month_short:
            case field_t::month_roman:
            case field_t::week_of_year:
            case field_t::week_of_month:
            case field_t::year_comma:
            case field_t::year:
            case field_t::year3:
            case field_t::year2:
            case field_t::year1:
                return calendar_t::gregorian;
            default:
                return calendar_t::any;
        }
    }

    // A year of three digits or fewer is the one nearest to 2020.
    int64_t complete_year(int64_t year) noexcept {
        if (year < 70) {
            return year + 2000;
        }
        if (year < 100) {
            return year + 1900;
        }
        if (year < 520) {
            return year + 2000;
        }
        return year < 1000 ? year + 1000 : year;
    }

    // What the fields read; 0 is not read.
    struct read_fields_t {
        calendar_t calendar{calendar_t::any};
        int64_t hour{0};
        bool afternoon{false};
        bool clock12{false};
        int64_t minute{0};
        int64_t second{0};
        int64_t second_of_day{0};
        int64_t milliseconds{0};
        int64_t microseconds{0};
        int64_t year{0};
        int year_digits{0};
        bool before_christ{false};
        int64_t century{0};
        int64_t month{0};
        int64_t day{0};
        // Sunday 1 .. Saturday 7 of the Gregorian calendar, Monday 1 .. Sunday 7 of the ISO one.
        int64_t day_of_week{0};
        int64_t day_of_year{0};
        int64_t week{0};
        int64_t week_of_month{0};
        int64_t julian{0};
        bool has_zone{false};
        int64_t zone_sign{1};
        int64_t zone_hour{0};
        int64_t zone_minute{0};
    };

    class moment_reader_t {
    public:
        moment_reader_t(std::pmr::memory_resource* resource, const datetime_template_t& format, std::string_view text)
            : resource_(resource)
            , format_(format)
            , text_(text) {}

        core::error_t read(read_fields_t* fields) {
            const auto& nodes = format_.nodes();
            bool exact = false;
            for (size_t index = 0; index < nodes.size() && at_ < text_.size(); ++index) {
                const auto& node = nodes[index];
                const bool begins_exact = node.piece == piece_t::field && node.keyword->field == field_t::exact;
                if (!exact && !begins_exact && (node.piece == piece_t::field || index == 0)) {
                    extra_skipped_ += skip_spaces();
                }
                if (at_ >= text_.size()) {
                    break;
                }
                if (node.piece == piece_t::space || node.piece == piece_t::separator) {
                    if (exact) {
                        ++at_;
                    } else {
                        --extra_skipped_;
                        if (is_space(text_[at_]) || is_separator(text_[at_])) {
                            ++at_;
                            ++extra_skipped_;
                        }
                    }
                    continue;
                }
                if (node.piece == piece_t::literal) {
                    if (!exact && extra_skipped_ > 0) {
                        --extra_skipped_;
                    } else {
                        at_ += character_length_at(text_, at_);
                    }
                    continue;
                }
                if (begins_exact) {
                    exact = true;
                    continue;
                }
                RETURN_IF_ERROR(read_field(index, fields));
                if (node.ordinal != ordinal_t::none) {
                    at_ = std::min(at_ + 2, text_.size());
                }
                if (!exact) {
                    extra_skipped_ = skip_spaces();
                }
            }
            return core::error_t::no_error();
        }

    private:
        std::pmr::string refusal(std::string_view reason, std::string_view field) const {
            std::pmr::string message{reason, resource_};
            message.append(" for \"");
            message.append(field);
            message.append("\": \"");
            message.append(text_);
            message.push_back('"');
            return message;
        }

        int64_t skip_spaces() {
            int64_t skipped = 0;
            while (at_ < text_.size() && is_space(text_[at_])) {
                ++at_;
                ++skipped;
            }
            return skipped;
        }

        // Whether what follows the field ends a number of any length.
        bool ends_number(size_t index) const {
            const auto& nodes = format_.nodes();
            if (nodes[index].ordinal != ordinal_t::none || index + 1 == nodes.size()) {
                return true;
            }
            const auto& next = nodes[index + 1];
            if (next.piece == piece_t::field) {
                return !next.keyword->numeric;
            }
            const auto literal = format_.literal(next);
            return !(literal.size() == 1 && is_digit(literal.front()));
        }

        // from_char_parse_int_len; `width` digits, or any number of them when nothing numeric follows.
        core::error_t read_number(size_t index, int64_t width, int64_t* value, int64_t* digits = nullptr) {
            const auto& node = format_.nodes()[index];
            skip_spaces();
            const size_t begin = at_;
            const bool any_length = node.fill || ends_number(index);
            const size_t limit = any_length ? text_.size() : std::min(text_.size(), begin + static_cast<size_t>(width));
            bool negative = false;
            size_t at = begin;
            if (at < limit && (text_[at] == '-' || text_[at] == '+')) {
                negative = text_[at] == '-';
                ++at;
            }
            const size_t first_digit = at;
            int64_t parsed = 0;
            while (at < limit && is_digit(text_[at])) {
                parsed = parsed * 10 + (text_[at] - '0');
                if (parsed > std::numeric_limits<int32_t>::max()) {
                    return core::error_t{core::error_code_t::numeric_value_out_of_range,
                                         refusal("value is out of range", node.keyword->text)};
                }
                ++at;
            }
            if (at == first_digit) {
                return core::error_t{core::error_code_t::invalid_datetime_format,
                                     refusal("invalid value", node.keyword->text)};
            }
            if (!any_length && at - begin < static_cast<size_t>(width)) {
                return core::error_t{core::error_code_t::invalid_datetime_format,
                                     refusal("too few digits", node.keyword->text)};
            }
            parsed = negative ? -parsed : parsed;
            if (digits != nullptr) {
                *digits = static_cast<int64_t>(at - begin);
            }
            at_ = at;
            if (*value != 0 && *value != parsed) {
                return core::error_t{core::error_code_t::invalid_datetime_format,
                                     refusal("conflicting values", node.keyword->text)};
            }
            *value = parsed;
            return core::error_t::no_error();
        }

        // The index of the name the text goes on with, in any case.
        template<typename Names>
        core::error_t read_name(size_t index, const Names& names, size_t length, int64_t* found) {
            const auto rest = text_.substr(at_);
            size_t best = 0;
            for (size_t name = 0; name < names.size(); ++name) {
                const auto wanted = names[name].substr(0, length);
                if (wanted.size() > best && begins_with(rest, wanted)) {
                    best = wanted.size();
                    *found = static_cast<int64_t>(name);
                }
            }
            if (best == 0) {
                return core::error_t{core::error_code_t::invalid_datetime_format,
                                     refusal("invalid value", format_.nodes()[index].keyword->text)};
            }
            at_ += best;
            return core::error_t::no_error();
        }

        core::error_t set(size_t index, int64_t value, int64_t* target) const {
            if (*target != 0 && *target != value) {
                return core::error_t{core::error_code_t::invalid_datetime_format,
                                     refusal("conflicting values", format_.nodes()[index].keyword->text)};
            }
            *target = value;
            return core::error_t::no_error();
        }

        core::error_t read_year(size_t index, int64_t width, read_fields_t* fields) {
            int64_t digits = 0;
            int64_t year = 0;
            RETURN_IF_ERROR(read_number(index, width, &year, &digits));
            if (width < 4 && digits < 4) {
                year = complete_year(year);
            }
            fields->year_digits = static_cast<int>(width);
            return set(index, year, &fields->year);
        }

        core::error_t read_field(size_t index, read_fields_t* fields) {
            const auto& node = format_.nodes()[index];
            const auto field = node.keyword->field;
            if (const auto calendar = calendar_of(field); calendar != calendar_t::any) {
                if (fields->calendar != calendar_t::any && fields->calendar != calendar) {
                    return core::error_t{
                        core::error_code_t::invalid_datetime_format,
                        std::pmr::string{"invalid combination of date conventions: do not mix Gregorian and ISO week "
                                         "date conventions in a formatting template",
                                         resource_}};
                }
                fields->calendar = calendar;
            }
            int64_t value = 0;
            switch (field) {
                case field_t::meridiem:
                case field_t::meridiem_dotted: {
                    constexpr std::array<std::string_view, 2> plain{"AM", "PM"};
                    constexpr std::array<std::string_view, 2> dotted{"A.M.", "P.M."};
                    RETURN_IF_ERROR(read_name(index, field == field_t::meridiem ? plain : dotted, 4, &value));
                    fields->afternoon = value == 1;
                    fields->clock12 = true;
                    return core::error_t::no_error();
                }
                case field_t::era:
                case field_t::era_dotted: {
                    constexpr std::array<std::string_view, 2> plain{"AD", "BC"};
                    constexpr std::array<std::string_view, 2> dotted{"A.D.", "B.C."};
                    RETURN_IF_ERROR(read_name(index, field == field_t::era ? plain : dotted, 4, &value));
                    fields->before_christ = value == 1;
                    return core::error_t::no_error();
                }
                case field_t::hour12:
                    fields->clock12 = true;
                    return read_number(index, 2, &fields->hour);
                case field_t::hour24:
                    return read_number(index, 2, &fields->hour);
                case field_t::minute:
                    return read_number(index, 2, &fields->minute);
                case field_t::second:
                    return read_number(index, 2, &fields->second);
                case field_t::milliseconds: {
                    // "5" is 500 milliseconds.
                    int64_t digits = 0;
                    RETURN_IF_ERROR(read_number(index, 3, &value, &digits));
                    return set(index, value * (digits == 1 ? 100 : digits == 2 ? 10 : 1), &fields->milliseconds);
                }
                case field_t::fraction:
                case field_t::microseconds: {
                    const int64_t width = field == field_t::fraction ? node.keyword->digits : 6;
                    int64_t digits = 0;
                    RETURN_IF_ERROR(read_number(index, width, &value, &digits));
                    for (; digits < 6; ++digits) {
                        value *= 10;
                    }
                    return set(index, value, &fields->microseconds);
                }
                case field_t::second_of_day:
                    return read_number(index, static_cast<int64_t>(node.keyword->text.size()), &fields->second_of_day);
                case field_t::zone:
                    return core::error_t{
                        core::error_code_t::unimplemented_yet,
                        std::pmr::string{"formatting field \"TZ\" is only supported in to_char", resource_}};
                case field_t::zone_offset:
                case field_t::zone_hour:
                    fields->has_zone = true;
                    if (text_[at_] == '+' || text_[at_] == '-' || text_[at_] == ' ') {
                        fields->zone_sign = text_[at_] == '-' ? -1 : 1;
                        ++at_;
                    } else {
                        // A separator of the template may have taken the sign.
                        fields->zone_sign = extra_skipped_ > 0 && at_ > 0 && text_[at_ - 1] == '-' ? -1 : 1;
                    }
                    RETURN_IF_ERROR(read_number(index, 2, &fields->zone_hour));
                    if (field == field_t::zone_offset && at_ + 1 < text_.size() && text_[at_] == ':') {
                        ++at_;
                        return read_number(index, 2, &fields->zone_minute);
                    }
                    return core::error_t::no_error();
                case field_t::zone_minute:
                    fields->has_zone = true;
                    return read_number(index, 2, &fields->zone_minute);
                case field_t::month_name:
                    RETURN_IF_ERROR(read_name(index, month_names, std::string_view::npos, &value));
                    return set(index, value + 1, &fields->month);
                case field_t::month_short:
                    RETURN_IF_ERROR(read_name(index, month_names, 3, &value));
                    return set(index, value + 1, &fields->month);
                case field_t::month:
                    return read_number(index, 2, &fields->month);
                case field_t::month_roman:
                    RETURN_IF_ERROR(read_name(index, roman_months, std::string_view::npos, &value));
                    return set(index, value + 1, &fields->month);
                case field_t::day_name:
                    RETURN_IF_ERROR(read_name(index, day_names, std::string_view::npos, &value));
                    return set(index, value + 1, &fields->day_of_week);
                case field_t::day_short:
                    RETURN_IF_ERROR(read_name(index, day_names, 3, &value));
                    return set(index, value + 1, &fields->day_of_week);
                case field_t::day_of_year:
                case field_t::iso_day_of_year:
                    return read_number(index, 3, &fields->day_of_year);
                case field_t::day_of_month:
                    return read_number(index, 2, &fields->day);
                case field_t::day_of_week:
                case field_t::iso_day_of_week:
                    return read_number(index, 1, &fields->day_of_week);
                case field_t::week_of_year:
                case field_t::iso_week:
                    return read_number(index, 2, &fields->week);
                case field_t::week_of_month:
                    return read_number(index, 1, &fields->week_of_month);
                case field_t::quarter:
                    // Names no date.
                    return read_number(index, 1, &value);
                case field_t::century:
                    return read_number(index, 2, &fields->century);
                case field_t::year_comma: {
                    int64_t thousands = 0;
                    while (at_ < text_.size() && is_digit(text_[at_]) && thousands < 1000) {
                        thousands = thousands * 10 + (text_[at_++] - '0');
                    }
                    if (at_ + 3 >= text_.size() || text_[at_] != ',' || !is_digit(text_[at_ + 1]) ||
                        !is_digit(text_[at_ + 2]) || !is_digit(text_[at_ + 3])) {
                        return core::error_t{core::error_code_t::invalid_datetime_format,
                                             refusal("invalid value", node.keyword->text)};
                    }
                    for (size_t digit = 1; digit <= 3; ++digit) {
                        value = value * 10 + (text_[at_ + digit] - '0');
                    }
                    at_ += 4;
                    fields->year_digits = 4;
                    return set(index, thousands * 1000 + value, &fields->year);
                }
                case field_t::year:
                case field_t::iso_year:
                    return read_year(index, 4, fields);
                case field_t::year3:
                case field_t::iso_year3:
                    return read_year(index, 3, fields);
                case field_t::year2:
                case field_t::iso_year2:
                    return read_year(index, 2, fields);
                case field_t::year1:
                case field_t::iso_year1:
                    return read_year(index, 1, fields);
                case field_t::julian:
                    return read_number(index, 1, &fields->julian);
                case field_t::exact:
                    return core::error_t::no_error();
            }
            return core::error_t::no_error();
        }

        std::pmr::memory_resource* resource_;
        const datetime_template_t& format_;
        std::string_view text_;
        size_t at_{0};
        // The spaces and separators passed over, more than the template has.
        int64_t extra_skipped_{0};
    };

    // The day and the time of day the fields name: do_to_timestamp.
    core::error_t
    resolve_fields(std::pmr::memory_resource* resource, read_fields_t fields, absl::CivilDay* day, int64_t* time) {
        const auto out_of_range = [resource] {
            return core::error_t{core::error_code_t::invalid_datetime_format,
                                 std::pmr::string{"date/time field value out of range", resource}};
        };
        if (fields.second_of_day != 0) {
            const auto unless_read = [](int64_t value, int64_t* field) {
                if (*field == 0) {
                    *field = value;
                }
            };
            unless_read(fields.second_of_day / 3600, &fields.hour);
            unless_read(fields.second_of_day % 3600 / 60, &fields.minute);
            unless_read(fields.second_of_day % 60, &fields.second);
        }
        if (fields.clock12) {
            if (fields.hour < 1 || fields.hour > 12) {
                return core::error_t{core::error_code_t::invalid_datetime_format,
                                     std::pmr::string{"hour is invalid for the 12-hour clock", resource}};
            }
            if (fields.afternoon && fields.hour < 12) {
                fields.hour += 12;
            } else if (!fields.afternoon && fields.hour == 12) {
                fields.hour = 0;
            }
        }
        // Astronomical: 0 is 1 BC.
        int64_t year = 0;
        if (fields.year != 0) {
            year = fields.year;
            if (fields.century != 0 && fields.year_digits <= 2) {
                const int64_t century = fields.before_christ ? -fields.century : fields.century;
                year = fields.year % 100;
                if (year != 0) {
                    year = century >= 0 ? year + (century - 1) * 100 : (century + 1) * 100 - year + 1;
                } else {
                    year = century * 100 + (century >= 0 ? 0 : 1);
                }
            } else {
                if (fields.before_christ) {
                    year = -year;
                }
                if (year < 0) {
                    ++year;
                }
            }
        } else if (fields.century != 0) {
            const int64_t century = fields.before_christ ? -fields.century : fields.century;
            year = century >= 0 ? (century - 1) * 100 + 1 : century * 100 + 1;
        }
        if (year < first_year || year > last_year) {
            return out_of_range();
        }
        int64_t month = 1;
        int64_t day_of_month = 1;
        bool resolved = false;
        if (fields.julian != 0) {
            *day = epoch_day + (fields.julian - julian_epoch_day);
            year = day->year();
            month = day->month();
            day_of_month = day->day();
        }
        if (fields.week != 0) {
            if (fields.calendar == calendar_t::iso) {
                if (fields.week < 1 || fields.week > 53 || fields.day_of_week < 0 || fields.day_of_week > 7) {
                    return out_of_range();
                }
                *day = monday_of(year, fields.week) + (fields.day_of_week != 0 ? fields.day_of_week - 1 : 0);
                resolved = true;
            } else {
                fields.day_of_year = (fields.week - 1) * 7 + 1;
            }
        }
        if (fields.week_of_month != 0) {
            fields.day = (fields.week_of_month - 1) * 7 + 1;
        }
        if (fields.day != 0) {
            day_of_month = fields.day;
        }
        if (fields.month != 0) {
            month = fields.month;
        }
        if (!resolved && fields.day_of_year != 0 && (month <= 1 || day_of_month <= 1)) {
            if (year == 0 && !fields.before_christ) {
                return core::error_t{
                    core::error_code_t::invalid_datetime_format,
                    std::pmr::string{"cannot calculate day of year without year information", resource}};
            }
            const bool iso = fields.calendar == calendar_t::iso;
            const absl::CivilDay first = iso ? monday_of(year, 1) : absl::CivilDay{year, 1, 1};
            if (fields.day_of_year < 1 || fields.day_of_year > (iso ? 371 : 366)) {
                return out_of_range();
            }
            *day = first + (fields.day_of_year - 1);
            if (iso) {
                resolved = true;
            } else if (day->year() != year) {
                return out_of_range();
            } else {
                month = month <= 1 ? day->month() : month;
                day_of_month = day_of_month <= 1 ? day->day() : day_of_month;
            }
        }
        if (!resolved) {
            if (month < 1 || month > 12 || day_of_month < 1 || day_of_month > 31) {
                return out_of_range();
            }
            *day = absl::CivilDay{year, month, day_of_month};
            if (day->month() != month) {
                return out_of_range();
            }
        }
        if (day->year() < first_year || day->year() > last_year) {
            return out_of_range();
        }
        const int64_t fraction = fields.milliseconds * 1000 + fields.microseconds;
        if (fields.hour < 0 || fields.hour >= 24 || fields.minute < 0 || fields.minute >= 60 || fields.second < 0 ||
            fields.second >= 60 || fraction < 0 || fraction >= micros_per_second || fields.zone_hour < 0 ||
            fields.zone_hour > 15 || fields.zone_minute < 0 || fields.zone_minute >= 60) {
            return out_of_range();
        }
        *time = fields.hour * micros_per_hour + fields.minute * micros_per_minute + fields.second * micros_per_second +
                fraction;
        return core::error_t::no_error();
    }

    // ── to_number ────────────────────────────────────────────────────────────────────────────────────────────

    constexpr uint8_t number_scale = 10;

    int64_t roman_value(char symbol) noexcept {
        switch (raised(symbol)) {
            case 'I':
                return 1;
            case 'V':
                return 5;
            case 'X':
                return 10;
            case 'L':
                return 50;
            case 'C':
                return 100;
            case 'D':
                return 500;
            case 'M':
                return 1000;
            default:
                return 0;
        }
    }

    bool read_roman(std::string_view text, int64_t* value) {
        size_t begin = 0;
        while (begin < text.size() && is_space(text[begin])) {
            ++begin;
        }
        size_t end = begin;
        std::string canonical;
        while (end < text.size() && roman_value(text[end]) != 0) {
            canonical.push_back(raised(text[end]));
            ++end;
        }
        int64_t total = 0;
        for (size_t index = 0; index < canonical.size(); ++index) {
            const auto current = roman_value(canonical[index]);
            const auto next = index + 1 < canonical.size() ? roman_value(canonical[index + 1]) : 0;
            total += current < next ? -current : current;
        }
        if (canonical.empty() || total < 1 || total > 3999 || roman_text(total) != canonical) {
            return false;
        }
        *value = total;
        return true;
    }

    // NUM_processor and NUM_numpart_from_char: every place of the template takes a character of the text, a digit or
    // not.
    class number_reader_t {
    public:
        number_reader_t(const number_template_t& format, std::string_view text)
            : format_(format)
            , text_(text) {}

        // False when the text has no digit for the template.
        bool read(decimal_digits_t* number) {
            const auto& shape = format_.shape();
            for (const auto& node : format_.nodes()) {
                if (at_ >= text_.size()) {
                    break;
                }
                switch (node.key) {
                    case number_key_t::nine:
                    case number_key_t::zero:
                    case number_key_t::point:
                    case number_key_t::locale_point:
                        read_place(shape, node.key, number);
                        ++at_;
                        break;
                    case number_key_t::comma:
                    case number_key_t::group:
                        if (!shape.fill && text_[at_] == ',') {
                            ++at_;
                        }
                        break;
                    case number_key_t::currency:
                        skip_other(1);
                        break;
                    case number_key_t::minus:
                        read_sign_or_skip(text_[at_] == '-');
                        break;
                    case number_key_t::plus:
                        read_sign_or_skip(text_[at_] == '+');
                        break;
                    case number_key_t::sign_either:
                        read_sign_or_skip(text_[at_] == '-' || text_[at_] == '+');
                        break;
                    case number_key_t::ordinal:
                        if (sign_ != '-' && !shape.decimal) {
                            skip_other(2);
                        }
                        break;
                    case number_key_t::literal:
                        at_ += character_length_at(text_, at_);
                        break;
                    case number_key_t::sign:
                    case number_key_t::bracket:
                    case number_key_t::blank:
                    case number_key_t::fill:
                    case number_key_t::multiply:
                    case number_key_t::roman:
                    case number_key_t::exponent:
                        break;
                }
            }
            number->negative = sign_ == '-';
            number->scale += shape.multi;
            return !number->digits.empty();
        }

    private:
        static bool is_number_symbol(char symbol) noexcept {
            return is_digit(symbol) || symbol == '.' || symbol == ',' || symbol == '-' || symbol == '+';
        }

        void skip_other(int characters) {
            for (; characters > 0 && at_ < text_.size() && !is_number_symbol(text_[at_]); --characters) {
                at_ += character_length_at(text_, at_);
            }
        }

        void read_sign_or_skip(bool is_sign) {
            if (is_sign) {
                sign_ = text_[at_];
                ++at_;
            } else {
                skip_other(1);
            }
        }

        // Leaves `at_` at the character the place takes, the last one read.
        void read_place(const number_shape_t& shape, number_key_t key, decimal_digits_t* number) {
            if (text_[at_] == ' ') {
                ++at_;
            }
            if (at_ >= text_.size()) {
                return;
            }
            if (sign_ == ' ' && (key == number_key_t::zero || key == number_key_t::nine) && number->digits.empty()) {
                const bool bracket = shape.bracket && text_[at_] == '<' &&
                                     !(shape.locale_sign && shape.sign_place == sign_place_t::before);
                if (bracket || text_[at_] == '-' || text_[at_] == '+') {
                    sign_ = text_[at_] == '+' ? '+' : '-';
                    ++at_;
                }
            }
            if (at_ >= text_.size()) {
                return;
            }
            bool is_read = false;
            if (is_digit(text_[at_])) {
                if (in_fraction_ && number->scale == shape.post) {
                    return;
                }
                number->digits.push_back(text_[at_]);
                number->scale += in_fraction_ ? 1 : 0;
                is_read = true;
            } else if (shape.decimal && !in_fraction_ && text_[at_] == '.') {
                in_fraction_ = true;
                is_read = true;
            }
            if (sign_ != ' ' || number->digits.empty()) {
                return;
            }
            // The sign behind the last digit.
            if (shape.locale_sign && is_read) {
                if (at_ + 1 < text_.size() && (text_[at_ + 1] == '-' || text_[at_ + 1] == '+')) {
                    ++at_;
                    sign_ = text_[at_];
                }
            } else if (!is_read && !shape.locale_sign && (shape.plus || shape.minus) &&
                       (text_[at_] == '-' || text_[at_] == '+')) {
                sign_ = text_[at_];
            }
        }

        const number_template_t& format_;
        std::string_view text_;
        size_t at_{0};
        char sign_{' '};
        bool in_fraction_{false};
    };

    // ── Kernels ──────────────────────────────────────────────────────────────────────────────────────────────

    core::error_t no_settings(std::pmr::memory_resource* resource) {
        return core::error_t{
            core::error_code_t::internal_error,
            std::pmr::string{"a session-zone function ran without the statement's settings", resource}};
    }

    core::error_t too_long(std::pmr::memory_resource* resource) {
        return core::error_t{core::error_code_t::program_limit_exceeded,
                             std::pmr::string{"requested length too large", resource}};
    }

    moment_t moment_at(const vector_t& values, logical_type type, uint64_t row, const core::date::time_zone_t& zone) {
        switch (type) {
            case logical_type::DATE: {
                auto moment = moment_of(int64_t{values.data<core::date::date_t>()[row].value.count()} * micros_per_day);
                moment.has_zone = true;
                moment.offset =
                    zone
                        .offset_of_local(core::date::timestamp_t{core::date::microseconds{
                            int64_t{values.data<core::date::date_t>()[row].value.count()} * micros_per_day}})
                        .count();
                return moment;
            }
            case logical_type::TIME: {
                core::date::interval_t interval;
                interval.time = values.data<core::date::time_t>()[row].value;
                return moment_of(interval);
            }
            case logical_type::TIMESTAMP:
                return moment_of(values.data<core::date::timestamp_t>()[row].value.count());
            case logical_type::TIMESTAMP_TZ: {
                const auto instant = values.data<core::date::timestamptz_t>()[row];
                auto moment = moment_of(zone.to_local(instant).value.count());
                moment.has_zone = true;
                moment.offset = zone.offset_at(instant).count();
                return moment;
            }
            default:
                return moment_of(values.get_value<core::date::interval_t>(row));
        }
    }

    core::error_t to_char_moment(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* settings = ctx.exec_context().settings();
        if (settings == nullptr) {
            return no_settings(resource);
        }
        const auto& values = inputs.data[0];
        const auto type = values.type().type();
        const auto* formats = inputs.data[1].data<std::string_view>();
        datetime_template_t format{resource};
        std::pmr::string text{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            format.load(formats[row]);
            auto moment = moment_at(values, type, row, settings->timezone_offset);
            RETURN_IF_ERROR(format_moment(resource, format, moment, &text));
            if (text.size() > max_text_size) {
                return too_long(resource);
            }
            output.set_value(row, std::string_view{text});
            return core::error_t::no_error();
        });
    }

    void load_integer(const vector_t& values, logical_type type, uint64_t row, decimal_digits_t* number) {
        const auto assign_unsigned = [number](uint128_t value) {
            number->negative = false;
            assign_digits(value, &number->digits);
        };
        switch (type) {
            case logical_type::TINYINT:
                assign_signed(int128_t{static_cast<int64_t>(values.data<int8_t>()[row])}, number);
                break;
            case logical_type::SMALLINT:
                assign_signed(int128_t{static_cast<int64_t>(values.data<int16_t>()[row])}, number);
                break;
            case logical_type::INTEGER:
                assign_signed(int128_t{static_cast<int64_t>(values.data<int32_t>()[row])}, number);
                break;
            case logical_type::BIGINT:
                assign_signed(int128_t{values.data<int64_t>()[row]}, number);
                break;
            case logical_type::HUGEINT:
                assign_signed(values.data<int128_t>()[row], number);
                break;
            case logical_type::UTINYINT:
                assign_unsigned(uint128_t{static_cast<uint64_t>(values.data<uint8_t>()[row])});
                break;
            case logical_type::USMALLINT:
                assign_unsigned(uint128_t{static_cast<uint64_t>(values.data<uint16_t>()[row])});
                break;
            case logical_type::UINTEGER:
                assign_unsigned(uint128_t{static_cast<uint64_t>(values.data<uint32_t>()[row])});
                break;
            case logical_type::UBIGINT:
                assign_unsigned(uint128_t{values.data<uint64_t>()[row]});
                break;
            default:
                assign_unsigned(values.data<uint128_t>()[row]);
                break;
        }
    }

    void load_decimal(const vector_t& values, uint64_t row, decimal_digits_t* number) {
        const auto stored_as = values.type().to_physical_type();
        int128_t raw{0};
        switch (stored_as) {
            case physical_type::INT16:
                raw = int128_t{static_cast<int64_t>(values.data<int16_t>()[row])};
                break;
            case physical_type::INT32:
                raw = int128_t{static_cast<int64_t>(values.data<int32_t>()[row])};
                break;
            case physical_type::INT64:
                raw = int128_t{values.data<int64_t>()[row]};
                break;
            default:
                raw = values.data<int128_t>()[row];
                break;
        }
        number->scale = values.type().extension_as<decimal_logical_type_extension>()->scale();
        number->finite = !decimal_special::is_special(stored_as, raw);
        assign_signed(raw, number);
    }

    core::error_t to_char_number(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto& values = inputs.data[0];
        const auto type = values.type().type();
        const auto* formats = inputs.data[1].data<std::string_view>();
        number_template_t format{resource};
        std::pmr::string text{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            RETURN_IF_ERROR(format.load(formats[row]));
            decimal_digits_t number;
            switch (type) {
                case logical_type::FLOAT:
                    format_floating(format, static_cast<double>(values.data<float>()[row]), FLT_DIG, &text);
                    break;
                case logical_type::DOUBLE:
                    format_floating(format, values.data<double>()[row], DBL_DIG, &text);
                    break;
                case logical_type::DECIMAL:
                    load_decimal(values, row, &number);
                    format_digits(format, number, &text);
                    break;
                default:
                    load_integer(values, type, row, &number);
                    format_digits(format, number, &text);
                    break;
            }
            if (text.size() > max_text_size) {
                return too_long(resource);
            }
            output.set_value(row, std::string_view{text});
            return core::error_t::no_error();
        });
    }

    core::error_t vector_to_char(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        switch (inputs.data[0].type().type()) {
            case logical_type::NA:
                return for_each_strict(inputs, output, [](uint64_t) {});
            case logical_type::DATE:
            case logical_type::TIME:
            case logical_type::TIMESTAMP:
            case logical_type::TIMESTAMP_TZ:
            case logical_type::INTERVAL:
                return to_char_moment(ctx, inputs, output);
            default:
                return to_char_number(ctx, inputs, output);
        }
    }

    template<bool to_date>
    core::error_t vector_to_moment(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* settings = ctx.exec_context().settings();
        if (!to_date && settings == nullptr) {
            return no_settings(resource);
        }
        const auto* texts = inputs.data[0].data<std::string_view>();
        const auto* formats = inputs.data[1].data<std::string_view>();
        datetime_template_t format{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            format.load(formats[row]);
            read_fields_t fields;
            RETURN_IF_ERROR(moment_reader_t(resource, format, texts[row]).read(&fields));
            absl::CivilDay day;
            int64_t time = 0;
            RETURN_IF_ERROR(resolve_fields(resource, fields, &day, &time));
            const int64_t days = day - epoch_day;
            if constexpr (to_date) {
                output.data<core::date::date_t>()[row] =
                    core::date::date_t{core::date::days{static_cast<int32_t>(days)}};
            } else {
                const core::date::microseconds local{days * micros_per_day + time};
                if (fields.has_zone) {
                    const int64_t offset = fields.zone_sign * (fields.zone_hour * micros_per_hour +
                                                               fields.zone_minute * micros_per_minute);
                    output.data<core::date::timestamptz_t>()[row] =
                        core::date::timestamptz_t{local - core::date::microseconds{offset}};
                } else {
                    output.data<core::date::timestamptz_t>()[row] =
                        settings->timezone_offset.to_utc(core::date::timestamp_t{local});
                }
            }
            return core::error_t::no_error();
        });
    }

    core::error_t vector_to_number(kernel_context& ctx, const data_chunk_t& inputs, vector_t& output) {
        auto* resource = ctx.exec_context().resource();
        const auto* texts = inputs.data[0].data<std::string_view>();
        const auto* formats = inputs.data[1].data<std::string_view>();
        auto* destination = output.data<int128_t>();
        number_template_t format{resource};
        return for_each_strict(inputs, output, [&](uint64_t row) -> core::error_t {
            RETURN_IF_ERROR(format.load(formats[row]));
            if (format.shape().exponent) {
                return core::error_t{core::error_code_t::unimplemented_yet,
                                     std::pmr::string{"\"EEEE\" not supported for input", resource}};
            }
            decimal_digits_t number;
            int64_t roman = 0;
            bool read = false;
            if (format.shape().roman) {
                read = read_roman(texts[row], &roman);
                assign_signed(int128_t{roman}, &number);
            } else {
                read = number_reader_t(format, texts[row]).read(&number);
            }
            if (!read) {
                std::pmr::string message{"invalid input for to_number: \"", resource};
                message.append(texts[row]);
                message.push_back('"');
                return core::error_t{core::error_code_t::invalid_text_representation, std::move(message)};
            }
            auto digits = rounded_text(number, number_scale);
            std::erase(digits, '.');
            digits.erase(0, std::min(digits.find_first_not_of('0'), digits.size()));
            if (digits.size() > DECIMAL_MAX_WIDTH) {
                return core::error_t{core::error_code_t::numeric_value_out_of_range,
                                     std::pmr::string{"to_number: value out of range", resource}};
            }
            int128_t raw{0};
            for (const char digit : digits) {
                raw = raw * 10 + (digit - '0');
            }
            destination[row] = number.negative ? -raw : raw;
            return core::error_t::no_error();
        });
    }

    core::result_wrapper_t<complex_logical_type> read_number_type(std::pmr::memory_resource* resource,
                                                                  const std::pmr::vector<complex_logical_type>&) {
        return complex_logical_type::create_decimal(resource, DECIMAL_MAX_WIDTH, number_scale);
    }

    void add_formatting(function_registry_t& registry,
                        std::string_view name,
                        std::string_view short_doc,
                        std::string_view syntax,
                        volatility_t volatility,
                        parameter_type value,
                        output_type result,
                        vector_exec_fn exec) {
        auto* resource = registry.resource();
        function_doc doc{resource, short_doc, syntax, {"value", "format"}, false};
        auto fn = core::pmr::make_polymorphic_unique<vector_function>(resource,
                                                                      name,
                                                                      arity::binary(),
                                                                      doc,
                                                                      /*available_kernel_slots=*/size_t{1},
                                                                      volatility);
        kernel_signature_t sig(
            function_type_t::vector,
            std::pmr::vector<parameter_type>({std::move(value), parameter_type::exact(logical_type::TEXT)}, resource),
            std::pmr::vector<output_type>({std::move(result)}, resource));
        [[maybe_unused]] const auto added = fn->add_kernel(resource, vector_kernel{std::move(sig), exec});
        assert(!added.contains_error() && "formatting kernel must fit the declared slots and arity");
        registry.add_builtin(std::move(fn));
    }

} // namespace

namespace components::compute {

    // WARNING: uids must mirror the DEFAULT_FUNCTIONS entries to_char (179) .. to_number (182).
    void register_formatting_functions(function_registry_t& r) {
        std::pmr::vector<complex_logical_type> formatted(r.resource());
        for (const auto type : {logical_type::TINYINT,
                                logical_type::SMALLINT,
                                logical_type::INTEGER,
                                logical_type::BIGINT,
                                logical_type::HUGEINT,
                                logical_type::UTINYINT,
                                logical_type::USMALLINT,
                                logical_type::UINTEGER,
                                logical_type::UBIGINT,
                                logical_type::UHUGEINT,
                                logical_type::FLOAT,
                                logical_type::DOUBLE,
                                logical_type::DECIMAL,
                                logical_type::DATE,
                                logical_type::TIME,
                                logical_type::TIMESTAMP,
                                logical_type::TIMESTAMP_TZ,
                                logical_type::INTERVAL}) {
            formatted.emplace_back(type);
        }
        const auto text = parameter_type::exact(logical_type::TEXT);
        add_formatting(r,
                       "to_char",
                       "A number, a date, a time, a timestamp or an interval as text",
                       "to_char(value, format) -> text; PostgreSQL's templates",
                       volatility_t::stable,
                       parameter_type::variable(0, std::move(formatted)),
                       output_type::fixed(logical_type::TEXT),
                       vector_to_char);
        add_formatting(r,
                       "to_date",
                       "A date of its text",
                       "to_date(text, format) -> date; PostgreSQL's templates",
                       volatility_t::immutable,
                       text,
                       output_type::fixed(logical_type::DATE),
                       vector_to_moment<true>);
        add_formatting(r,
                       "to_timestamp",
                       "An instant of its text, in the session's time zone unless the text names an offset",
                       "to_timestamp(text, format) -> timestamptz; PostgreSQL's templates",
                       volatility_t::stable,
                       text,
                       output_type::fixed(logical_type::TIMESTAMP_TZ),
                       vector_to_moment<false>);
        add_formatting(r,
                       "to_number",
                       "A number of its text",
                       "to_number(text, format) -> decimal(38, 10); PostgreSQL's templates",
                       volatility_t::immutable,
                       text,
                       output_type::computed(&read_number_type),
                       vector_to_number);
    }

} // namespace components::compute
