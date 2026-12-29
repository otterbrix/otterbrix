#include "sql_mode.hpp"

#include <algorithm>
#include <array>
#include <cctype>

namespace components::catalog {

    namespace {

        struct named_mode_t {
            std::string_view name;
            uint32_t flags;
        };

        constexpr uint32_t bit(sql_mode_flag flag) { return static_cast<uint32_t>(flag); }

        constexpr uint32_t strict_modes =
            bit(sql_mode_flag::strict_trans_tables) | bit(sql_mode_flag::strict_all_tables);

        // In the order MySQL shows them.
        constexpr std::array<named_mode_t, 13> single_modes{
            named_mode_t{"REAL_AS_FLOAT", bit(sql_mode_flag::real_as_float)},
            named_mode_t{"PIPES_AS_CONCAT", bit(sql_mode_flag::pipes_as_concat)},
            named_mode_t{"ANSI_QUOTES", bit(sql_mode_flag::ansi_quotes)},
            named_mode_t{"IGNORE_SPACE", bit(sql_mode_flag::ignore_space)},
            named_mode_t{"ONLY_FULL_GROUP_BY", bit(sql_mode_flag::only_full_group_by)},
            named_mode_t{"NO_AUTO_VALUE_ON_ZERO", bit(sql_mode_flag::no_auto_value_on_zero)},
            named_mode_t{"NO_BACKSLASH_ESCAPES", bit(sql_mode_flag::no_backslash_escapes)},
            named_mode_t{"STRICT_TRANS_TABLES", bit(sql_mode_flag::strict_trans_tables)},
            named_mode_t{"STRICT_ALL_TABLES", bit(sql_mode_flag::strict_all_tables)},
            named_mode_t{"NO_ZERO_IN_DATE", bit(sql_mode_flag::no_zero_in_date)},
            named_mode_t{"NO_ZERO_DATE", bit(sql_mode_flag::no_zero_date)},
            named_mode_t{"ERROR_FOR_DIVISION_BY_ZERO", bit(sql_mode_flag::error_for_division_by_zero)},
            named_mode_t{"NO_ENGINE_SUBSTITUTION", bit(sql_mode_flag::no_engine_substitution)}};

        constexpr std::array<named_mode_t, 2> combined_modes{
            named_mode_t{"ANSI",
                         bit(sql_mode_flag::real_as_float) | bit(sql_mode_flag::pipes_as_concat) |
                             bit(sql_mode_flag::ansi_quotes) | bit(sql_mode_flag::ignore_space) |
                             bit(sql_mode_flag::only_full_group_by)},
            named_mode_t{"TRADITIONAL",
                         strict_modes | bit(sql_mode_flag::no_zero_in_date) | bit(sql_mode_flag::no_zero_date) |
                             bit(sql_mode_flag::error_for_division_by_zero) |
                             bit(sql_mode_flag::no_engine_substitution)}};

        std::string_view trimmed(std::string_view text) {
            while (!text.empty() && std::isspace(static_cast<unsigned char>(text.front()))) {
                text.remove_prefix(1);
            }
            while (!text.empty() && std::isspace(static_cast<unsigned char>(text.back()))) {
                text.remove_suffix(1);
            }
            return text;
        }

        bool same_name(std::string_view written, std::string_view name) {
            return std::equal(written.begin(), written.end(), name.begin(), name.end(), [](char left, char right) {
                return std::toupper(static_cast<unsigned char>(left)) == right;
            });
        }

        // 0 when the engine has no such mode.
        uint32_t flags_of(std::string_view written) {
            for (const auto& mode : single_modes) {
                if (same_name(written, mode.name)) {
                    return mode.flags;
                }
            }
            for (const auto& mode : combined_modes) {
                if (same_name(written, mode.name)) {
                    return mode.flags;
                }
            }
            return 0;
        }

    } // namespace

    std::pmr::string sql_mode_t::to_string(std::pmr::memory_resource* resource) const {
        std::pmr::string text{resource};
        for (const auto& mode : single_modes) {
            if ((flags & mode.flags) == 0) {
                continue;
            }
            if (!text.empty()) {
                text += ',';
            }
            text += mode.name;
        }
        return text;
    }

    core::result_wrapper_t<sql_mode_t> parse_sql_mode(std::string_view raw, std::pmr::memory_resource* resource) {
        sql_mode_t parsed;
        parsed.flags = 0;
        auto rest = raw;
        while (!rest.empty()) {
            const auto comma = rest.find(',');
            const auto written = trimmed(rest.substr(0, comma));
            rest = comma == std::string_view::npos ? std::string_view{} : rest.substr(comma + 1);
            if (written.empty()) {
                continue;
            }
            const auto flags = flags_of(written);
            if (flags == 0) {
                std::pmr::string message{"sql_mode '", resource};
                message += written;
                message += "' is not supported";
                return core::error_t(core::error_code_t::unimplemented_yet, std::move(message));
            }
            parsed.flags |= flags;
        }
        if ((parsed.flags & strict_modes) == 0) {
            return core::error_t(core::error_code_t::unimplemented_yet,
                                 std::pmr::string{"sql_mode without STRICT_TRANS_TABLES or STRICT_ALL_TABLES is not "
                                                  "supported: a value that does not fit its column is always refused",
                                                  resource});
        }
        return parsed;
    }

} // namespace components::catalog
