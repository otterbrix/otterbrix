#pragma once

#include <core/result_wrapper.hpp>

#include <cstdint>
#include <memory_resource>
#include <string>
#include <string_view>

namespace components::catalog {

    // The modes of MySQL's sql_mode that name what the engine always does. The others would change what a statement
    // means, so they are refused.
    enum class sql_mode_flag : uint32_t
    {
        real_as_float = 1u << 0,
        pipes_as_concat = 1u << 1,
        ansi_quotes = 1u << 2,
        ignore_space = 1u << 3,
        only_full_group_by = 1u << 4,
        no_auto_value_on_zero = 1u << 5,
        no_backslash_escapes = 1u << 6,
        strict_trans_tables = 1u << 7,
        strict_all_tables = 1u << 8,
        no_zero_in_date = 1u << 9,
        no_zero_date = 1u << 10,
        error_for_division_by_zero = 1u << 11,
        no_engine_substitution = 1u << 12
    };

    struct sql_mode_t {
        // MySQL 8's default.
        uint32_t flags{static_cast<uint32_t>(sql_mode_flag::only_full_group_by) |
                       static_cast<uint32_t>(sql_mode_flag::strict_trans_tables) |
                       static_cast<uint32_t>(sql_mode_flag::no_zero_in_date) |
                       static_cast<uint32_t>(sql_mode_flag::no_zero_date) |
                       static_cast<uint32_t>(sql_mode_flag::error_for_division_by_zero) |
                       static_cast<uint32_t>(sql_mode_flag::no_engine_substitution)};

        [[nodiscard]] std::pmr::string to_string(std::pmr::memory_resource* resource) const;
    };

    // A comma-separated list of modes, in any case. ANSI and TRADITIONAL stand for the modes they combine. A list
    // without a strict mode asks for values to be adjusted instead of refused, which the engine never does.
    [[nodiscard]] core::result_wrapper_t<sql_mode_t> parse_sql_mode(std::string_view raw,
                                                                    std::pmr::memory_resource* resource);

} // namespace components::catalog
