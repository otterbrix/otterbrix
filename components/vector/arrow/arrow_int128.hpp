#pragma once

#include <components/types/types.hpp>

#include <string>

namespace components::vector::arrow {

    // Arrow has no 128-bit integer: one travels as decimal128(38, 0), and the field metadata names the type it was.
    inline constexpr const char* ARROW_INT128_FORMAT = "d:38,0";
    inline constexpr const char* ARROW_INT128_TYPE_KEY = "otterbrix:type";
    inline constexpr const char* ARROW_HUGEINT_NAME = "hugeint";
    inline constexpr const char* ARROW_UHUGEINT_NAME = "uhugeint";

    // INVALID when the name is neither of the two above.
    [[nodiscard]] types::logical_type int128_type_from_name(const std::string& name) noexcept;

    // Whether the value has at most the 38 digits the decimal holds.
    [[nodiscard]] bool fits_arrow_decimal(types::int128_t value) noexcept;
    [[nodiscard]] bool fits_arrow_decimal(types::uint128_t value) noexcept;

} // namespace components::vector::arrow
