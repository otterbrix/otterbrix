#pragma once

#include <components/types/types.hpp>

namespace components::vector::arrow {

    // The canonical extension type "arrow.uuid": the 16 bytes in the order the text spells them.
    inline constexpr const char* ARROW_UUID_EXTENSION = "arrow.uuid";
    inline constexpr const char* ARROW_UUID_FORMAT = "w:16";

    // Between the number a UUID is stored as and one with those bytes in memory; its own inverse.
    [[nodiscard]] types::uint128_t swap_uuid_bytes(types::uint128_t value) noexcept;

} // namespace components::vector::arrow
