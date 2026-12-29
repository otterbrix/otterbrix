#pragma once

#include "types.hpp"

#include <cstddef>
#include <cstdint>
#include <string_view>

namespace components::types {

    // A UUID is stored as the big-endian number its 16 bytes spell, so unsigned order is byte order.

    inline constexpr size_t UUID_TEXT_SIZE = 36;

    // PostgreSQL's uuid_in: 32 hex digits of either case, a hyphen allowed after any group of four, the whole
    // optionally in braces. Surrounding whitespace is refused.
    [[nodiscard]] bool parse_uuid(std::string_view text, uint128_t* value) noexcept;

    // Writes the UUID_TEXT_SIZE characters of the canonical form, without a terminator.
    void write_uuid(uint128_t value, char* text) noexcept;

    // RFC 9562 version 4: every bit but the version and the variant is taken from `random`.
    [[nodiscard]] uint128_t make_uuid_v4(uint128_t random) noexcept;

    // RFC 9562 version 7: 48 bits of unix milliseconds, `sub_millisecond` (12 bits, 1/4096 ms) in rand_a, and the
    // rest from `random`.
    [[nodiscard]] uint128_t
    make_uuid_v7(uint64_t unix_milliseconds, uint16_t sub_millisecond, uint64_t random) noexcept;

    // The variant RFC 9562 describes; the version and the timestamp of any other are meaningless.
    [[nodiscard]] bool is_rfc_uuid(uint128_t value) noexcept;
    [[nodiscard]] uint8_t uuid_version(uint128_t value) noexcept;

} // namespace components::types
