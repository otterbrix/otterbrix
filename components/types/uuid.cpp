#include "uuid.hpp"

namespace components::types {

    namespace {
        constexpr size_t UUID_BYTES = 16;
        constexpr uint64_t VERSION_MASK = 0xF000;
        constexpr uint64_t VARIANT_MASK = uint64_t{0b11} << 62;
        constexpr uint64_t RFC_VARIANT = uint64_t{0b10} << 62;

        bool parse_hex_digit(char symbol, uint8_t* digit) noexcept {
            if (symbol >= '0' && symbol <= '9') {
                *digit = static_cast<uint8_t>(symbol - '0');
                return true;
            }
            if (symbol >= 'a' && symbol <= 'f') {
                *digit = static_cast<uint8_t>(symbol - 'a' + 10);
                return true;
            }
            if (symbol >= 'A' && symbol <= 'F') {
                *digit = static_cast<uint8_t>(symbol - 'A' + 10);
                return true;
            }
            return false;
        }

        uint128_t stamp(uint64_t high, uint64_t low, uint64_t version) noexcept {
            return absl::MakeUint128((high & ~VERSION_MASK) | (version << 12), (low & ~VARIANT_MASK) | RFC_VARIANT);
        }
    } // namespace

    bool parse_uuid(std::string_view text, uint128_t* value) noexcept {
        if (!text.empty() && text.front() == '{') {
            if (text.back() != '}') {
                return false;
            }
            text = text.substr(1, text.size() - 2);
        }
        uint128_t parsed = 0;
        for (size_t byte = 0; byte < UUID_BYTES; ++byte) {
            uint8_t high = 0;
            uint8_t low = 0;
            if (text.size() < 2 || !parse_hex_digit(text[0], &high) || !parse_hex_digit(text[1], &low)) {
                return false;
            }
            parsed = (parsed << 8) | uint128_t{static_cast<uint32_t>(high << 4 | low)};
            text.remove_prefix(2);
            if (byte % 2 == 1 && byte + 1 < UUID_BYTES && !text.empty() && text.front() == '-') {
                text.remove_prefix(1);
            }
        }
        if (!text.empty()) {
            return false;
        }
        *value = parsed;
        return true;
    }

    void write_uuid(uint128_t value, char* text) noexcept {
        static constexpr char digits[] = "0123456789abcdef";
        size_t at = 0;
        for (size_t byte = 0; byte < UUID_BYTES; ++byte) {
            if (byte == 4 || byte == 6 || byte == 8 || byte == 10) {
                text[at++] = '-';
            }
            const auto bits = static_cast<uint8_t>(value >> static_cast<int>((UUID_BYTES - 1 - byte) * 8));
            text[at++] = digits[bits >> 4];
            text[at++] = digits[bits & 0x0F];
        }
    }

    uint128_t make_uuid_v4(uint128_t random) noexcept {
        return stamp(absl::Uint128High64(random), absl::Uint128Low64(random), 4);
    }

    uint128_t make_uuid_v7(uint64_t unix_milliseconds, uint16_t sub_millisecond, uint64_t random) noexcept {
        return stamp((unix_milliseconds << 16) | (sub_millisecond & uint64_t{0x0FFF}), random, 7);
    }

    bool is_rfc_uuid(uint128_t value) noexcept { return (absl::Uint128Low64(value) & VARIANT_MASK) == RFC_VARIANT; }

    uint8_t uuid_version(uint128_t value) noexcept {
        return static_cast<uint8_t>((absl::Uint128High64(value) & VERSION_MASK) >> 12);
    }

} // namespace components::types
