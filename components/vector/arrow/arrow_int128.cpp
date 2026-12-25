#include "arrow_int128.hpp"

#include <components/types/operations_helper.hpp>

namespace components::vector::arrow {

    types::logical_type int128_type_from_name(const std::string& name) noexcept {
        if (name == ARROW_HUGEINT_NAME) {
            return types::logical_type::HUGEINT;
        }
        if (name == ARROW_UHUGEINT_NAME) {
            return types::logical_type::UHUGEINT;
        }
        return types::logical_type::INVALID;
    }

    bool fits_arrow_decimal(types::int128_t value) noexcept {
        const auto limit = types::POWERS_OF_TEN[types::DECIMAL_MAX_WIDTH];
        return value > -limit && value < limit;
    }

    bool fits_arrow_decimal(types::uint128_t value) noexcept {
        return value < static_cast<types::uint128_t>(types::POWERS_OF_TEN[types::DECIMAL_MAX_WIDTH]);
    }

} // namespace components::vector::arrow
