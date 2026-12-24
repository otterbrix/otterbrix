#include "arrow_uuid.hpp"

#include <bit>

namespace components::vector::arrow {

    static_assert(std::endian::native == std::endian::little);

    types::uint128_t swap_uuid_bytes(types::uint128_t value) noexcept {
        return absl::MakeUint128(__builtin_bswap64(absl::Uint128Low64(value)),
                                 __builtin_bswap64(absl::Uint128High64(value)));
    }

} // namespace components::vector::arrow
