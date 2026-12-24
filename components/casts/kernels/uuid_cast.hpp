#pragma once

#include <components/casts/cast_function.hpp>

namespace components::casts::kernels {

    [[nodiscard]] core::error_t string_to_uuid_cast(const vector::vector_t& source,
                                                    vector::vector_t* result,
                                                    const graph_execution_context& context,
                                                    uint64_t count) noexcept;

    void string_to_uuid_try_cast(const vector::vector_t& source,
                                 vector::vector_t* result,
                                 const graph_execution_context& context,
                                 uint64_t count) noexcept;

    [[nodiscard]] core::error_t uuid_to_string_cast(const vector::vector_t& source,
                                                    vector::vector_t* result,
                                                    const graph_execution_context& context,
                                                    uint64_t count) noexcept;

} // namespace components::casts::kernels
