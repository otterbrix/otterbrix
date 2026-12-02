#include "kernel_utils.hpp"
#include "function.hpp"

namespace components::compute {

    bool column_all_valid(const vector::vector_t& column) {
        return column.type().type() != types::logical_type::NA && column.validity().all_valid();
    }

    bool all_inputs_valid(const vector::data_chunk_t& inputs) {
        return std::all_of(inputs.data.begin(), inputs.data.end(), [](const auto& column) {
            return column_all_valid(column);
        });
    }

    bool row_contains_null(const vector::data_chunk_t& inputs, uint64_t row) {
        return std::any_of(inputs.data.begin(), inputs.data.end(), [row](const auto& column) {
            return column.is_null(row);
        });
    }

    std::mt19937_64& random_engine() {
        thread_local std::mt19937_64 engine{(uint64_t{std::random_device{}()} << 32) | std::random_device{}()};
        return engine;
    }

    exec_context_t::exec_context_t(std::pmr::memory_resource* resource)
        : resource_(resource) {
        assert(resource);
    }

    std::pmr::memory_resource* exec_context_t::resource() const { return resource_; }
} // namespace components::compute
