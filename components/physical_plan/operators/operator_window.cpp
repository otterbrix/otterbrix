#include "operator_window.hpp"

#include <components/vector/vector_operations.hpp>
#include <core/tracy/tracy.hpp>

namespace components::operators {

    namespace {
        components::types::complex_logical_type window_number_type() {
            return components::types::complex_logical_type{components::types::logical_type::BIGINT};
        }
    } // namespace

    operator_window_t::operator_window_t(std::pmr::memory_resource* resource, log_t log)
        : read_only_operator_t(resource, std::move(log), operator_type::window)
        , partitions_(resource)
        , orders_(resource, log_)
        , output_types_(resource)
        , buffered_(resource) {}

    void operator_window_t::add_partition(std::pmr::vector<size_t> col_path) {
        orders_.add(col_path, sort::order::ascending, sort::null_order::last);
        partitions_.emplace_back(std::move(col_path));
    }

    void operator_window_t::add_order(std::pmr::vector<size_t> col_path,
                                      sort::order order_,
                                      sort::null_order null_order_) {
        orders_.add(std::move(col_path), order_, null_order_);
    }

    void operator_window_t::add_order_computed(sort_key_spec_t&& key) {
        orders_.add_computed(std::move(key));
    }

    void operator_window_t::set_output_types(const std::pmr::vector<types::complex_logical_type>& types) {
        output_types_.assign(types.begin(), types.end());
    }

    core::error_t operator_window_t::push(pipeline::context_t* /*ctx*/,
                                          vector::data_chunk_t&& input,
                                          chunks_vector_t& /*out*/) {
        OTB_ZONE_N("op::window::push");
        buffered_.emplace_back(std::move(input));
        return core::error_t::no_error();
    }

    core::error_t operator_window_t::finalize(pipeline::context_t* ctx, chunks_vector_t& out) {
        OTB_ZONE_N("op::window::finalize");
        if (buffered_.empty()) {
            return core::error_t::no_error();
        }

        const size_t input_width = buffered_.front().data.size();
        const auto number_type = window_number_type();
        uint64_t position = 0;
        for (auto& chunk : buffered_) {
            vector::vector_t positions(resource_, components::types::complex_logical_type{
                                                      components::types::logical_type::BIGINT},
                                       chunk.capacity());
            for (uint64_t row = 0; row < chunk.size(); ++row) {
                positions.set_value(row, static_cast<int64_t>(position++));
            }
            chunk.data.emplace_back(std::move(positions));
        }

        std::pmr::vector<size_t> position_path{resource_};
        position_path.push_back(input_width);
        orders_.add(position_path, sort::order::ascending, sort::null_order::last);
        orders_.set_expected_output_count(input_width);

        chunks_vector_t sorted{resource_};
        for (auto& chunk : buffered_) {
            if (auto error = orders_.push(ctx, std::move(chunk), sorted); error.contains_error()) {
                return error;
            }
        }
        if (auto error = orders_.finalize(ctx, sorted); error.contains_error()) {
            return error;
        }

        sort::columnar_sorter_t partition_sorter;
        for (const auto& partition : partitions_) {
            partition_sorter.add(partition);
        }

        int64_t row_number = 0;
        bool first = true;
        const vector::data_chunk_t* previous_chunk = nullptr;
        uint64_t previous_row = 0;
        for (auto& chunk : sorted) {
            vector::vector_t numbers(resource_, number_type, chunk.capacity());
            const uint64_t rows = chunk.size();
            for (uint64_t row = 0; row < rows; ++row) {
                bool new_partition = first;
                if (!first) {
                    if (row == 0) {
                        partition_sorter.set_chunk(*previous_chunk);
                        new_partition = partition_sorter.compare_cross(*previous_chunk,
                                                                       previous_row,
                                                                       chunk,
                                                                       row) != 0;
                    } else {
                        partition_sorter.set_chunk(chunk);
                        new_partition =
                            partition_sorter.compare_cross(chunk, row - 1, chunk, row) != 0;
                    }
                }
                row_number = new_partition ? 1 : row_number + 1;
                numbers.set_value(row, row_number);
                first = false;
            }
            chunk.data.emplace_back(std::move(numbers));
            out.emplace_back(std::move(chunk));
            previous_chunk = &out.back();
            previous_row = rows - 1;
        }
        return core::error_t::no_error();
    }

} // namespace components::operators
