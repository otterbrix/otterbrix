#include "operator_window.hpp"

#include <components/physical_plan/operators/sort/sort.hpp>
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
        , output_types_(resource)
        , buffered_(resource) {}

    void operator_window_t::add_partition(std::pmr::vector<size_t> col_path) {
        partitions_.emplace_back(std::move(col_path));
    }

    void operator_window_t::set_output_types(const std::pmr::vector<types::complex_logical_type>& types) {
        output_types_.assign(types.begin(), types.end());
    }

    core::error_t operator_window_t::push(pipeline::context_t* /*ctx*/,
                                          vector::data_chunk_t&& input,
                                          chunks_vector_t& /*out*/) {
        OTB_ZONE_N("op::window::push");
        // The planner's sort (present when there is anything to order by) has already put the
        // rows in window order; the partition boundaries are only known in finalize(), which
        // numbers the rows.
        buffered_.emplace_back(std::move(input));
        return core::error_t::no_error();
    }

    core::error_t operator_window_t::finalize(pipeline::context_t* /*ctx*/, chunks_vector_t& out) {
        OTB_ZONE_N("op::window::finalize");
        if (buffered_.empty()) {
            if (!output_types_.empty()) {
                out.emplace_back(resource_, output_types_, 0);
            }
            return core::error_t::no_error();
        }

        const size_t input_width = buffered_.front().data.size();
        const auto number_type = output_types_.size() > input_width ? output_types_.back()
                                                                   : window_number_type();

        sort::columnar_sorter_t partition_sorter;
        for (const auto& partition : partitions_) {
            partition_sorter.add(partition);
        }

        int64_t row_number = 0;
        bool first = true;
        const vector::data_chunk_t* previous_chunk = nullptr;
        uint64_t previous_row = 0;
        for (auto& chunk : buffered_) {
            vector::vector_t numbers(resource_, number_type, chunk.capacity());
            const uint64_t rows = chunk.size();
            for (uint64_t row = 0; row < rows; ++row) {
                bool new_partition = first;
                if (!first) {
                    if (row == 0) {
                        partition_sorter.set_chunk(*previous_chunk);
                        new_partition =
                            partition_sorter.compare_cross(*previous_chunk, previous_row, chunk, row) != 0;
                    } else {
                        partition_sorter.set_chunk(chunk);
                        new_partition = partition_sorter.compare_cross(chunk, row - 1, chunk, row) != 0;
                    }
                }
                row_number = new_partition ? 1 : row_number + 1;
                numbers.set_value(row, row_number);
                first = false;
            }
            chunk.data.emplace_back(std::move(numbers));
            out.emplace_back(std::move(chunk));
            if (rows > 0) {
                previous_chunk = &out.back();
                previous_row = rows - 1;
            }
        }
        // Every chunk was moved into `out`; leave the operator ready for a re-driven plan
        // (a recursive CTE term or a prepared portal), as the sort above does.
        buffered_.clear();
        return core::error_t::no_error();
    }

} // namespace components::operators
