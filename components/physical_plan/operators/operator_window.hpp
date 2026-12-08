#pragma once

#include <components/physical_plan/operators/operator.hpp>

namespace components::operators {

    // A blocking row_number(): when the window has PARTITION BY or ORDER BY keys the planner
    // places a stable sort below it, so its input arrives in window order. It appends one
    // BIGINT column numbered 1..n within each partition.
    class operator_window_t final : public read_only_operator_t {
    public:
        operator_window_t(std::pmr::memory_resource* resource, log_t log);

        void add_partition(std::pmr::vector<size_t> col_path);

        void set_output_types(const std::pmr::vector<types::complex_logical_type>& types) override;

        [[nodiscard]] core::error_t
        push(pipeline::context_t* ctx, vector::data_chunk_t&& input, chunks_vector_t& out) override;
        [[nodiscard]] core::error_t finalize(pipeline::context_t* ctx, chunks_vector_t& out) override;

        void reset_pipeline_state() noexcept override { buffered_.clear(); }

    private:
        std::pmr::vector<std::pmr::vector<size_t>> partitions_;
        std::pmr::vector<types::complex_logical_type> output_types_;
        chunks_vector_t buffered_;
    };

} // namespace components::operators
