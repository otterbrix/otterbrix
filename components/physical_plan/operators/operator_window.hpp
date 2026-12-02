#pragma once

#include <components/physical_plan/operators/operator.hpp>
#include <components/physical_plan/operators/operator_sort.hpp>

namespace components::operators {

    // A blocking row_number(): buffers its input, sorts by (partition, order, input position),
    // then appends one BIGINT column numbered 1..n within each partition.
    class operator_window_t final : public read_only_operator_t {
    public:
        operator_window_t(std::pmr::memory_resource* resource, log_t log);

        void add_partition(std::pmr::vector<size_t> col_path);
        void add_order(std::pmr::vector<size_t> col_path, sort::order order_, sort::null_order null_order_);
        void add_order_computed(sort_key_spec_t&& key);

        void set_output_types(const std::pmr::vector<types::complex_logical_type>& types) override;

        [[nodiscard]] core::error_t
        push(pipeline::context_t* ctx, vector::data_chunk_t&& input, chunks_vector_t& out) override;
        [[nodiscard]] core::error_t finalize(pipeline::context_t* ctx, chunks_vector_t& out) override;

        void reset_pipeline_state() noexcept override {
            buffered_.clear();
        }

    private:
        std::pmr::vector<std::pmr::vector<size_t>> partitions_;
        components::operators::operator_sort_t orders_;
        std::pmr::vector<types::complex_logical_type> output_types_;
        chunks_vector_t buffered_;
    };

} // namespace components::operators
