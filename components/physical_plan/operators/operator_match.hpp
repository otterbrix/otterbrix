#pragma once

#include <components/physical_plan/operators/operator.hpp>

#include <components/expressions/compare_expression.hpp>
#include <components/expressions/execution_dag_builder.hpp>
#include <components/expressions/expression.hpp>
#include <components/logical_plan/node_limit.hpp>

#include <memory>
#include <optional>

namespace components::operators {

    class operator_match_t final : public read_only_operator_t {
    public:
        operator_match_t(std::pmr::memory_resource* resource,
                         log_t log,
                         const expressions::expression_ptr& expression,
                         logical_plan::row_cap_t cap);

        // Streaming whenever there is input; safe over a sink only because row_ids propagate solely
        // when real, and cached types live on the stable resource_, not a transient sink arena.
        [[nodiscard]] pipeline_role role() const noexcept override {
            return left_ != nullptr ? pipeline_role::streaming : pipeline_role::source;
        }
        [[nodiscard]] core::error_t
        push(pipeline::context_t* ctx, vector::data_chunk_t&& input, chunks_vector_t& out) override;
        [[nodiscard]] core::error_t finalize(pipeline::context_t* ctx, chunks_vector_t& out) override;
        // Sourceless (left_ == nullptr) entry: drains immediately with the 0-column sentinel.
        [[nodiscard]] actor_zeta::unique_future<core::result_wrapper_t<std::optional<vector::data_chunk_t>>>
        source_next(pipeline::context_t* ctx) override;

        // A re-drive (a LATERAL inner, a recursive term) counts its LIMIT from the start again.
        void reset_pipeline_state() noexcept override { stream_limit_total_ = 0; }

    private:
        // With no operator_limit above (UPDATE / DELETE ... LIMIT) this is the only one that knows the LIMIT is full.
        bool input_satisfied_impl() const noexcept override {
            return stream_ready_ && !cap_.admits(stream_limit_total_);
        }

        const expressions::expression_ptr expression_;
        const logical_plan::row_cap_t cap_;

        // Predicate-true rows seen across all push() batches; cap_.admits() reads it so a LIMIT
        // caps the total across batches.
        uint64_t stream_limit_total_{0};

        std::unique_ptr<execution_dag::execution_dag_t> graph_;
        expressions::condition_kind condition_{expressions::condition_kind::always};

        // Shared filter core (R6): filters one chunk, advancing `limit_total`, appending survivors
        // to `out`; row_ids are gathered with the rest (zero placeholders over a sink).
        [[nodiscard]] core::error_t filter_batch_(std::pmr::memory_resource* resource,
                                                  const vector::vector_t* decisions,
                                                  const std::pmr::vector<types::complex_logical_type>& types,
                                                  const vector::data_chunk_t& chunk,
                                                  uint64_t& limit_total,
                                                  chunks_vector_t& out);

        // Resource the streaming run allocates on (resource_, or the first batch's if null);
        // stream_types_ rebinds to it before first use.
        std::pmr::memory_resource* stream_resource_{nullptr};
        std::pmr::vector<types::complex_logical_type> stream_types_{resource_};
        bool stream_ready_{false};
    };

} // namespace components::operators
