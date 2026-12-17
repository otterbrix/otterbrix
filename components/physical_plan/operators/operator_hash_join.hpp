#pragma once

#include <components/execution_dag/execution_dag.hpp>
#include <components/expressions/execution_dag_builder.hpp>
#include <components/expressions/expression.hpp>
#include <components/logical_plan/node_join.hpp>
#include <components/physical_plan/operators/join_utils.hpp>
#include <components/physical_plan/operators/operator.hpp>
#include <components/physical_plan/operators/operator_data.hpp>
#include <components/vector/data_chunk.hpp>
#include <components/vector/vector.hpp>
#include <limits>

#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

namespace components::operators {
    namespace hash_join_detail {
        struct row_ref {
            uint32_t chunk_index;
            uint32_t row_index;
        };

        // Open-chained flat hash index over build rows (bucket -> entry chain in build order).
        // Sized to a power-of-two >= 2 * entries; uint32 entry ids bound build-side row count.
        struct flat_hash_index_t {
            static constexpr uint32_t k_no_entry = std::numeric_limits<uint32_t>::max();

            std::pmr::vector<uint64_t> hashes;
            std::pmr::vector<row_ref> refs;
            std::pmr::vector<uint32_t> next;
            std::pmr::vector<uint32_t> buckets;
            uint32_t bucket_mask{0};

            explicit flat_hash_index_t(std::pmr::memory_resource* resource)
                : hashes(resource)
                , refs(resource)
                , next(resource)
                , buckets(resource) {}

            void clear() noexcept {
                hashes.clear();
                refs.clear();
                next.clear();
                buckets.clear();
                bucket_mask = 0;
            }

            void reserve(size_t count) {
                hashes.reserve(count);
                refs.reserve(count);
            }

            bool empty() const noexcept { return refs.empty(); }

            void push(uint64_t hash, row_ref ref) {
                hashes.push_back(hash);
                refs.push_back(ref);
            }

            void build_buckets() {
                size_t bucket_count = 16;
                while (bucket_count < 2 * hashes.size()) {
                    bucket_count <<= 1;
                }
                buckets.assign(bucket_count, k_no_entry);
                next.resize(hashes.size(), k_no_entry);
                bucket_mask = static_cast<uint32_t>(bucket_count - 1);
                for (size_t i = 0; i < hashes.size(); ++i) {
                    const uint32_t bucket = static_cast<uint32_t>(hashes[i]) & bucket_mask;
                    next[i] = buckets[bucket];
                    buckets[bucket] = static_cast<uint32_t>(i);
                }
            }

            template<typename Fn>
            void for_each_match(uint64_t hash, Fn&& fn) const {
                for (uint32_t i = buckets[static_cast<uint32_t>(hash) & bucket_mask]; i != k_no_entry; i = next[i]) {
                    if (hashes[i] == hash && !fn(refs[i])) {
                        break;
                    }
                }
            }
        };
        struct candidate_pair_t {
            uint32_t probe_row;
            uint32_t build_chunk;
            uint32_t build_row;
        };

        // Reused scratch buffers for semi/anti probe filtering and dense residual evaluation.
        struct semi_anti_scratch_t {
            vector::indexing_vector_t kept_idx;
            std::pmr::vector<candidate_pair_t> pairs;
            std::pmr::vector<uint8_t> matched;
            std::optional<vector::indexing_vector_t> gather_idx;
            std::optional<vector::data_chunk_t> merged;

            explicit semi_anti_scratch_t(std::pmr::memory_resource* resource)
                : kept_idx(resource, uint64_t{vector::DEFAULT_VECTOR_CAPACITY})
                , pairs(resource)
                , matched(resource) {}

            void init_residual(std::pmr::memory_resource* resource,
                               const std::pmr::vector<types::complex_logical_type>& merged_types) {
                gather_idx.emplace(resource, uint64_t{vector::DEFAULT_VECTOR_CAPACITY});
                merged.emplace(resource, merged_types, vector::DEFAULT_VECTOR_CAPACITY);
            }

            [[nodiscard]] bool residual_ready() const noexcept {
                return gather_idx.has_value() && merged.has_value();
            }

            void reset_residual() noexcept {
                pairs.clear();
                matched.clear();
                gather_idx.reset();
                merged.reset();
            }
        };
    } // namespace hash_join_detail

    // Equi-join fast path: substituted for operator_join_t only when the ON
    // condition is a single eq of two operands that each read one side; the
    // operands arrive as the probe and build key expressions, each evaluated over
    // its own side's chunks.
    //
    // Builds a hash table over the right (build) side once and probes it with the
    // left (probe) side, turning the nested-loop O(L·R) join into O(L + R). Output
    // layout, NULL padding and chunk-streaming match operator_join_t exactly
    // (shared join_detail helpers), so results are identical to the nested-loop path.
    //
    // The index is HASH+VERIFY and TYPED: the bucket key is a uint64 hash of the
    // key cells (per physical_type), the payload is a build-row ref, and every
    // probe match is confirmed by a typed cell-by-cell comparison. ONE uniform build+probe path
    // serves single- AND multi-column keys (the key column list is iterated) and
    // ALL hash-join types (inner / left / right / full).
    //
    // Only inner / left / right / full are ever substituted (cross is not an
    // equi-join); any other join_type is treated as a no-op.
    class operator_hash_join_t final : public read_only_operator_t {
    public:
        using type = logical_plan::join_type;

        // `swapped` records that the build-side-selection heuristic moved the
        // LOGICAL-left table into the physical build (right_) slot (so the probe /
        // build keys are the operands of the sides after that swap). It is passed
        // through to compute_join_layout so the output is re-assembled in logical
        // [left, right] order. Defaulted so the (still unswapped) call sites and the
        // nested-loop lowering compile unchanged; the build-side heuristic sets it.
        // INNER-only — an outer join is never swapped.
        // `residual` is the non-equi part of ON checked per key-equal candidate (FALSE/UNKNOWN keeps searching).
        operator_hash_join_t(std::pmr::memory_resource* resource,
                             log_t log,
                             type join_type,
                             std::pmr::vector<expressions::expression_ptr> probe_keys,
                             std::pmr::vector<expressions::expression_ptr> build_keys,
                             bool swapped = false,
                             bool single_match = false,
                             expressions::expression_ptr residual = nullptr);

        // The join is a SINK on its build side (it must fully retain the right
        // input before any match can be decided) and STREAMING on its probe side
        // (one left batch in -> matched/padded rows out). A single role models both:
        // pump_pipeline_ pushes each probe batch through push() and, after the
        // probe is drained, drains unmatched build rows (right/full) via finalize().
        // The build (right_->output()) is materialized by a separate sub-plan before
        // the first push. Right and full joins index it on the first push; inner and
        // left joins only on the first non-empty probe batch (index_built_).

        [[nodiscard]] core::error_t
        push(pipeline::context_t* ctx, vector::data_chunk_t&& input, chunks_vector_t& out) override;

        [[nodiscard]] core::error_t finalize(pipeline::context_t* ctx, chunks_vector_t& out) override;

        // Drop the lazily-built index + derived layout so a re-driven sub-plan (the
        // recursive-CTE recursive term, re-run per fixpoint iteration over a repointed
        // working set) rebuilds the hash table from the NEW build side instead of reusing
        // the stale one. reset_for_reuse() clears state_/output_ but not this build state.
        void reset_pipeline_state() noexcept override {
            layout_ready_ = false;
            index_built_ = false;
            build_rows_ = 0;
            probe_graph_.reset();
            build_graph_.reset();
            residual_graph_.reset();
            residual_chunks_.clear();
            if (semi_anti_) {
                semi_anti_->reset_residual();
            }
            build_keys_.clear();
            probe_keys_.clear();
            index_.clear();
            res_types_.clear();
            build_matched_.clear();
            build_chunk_offsets_.clear();
            indices_left_.clear();
            indices_right_.clear();
            builder_.reset();
        }

        // Plan-time build column types for LEFT NULL-extension when the build side is empty.
        void set_build_types(std::pmr::vector<components::types::complex_logical_type> types) {
            build_types_ = std::move(types);
        }

    private:
        std::pmr::string explain_label_impl() const override;

        type join_type_;
        // A scalar sub-query's LEFT join: a second match of one probe row is SQL's error.
        bool single_match_;
        // Plan-time orientation: true iff the physical build (right_) side is the
        // LOGICAL-left table. Fixed at construction — NOT cleared in
        // reset_pipeline_state() (a re-driven recursive-CTE term keeps the same plan).
        bool swapped_;
        std::pmr::vector<expressions::expression_ptr> probe_key_exprs_;
        std::pmr::vector<expressions::expression_ptr> build_key_exprs_;
        std::unique_ptr<execution_dag::execution_dag_t> probe_graph_;
        std::unique_ptr<execution_dag::execution_dag_t> build_graph_;
        // Residual predicate evaluated over merged [probe, build] rows.
        expressions::expression_ptr residual_;
        expressions::condition_kind residual_condition_{expressions::condition_kind::always};
        std::unique_ptr<execution_dag::execution_dag_t> residual_graph_;
        std::pmr::vector<vector::data_chunk_t> residual_chunks_{resource_};
        std::optional<hash_join_detail::semi_anti_scratch_t> semi_anti_;
        // One key chunk per build chunk, taken out of the build graph; the probe's is referenced, never copied.
        std::pmr::vector<vector::data_chunk_t> build_keys_{resource_};
        std::pmr::vector<vector::data_chunk_t> probe_keys_{resource_};
        std::vector<uint64_t> key_columns_;
        std::vector<size_t> indices_left_;
        std::vector<size_t> indices_right_;
        std::pmr::vector<components::types::complex_logical_type> build_types_{resource_};

        // --- Build/probe state (shared by push) ---
        bool layout_ready_{false};
        bool index_built_{false};
        uint64_t build_rows_{0};
        hash_join_detail::flat_hash_index_t index_{resource_};
        std::pmr::vector<types::complex_logical_type> res_types_{resource_};
        // RIGHT/FULL only: a flat "matched" marker (one byte per build row) over all
        // build chunks, with per-chunk start offsets so a row_ref{chunk,row} maps to
        // build_matched_[build_chunk_offsets_[chunk] + row]. A flat byte vector (not
        // a nested std::pmr::vector<bool>) keeps allocator handling simple and the
        // marker branch-free. Unmatched build rows are NULL-padded at finalize().
        std::pmr::vector<uint8_t> build_matched_{resource_};
        std::pmr::vector<uint64_t> build_chunk_offsets_{resource_};

        join_detail::join_builder builder_{resource_, res_types_, indices_left_, indices_right_};
        vector::vector_t hashes_{resource_, types::logical_type::UBIGINT, vector::DEFAULT_VECTOR_CAPACITY};

        [[nodiscard]] bool is_semi_or_anti_() const noexcept {
            return join_type_ == type::semi || join_type_ == type::anti;
        }

        [[nodiscard]] core::error_t key_graph_(pipeline::context_t* ctx,
                                               const std::pmr::vector<expressions::expression_ptr>& keys,
                                               const vector::data_chunk_t& sample,
                                               uint64_t capacity,
                                               std::unique_ptr<execution_dag::execution_dag_t>* graph);
        // Build the hash+verify index over the materialized build (right) chunks.
        // NULL build keys are skipped — they never join under SQL equi-join
        // semantics. Also (re)sizes build_matched_ for right/full.
        [[nodiscard]] core::error_t build_index_(pipeline::context_t* ctx);
        // Probe one left batch against the index and emit per join_type_ via the
        // shared join_builder. Marks matched build rows for right/full.
        [[nodiscard]] core::error_t
        probe_batch_(pipeline::context_t* ctx, vector::data_chunk_t&& probe, chunks_vector_t& out);
        // Evaluate semi/anti residual over dense batches of verified key-equal pairs.
        [[nodiscard]] core::error_t probe_batch_residual_dense_(pipeline::context_t* ctx,
                                                                const vector::data_chunk_t& probe,
                                                                chunks_vector_t& out,
                                                                const vector::data_chunk_t& keys,
                                                                const uint64_t* h,
                                                                uint64_t n);
        // Emit unmatched build rows (right/full) NULL-padded on the left side.
        void emit_unmatched_build_(chunks_vector_t& out);
    };
} // namespace components::operators
