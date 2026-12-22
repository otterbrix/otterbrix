#include "kernel_executor.hpp"

#include <optional>
#include <string>

using namespace components::types;
using namespace components::vector;

namespace components::compute::detail {
    // kernel_executor_impl is a non-owning executor, init() MUST be called before execute()
    template<typename KernelType>
    class kernel_executor_impl : public kernel_executor_t {
    public:
        explicit kernel_executor_impl(std::pmr::memory_resource* resource)
            : resource_(resource) {
            assert(resource_);
        }

        core::error_t init(kernel_context& kernel_ctx, kernel_init_args args) override {
            kernel_ctx_ = &kernel_ctx;
            kernel_ = static_cast<const KernelType*>(&args.kernel);

            // TODO: support multiple output types
            VALUE_OR_RETURN(
                auto out,
                kernel_->signature().output_types.front().resolve(kernel_ctx_->exec_context().resource(), args.inputs));
            output_type_ = std::move(out);
            return core::error_t::no_error();
        }

        [[nodiscard]] aggregate_state_layout_t state_layout() const override { return {}; }

        [[nodiscard]] core::error_t
        update(const data_chunk_t&, core::span<const uint32_t>, aggregate_states_t) override {
            return not_accumulating();
        }

        [[nodiscard]] core::error_t finalize(aggregate_states_t, uint64_t, uint64_t, vector_t&) override {
            return not_accumulating();
        }

    protected:
        // Before init() there is no kernel_context to source a resource from, so refusals use
        // the executor's own resource_ instead of the process-wide default.
        [[nodiscard]] std::pmr::memory_resource* error_resource() const {
            return kernel_ctx_ ? kernel_ctx_->exec_context().resource() : resource_;
        }

        [[nodiscard]] core::error_t not_accumulating() const {
            return core::error_t(core::error_code_t::internal_error,
                                 std::pmr::string{"this kernel does not accumulate across chunks", error_resource()});
        }

        vector_t prepare_vector_output(size_t length) {
            assert(kernel_ctx_);
            return vector_t(exec_ctx().resource(), output_type_, length);
        }

        [[nodiscard]] core::error_t check_kernel() const {
            if (!kernel_ctx_) {
                return core::error_t(
                    core::error_code_t::internal_error,

                    std::pmr::string{"Kernel context is null, init() method must be called first!", error_resource()});
            }

            if (!kernel_) {
                return core::error_t(core::error_code_t::internal_error,

                                     std::pmr::string{"Kernel is null, init() method must be called first!",
                                                      kernel_ctx_->exec_context().resource()});
            }

            return core::error_t::no_error();
        }

        inline const KernelType& kernel() const {
            assert(kernel_);
            return *kernel_;
        }

        inline kernel_context& kernel_ctx() const {
            assert(kernel_ctx_);
            return *kernel_ctx_;
        }

        inline exec_context_t& exec_ctx() const { return kernel_ctx().exec_context(); }

        inline kernel_state* state() const { return kernel_ctx().state(); }

        std::pmr::memory_resource* resource_ = nullptr;
        kernel_context* kernel_ctx_ = nullptr;
        const KernelType* kernel_ = nullptr;
        complex_logical_type output_type_;
    };

    class vector_executor final : public kernel_executor_impl<vector_kernel> {
    public:
        using kernel_executor_impl<vector_kernel>::kernel_executor_impl;

        [[nodiscard]] core::result_wrapper_t<datum_t> execute(const data_chunk_t& inputs) override {
            if (auto st = check_kernel(); st.contains_error()) {
                return st;
            }

            VALUE_OR_RETURN(auto produced, execute_batch(inputs));
            data_chunk_t out(kernel_ctx().exec_context().resource(), {});
            out.data.emplace_back(std::move(produced));
            out.set_cardinality(inputs.size());
            if (auto st = kernel().finalize(kernel_ctx(), out); st.contains_error()) {
                return st;
            }
            return out;
        }

        [[nodiscard]] core::result_wrapper_t<datum_t> execute(const std::vector<data_chunk_t>& inputs) override {
            if (auto st = check_kernel(); st.contains_error()) {
                return st;
            }

            data_chunk_t merged(exec_ctx().resource(), {});
            if (inputs.empty()) {
                return merged;
            }

            // Outputs fuse side by side into one chunk sharing a single row count, so ragged
            // input (chunks of different heights) has no honest count to report; refuse it.
            const uint64_t rows = inputs.front().size();
            for (const auto& in : inputs) {
                if (in.size() != rows) {
                    return core::error_t(
                        core::error_code_t::internal_error,
                        std::pmr::string{"a fused vector batch needs every chunk to hold the same number of rows",
                                         exec_ctx().resource()});
                }
            }

            // Checked over the whole batch before the first kernel call, so a ragged batch
            // never leaves the kernel half-driven.
            for (const auto& in : inputs) {
                VALUE_OR_RETURN(auto produced, execute_batch(in));
                merged.data.emplace_back(std::move(produced));
            }
            merged.set_cardinality(rows);

            if (auto st = kernel().finalize(kernel_ctx(), merged); st.contains_error()) {
                return st;
            }

            return merged;
        }

    private:
        // Must stay a local, never a member: the executor is reused chunk after chunk, and
        // vector_t's move ctor copies the raw data pointer, so a stale member would alias
        // freed memory -- invisible to ASAN inside a pmr pool.
        core::result_wrapper_t<vector_t> execute_batch(const data_chunk_t& inputs) {
            auto output = prepare_vector_output(inputs.size());
            if (inputs.size() == 0) {
                return output;
            }
            if (auto st = kernel().execute(kernel_ctx(), inputs, output); st.contains_error()) {
                return st;
            }
            return output;
        }
    };

    class aggregate_executor final : public kernel_executor_impl<aggregate_kernel> {
    public:
        using kernel_executor_impl<aggregate_kernel>::kernel_executor_impl;

        core::error_t init(kernel_context& kernel_ctx, kernel_init_args args) override {
            if (auto st = kernel_executor_impl<aggregate_kernel>::init(kernel_ctx, args); st.contains_error()) {
                return st;
            }
            input_types_ = &args.inputs;
            return core::error_t::no_error();
        }

        aggregate_state_layout_t state_layout() const override {
            if (!kernel_ || input_types_ == nullptr) {
                return {};
            }
            return kernel().state_layout(*input_types_);
        }

        core::error_t
        update(const data_chunk_t& inputs, core::span<const uint32_t> groups, aggregate_states_t states) override {
            if (auto st = check_kernel(); st.contains_error()) {
                return st;
            }
            if (groups.size() != inputs.size()) {
                return core::error_t(
                    core::error_code_t::internal_error,
                    std::pmr::string{"an aggregate update needs one group id per input row", exec_ctx().resource()});
            }
            return kernel().update(kernel_ctx(), inputs, groups, states);
        }

        core::error_t finalize(aggregate_states_t states, uint64_t first, uint64_t count, vector_t& output) override {
            if (auto st = check_kernel(); st.contains_error()) {
                return st;
            }
            return kernel().finalize(kernel_ctx(), states, first, count, output);
        }

        core::result_wrapper_t<datum_t> execute(const data_chunk_t&) override { return not_directly_executable(); }

        core::result_wrapper_t<datum_t> execute(const std::vector<vector::data_chunk_t>&) override {
            return not_directly_executable();
        }

    private:
        // An aggregate reduces many rows into per-group accumulators, so it is driven by
        // update()/finalize() and never produces a value straight out of one call.
        [[nodiscard]] core::error_t not_directly_executable() const {
            return core::error_t(
                core::error_code_t::internal_error,
                std::pmr::string{"an aggregate is driven by update()/finalize(), not execute()", error_resource()});
        }

        const std::pmr::vector<types::complex_logical_type>* input_types_ = nullptr;
    };

    std::unique_ptr<kernel_executor_t> kernel_executor_t::make_vector(std::pmr::memory_resource* resource) {
        return std::make_unique<vector_executor>(resource);
    }

    std::unique_ptr<kernel_executor_t> kernel_executor_t::make_aggregate(std::pmr::memory_resource* resource) {
        return std::make_unique<aggregate_executor>(resource);
    }
} // namespace components::compute::detail
