#include "operator_function.hpp"

#include <components/context/context.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/logical_plan/param_storage.hpp>
#include <components/vector/vector_operations.hpp>

namespace components::operators {

    operator_function_t::operator_function_t(std::pmr::memory_resource* resource,
                                             log_t log,
                                             compute::function_ptr function,
                                             std::pmr::vector<expressions::param_storage> args,
                                             std::pmr::vector<logical_plan::argument_cast_t> argument_casts,
                                             std::string result_alias)
        : read_only_operator_t(resource, std::move(log), operator_type::function)
        , function_(std::move(function))
        , args_(std::move(args))
        , argument_casts_(std::move(argument_casts))
        , result_alias_(std::move(result_alias)) {}

    void operator_function_t::reset_pipeline_state() noexcept {
        materialized_ = false;
        cursor_ = 0;
        output_ = nullptr;
    }

    core::error_t operator_function_t::materialize_(pipeline::context_t* ctx) {
        // Resolve the argument values for the single (per-run) input row.
        std::pmr::vector<core::parameter_id_t> arg_ids(resource_);
        arg_ids.reserve(args_.size());
        for (const auto& arg : args_) {
            if (expressions::is_parameter(arg)) {
                arg_ids.push_back(expressions::as_parameter(arg));
            } else {
                // A column-ref argument is a correlated (LATERAL) reference; resolving
                // it needs an outer row, which only the LATERAL-join path provides.
                return core::error_t(
                    core::error_code_t::unimplemented_yet,
                    std::pmr::string{"table function: correlated arguments require LATERAL (not yet supported)",
                                     resource_});
            }
        }

        std::pmr::vector<types::complex_logical_type> arg_types(resource_);
        arg_types.reserve(arg_ids.size());
        if (!function_ || argument_casts_.size() != arg_ids.size()) {
            return core::error_t(core::error_code_t::internal_error,
                                 std::pmr::string{"table function: not resolved by validation", resource_});
        }
        for (size_t col = 0; col < arg_ids.size(); ++col) {
            arg_types.emplace_back(argument_casts_[col].cast ? argument_casts_[col].target
                                                             : ctx->parameters.type(arg_ids[col]));
        }
        vector::data_chunk_t args(resource_, arg_types, 1);
        for (size_t col = 0; col < arg_ids.size(); ++col) {
            const auto& value = ctx->parameters.at(arg_ids[col]);
            if (argument_casts_[col].cast) {
                RETURN_IF_ERROR(argument_casts_[col]
                                    .cast(casts::cast_kind::cast, value, &args.data[col], ctx->execution_context, 1));
            } else {
                vector::vector_ops::copy(value, args.data[col], 1, 0, 0);
            }
        }
        args.set_cardinality(1);

        auto kernel_res = function_->dispatch_exact(resource_, arg_types);
        if (kernel_res.has_error()) {
            return kernel_res.error();
        }
        const auto& signature = kernel_res.value().get().signature();

        auto out_type_res = signature.output_types.front().resolve(resource_, arg_types);
        if (out_type_res.has_error()) {
            return out_type_res.error();
        }
        types::complex_logical_type out_type = out_type_res.value();
        out_type.set_alias(result_alias_);

        compute::exec_context_t exec_ctx(resource_);
        exec_ctx.set_settings(&ctx->execution_context);
        std::pmr::vector<vector::data_chunk_t> produced(resource_);
        if (signature.function_type == compute::function_type_t::expand) {
            const auto& kernel = static_cast<const compute::expand_kernel&>(kernel_res.value().get());
            compute::kernel_context kernel_ctx(exec_ctx, kernel);
            RETURN_IF_ERROR(kernel.execute(kernel_ctx, args, produced));
        } else {
            VALUE_OR_RETURN(auto row, function_->execute(args, nullptr, exec_ctx));
            produced.emplace_back(std::move(row));
        }

        chunks_vector_t chunks(resource_);
        if (produced.empty()) {
            // No rows produced: still emit one schema'd 0-row chunk so downstream sees
            // the output column type (mirrors operator_raw_data's 0-row VALUES guard).
            std::pmr::vector<types::complex_logical_type> types(resource_);
            types.emplace_back(out_type);
            vector::data_chunk_t empty(resource_, types, 1);
            empty.set_cardinality(0);
            chunks.emplace_back(std::move(empty));
        } else {
            for (auto& chunk : produced) {
                chunk.data[0].set_type_alias(result_alias_);
                chunks.emplace_back(std::move(chunk));
            }
        }
        output_ = make_operator_data(resource_, std::move(chunks));
        materialized_ = true;
        return core::error_t::no_error();
    }

    actor_zeta::unique_future<core::result_wrapper_t<std::optional<vector::data_chunk_t>>>
    operator_function_t::source_next(pipeline::context_t* ctx) {
        if (!materialized_) {
            if (auto err = materialize_(ctx); err.contains_error()) {
                co_return err;
            }
        }

        const auto& chunks = output_->chunks();
        if (cursor_ < chunks.size()) {
            const auto& chunk = chunks[cursor_];
            ++cursor_;
            co_return chunk.partial_copy(resource_, 0, chunk.size());
        }
        co_return std::nullopt;
    }

} // namespace components::operators
