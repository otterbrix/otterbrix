#pragma once

#include "context.hpp"
#include "parameter_types.hpp"
#include "schema.hpp"

#include <components/casts/cast_registry.hpp>
#include <components/compute/function.hpp>
#include <components/compute/kernel_signature.hpp>
#include <components/execution_context/graph_execution_context.hpp>
#include <components/expressions/expression.hpp>
#include <components/logical_plan/param_storage.hpp>
#include <core/result_wrapper.hpp>

#include <memory_resource>

namespace services::dispatcher::validation {
    // used to address expressions from previous steps, without recomputing them
    struct precomputed_column_t {
        components::expressions::key_t reference;
        components::expressions::expression_ptr expression;
        components::expressions::cardinality_t cardinality{components::expressions::cardinality_t::row};

        explicit precomputed_column_t(std::pmr::memory_resource* resource)
            : reference(resource) {}
    };

    struct expression_context_t {
        std::pmr::memory_resource* resource;
        // Node's The input schema
        const named_schema& schema;
        const components::logical_plan::storage_parameters& parameters;
        const components::casts::cast_registry_t& cast_registry;
        const components::compute::function_registry_t& function_registry;
        const components::graph_execution_context& execution_context;
        components::compute::function_types_mask allowed_functions;
        // CREATE VIEW's collector of the catalog columns the expression reads; null otherwise.
        column_uses_t* column_uses;
        // The statement's $n without a type, which a coercion types instead of casting; null when none are.
        parameter_types_t* parameter_types{nullptr};
        const named_schema* schema_right{nullptr};
        const std::pmr::vector<precomputed_column_t>* precomputed{nullptr};
        components::types::complex_logical_type required_type{components::types::logical_type::ANY};
        // How the result may be converted to required_type: an assigned value (UPDATE SET) allows assignment casts.
        components::casts::cast_type required_level{components::casts::cast_type::implicit};
        untyped_literals literals{untyped_literals::become_text};
        // Enclosing outer scope of a LATERAL body; consulted after an inner lookup miss.
        outer_scope_t* outer_scope{nullptr};
    };

    // A result type the validator has set: INVALID is the type of an expression it has not resolved yet.
    [[nodiscard]] inline bool is_stamped(const components::types::complex_logical_type& type) noexcept {
        return type.type() != components::types::logical_type::INVALID;
    }

    [[nodiscard]] core::error_t resolve_expression(components::expressions::expression_ptr& expression,
                                                   const expression_context_t& context,
                                                   bool* saw_reduction = nullptr);
} // namespace services::dispatcher::validation
