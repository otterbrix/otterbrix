#pragma once

#include <components/casts/cast_registry.hpp>
#include <components/compute/function.hpp>
#include <components/execution_context/graph_execution_context.hpp>
#include <components/logical_plan/node_catalog_resolve.hpp>
#include <services/dispatcher/validation/parameter_types.hpp>
#include <services/dispatcher/validation/schema.hpp>

#include <cstdint>
#include <memory_resource>

namespace services::dispatcher::validation {
    // Plain SELECT transforms literals into TEXT,
    // but if is included in INSERT, it has to stay untyped
    enum class untyped_literals : uint8_t
    {
        become_text,
        stay_untyped,
    };

    // Enclosing scope of a LATERAL body; `hit` records whether any name resolved to the outer level.
    struct outer_scope_t {
        const named_schema* schema;
        bool hit{false};
    };

    struct validation_context_t {
        std::pmr::memory_resource* resource;
        // Null when the plan needed no catalog lookups (hand-built plans, most unit tests).
        const components::logical_plan::catalog_resolves_t* resolves;
        const components::casts::cast_registry_t& cast_registry;
        const components::compute::function_registry_t& function_registry;
        const components::graph_execution_context& execution_context;
        // CREATE VIEW: every catalog column a key of the plan resolves to, for the view's column dependencies.
        column_uses_t* column_uses = nullptr;
        // The statement's $n without a type; null when nothing types them (a CHECK, a hand-built plan's test).
        parameter_types_t* parameter_types = nullptr;
        // When set, the RETURNING columns of the statement's INSERT / UPDATE / DELETE.
        named_schema* returning = nullptr;
        // Consulted only on an inner miss while validating a LATERAL body.
        outer_scope_t* outer_scope = nullptr;
    };
} // namespace services::dispatcher::validation
