#pragma once

#include <components/casts/cast_registry.hpp>
#include <components/compute/function.hpp>
#include <components/execution_context/graph_execution_context.hpp>
#include <components/logical_plan/node_catalog_resolve.hpp>
#include <services/dispatcher/validation/parameter_types.hpp>
#include <services/dispatcher/validation/schema.hpp>

#include <core/parameter_id.hpp>

#include <cstddef>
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

    // The bound name lists a reg* type's input and output functions take after the value: oids, names, schema names,
    // search path ranks, array element types; one group per reg* type, bound when the statement uses one.
    struct reg_name_arguments_t {
        // A pg_typeof call's slot and the type its argument has.
        struct type_of_value_t {
            core::parameter_id_t slot;
            components::types::complex_logical_type type;
        };

        explicit reg_name_arguments_t(std::pmr::memory_resource* resource)
            : type_of_values(resource) {}

        static constexpr std::size_t list_count = 5;
        static constexpr std::size_t group_count = 5;
        // regprocedure's: each function's argument count, and the argument types of all in a row.
        static constexpr std::size_t argument_list_count = 2;
        // The most lists a reg* type's functions take: regprocedure's, the functions', their argument types and the
        // types'.
        static constexpr std::size_t max_lists = 2 * list_count + argument_list_count;
        bool bound{false};
        // Indexed by group_of.
        core::parameter_id_t groups[group_count][list_count]{};
        core::parameter_id_t proc_arguments[argument_list_count]{};

        // The group of a reg* type: regclass, regtype, regnamespace, regrole, regproc (regprocedure's functions).
        static std::size_t group_of(components::types::logical_type reg);
        core::parameter_id_t* group(components::types::logical_type reg) { return groups[group_of(reg)]; }
        // The lists a reg* type's functions take after the value, in order; their count.
        std::size_t lists_of(components::types::logical_type reg, core::parameter_id_t (&lists)[max_lists]) const;
        // Validation finds them, the slots take them after.
        std::pmr::vector<type_of_value_t> type_of_values;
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
        // Null when the statement uses no reg* type.
        reg_name_arguments_t* reg_names = nullptr;
        // Consulted only on an inner miss while validating a LATERAL body.
        outer_scope_t* outer_scope = nullptr;
    };
} // namespace services::dispatcher::validation
