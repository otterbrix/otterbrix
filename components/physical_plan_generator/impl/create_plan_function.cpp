#include "create_plan_function.hpp"

#include <components/logical_plan/node_function.hpp>
#include <components/physical_plan/operators/operator_function.hpp>

namespace services::planner::impl {

    components::operators::operator_ptr create_plan_function(const context_storage_t& context,
                                                             const components::logical_plan::node_ptr& node) {
        const auto* function_node = static_cast<const components::logical_plan::node_function_t*>(node.get());
        // The call owns the function validation pinned, as every resolved call does: the operator needs no registry.
        return boost::intrusive_ptr(new components::operators::operator_function_t(context.resource,
                                                                                   context.log.clone(),
                                                                                   function_node->call(),
                                                                                   function_node->column_name()));
    }

} // namespace services::planner::impl
