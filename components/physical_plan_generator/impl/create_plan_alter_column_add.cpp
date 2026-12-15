#include "create_plan_alter_column_add.hpp"

#include <components/logical_plan/node_alter_column.hpp>
#include <components/physical_plan/operators/operator_alter_column_add.hpp>
#include <components/physical_plan_generator/create_plan.hpp>

namespace services::planner::impl {

    plan_result_t create_plan_alter_column_add(const context_storage_t& context,
                                               const components::logical_plan::node_ptr& node) {
        auto* n = static_cast<components::logical_plan::node_alter_column_t*>(node.get());
        VALUE_OR_RETURN(auto address, storage_address_of(context, n->table_oid()));
        return boost::intrusive_ptr(new components::operators::operator_alter_column_add_t(context.resource,
                                                                                           context.log.clone(),
                                                                                           n->table_oid(),
                                                                                           n->column(),
                                                                                           n->attrdef_oid(),
                                                                                           std::move(address)));
    }

} // namespace services::planner::impl
