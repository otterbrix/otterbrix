#include "create_plan_sort.hpp"

#include "create_plan_sort_keys.hpp"

#include <cassert>
#include <cstdlib>

#include <components/expressions/scalar_expression.hpp>
#include <components/expressions/sort_expression.hpp>
#include <components/logical_plan/node_sort.hpp>
#include <components/physical_plan/operators/operator_sort.hpp>
#include <components/physical_plan/operators/sort/sort.hpp>

namespace services::planner::impl {

    plan_result_t create_plan_sort(const context_storage_t& context,
                                   const components::logical_plan::node_ptr& node,
                                   components::logical_plan::row_cap_t cap) {
        auto* plan_resource = context.resource;
        auto sort =
            boost::intrusive_ptr(new components::operators::operator_sort_t(plan_resource, context.log.clone()));

        for (const auto& expr : node->expressions()) {
            if (expr->group() != components::expressions::expression_group::sort) {
                continue;
            }
            const auto* sort_expr = static_cast<components::expressions::sort_expression_t*>(expr.get());
            const auto ord = physical_order(sort_expr->order());
            const auto nulls = physical_null_order(sort_expr->null_order(), ord);
            if (components::expressions::is_key(sort_expr->operand())) {
                const auto& path = components::expressions::as_key(sort_expr->operand()).path();
                assert(!path.empty() && "validation resolves every ORDER BY key to a column");
                sort->add(path, ord, nulls);
                continue;
            }
            components::operators::sort_key_spec_t computed(plan_resource);
            computed.expression = components::expressions::as_expr(sort_expr->operand());
            computed.order_ = ord;
            computed.null_order_ = nulls;
            sort->add_computed(std::move(computed));
        }
        sort->set_cap(cap);
        sort->set_keep_computed_keys(
            static_cast<const components::logical_plan::node_sort_t*>(node.get())->keep_computed_keys());
        return sort;
    }

} // namespace services::planner::impl
