#include "create_plan_window.hpp"

#include <components/expressions/scalar_expression.hpp>
#include <components/expressions/sort_expression.hpp>
#include <components/logical_plan/node_window.hpp>
#include <components/physical_plan/operators/operator_window.hpp>

namespace services::planner::impl {

    namespace {
        components::sort::null_order resolve_null_order(components::expressions::sort_null_order requested,
                                                        components::sort::order ord) {
            switch (requested) {
                case components::expressions::sort_null_order::nulls_first:
                    return components::sort::null_order::first;
                case components::expressions::sort_null_order::nulls_last:
                    return components::sort::null_order::last;
                default:
                    return ord == components::sort::order::ascending ? components::sort::null_order::last
                                                                     : components::sort::null_order::first;
            }
        }
    } // namespace

    plan_result_t create_plan_window(const context_storage_t& context,
                                     const components::compute::function_registry_t& function_registry,
                                     const components::logical_plan::node_ptr& node,
                                     const components::logical_plan::storage_parameters* params) {
        const auto* window = static_cast<const components::logical_plan::node_window_t*>(node.get());
        if (window->children().size() != 1) {
            return plan_refusal(context.resource, "a window needs exactly one input");
        }
        VALUE_OR_RETURN(auto child,
                        create_plan(context,
                                    function_registry,
                                    window->children().front(),
                                    components::logical_plan::limit_t::all(),
                                    params));
        auto op = boost::intrusive_ptr(
            new components::operators::operator_window_t(context.resource, context.log.clone()));
        for (const auto& partition : window->partition_by()) {
            if (partition->group() != components::expressions::expression_group::scalar) {
                return plan_refusal(context.resource, "a window PARTITION BY key must be a column");
            }
            const auto* scalar = static_cast<const components::expressions::scalar_expression_t*>(partition.get());
            if (scalar->params().empty() ||
                !components::expressions::is_key(scalar->params().front())) {
                return plan_refusal(context.resource, "a window PARTITION BY key must be a column");
            }
            auto path = components::expressions::as_key(scalar->params().front()).path();
            if (path.empty()) {
                return plan_refusal(context.resource, "a window PARTITION BY key is not resolved");
            }
            op->add_partition(std::pmr::vector<size_t>{path.begin(), path.end(), context.resource});
        }
        for (const auto& expression : window->order_by()) {
            if (!expression || expression->group() != components::expressions::expression_group::sort) {
                return plan_refusal(context.resource, "a window ORDER BY key is not a sort expression");
            }
            const auto* sort = static_cast<const components::expressions::sort_expression_t*>(expression.get());
            const auto ord = components::operators::operator_sort_t::order(sort->order());
            const auto nulls = resolve_null_order(sort->null_order(), ord);
            const auto& operand = sort->operand();
            if (components::expressions::is_key(operand)) {
                const auto& path = components::expressions::as_key(operand).path();
                if (path.empty()) {
                    return plan_refusal(context.resource, "a window ORDER BY key is not resolved");
                }
                op->add_order(std::pmr::vector<size_t>{path.begin(), path.end(), context.resource}, ord, nulls);
            } else if (components::expressions::is_expr(operand)) {
                components::operators::sort_key_spec_t computed(context.resource);
                computed.expression = components::expressions::as_expr(operand);
                computed.order_ = ord;
                computed.null_order_ = nulls;
                op->add_order_computed(std::move(computed));
            } else {
                return plan_refusal(context.resource, "a window ORDER BY key must be a column");
            }
        }
        if (window->has_output_types()) {
            op->set_output_types(window->output_types());
        }
        op->set_children(std::move(child));
        return op;
    }

} // namespace services::planner::impl
