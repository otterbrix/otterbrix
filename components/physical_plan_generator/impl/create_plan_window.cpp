#include "create_plan_window.hpp"

#include "create_plan_sort_keys.hpp"

#include <cassert>

#include <components/expressions/scalar_expression.hpp>
#include <components/expressions/sort_expression.hpp>
#include <components/logical_plan/node_window.hpp>
#include <components/physical_plan/operators/operator_sort.hpp>
#include <components/physical_plan/operators/operator_window.hpp>

namespace services::planner::impl {

    plan_result_t create_plan_window(const context_storage_t& context,
                                     const components::compute::function_registry_t& function_registry,
                                     const components::logical_plan::node_ptr& node,
                                     const components::logical_plan::storage_parameters* params) {
        auto* resource = context.resource;
        const auto* window = static_cast<const components::logical_plan::node_window_t*>(node.get());
        // Validation owns these refusals; a plan that reaches the generator is already well-formed.
        assert(window->children().size() == 1 && "a window needs exactly one input");
        VALUE_OR_RETURN(auto child,
                        create_plan(context,
                                    function_registry,
                                    window->children().front(),
                                    components::logical_plan::limit_t::all(),
                                    params));

        auto op = boost::intrusive_ptr(
            new components::operators::operator_window_t(resource, context.log.clone()));
        // A stable ORDER BY; the window itself only numbers the rows it receives. A window
        // with neither PARTITION BY nor ORDER BY has nothing to sort, so it reads its input
        // directly instead of paying for a blocking pass-through sort.
        const bool ordered = !window->partition_by().empty() || !window->order_by().empty();
        boost::intrusive_ptr<components::operators::operator_sort_t> sort_op;
        if (ordered) {
            sort_op = boost::intrusive_ptr(
                new components::operators::operator_sort_t(resource, context.log.clone()));
            sort_op->set_stable(true);
        }

        for (const auto& partition : window->partition_by()) {
            assert(partition && partition->group() == components::expressions::expression_group::scalar &&
                   "validation requires a scalar PARTITION BY key");
            const auto* scalar = static_cast<const components::expressions::scalar_expression_t*>(partition.get());
            assert(scalar->params().size() == 1 && components::expressions::is_key(scalar->params().front()) &&
                   "validation requires a PARTITION BY column");
            const auto& path = components::expressions::as_key(scalar->params().front()).path();
            assert(!path.empty() && "validation resolves every PARTITION BY key to a column");
            std::pmr::vector<size_t> col_path{path.begin(), path.end(), resource};
            sort_op->add(col_path, components::sort::order::ascending, components::sort::null_order::last);
            op->add_partition(std::move(col_path));
        }
        for (const auto& expression : window->order_by()) {
            assert(expression && expression->group() == components::expressions::expression_group::sort &&
                   "validation requires a sort expression");
            const auto* sort = static_cast<const components::expressions::sort_expression_t*>(expression.get());
            const auto ord = physical_order(sort->order());
            const auto nulls = physical_null_order(sort->null_order(), ord);
            assert(components::expressions::is_key(sort->operand()) &&
                   "validation requires an ORDER BY column");
            const auto& path = components::expressions::as_key(sort->operand()).path();
            assert(!path.empty() && "validation resolves every ORDER BY key to a column");
            sort_op->add(std::pmr::vector<size_t>{path.begin(), path.end(), resource}, ord, nulls);
        }

        if (window->has_output_types()) {
            op->set_output_types(window->output_types());
        }
        if (sort_op) {
            sort_op->set_children(std::move(child));
            op->set_children(std::move(sort_op));
        } else {
            op->set_children(std::move(child));
        }
        return op;
    }

} // namespace services::planner::impl
