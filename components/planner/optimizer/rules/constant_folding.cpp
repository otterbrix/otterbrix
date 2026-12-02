#include "constant_folding.hpp"

#include <components/expressions/aggregate_expression.hpp>
#include <components/expressions/cast_expression.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/expressions/function_expression.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/logical_plan/forward.hpp>
#include <components/logical_plan/node_update.hpp>
#include <components/types/tri_bool.hpp>
#include <components/vector/operations/apply_operator.hpp>
#include <components/vector/operations/apply_quantified.hpp>

#include <core/tracy/tracy.hpp>
#include <limits>
#include <optional>

namespace components::planner::optimizer {

    namespace {

        using namespace components::expressions;
        using namespace components::logical_plan;
        using namespace components::types;

        using components::operators::operator_code;

        // The operators scalar folding covers.
        operator_code folding_operator(scalar_type st) noexcept {
            switch (st) {
                case scalar_type::add:
                case scalar_type::subtract:
                case scalar_type::multiply:
                case scalar_type::divide:
                case scalar_type::mod:
                case scalar_type::unary_minus:
                    return to_operator_code(st);
                default:
                    return operator_code::invalid;
            }
        }

        // A new slot needs a free id; at the limit the fold is skipped.
        bool has_free_id(const storage_parameters& parameters) noexcept {
            return parameters.size() <= std::numeric_limits<uint32_t>::max();
        }

        // Only a literal or a bound $N is known before the statement runs; the rest is written while it runs.
        bool is_foldable(const storage_parameters& parameters, core::parameter_id_t id) {
            return parameters.kind(id) != parameter_kind::execution;
        }

        // A sub-query result or a LATERAL outer cell is written while the statement runs, so nothing that
        // reads it is foldable.
        bool is_deferred(const param_storage& slot, const storage_parameters& parameters) {
            if (!std::holds_alternative<core::parameter_id_t>(slot)) {
                return false;
            }
            return !is_foldable(parameters, components::expressions::as_parameter(slot));
        }

        // Every operand of a scalar expression is a foldable parameter id.
        bool
        all_params_are_constants(const scalar_expression_t& expr, size_t arity, const storage_parameters& parameters) {
            if (expr.params().size() != arity) {
                return false;
            }
            for (const auto& param : expr.params()) {
                if (is_deferred(param, parameters) || !std::holds_alternative<core::parameter_id_t>(param)) {
                    return false;
                }
            }
            return true;
        }

        // Try to fold a scalar arithmetic expression with constant params. On success, replaces the
        // expression's params with a single parameter_id_t of a NEW slot that holds the computed result
        // (a slot keeps its type, and the result may have another).
        bool
        try_fold_scalar(scalar_expression_t& expr, parameter_node_t* parameters, const graph_execution_context& ctx) {
            const auto op = folding_operator(expr.type());
            if (op == operator_code::invalid) {
                return false;
            }
            const size_t arity = operators::arity_of(op) == operators::operator_arity::binary ? 2 : 1;
            const auto& storage = parameters->parameters();
            if (!all_params_are_constants(expr, arity, storage) || !has_free_id(storage) ||
                expr.result_type().type() == types::logical_type::INVALID) {
                return false;
            }

            const auto left_id = components::expressions::as_parameter(expr.params()[0]);
            if (storage.is_null(left_id)) {
                return false;
            }
            const auto right_id = arity == 2 ? components::expressions::as_parameter(expr.params()[1]) : left_id;
            if (storage.is_null(right_id)) {
                return false;
            }

            // Whatever the kernel refuses (a zero divisor, an overflow, operands of different types) is left
            // for the runtime to report.
            vector::vector_t out(storage.resource(), expr.result_type(), 1);
            const auto error =
                arity == 2
                    ? vector::operations::apply_binary(op, storage.at(left_id), storage.at(right_id), &out, ctx, 1)
                    : vector::operations::apply_unary(op, storage.at(left_id), &out, ctx, 1);
            if (error.contains_error()) {
                return false;
            }
            out.set_vector_type(vector::vector_type::CONSTANT);

            const auto folded_id = parameters->add_parameter(std::move(out), parameter_kind::literal);
            expr.params().clear();
            expr.append_param(folded_id);
            return true;
        }

        // Run the registered cast over a foldable constant with the real context; the result goes to a NEW
        // slot. A cast the kernel refuses is left for the runtime, which raises it only for a row that
        // reaches it.
        std::optional<core::parameter_id_t>
        try_fold_cast(const cast_expression_t& expr, parameter_node_t* parameters, const graph_execution_context& ctx) {
            if (!std::holds_alternative<core::parameter_id_t>(expr.child()) || !expr.cast() ||
                expr.result_type().type() == types::logical_type::INVALID) {
                return std::nullopt;
            }
            const auto& storage = parameters->parameters();
            const auto child_id = components::expressions::as_parameter(expr.child());
            if (!is_foldable(storage, child_id) || !has_free_id(storage)) {
                return std::nullopt;
            }
            vector::vector_t out(storage.resource(), expr.result_type(), 1);
            if (expr.cast()(expr.kind(), storage.at(child_id), &out, ctx, 1).contains_error()) {
                return std::nullopt;
            }
            // A NULL result (a NULL operand, or a TRY_CAST that refused) stays a cast: folded, it would become an
            // all_unknown leaf, which the graph builder refuses under OR/AND/NOT (#747).
            if (out.is_null(0)) {
                return std::nullopt;
            }
            out.set_vector_type(vector::vector_type::CONSTANT);
            return parameters->add_parameter(std::move(out), parameter_kind::literal);
        }

        bool is_folded_constant(compare_type ct) noexcept {
            return ct == compare_type::all_true || ct == compare_type::all_false || ct == compare_type::all_unknown;
        }

        types::tri_bool_t folded_value(compare_type ct) noexcept {
            switch (ct) {
                case compare_type::all_true:
                    return types::tri_bool_t::yes;
                case compare_type::all_false:
                    return types::tri_bool_t::no;
                default:
                    return types::tri_bool_t::unknown;
            }
        }

        compare_type folded_type(types::tri_bool_t value) noexcept {
            switch (value) {
                case types::tri_bool_t::yes:
                    return compare_type::all_true;
                case types::tri_bool_t::no:
                    return compare_type::all_false;
                default:
                    return compare_type::all_unknown;
            }
        }

        bool is_value_comparison(compare_type ct) noexcept {
            switch (ct) {
                case compare_type::eq:
                case compare_type::ne:
                case compare_type::gt:
                case compare_type::lt:
                case compare_type::gte:
                case compare_type::lte:
                    return true;
                default:
                    return false;
            }
        }

        // Evaluate a constant comparison. Returns {true, result} on success; a refusal of the kernel is a skip.
        std::pair<bool, types::tri_bool_t> eval_compare(std::pmr::memory_resource* resource,
                                                        compare_type ct,
                                                        const vector::vector_t& left,
                                                        const vector::vector_t& right,
                                                        const graph_execution_context& ctx) {
            if (!is_value_comparison(ct)) {
                return {false, types::tri_bool_t::unknown};
            }
            if (left.is_null(0) || right.is_null(0)) {
                return {true, types::tri_bool_t::unknown};
            }
            vector::vector_t out(resource, types::complex_logical_type{types::logical_type::BOOLEAN}, 1);
            if (vector::operations::apply_binary(to_operator_code(ct), left, right, &out, ctx, 1).contains_error()) {
                return {false, types::tri_bool_t::unknown};
            }
            return {true, out.is_null(0) ? types::tri_bool_t::unknown : types::tri_of(out.get_value<bool>(0))};
        }

        std::pair<bool, types::tri_bool_t> eval_quantified(const vector::storage_parameters& storage,
                                                           const compare_expression_t& expr,
                                                           const vector::vector_t& probe,
                                                           const vector::vector_t& set) {
            vector::operations::element_test_t test{to_operator_code(expr.inner_op())};
            if (expr.inner_op() == compare_type::regex) {
                auto flags = expr.regex_flags_param();
                if (!flags.has_value() || storage.type(*flags).type() != types::logical_type::UTINYINT) {
                    return {false, types::tri_bool_t::unknown};
                }
                test = vector::operations::element_test_t{
                    vector::operations::match_flags_of(storage.at(*flags).get_value<uint8_t>(0))};
            } else if (!vector::operations::is_quantifiable(test.code())) {
                return {false, types::tri_bool_t::unknown};
            }
            vector::vector_t out(storage.resource(), types::complex_logical_type{types::logical_type::BOOLEAN}, 1);
            auto kind = expr.type() == compare_type::any ? vector::operations::quantifier::any
                                                         : vector::operations::quantifier::all;
            if (vector::operations::apply_quantified(test, kind, probe, set, &out, 1).contains_error()) {
                return {false, types::tri_bool_t::unknown};
            }
            return {true, out.is_null(0) ? types::tri_bool_t::unknown : types::tri_of(out.get_value<bool>(0))};
        }

        // Try to fold a compare expression where both sides are constant parameters
        void
        try_fold_compare(compare_expression_t& expr, parameter_node_t* parameters, const graph_execution_context& ctx) {
            // Only fold leaf comparisons (not union_and/or/not)
            if (is_union_compare_condition(expr.type())) {
                return;
            }
            if (is_folded_constant(expr.type()) || expr.do_not_fold()) {
                return;
            }
            if (is_deferred(expr.left(), parameters->parameters()) ||
                is_deferred(expr.right(), parameters->parameters())) {
                return;
            }

            bool left_is_param = std::holds_alternative<core::parameter_id_t>(expr.left());
            bool right_is_param = std::holds_alternative<core::parameter_id_t>(expr.right());

            if (left_is_param != right_is_param && is_value_comparison(expr.type())) {
                const auto constant_id =
                    components::expressions::as_parameter(left_is_param ? expr.left() : expr.right());
                if (parameters->parameters().is_null(constant_id)) {
                    expr.set_type(compare_type::all_unknown);
                }
                return;
            }

            // Both sides must be parameter_id_t
            if (!left_is_param || !right_is_param) {
                return;
            }

            auto left_id = components::expressions::as_parameter(expr.left());
            auto right_id = components::expressions::as_parameter(expr.right());

            const auto& storage = parameters->parameters();
            bool quantified = expr.type() == compare_type::any || expr.type() == compare_type::all;
            auto [ok, result] =
                quantified
                    ? eval_quantified(storage, expr, storage.at(left_id), storage.at(right_id))
                    : eval_compare(storage.resource(), expr.type(), storage.at(left_id), storage.at(right_id), ctx);
            if (ok) {
                expr.set_type(folded_type(result));
            }
            // otherwise this comparison kind has no fold
        }

        // Check if a union expression's children are all folded to a specific type
        void simplify_union(compare_expression_t* comp) {
            if (comp->type() != compare_type::union_and && comp->type() != compare_type::union_or) {
                return;
            }
            if (comp->children().empty()) {
                return;
            }

            bool is_and = (comp->type() == compare_type::union_and);
            auto dominating = is_and ? types::tri_bool_t::no : types::tri_bool_t::yes;

            auto folded = is_and ? types::tri_bool_t::yes : types::tri_bool_t::no;
            bool every_child_folded = true;
            for (const auto& child : comp->children()) {
                if (child->group() != expression_group::compare) {
                    every_child_folded = false;
                    continue;
                }
                auto ct = static_cast<const compare_expression_t*>(child.get())->type();
                if (!is_folded_constant(ct)) {
                    every_child_folded = false;
                    continue;
                }
                auto value = folded_value(ct);
                if (value == dominating) {
                    comp->set_type(folded_type(dominating));
                    return;
                }
                folded = is_and ? types::tri_and(folded, value) : types::tri_or(folded, value);
            }
            if (every_child_folded) {
                comp->set_type(folded_type(folded));
            }
        }

        // True when a scalar expression was folded down to the single id of a new slot.
        bool fold_expression(std::pmr::memory_resource* resource,
                             expression_ptr& expr,
                             parameter_node_t* parameters,
                             const graph_execution_context& ctx);

        // Promote a folded scalar or cast expression_ptr to parameter_id_t.
        // IMPORTANT: extract the id by value BEFORE assigning to slot,
        // because the assignment destroys the expression_ptr which may
        // free the expression (use-after-free if we hold a reference).
        void promote_slot(std::pmr::memory_resource* resource,
                          param_storage& slot,
                          parameter_node_t* parameters,
                          const graph_execution_context& ctx) {
            if (!std::holds_alternative<expression_ptr>(slot)) {
                return;
            }
            auto& nested = components::expressions::as_expr(slot);
            if (!nested) {
                return;
            }
            if (nested->group() == expression_group::scalar) {
                // Only an expression that really folded stands for its single operand; a one-operand
                // operator the fold refused still applies it.
                if (fold_expression(resource, nested, parameters, ctx)) {
                    auto* ns = static_cast<scalar_expression_t*>(nested.get());
                    auto id = components::expressions::as_parameter(ns->params()[0]);
                    slot = id;
                }
            } else if (nested->group() == expression_group::cast) {
                auto* cast = static_cast<cast_expression_t*>(nested.get());
                if (std::holds_alternative<expression_ptr>(cast->child())) {
                    promote_slot(resource, cast->child(), parameters, ctx);
                }
                if (const auto id = try_fold_cast(*cast, parameters, ctx)) {
                    slot = *id;
                }
            } else {
                fold_expression(resource, nested, parameters, ctx);
            }
        }

        // The value of a condition folding settled; false when it is left for the runtime.
        bool settled_condition(const param_storage& condition, types::tri_bool_t* value) {
            if (!is_expr(condition)) {
                return false;
            }
            const auto& expr = as_expr(condition);
            if (!expr || expr->group() != expression_group::compare) {
                return false;
            }
            const auto type = static_cast<const compare_expression_t*>(expr.get())->type();
            if (!is_folded_constant(type)) {
                return false;
            }
            *value = folded_value(type);
            return true;
        }

        // Drops the arms whose WHEN folded to FALSE or UNKNOWN; a WHEN folded to TRUE ends the CASE.
        void prune_case(std::pmr::memory_resource* resource, scalar_expression_t* choice) {
            auto& params = choice->params();
            const size_t arm_count = params.size() / 2;
            const bool has_else = params.size() % 2 == 1;
            std::pmr::vector<param_storage> kept(params.get_allocator().resource());
            bool ended = false;
            for (size_t arm = 0; arm < arm_count && !ended; arm++) {
                auto value = types::tri_bool_t::unknown;
                if (!settled_condition(params[arm * 2], &value)) {
                    kept.push_back(std::move(params[arm * 2]));
                    kept.push_back(std::move(params[arm * 2 + 1]));
                    continue;
                }
                if (value != types::tri_bool_t::yes) {
                    continue;
                }
                ended = true;
                // The arm every row reaches is the ELSE of the arms before it.
                if (kept.empty()) {
                    kept.push_back(std::move(params[arm * 2]));
                }
                kept.push_back(std::move(params[arm * 2 + 1]));
            }
            if (!ended && has_else) {
                if (kept.empty()) {
                    kept.push_back(expression_ptr{make_compare_expression(resource, compare_type::all_true)});
                }
                kept.push_back(std::move(params.back()));
            }
            // No arm is ever taken and there is no ELSE: the first arm stays, under its folded WHEN, for a NULL.
            if (kept.empty()) {
                kept.push_back(std::move(params[0]));
                kept.push_back(std::move(params[1]));
            }
            params = std::move(kept);
        }

        bool fold_scalar(std::pmr::memory_resource* resource,
                         scalar_expression_t* scalar,
                         parameter_node_t* parameters,
                         const graph_execution_context& ctx) {
            for (auto& param : scalar->params()) {
                if (!std::holds_alternative<expression_ptr>(param)) {
                    continue;
                }
                promote_slot(resource, param, parameters, ctx);
            }
            if (scalar->type() == scalar_type::case_expr) {
                prune_case(resource, scalar);
                return false;
            }
            return try_fold_scalar(*scalar, parameters, ctx);
        }

        void fold_arguments(std::pmr::memory_resource* resource,
                            std::pmr::vector<param_storage>& arguments,
                            parameter_node_t* parameters,
                            const graph_execution_context& ctx) {
            for (auto& argument : arguments) {
                promote_slot(resource, argument, parameters, ctx);
            }
        }

        void fold_compare(std::pmr::memory_resource* resource,
                          compare_expression_t* comp,
                          parameter_node_t* parameters,
                          const graph_execution_context& ctx) {
            for (auto& child : comp->children()) {
                fold_expression(resource, child, parameters, ctx);
            }
            if (std::holds_alternative<expression_ptr>(comp->left())) {
                promote_slot(resource, comp->left(), parameters, ctx);
            }
            if (std::holds_alternative<expression_ptr>(comp->right())) {
                promote_slot(resource, comp->right(), parameters, ctx);
            }
            try_fold_compare(*comp, parameters, ctx);
            simplify_union(comp);
            // NOT over a fully folded single child folds to the complementary constant (multi-child
            // union_not means NOT(child1 AND child2 ...) and keeps its children). Without this,
            // `WHERE NOT (1=2)` survived into filter construction, whose guards were Release-erased asserts.
            if (comp->type() == compare_type::union_not && comp->children().size() == 1 &&
                comp->children().front()->group() == expression_group::compare) {
                const auto child_type =
                    static_cast<const compare_expression_t*>(comp->children().front().get())->type();
                if (is_folded_constant(child_type)) {
                    comp->set_type(folded_type(types::tri_not(folded_value(child_type))));
                    comp->children().clear();
                }
            }
            if (comp->type() == compare_type::union_and || comp->type() == compare_type::union_or) {
                const auto neutral =
                    (comp->type() == compare_type::union_and) ? compare_type::all_true : compare_type::all_false;
                auto& ch = comp->children();
                ch.erase(std::remove_if(ch.begin(),
                                        ch.end(),
                                        [neutral](const expression_ptr& child) {
                                            if (child->group() != expression_group::compare) {
                                                return false;
                                            }
                                            return static_cast<const compare_expression_t*>(child.get())->type() ==
                                                   neutral;
                                        }),
                         ch.end());
            }
        }

        bool fold_expression(std::pmr::memory_resource* resource,
                             expression_ptr& expr,
                             parameter_node_t* parameters,
                             const graph_execution_context& ctx) {
            if (!expr) {
                return false;
            }
            if (expr->group() == expression_group::scalar) {
                return fold_scalar(resource, static_cast<scalar_expression_t*>(expr.get()), parameters, ctx);
            } else if (expr->group() == expression_group::compare) {
                fold_compare(resource, static_cast<compare_expression_t*>(expr.get()), parameters, ctx);
                auto* comp = static_cast<compare_expression_t*>(expr.get());
                if ((comp->type() == compare_type::union_and || comp->type() == compare_type::union_or) &&
                    comp->children().size() == 1) {
                    expr = comp->children().front();
                }
            } else if (expr->group() == expression_group::function) {
                fold_arguments(resource, static_cast<function_expression_t*>(expr.get())->args(), parameters, ctx);
            } else if (expr->group() == expression_group::aggregate) {
                fold_arguments(resource, static_cast<aggregate_expression_t*>(expr.get())->params(), parameters, ctx);
            } else if (expr->group() == expression_group::cast) {
                promote_slot(resource, static_cast<cast_expression_t*>(expr.get())->child(), parameters, ctx);
            }
            return false;
        }

        // A computation folded to one value stays an expression: the node lists its output by the expression's key.
        expression_ptr
        make_folded(std::pmr::memory_resource* resource, const expression_ptr& original, core::parameter_id_t id) {
            auto constant = make_scalar_expression(resource, scalar_type::constant, original->key());
            constant->append_param(id);
            constant->set_result_type(original->result_type());
            return expression_ptr{constant};
        }

        void fold_root(std::pmr::memory_resource* resource,
                       expression_ptr& expr,
                       parameter_node_t* parameters,
                       const graph_execution_context& ctx) {
            if (!expr) {
                return;
            }
            if (fold_expression(resource, expr, parameters, ctx)) {
                const auto id = as_parameter(static_cast<scalar_expression_t*>(expr.get())->params()[0]);
                expr = make_folded(resource, expr, id);
                return;
            }
            if (expr->group() == expression_group::cast) {
                if (const auto id = try_fold_cast(*static_cast<cast_expression_t*>(expr.get()), parameters, ctx)) {
                    expr = make_folded(resource, expr, *id);
                }
            }
        }

        // The nodes whose expressions the executor computes.
        bool computes_expressions(node_type type) noexcept {
            switch (type) {
                case node_type::match_t:
                case node_type::having_t:
                case node_type::join_t:
                case node_type::group_t:
                    return true;
                default:
                    return false;
            }
        }

    } // namespace

    void fold_constants(std::pmr::memory_resource* resource,
                        const logical_plan::node_ptr& node,
                        logical_plan::parameter_node_t* parameters,
                        const graph_execution_context& ctx) {
        OTB_ZONE_N("optimizer::fold_constants");
        if (!node) {
            return;
        }

        // BFS collect all nodes, then process in reverse (bottom-up)
        std::vector<logical_plan::node_ptr> stack{node};
        std::vector<logical_plan::node_ptr> order;
        while (!stack.empty()) {
            auto current = std::move(stack.back());
            stack.pop_back();
            for (const auto& child : current->children()) {
                stack.push_back(child);
            }
            order.push_back(std::move(current));
        }

        for (auto it = order.rbegin(); it != order.rend(); ++it) {
            if ((*it)->type() == logical_plan::node_type::update_t) {
                for (auto& value : static_cast<logical_plan::node_update_t*>(it->get())->updates()) {
                    fold_root(resource, value, parameters, ctx);
                }
                continue;
            }
            if (!computes_expressions((*it)->type())) {
                continue;
            }
            for (auto& expr : (*it)->expressions()) {
                fold_root(resource, expr, parameters, ctx);
            }
        }
    }

} // namespace components::planner::optimizer
