#pragma once

#include "node.hpp"
#include "node_check_constraint.hpp"
#include "node_create_constraint.hpp"
#include "node_delete.hpp"
#include "node_function.hpp"
#include "node_insert.hpp"
#include "node_insert_on_conflict.hpp"
#include "node_update.hpp"

#include <components/expressions/aggregate_expression.hpp>
#include <components/expressions/cast_expression.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/expressions/function_expression.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/expressions/sort_expression.hpp>

#include <memory_resource>
#include <type_traits>
#include <vector>

namespace components::expressions {

    // Every expression in `expr`, `expr` itself and an aggregate's own call included, the outer one first.
    template<typename Visit>
    void for_each_expression(const expression_ptr& expr, Visit& visit) {
        if (!expr) {
            return;
        }
        visit(expr);
        const auto walk_param = [&visit](const param_storage& param) {
            if (is_expr(param)) {
                for_each_expression(as_expr(param), visit);
            }
        };
        switch (expr->group()) {
            case expression_group::compare: {
                auto* e = static_cast<compare_expression_t*>(expr.get());
                walk_param(e->left());
                walk_param(e->right());
                for (const auto& child : e->children()) {
                    for_each_expression(child, visit);
                }
                break;
            }
            case expression_group::scalar: {
                auto* e = static_cast<scalar_expression_t*>(expr.get());
                for (const auto& param : e->params()) {
                    walk_param(param);
                }
                break;
            }
            case expression_group::aggregate: {
                auto* e = static_cast<aggregate_expression_t*>(expr.get());
                for (const auto& param : e->params()) {
                    walk_param(param);
                }
                for_each_expression(e->child(), visit);
                break;
            }
            case expression_group::function: {
                auto* e = static_cast<function_expression_t*>(expr.get());
                for (const auto& arg : e->args()) {
                    walk_param(arg);
                }
                break;
            }
            case expression_group::cast: {
                walk_param(static_cast<cast_expression_t*>(expr.get())->child());
                break;
            }
            case expression_group::sort: {
                walk_param(static_cast<sort_expression_t*>(expr.get())->operand());
                break;
            }
            case expression_group::invalid:
                break;
        }
    }

    // Every function call in `expr`, an aggregate's own call included, the outer call first.
    template<typename Visit>
    void for_each_call(const expression_ptr& expr, Visit& visit) {
        auto calls = [&visit](const expression_ptr& each) {
            if (each->group() == expression_group::function) {
                visit(*static_cast<function_expression_t*>(each.get()));
            }
        };
        for_each_expression(expr, calls);
    }

} // namespace components::expressions

namespace components::logical_plan {

    // `node` as its own kind, as const as it is.
    template<typename Kind, typename Node>
    auto as_kind(Node* node) {
        return static_cast<std::conditional_t<std::is_const_v<Node>, const Kind*, Kind*>>(node);
    }

    // Every expression the plan's nodes carry, `on_expression`ed with the node that carries it and whether it is in a
    // CHECK: the nodes' expressions, an UPDATE's SET list, RETURNING, an ON CONFLICT's WHERE; in a CHECK: a CHECK
    // constraint's expression and the CHECK predicates a DML carries; a table function's node_function_t goes to
    // `on_table_function`. A DEFAULT is a constant by then. A const plan is walked as it is.
    template<typename Node, typename OnExpression, typename OnTableFunction>
    requires std::is_same_v<std::remove_const_t<Node>, node_t> void
    for_each_plan_expression(Node* root, OnExpression& on_expression, OnTableFunction& on_table_function) {
        if (root == nullptr) {
            return;
        }
        std::pmr::vector<Node*> pending{{root}, root->resource()};
        while (!pending.empty()) {
            auto* node = pending.back();
            pending.pop_back();
            if (node == nullptr) {
                continue;
            }
            const auto plain = [&on_expression, node](const expressions::expression_ptr& expression) {
                on_expression(expression, *node, false);
            };
            const auto in_check = [&on_expression, node](const expressions::expression_ptr& expression) {
                on_expression(expression, *node, true);
            };
            const auto each = [&plain](const std::pmr::vector<expressions::expression_ptr>& expressions) {
                for (const auto& expression : expressions) {
                    plain(expression);
                }
            };
            const auto checks =
                [&in_check](const std::vector<std::pair<std::string, expressions::expression_ptr>>& checks) {
                    for (const auto& check : checks) {
                        in_check(check.second);
                    }
                };
            each(node->expressions());
            switch (node->type()) {
                case node_type::function_t:
                    on_table_function(*as_kind<node_function_t>(node), *node);
                    break;
                case node_type::update_t: {
                    const auto* update = as_kind<node_update_t>(node);
                    each(update->updates());
                    each(update->returning());
                    checks(update->check_predicates());
                    break;
                }
                case node_type::insert_t: {
                    const auto* insert = as_kind<node_insert_t>(node);
                    each(insert->returning());
                    checks(insert->check_predicates());
                    break;
                }
                case node_type::delete_t:
                    each(as_kind<node_delete_t>(node)->returning());
                    break;
                case node_type::check_constraint_t:
                    checks(as_kind<node_check_constraint_t>(node)->check_predicates());
                    break;
                case node_type::insert_on_conflict_t:
                    plain(as_kind<node_insert_on_conflict_t>(node)->on_conflict().target_where);
                    break;
                case node_type::create_constraint_t:
                    in_check(as_kind<node_create_constraint_t>(node)->check_expression());
                    break;
                default:
                    break;
            }
            for (const auto& child : node->children()) {
                pending.push_back(child.get());
            }
        }
    }

    // Every function call of the plan (for_each_plan_expression's), `visit`ed with its function_expression_t, or with
    // the node_function_t of a table function, then the node that carries it and whether it is in a CHECK: the calls
    // stay the callers' to change.
    template<typename Node, typename Visit>
    requires std::is_same_v<std::remove_const_t<Node>, node_t> void for_each_plan_call(Node* root, Visit& visit) {
        auto on_expression = [&visit](const expressions::expression_ptr& expression, Node& node, bool in_check) {
            auto each = [&visit, &node, in_check](auto& call) { visit(call, node, in_check); };
            expressions::for_each_call(expression, each);
        };
        auto on_table_function = [&visit](auto& function, Node& node) { visit(function, node, false); };
        for_each_plan_expression(root, on_expression, on_table_function);
    }

} // namespace components::logical_plan
