#pragma once

#include <components/expressions/aggregate_expression.hpp>
#include <components/expressions/cast_expression.hpp>
#include <components/expressions/compare_expression.hpp>
#include <components/expressions/function_expression.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/expressions/sort_expression.hpp>

namespace components::expressions {

    // Calls fn(key_t&) for every column key `expr` reads, at any depth.
    template<typename Fn>
    void for_each_referenced_key(const expression_ptr& expr, Fn&& fn);

    template<typename Fn>
    void for_each_key_in_param(param_storage& param, Fn&& fn) {
        if (is_key(param)) {
            fn(as_key(param));
        } else if (is_expr(param)) {
            for_each_referenced_key(as_expr(param), fn);
        }
    }

    template<typename Fn>
    void for_each_referenced_key(const expression_ptr& expr, Fn&& fn) {
        if (!expr) {
            return;
        }
        switch (expr->group()) {
            case expression_group::compare: {
                auto* cmp = static_cast<compare_expression_t*>(expr.get());
                if (is_union_compare_condition(cmp->type())) {
                    for (auto& child : cmp->children()) {
                        for_each_referenced_key(child, fn);
                    }
                } else {
                    for_each_key_in_param(cmp->left(), fn);
                    for_each_key_in_param(cmp->right(), fn);
                }
                break;
            }
            case expression_group::scalar: {
                auto* sc = static_cast<scalar_expression_t*>(expr.get());
                for (auto& param : sc->params()) {
                    for_each_key_in_param(param, fn);
                }
                break;
            }
            case expression_group::aggregate: {
                auto* agg = static_cast<aggregate_expression_t*>(expr.get());
                for (auto& param : agg->params()) {
                    for_each_key_in_param(param, fn);
                }
                break;
            }
            case expression_group::sort: {
                for_each_key_in_param(static_cast<sort_expression_t*>(expr.get())->operand(), fn);
                break;
            }
            case expression_group::function: {
                auto* func = static_cast<function_expression_t*>(expr.get());
                for (auto& arg : func->args()) {
                    for_each_key_in_param(arg, fn);
                }
                break;
            }
            case expression_group::cast: {
                for_each_key_in_param(static_cast<cast_expression_t*>(expr.get())->child(), fn);
                break;
            }
            default:
                break;
        }
    }

} // namespace components::expressions
