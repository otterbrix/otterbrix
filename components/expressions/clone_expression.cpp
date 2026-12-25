#include "clone_expression.hpp"

#include "aggregate_expression.hpp"
#include "cast_expression.hpp"
#include "compare_expression.hpp"
#include "function_expression.hpp"
#include "scalar_expression.hpp"
#include "sort_expression.hpp"

#include <cassert>

namespace components::expressions {
    namespace {
        // key_t is rebuilt on `resource` (not a plain copy) so the clone doesn't stay bound to the source arena it's meant to outlive.
        param_storage clone_param(std::pmr::memory_resource* resource, const param_storage& param) {
            if (is_expr(param)) {
                return param_storage{clone_expression(resource, as_expr(param))};
            }
            if (is_key(param)) {
                return param_storage{key_t{as_key(param), resource}};
            }
            return param;
        }

        compute::function_ptr copy_function(std::pmr::memory_resource* resource, const compute::function* function) {
            return function == nullptr ? compute::no_function() : function->get_copy(resource);
        }
    } // namespace

    expression_ptr clone_expression(std::pmr::memory_resource* resource, const expression_ptr& expr) {
        if (!expr) {
            return nullptr;
        }
        expression_ptr copy;
        switch (expr->group()) {
            case expression_group::compare: {
                const auto* src = static_cast<const compare_expression_t*>(expr.get());
                auto dst = make_compare_expression(resource,
                                                   src->type(),
                                                   clone_param(resource, src->left()),
                                                   clone_param(resource, src->right()));
                dst->set_key(key_t{src->key(), resource});
                dst->set_inner_op(src->inner_op());
                if (src->do_not_fold()) {
                    dst->make_unfoldable();
                }
                if (const auto flags = src->regex_flags_param()) {
                    dst->set_regex_flags(*flags);
                }
                dst->add_function_uid(src->function_uid());
                dst->set_function(copy_function(resource, src->function()));
                for (const auto& child : src->children()) {
                    dst->append_child(clone_expression(resource, child));
                }
                copy = std::move(dst);
                break;
            }
            case expression_group::scalar: {
                const auto* src = static_cast<const scalar_expression_t*>(expr.get());
                auto dst = make_scalar_expression(resource, src->type(), key_t{src->key(), resource});
                for (const auto& param : src->params()) {
                    dst->append_param(clone_param(resource, param));
                }
                copy = std::move(dst);
                break;
            }
            case expression_group::aggregate: {
                const auto* src = static_cast<const aggregate_expression_t*>(expr.get());
                auto dst =
                    make_aggregate_over(make_function_expression(resource, function_qualified_name_t{src->full_name()}),
                                        key_t{src->key(), resource});
                dst->set_pin(src->pin());
                dst->set_function(copy_function(resource, src->function()));
                dst->set_pins({src->pins().begin(), src->pins().end(), resource});
                dst->set_scope(src->scope());
                dst->set_distinct(src->is_distinct());
                dst->set_mergeable(src->is_mergeable());
                for (const auto& param : src->params()) {
                    dst->append_param(clone_param(resource, param));
                }
                copy = std::move(dst);
                break;
            }
            case expression_group::sort: {
                const auto* src = static_cast<const sort_expression_t*>(expr.get());
                auto sort = make_sort_expression(resource,
                                                 clone_param(resource, src->operand()),
                                                 src->order(),
                                                 src->null_order());
                sort->set_ordinal(src->ordinal());
                copy = std::move(sort);
                copy->key() = key_t{src->key(), resource};
                break;
            }
            case expression_group::function: {
                const auto* src = static_cast<const function_expression_t*>(expr.get());
                std::pmr::vector<param_storage> args{resource};
                args.reserve(src->args().size());
                for (const auto& arg : src->args()) {
                    args.push_back(clone_param(resource, arg));
                }
                auto dst =
                    make_function_expression(resource, function_qualified_name_t{src->full_name()}, std::move(args));
                dst->set_key(key_t{src->key(), resource});
                dst->set_pin(src->pin());
                dst->set_function(copy_function(resource, src->function()));
                dst->set_pins({src->pins().begin(), src->pins().end(), resource});
                dst->set_scope(src->scope());
                dst->set_volatility(src->volatility());
                dst->set_distinct(src->is_distinct());
                dst->set_star_argument(src->has_star_argument());
                copy = std::move(dst);
                break;
            }
            case expression_group::cast: {
                const auto* src = static_cast<const cast_expression_t*>(expr.get());
                copy = make_cast_expression(resource,
                                            clone_param(resource, src->child()),
                                            src->result_type(),
                                            src->cast(),
                                            src->kind(),
                                            src->is_inserted());
                copy->key() = key_t{src->key(), resource};
                break;
            }
            case expression_group::invalid: {
                // No expression_i subclass carries group invalid — unreachable.
                assert(false);
                return nullptr;
            }
        }
        copy->set_result_alias(expr->result_alias());
        copy->set_result_type(expr->result_type());
        copy->set_cardinality(expr->cardinality());
        return copy;
    }

    detached_expression_t::detached_expression_t(expression_ptr tree) noexcept
        : tree_(std::move(tree)) {}

    detached_expression_t detached_expression_t::detach(std::pmr::memory_resource* target, const expression_ptr& expr) {
        return detached_expression_t{clone_expression(target, expr)};
    }

    expression_ptr detached_expression_t::attach(std::pmr::memory_resource* resource) const {
        return clone_expression(resource, tree_);
    }

    detached_expression_t detached_expression_t::copy(std::pmr::memory_resource* target) const {
        return detach(target, tree_);
    }
} // namespace components::expressions
