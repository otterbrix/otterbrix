#include <components/expressions/aggregate_expression.hpp>
#include <components/expressions/clone_expression.hpp>
#include <components/expressions/expression_equivalence.hpp>
#include <components/expressions/function_expression.hpp>
#include <components/expressions/jsonb_path.hpp>
#include <components/expressions/scalar_expression.hpp>
#include <components/logical_plan/node_function.hpp>
#include <components/sql/parser/parser.h>
#include <components/sql/transformer/transformer.hpp>
#include <components/sql/transformer/utils.hpp>
#include <components/vector/operations/apply_quantified.hpp>
#include <components/vector/vector_builders.hpp>
#include <core/pmr.hpp>
#include <core/regex/like_to_regex.hpp>

using namespace components::expressions;

namespace components::sql::transform {
    namespace {
        [[nodiscard]] bool is_row_comparison(compare_type type, const A_Expr* node) {
            switch (type) {
                case compare_type::eq:
                case compare_type::ne:
                case compare_type::lt:
                case compare_type::lte:
                case compare_type::gt:
                case compare_type::gte:
                    return node->lexpr && node->rexpr && nodeTag(node->lexpr) == T_RowExpr &&
                           nodeTag(node->rexpr) == T_RowExpr;
                default:
                    return false;
            }
        }

        // ROW(..) op ROW(..) is rewritten pairwise as PostgreSQL does (parse_expr.c make_row_comparison_op):
        // `=` is the AND and `<>` the OR of the pairwise operators; an ordering operator is the chain
        // `a1 < b1 OR (a1 = b1 AND a2 < b2) OR ...` whose last link keeps the operator itself. Under
        // three-valued logic that chain is NULL at the first NULL pair that no earlier pair settled,
        // which is EEOP_ROWCOMPARE_STEP (execExprInterp.c).
        template<typename Operand>
        core::result_wrapper_t<compare_expression_ptr> lower_row_comparison(std::pmr::memory_resource* resource,
                                                                            compare_type type,
                                                                            const A_Expr* node,
                                                                            Operand&& operand) {
            const auto& left = pg_ptr_cast<RowExpr>(node->lexpr)->args->lst;
            const auto& right = pg_ptr_cast<RowExpr>(node->rexpr)->args->lst;
            if (left.size() != right.size()) {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"unequal number of entries in row expressions", resource});
            }
            if (left.empty()) {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"cannot compare rows of zero length", resource});
            }
            std::pmr::vector<param_storage> lefts(resource);
            std::pmr::vector<param_storage> rights(resource);
            for (auto l = left.begin(), r = right.begin(); l != left.end(); ++l, ++r) {
                VALUE_OR_RETURN(auto lhs, operand(pg_ptr_cast<Node>(l->data)));
                VALUE_OR_RETURN(auto rhs, operand(pg_ptr_cast<Node>(r->data)));
                lefts.push_back(std::move(lhs));
                rights.push_back(std::move(rhs));
            }
            // Later passes rewrite expression nodes in place, so a node serves one comparison only: the first
            // use takes the original, every further use a deep copy.
            std::pmr::vector<bool> taken(lefts.size(), false, resource);
            const auto operand_copy = [&](const param_storage& param, bool again) -> param_storage {
                if (!again) {
                    return param;
                }
                if (const auto* nested = std::get_if<expression_ptr>(&param)) {
                    return param_storage{clone_expression(resource, *nested)};
                }
                return param;
            };
            const auto pair = [&](compare_type pair_type, size_t i) {
                const bool again = taken[i];
                taken[i] = true;
                return make_compare_expression(resource,
                                               pair_type,
                                               operand_copy(lefts[i], again),
                                               operand_copy(rights[i], again));
            };
            const auto union_of = [&](compare_type union_type) {
                return make_compare_union_expression(resource, union_type);
            };
            if (lefts.size() == 1) {
                return pair(type, 0);
            }
            if (type == compare_type::eq || type == compare_type::ne) {
                auto joined = union_of(type == compare_type::eq ? compare_type::union_and : compare_type::union_or);
                for (size_t i = 0; i < lefts.size(); i++) {
                    joined->append_child(pair(type, i));
                }
                return joined;
            }
            const auto strict =
                (type == compare_type::lt || type == compare_type::lte) ? compare_type::lt : compare_type::gt;
            auto chain = union_of(compare_type::union_or);
            for (size_t k = 0; k < lefts.size(); k++) {
                const auto link = k + 1 == lefts.size() ? type : strict;
                if (k == 0) {
                    chain->append_child(pair(link, 0));
                    continue;
                }
                auto term = union_of(compare_type::union_and);
                for (size_t j = 0; j < k; j++) {
                    term->append_child(pair(compare_type::eq, j));
                }
                term->append_child(pair(link, k));
                chain->append_child(term);
            }
            return chain;
        }

        // Matches qualifier and DISTINCT flag too: ignoring either would bind `HAVING d.count(x)` or
        // `HAVING count(DISTINCT x)` to a plain count(x).
        const expressions::expression_i* find_call(const expressions::expression_i* expr,
                                                   const function_qualified_name_t& name,
                                                   const std::pmr::vector<expressions::param_storage>& args,
                                                   bool args_comparable,
                                                   bool distinct);

        const expressions::expression_i* find_call_in(const expressions::param_storage& param,
                                                      const function_qualified_name_t& name,
                                                      const std::pmr::vector<expressions::param_storage>& args,
                                                      bool args_comparable,
                                                      bool distinct) {
            if (!std::holds_alternative<expressions::expression_ptr>(param)) {
                return nullptr;
            }
            const auto& nested = std::get<expressions::expression_ptr>(param);
            return nested ? find_call(nested.get(), name, args, args_comparable, distinct) : nullptr;
        }

        const expressions::expression_i* find_call(const expressions::expression_i* expr,
                                                   const function_qualified_name_t& name,
                                                   const std::pmr::vector<expressions::param_storage>& args,
                                                   bool args_comparable,
                                                   bool distinct) {
            if (expr == nullptr) {
                return nullptr;
            }
            switch (expr->group()) {
                case expression_group::aggregate: {
                    const auto* agg = static_cast<const aggregate_expression_t*>(expr);
                    if (agg->full_name() == name && agg->is_distinct() == distinct &&
                        (!args_comparable || agg->params() == args)) {
                        return expr;
                    }
                    for (const auto& param : agg->params()) {
                        if (const auto* found = find_call_in(param, name, args, args_comparable, distinct)) {
                            return found;
                        }
                    }
                    return nullptr;
                }
                case expression_group::function: {
                    const auto* call = static_cast<const function_expression_t*>(expr);
                    if (call->full_name() == name && call->is_distinct() == distinct &&
                        (!args_comparable || call->args() == args)) {
                        return expr;
                    }
                    for (const auto& param : call->args()) {
                        if (const auto* found = find_call_in(param, name, args, args_comparable, distinct)) {
                            return found;
                        }
                    }
                    return nullptr;
                }
                case expression_group::cast:
                    return find_call_in(static_cast<const expressions::cast_expression_t*>(expr)->child(),
                                        name,
                                        args,
                                        args_comparable,
                                        distinct);
                case expression_group::scalar: {
                    for (const auto& param : static_cast<const scalar_expression_t*>(expr)->params()) {
                        if (const auto* found = find_call_in(param, name, args, args_comparable, distinct)) {
                            return found;
                        }
                    }
                    return nullptr;
                }
                case expression_group::compare: {
                    const auto* cmp = static_cast<const compare_expression_t*>(expr);
                    if (const auto* found = find_call_in(cmp->left(), name, args, args_comparable, distinct)) {
                        return found;
                    }
                    if (const auto* found = find_call_in(cmp->right(), name, args, args_comparable, distinct)) {
                        return found;
                    }
                    for (const auto& child : cmp->children()) {
                        if (const auto* found = find_call(child.get(), name, args, args_comparable, distinct)) {
                            return found;
                        }
                    }
                    return nullptr;
                }
                default:
                    return nullptr;
            }
        }
    } // namespace

    namespace {
        // compare_type::invalid means no scalar complement exists (regex is handled separately).
        compare_type negate_scalar_compare(compare_type op) noexcept {
            switch (op) {
                case compare_type::eq:
                    return compare_type::ne;
                case compare_type::ne:
                    return compare_type::eq;
                case compare_type::lt:
                    return compare_type::gte;
                case compare_type::lte:
                    return compare_type::gt;
                case compare_type::gt:
                    return compare_type::lte;
                case compare_type::gte:
                    return compare_type::lt;
                default:
                    return compare_type::invalid;
            }
        }

        // [NOT] [I]LIKE
        bool is_like_operator(std::string_view op_str) {
            return op_str == "~~" || op_str == "~~*" || op_str == "!~~" || op_str == "!~~*";
        }

        uint8_t like_mode_of(std::string_view op_str) {
            return vector::operations::match_mode_of({.glob = true,
                                                      .case_insensitive = op_str == "~~*" || op_str == "!~~*",
                                                      .negate = op_str == "!~~" || op_str == "!~~*"});
        }

        // The comparison an ANY / ALL quantifies; a match carries its mode as well
        struct quantified_op_t {
            compare_type op;
            uint8_t mode;
        };

        bool is_posix_regex_operator(std::string_view op) {
            return op == "~" || op == "!~" || op == "~*" || op == "!~*";
        }

        // PostgreSQL's `~` finds a match anywhere; regexp_like is that function, unlike LIKE's whole-string mode.
        expression_ptr make_regex_like_expression(std::pmr::memory_resource* resource,
                                                  logical_plan::execution_plan_t* plan,
                                                  std::string_view op,
                                                  param_storage left,
                                                  param_storage right) {
            std::pmr::vector<param_storage> args{resource};
            args.emplace_back(std::move(left));
            args.emplace_back(std::move(right));
            if (op == "~*" || op == "!~*") {
                args.emplace_back(
                    plan->parameters->add_parameter(vector::make_scalar(resource, std::string{"i"}),
                                                    vector::parameter_kind::literal));
            }
            auto call = make_function_expression(
                resource,
                function_qualified_name_t{core::function_name_t{std::string{"regexp_like"}}},
                std::move(args));
            if (op == "!~" || op == "!~*") {
                auto negate = make_compare_union_expression(resource, compare_type::union_not);
                negate->append_child(call);
                return negate;
            }
            return call;
        }

        quantified_op_t quantified_op(std::string_view op_str) {
            if (is_like_operator(op_str)) {
                return {compare_type::regex, like_mode_of(op_str)};
            }
            return {get_compare_type(op_str), 0};
        }
    } // namespace

    core::result_wrapper_t<expression_ptr>
    transformer::transform_a_expr_arithmetic(A_Expr* node,
                                             const name_collection_t& names,
                                             logical_plan::execution_plan_t* plan) {
        if (get_arithmetic_scalar_type(std::string_view(strVal(node->name->lst.front().data))) ==
            scalar_type::invalid) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"invalid arithmetics operator", resource_});
        }
        VALUE_OR_RETURN(auto operand, transform_expression(pg_ptr_cast<Node>(node), expression_context_t{names, plan}));
        return as_expression(std::move(operand));
    }

    expression_ptr transformer::as_expression(param_storage operand) {
        if (std::holds_alternative<expression_ptr>(operand)) {
            return std::get<expression_ptr>(operand);
        }
        auto value = make_scalar_expression(
            resource_,
            std::holds_alternative<expressions::key_t>(operand) ? scalar_type::get_field : scalar_type::constant);
        value->append_param(std::move(operand));
        return value;
    }

    core::result_wrapper_t<expression_ptr> transformer::lower_operator_function(A_Expr* node,
                                                                                std::string_view op,
                                                                                operator_function_t function,
                                                                                const expression_context_t& context) {
        const bool has_left = node->lexpr != nullptr;
        const bool has_right = node->rexpr != nullptr;
        bool spelled_as_declared = false;
        switch (function.fixity) {
            case operator_fixity_t::infix:
                spelled_as_declared = has_left && has_right;
                break;
            case operator_fixity_t::prefix:
                spelled_as_declared = !has_left && has_right;
                break;
            case operator_fixity_t::postfix:
                spelled_as_declared = has_left && !has_right;
                break;
        }
        if (!spelled_as_declared) {
            std::string spelling{"operator does not exist: "};
            if (has_left) {
                spelling += "<value> ";
            }
            spelling += op;
            if (has_right) {
                spelling += " <value>";
            }
            return core::error_t(core::error_code_t::sql_parse_error, std::pmr::string{spelling, resource_});
        }
        auto call =
            make_function_expression(resource_,
                                     function_qualified_name_t{core::function_name_t{std::string{function.name}}});
        if (has_left) {
            VALUE_OR_RETURN(auto lhs, transform_expression(node->lexpr, context));
            call->args().push_back(std::move(lhs));
        }
        if (has_right) {
            VALUE_OR_RETURN(auto rhs, transform_expression(node->rexpr, context));
            call->args().push_back(std::move(rhs));
        }
        return expression_ptr{call};
    }

    core::result_wrapper_t<param_storage> transformer::transform_expression(Node* node,
                                                                            const expression_context_t& context) {
        VALUE_OR_RETURN(auto operand, transform_expression_impl(node, context));
        if (context.group_keys == nullptr || !expressions::is_expr(operand)) {
            return operand;
        }
        const auto& produced = expressions::as_expr(operand);
        const auto& parameters = context.plan->parameters->parameters();
        for (size_t index = 0; index < context.group_keys->size(); index++) {
            const auto& key = (*context.group_keys)[index];
            if (!expressions::same_computation(produced, key, parameters)) {
                continue;
            }
            expressions::key_t reference{resource_, group_key_alias(index)};
            bool emitted = false;
            for (const auto& expr : context.group->expressions()) {
                const bool is_marker =
                    expr->group() == expression_group::scalar &&
                    static_cast<const scalar_expression_t*>(expr.get())->type() == scalar_type::group_field;
                if (!is_marker && expr->key() == reference) {
                    emitted = true;
                    break;
                }
            }
            if (!emitted) {
                auto hidden = expressions::clone_expression(resource_, key);
                hidden->key() = reference;
                context.group->append_expression(std::move(hidden));
            }
            return param_storage{reference};
        }
        return operand;
    }

    std::string transformer::group_key_alias(size_t index) { return "__group_key_" + std::to_string(index); }

    core::result_wrapper_t<param_storage> transformer::transform_expression_impl(Node* node,
                                                                                 const expression_context_t& context) {
        const auto& names = context.names;
        auto* params = context.plan->parameters.get();
        auto recurse = [&](Node* operand) { return transform_expression(operand, context); };

        node = strip_unary_plus(node);
        if (!node) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"operator is missing its operand", resource_});
        }

        switch (nodeTag(node)) {
            case T_ColumnRef: {
                auto* col_ref = pg_ptr_cast<ColumnRef>(node);
                if (nodeTag(col_ref->fields->lst.back().data) == T_A_Star) {
                    if (col_ref->fields->lst.size() == 1) {
                        return param_storage{expression_ptr{make_scalar_expression(resource_,
                                                                                   scalar_type::star_expand,
                                                                                   expressions::key_t{resource_})}};
                    }
                    VALUE_OR_RETURN(auto star_col, columnref_to_field(resource_, col_ref, names));
                    if (star_col.is_qualified()) {
                        std::pmr::vector<std::pmr::string> star_path{resource_};
                        star_path.emplace_back(std::pmr::string{star_col.table.collection.t, resource_});
                        star_path.emplace_back(std::pmr::string{"*", resource_});
                        expressions::key_t star_key{std::move(star_path)};
                        star_key.set_source_element(star_col.field.source_element());
                        return param_storage{expression_ptr{
                            make_scalar_expression(resource_, scalar_type::star_expand, std::move(star_key))}};
                    }
                }
                if (auto corr = try_lateral_correlate(col_ref, names)) {
                    if (context.aggregates != expression_placement_t::select) {
                        return *corr;
                    }
                    auto correlated = make_scalar_expression(
                        resource_,
                        scalar_type::constant,
                        expressions::key_t{resource_, std::string(strVal(col_ref->fields->lst.back().data))});
                    correlated->append_param(*corr);
                    return param_storage{expression_ptr{correlated}};
                }
                VALUE_OR_RETURN(auto key, columnref_to_field(resource_, col_ref, names));
                return key.field;
            }
            case T_A_Indirection: {
                auto* indirection = pg_ptr_cast<A_Indirection>(node);
                VALUE_OR_RETURN(auto lowered, lower_current_schemas_first(indirection, context.plan));
                if (lowered) {
                    return param_storage{std::move(lowered)};
                }
                VALUE_OR_RETURN(auto key, indirection_to_field(resource_, indirection, names));
                return key.field;
            }
            case T_ParamRef:
            case T_A_Const:
            case T_RowExpr:
            case T_A_ArrayExpr: {
                VALUE_OR_RETURN(auto param, add_param_value(node, params));
                return param;
            }
            case T_TypeCast: {
                auto* cast = pg_ptr_cast<TypeCast>(node);
                const auto kind = cast->try_cast ? casts::cast_kind::try_cast : casts::cast_kind::cast;
                if (!cast->arg) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"cast is missing its operand", resource_});
                }
                if (nodeTag(cast->arg) == T_ColumnRef) {
                    VALUE_OR_RETURN(auto target_type, get_type(resource_, cast->typeName));
                    VALUE_OR_RETURN(auto col, columnref_to_field(resource_, pg_ptr_cast<ColumnRef>(cast->arg), names));
                    if (context.cast_annotates_key && cast->variant_select) {
                        auto variant = std::move(col.field);
                        variant.set_cast_type(target_type);
                        variant.set_variant_select(true);
                        return variant;
                    }
                    if (context.cast_annotates_key) {
                        note_cast_type(target_type);
                    }
                    return param_storage{expression_ptr{make_cast_expression(resource_,
                                                                             param_storage{std::move(col.field)},
                                                                             target_type,
                                                                             casts::cast_t{},
                                                                             kind)}};
                }
                if (nodeTag(cast->arg) == T_A_Expr) {
                    auto* sub = pg_ptr_cast<A_Expr>(cast->arg);
                    if (sub->kind == AEXPR_OP && sub->name && nodeTag(sub->name->lst.front().data) == T_String &&
                        is_jsonb_nav_operator(strVal(sub->name->lst.front().data))) {
                        VALUE_OR_RETURN(auto target_type, get_type(resource_, cast->typeName));
                        VALUE_OR_RETURN(auto navigated, resolve_jsonb_scalar_key(sub, names));
                        if (context.cast_annotates_key) {
                            navigated.set_cast_type(target_type);
                            if (cast->variant_select) {
                                navigated.set_variant_select(true);
                            }
                            return navigated;
                        }
                        return param_storage{expression_ptr{make_cast_expression(resource_,
                                                                                 param_storage{std::move(navigated)},
                                                                                 target_type,
                                                                                 casts::cast_t{},
                                                                                 kind)}};
                    }
                }
                VALUE_OR_RETURN(auto target_type, get_type(resource_, cast->typeName));
                if (nodeTag(cast->arg) == T_A_Const) {
                    VALUE_OR_RETURN(auto value, get_value(resource_, node));
                    const bool converts = value.type() != target_type;
                    param_storage bound{params->add_parameter(std::move(value), vector::parameter_kind::literal)};
                    if (!converts) {
                        return bound;
                    }
                    note_cast_type(target_type);
                    return param_storage{
                        expression_ptr{make_cast_expression(resource_, bound, target_type, casts::cast_t{}, kind)}};
                }
                VALUE_OR_RETURN(auto operand, recurse(cast->arg));
                return param_storage{
                    expression_ptr{make_cast_expression(resource_, operand, target_type, casts::cast_t{}, kind)}};
            }
            case T_A_Expr: {
                auto* sub = pg_ptr_cast<A_Expr>(node);
                if (sub->kind == AEXPR_OP && sub->name && !sub->name->lst.empty()) {
                    auto sub_op = std::string_view(strVal(sub->name->lst.front().data));
                    if (is_jsonb_nav_operator(sub_op)) {
                        VALUE_OR_RETURN(auto key, resolve_jsonb_scalar_key(sub, names));
                        return key;
                    }
                    if (is_posix_regex_operator(sub_op) && sub->lexpr && sub->rexpr) {
                        VALUE_OR_RETURN(auto lhs, recurse(sub->lexpr));
                        VALUE_OR_RETURN(auto rhs, recurse(sub->rexpr));
                        return param_storage{make_regex_like_expression(resource_, context.plan, sub_op, lhs, rhs)};
                    }
                    if (is_arithmetic_operator(sub_op)) {
                        auto stype = get_arithmetic_scalar_type(sub_op);
                        if (stype == scalar_type::invalid) {
                            return core::error_t(core::error_code_t::sql_parse_error,
                                                 std::pmr::string{"invalid arithmetics operand", resource_});
                        }
                        if (!sub->lexpr) {
                            if (stype == scalar_type::add) {
                                return recurse(sub->rexpr);
                            }
                            if (stype == scalar_type::subtract) {
                                stype = scalar_type::unary_minus;
                            }
                        }
                        auto expr = make_scalar_expression(resource_, stype);
                        if (sub->lexpr) {
                            VALUE_OR_RETURN(auto lhs, recurse(sub->lexpr));
                            expr->append_param(std::move(lhs));
                        }
                        VALUE_OR_RETURN(auto rhs, recurse(sub->rexpr));
                        expr->append_param(std::move(rhs));
                        return param_storage{expression_ptr{expr}};
                    }
                    if (auto function = operator_function(sub_op); !function.name.empty()) {
                        VALUE_OR_RETURN(auto call, lower_operator_function(sub, sub_op, function, context));
                        return param_storage{std::move(call)};
                    }
                    if (auto compare_op = get_compare_type(sub_op);
                        compare_op != compare_type::invalid && compare_op != compare_type::regex && sub->lexpr) {
                        if (is_row_comparison(compare_op, sub)) {
                            VALUE_OR_RETURN(auto rewritten, lower_row_comparison(resource_, compare_op, sub, recurse));
                            rewritten->set_key(expressions::key_t{resource_, std::string{sub_op}});
                            return param_storage{expression_ptr{rewritten}};
                        }
                        VALUE_OR_RETURN(auto lhs, recurse(sub->lexpr));
                        VALUE_OR_RETURN(auto rhs, recurse(sub->rexpr));
                        auto compare = make_compare_expression(resource_, compare_op, lhs, rhs);
                        // Unaliased, the clause names the column after the operator, as PostgreSQL does.
                        compare->set_key(expressions::key_t{resource_, std::string{sub_op}});
                        return param_storage{expression_ptr{compare}};
                    }
                }
                if (sub->kind == AEXPR_NULLIF) {
                    VALUE_OR_RETURN(auto left, recurse(sub->lexpr));
                    VALUE_OR_RETURN(auto right, recurse(sub->rexpr));
                    auto condition = make_compare_expression(resource_, compare_type::eq, left, right);
                    auto null_id = params->add_parameter(
                        vector::make_null(resource_, types::complex_logical_type{types::logical_type::NA}),
                        vector::parameter_kind::literal);
                    auto expr = make_scalar_expression(resource_,
                                                       scalar_type::case_expr,
                                                       expressions::key_t{resource_, "nullif"});
                    expr->append_param(expression_ptr(condition));
                    expr->append_param(null_id);
                    expr->append_param(left);
                    return param_storage{expression_ptr{expr}};
                }
                VALUE_OR_RETURN(auto predicate, transform_a_expr(sub, names, context.plan));
                return param_storage{std::move(predicate)};
            }
            case T_FuncCall: {
                auto* func = pg_ptr_cast<FuncCall>(node);
                RETURN_IF_ERROR(refuse_dropped_call_decorations(resource_, *func));
                if (context.aggregates == expression_placement_t::call) {
                    VALUE_OR_RETURN(auto call, transform_a_expr_func(func, names, context.plan));
                    return param_storage{std::move(call)};
                }
                VALUE_OR_RETURN(auto called, called_function(resource_, func->funcname));
                std::pmr::vector<param_storage> args(resource_);
                if (!func->agg_star && func->args) {
                    expression_context_t argument_context = context;
                    argument_context.group_keys = nullptr;
                    args.reserve(func->args->lst.size());
                    for (const auto& arg : func->args->lst) {
                        VALUE_OR_RETURN(auto resolved,
                                        transform_expression(pg_ptr_cast<Node>(arg.data), argument_context));
                        args.emplace_back(std::move(resolved));
                    }
                }
                VALUE_OR_RETURN(args, apply_aggregate_filter(func->agg_filter, std::move(args), names, context.plan));
                if (context.aggregates == expression_placement_t::select) {
                    auto call = make_function_expression(resource_, std::move(called), std::move(args));
                    call->set_star_argument(func->agg_star);
                    call->set_distinct(func->agg_distinct);
                    return param_storage{expression_ptr{call}};
                }
                const bool args_comparable = std::none_of(args.begin(), args.end(), [](const param_storage& arg) {
                    return std::holds_alternative<expressions::expression_ptr>(arg);
                });
                for (const auto& expr : context.group->expressions()) {
                    if (const auto* found = find_call(expr.get(), called, args, args_comparable, func->agg_distinct)) {
                        // Only a group expression of its own has an output slot; an aggregate nested in a
                        // SELECT-list comparison has no key, so HAVING needs its own hidden aggregate.
                        if (!found->key().is_null() && !found->key().storage().empty()) {
                            return found->key();
                        }
                    }
                }
                std::string alias = "__having_" + called.function.t + "_" + std::to_string(aggregate_counter_++);
                auto agg_expr = make_aggregate_over(make_function_expression(resource_, std::move(called)),
                                                    expressions::key_t{resource_, alias});
                for (auto& arg : args) {
                    agg_expr->append_param(arg);
                }
                agg_expr->set_distinct(func->agg_distinct);
                context.group->append_expression(agg_expr);
                return expressions::key_t{resource_, alias};
            }
            case T_CaseExpr: {
                VALUE_OR_RETURN(
                    auto expr,
                    case_expr_to_scalar(pg_ptr_cast<CaseExpr>(node), nullptr, names, context.plan, context.group));
                return param_storage{std::move(expr)};
            }
            case T_CoalesceExpr: {
                auto* coalesce = pg_ptr_cast<CoalesceExpr>(node);
                auto expr = make_scalar_expression(resource_,
                                                   scalar_type::coalesce,
                                                   expressions::key_t{resource_, std::string{"coalesce"}});
                for (const auto& arg : coalesce->args->lst) {
                    VALUE_OR_RETURN(auto resolved, recurse(pg_ptr_cast<Node>(arg.data)));
                    expr->append_param(std::move(resolved));
                }
                return param_storage{expression_ptr{expr}};
            }
            case T_MinMaxExpr: {
                auto* expr = pg_ptr_cast<MinMaxExpr>(node);
                std::pmr::vector<param_storage> args{resource_};
                args.reserve(expr->args->lst.size());
                for (const auto& arg : expr->args->lst) {
                    VALUE_OR_RETURN(auto resolved, recurse(pg_ptr_cast<Node>(arg.data)));
                    args.emplace_back(std::move(resolved));
                }
                return param_storage{expression_ptr{
                    make_function_expression(resource_,
                                             function_qualified_name_t{core::function_name_t{
                                                 expr->op == MinMaxOp::IS_GREATEST ? "greatest" : "least"}},
                                             std::move(args))}};
            }
            case T_SubLink: {
                auto* sub = pg_ptr_cast<SubLink>(node);
                auto param_id = context.plan->parameters->add_parameter(
                    vector::make_null(resource_, sub_query_placeholder(sub->subLinkType)),
                    vector::parameter_kind::execution);
                auto transform_inner = [&]() {
                    auto prev_pending = std::move(pending_internal_aggs_);
                    pending_internal_aggs_.clear();
                    auto inner = transform(*sub->subselect, context.plan);
                    pending_internal_aggs_ = std::move(prev_pending);
                    return inner;
                };
                switch (sub->subLinkType) {
                    case EXPR_SUBLINK: {
                        auto inner = transform_inner();
                        if (inner.has_error()) {
                            return inner.error();
                        }
                        context.plan->sub_query_results.push_back({&vector::compact_to_single_value, param_id});
                        context.plan->sub_queries.emplace_back(std::move(inner.value()));
                        return param_id;
                    }
                    case EXISTS_SUBLINK: {
                        auto inner = transform_inner();
                        if (inner.has_error()) {
                            return inner.error();
                        }
                        context.plan->sub_query_results.push_back({&vector::compact_to_bool_value, param_id});
                        context.plan->sub_queries.emplace_back(std::move(inner.value()));
                        return param_id;
                    }
                    case ARRAY_SUBLINK: {
                        if (!context.array_operand) {
                            return core::error_t(
                                core::error_code_t::unimplemented_yet,
                                std::pmr::string{"ARRAY(SELECT ...) is supported only as a comparison operand",
                                                 resource_});
                        }
                        auto inner = transform_inner();
                        if (inner.has_error()) {
                            return inner.error();
                        }
                        context.plan->sub_query_results.push_back(
                            {&vector::compact_to_list_value, param_id, /*boolean_required=*/false, /*ordered=*/true});
                        context.plan->sub_queries.emplace_back(std::move(inner.value()));
                        if (context.array_operand) {
                            *context.array_operand = true;
                        }
                        return param_id;
                    }
                    default:
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"unsupported subquery form as an operand", resource_});
                }
            }
            case T_NullTest: {
                VALUE_OR_RETURN(auto test, transform_null_test(pg_ptr_cast<NullTest>(node), context));
                return param_storage{std::move(test)};
            }
            default: {
                VALUE_OR_RETURN(auto predicate, transform_predicate(node, names, context.plan));
                return param_storage{std::move(predicate)};
            }
        }
    }

    core::result_wrapper_t<param_storage> transformer::transform_a_expr_operand(Node* node,
                                                                                const name_collection_t& names,
                                                                                logical_plan::execution_plan_t* plan) {
        return transform_expression(node, expression_context_t{names, plan});
    }

    core::error_t transformer::transform_select_a_expr(A_Expr* node,
                                                       const char* alias,
                                                       const name_collection_t& names,
                                                       logical_plan::execution_plan_t* plan,
                                                       logical_plan::node_ptr& group) {
        auto op_str = std::string_view(strVal(node->name->lst.front().data));
        if (auto function = operator_function(op_str); !function.name.empty()) {
            VALUE_OR_RETURN(
                auto call,
                lower_operator_function(node,
                                        op_str,
                                        function,
                                        expression_context_t{names, plan, expression_placement_t::select, group}));
            call->key() = expressions::key_t{resource_, alias ? std::string{alias} : std::string{function.name}};
            group->append_expression(call);
            return core::error_t::no_error();
        }
        if (!is_arithmetic_operator(op_str)) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"Unsupported operator in SELECT: " + std::string(op_str), resource_});
        }
        std::string expr_name = alias ? alias : std::string(op_str);
        scalar_expression_ptr expr;

        if (node->lexpr) {
            auto stype = get_arithmetic_scalar_type(op_str);
            if (stype == scalar_type::invalid) {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"invalid arithmetics operand", resource_});
            }
            expr = make_scalar_expression(resource_, stype, expressions::key_t{resource_, std::move(expr_name)});
            VALUE_OR_RETURN(auto lhs, resolve_select_operand(node->lexpr, names, plan, group));
            expr->append_param(std::move(lhs));
            VALUE_OR_RETURN(auto rhs, resolve_select_operand(node->rexpr, names, plan, group));
            expr->append_param(std::move(rhs));
        } else if (op_str == "+") {
            auto zero_id = plan->parameters->add_parameter(vector::make_scalar(resource_, int64_t(0)),
                                                           vector::parameter_kind::literal);
            expr = make_scalar_expression(resource_,
                                          scalar_type::add,
                                          expressions::key_t{resource_, std::move(expr_name)});
            expr->append_param(zero_id);
            VALUE_OR_RETURN(auto rhs, resolve_select_operand(node->rexpr, names, plan, group));
            expr->append_param(std::move(rhs));
        } else {
            expr = make_scalar_expression(resource_,
                                          scalar_type::unary_minus,
                                          expressions::key_t{resource_, std::move(expr_name)});
            VALUE_OR_RETURN(auto rhs, resolve_select_operand(node->rexpr, names, plan, group));
            expr->append_param(std::move(rhs));
        }

        group->append_expression(expr);
        return core::error_t::no_error();
    }

    core::result_wrapper_t<param_storage>
    transformer::resolve_select_operand(Node* node,
                                        const name_collection_t& names,
                                        logical_plan::execution_plan_t* plan,
                                        logical_plan::node_ptr& group,
                                        const std::pmr::vector<expression_ptr>* group_keys) {
        return transform_expression(
            node,
            expression_context_t{names, plan, expression_placement_t::select, group, group_keys});
    }

    // The switch is exhaustive: every unhandled shape reports a parse error, never a wrong-type deref.
    core::result_wrapper_t<std::string> transformer::get_str_value(Node* node) {
        switch (nodeTag(node)) {
            case T_TypeCast:
                return get_str_value(pg_ptr_cast<TypeCast>(node)->arg);
            case T_A_Const: {
                auto value = &(pg_ptr_cast<A_Const>(node)->val);
                switch (nodeTag(value)) {
                    case T_String:
                        return strVal(value);
                    case T_Integer:
                        return std::to_string(intVal(value));
                    case T_Float:
                        return strVal(value);
                    case T_Null:
                        return core::error_t(
                            core::error_code_t::sql_parse_error,
                            std::pmr::string{"jsonb key must be a constant value, not NULL", resource_});
                    default:
                        break;
                }
                break;
            }
            case T_ColumnRef:
                return strVal(pg_ptr_cast<ColumnRef>(node)->fields->lst.back().data);
            case T_ParamRef:
                return "$" + std::to_string(pg_ptr_cast<ParamRef>(node)->number);
            default:
                break;
        }
        return core::error_t(core::error_code_t::sql_parse_error,
                             std::pmr::string{"incorrect string value in get_str_value", resource_});
    }

    bool transformer::references_lateral_outer(ColumnRef* ref, const name_collection_t& inner_names) const {
        if (!lateral_join_ || !lateral_outer_names_ || !lateral_plan_) {
            return false;
        }
        auto& lst = ref->fields->lst;
        if (lst.size() < 2 || nodeTag(lst.front().data) != T_String) {
            return false;
        }
        const std::string qualifier = strVal(lst.front().data);
        // A qualifier the inner scope owns is an in-scope column, not a correlation (SQL scoping).
        if (inner_names.is_left_table(qualifier) || inner_names.is_right_table(qualifier)) {
            return false;
        }
        return lateral_outer_names_->is_left_table(qualifier) || lateral_outer_names_->is_right_table(qualifier);
    }

    std::optional<core::parameter_id_t> transformer::try_lateral_correlate(ColumnRef* ref,
                                                                           const name_collection_t& inner_names) {
        if (!references_lateral_outer(ref, inner_names)) {
            return std::nullopt;
        }
        auto outer_col_res = columnref_to_field(resource_, ref, *lateral_outer_names_);
        if (outer_col_res.has_error()) {
            return std::nullopt;
        }
        auto outer_col = std::move(outer_col_res.value());
        const std::string dedup_key =
            std::string(strVal(ref->fields->lst.front().data)) + "." + std::string(outer_col.field.as_string());
        if (auto it = lateral_correlation_map_.find(dedup_key); it != lateral_correlation_map_.end()) {
            return it->second;
        }
        auto param_id = lateral_plan_->parameters->add_parameter(
            vector::make_null(resource_, types::complex_logical_type{types::logical_type::NA}),
            vector::parameter_kind::execution);
        lateral_join_->add_correlation(param_id, outer_col.field);
        lateral_correlation_map_.emplace(dedup_key, param_id);
        return param_id;
    }

    void transformer::note_cast_type(const types::complex_logical_type& target) {
        if (target.type() != types::logical_type::UNKNOWN) {
            return;
        }
        auto name = type_reference_of(target);
        if (std::find(cast_type_names_.begin(), cast_type_names_.end(), name) == cast_type_names_.end()) {
            cast_type_names_.push_back(std::move(name));
        }
    }

    core::result_wrapper_t<core::parameter_id_t> transformer::add_param_value(Node* node,
                                                                              logical_plan::parameter_node_t* params) {
        if (nodeTag(node) == T_ParamRef) {
            auto ref = pg_ptr_cast<ParamRef>(node);
            if (auto it = parameter_map_.find(static_cast<size_t>(ref->number)); it != parameter_map_.end()) {
                return it->second;
            } else {
                auto id = params->add_parameter(
                    vector::make_null(resource_, types::complex_logical_type{types::logical_type::NA}),
                    vector::parameter_kind::external);
                parameter_map_.emplace(ref->number, id);
                return id;
            }
        }

        VALUE_OR_RETURN(auto res, get_value(resource_, node));
        return params->add_parameter(std::move(res), vector::parameter_kind::literal);
    }

    core::result_wrapper_t<expression_ptr>
    transformer::transform_a_expr(A_Expr* node, const name_collection_t& names, logical_plan::execution_plan_t* plan) {
        switch (node->kind) {
            case AEXPR_AND: // fall-through
            case AEXPR_OR: {
                auto expr = make_compare_union_expression(resource_,
                                                          node->kind == AEXPR_AND ? compare_type::union_and
                                                                                  : compare_type::union_or);
                auto append = [this, &expr, &names, &plan](Node* node) -> core::error_t {
                    VALUE_OR_RETURN(auto child_res, transform_predicate(node, names, plan));
                    // An accepted-but-empty child has no group() to read; skip it rather than null-deref below.
                    auto child_expr = std::move(child_res);
                    if (!child_expr) {
                        return core::error_t::no_error();
                    }
                    if (expr->group() == child_expr->group()) {
                        const auto* comp_expr = static_cast<const compare_expression_t*>(child_expr.get());
                        if (expr->type() == comp_expr->type()) {
                            for (auto& child : comp_expr->children()) {
                                expr->append_child(child);
                            }
                            return core::error_t::no_error();
                        }
                    }
                    expr->append_child(child_expr);
                    return core::error_t::no_error();
                };

                RETURN_IF_ERROR(append(node->lexpr));
                RETURN_IF_ERROR(append(node->rexpr));
                return expr;
            }
            case AEXPR_NULLIF: {
                VALUE_OR_RETURN(auto left, transform_expression(node->lexpr, expression_context_t{names, plan}));
                VALUE_OR_RETURN(auto right, transform_expression(node->rexpr, expression_context_t{names, plan}));
                auto condition = make_compare_expression(resource_, compare_type::eq, left, right);
                auto null_id = plan->parameters->add_parameter(
                    vector::make_null(resource_, types::complex_logical_type{types::logical_type::NA}),
                    vector::parameter_kind::literal);
                auto expr = make_scalar_expression(resource_,
                                                   scalar_type::case_expr,
                                                   expressions::key_t{resource_, "nullif"});
                expr->append_param(expression_ptr(condition));
                expr->append_param(null_id);
                expr->append_param(left);
                return expr;
            }
            case AEXPR_OP: {
                if (nodeTag(node) == T_A_Indirection) {
                    return transform_a_indirection(pg_ptr_cast<A_Indirection>(node), names, plan);
                }
                // A schema-qualified OPERATOR(pg_catalog.<>) prepends the schema, so read .back(), not .front().
                if (!node->name || nodeTag(node->name->lst.back().data) != T_String) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"Unsupported expr in transform_a_exr", resource_});
                }
                auto op_str = std::string_view(strVal(node->name->lst.back().data));

                if (is_posix_regex_operator(op_str) && node->lexpr && node->rexpr) {
                    VALUE_OR_RETURN(auto left,
                                    transform_expression(node->lexpr, expression_context_t{names, plan}));
                    VALUE_OR_RETURN(auto right,
                                    transform_expression(node->rexpr, expression_context_t{names, plan}));
                    return make_regex_like_expression(resource_, plan, op_str, left, right);
                }

                if (is_arithmetic_operator(op_str)) {
                    return transform_a_expr_arithmetic(node, names, plan);
                }

                if (is_like_operator(op_str)) {
                    if (!node->lexpr || !node->rexpr) {
                        return core::error_t(
                            core::error_code_t::sql_parse_error,
                            std::pmr::string{"operator " + std::string(op_str) + " is missing its operand", resource_});
                    }
                    VALUE_OR_RETURN(auto key_left,
                                    transform_expression(node->lexpr, expression_context_t{names, plan}));
                    VALUE_OR_RETURN(auto raw_val, get_value(resource_, node->rexpr));
                    if (raw_val.is_null(0)) {
                        // Must not be wrapped in union_not, or match-nothing becomes match-everything.
                        return make_compare_expression(resource_, compare_type::all_false);
                    }
                    if (!types::is_string(raw_val.type().type())) {
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"LIKE: right side must be a string", resource_});
                    }
                    auto param_id =
                        plan->parameters->add_parameter(std::move(raw_val), vector::parameter_kind::literal);

                    // NOT [I]LIKE is the mode's negate bit rather than a union_not, so a NULL subject stays UNKNOWN.
                    std::pmr::vector<expressions::param_storage> args{resource_};
                    args.emplace_back(std::move(key_left));
                    args.emplace_back(param_id);
                    args.emplace_back(
                        plan->parameters->add_parameter(vector::make_scalar(resource_, like_mode_of(op_str)),
                                                        vector::parameter_kind::literal));
                    auto call = make_function_expression(
                        resource_,
                        function_qualified_name_t{core::function_name_t{std::string{compute::like_match_name}}},
                        std::move(args));
                    call->set_pins(
                        std::pmr::vector<compute::function_pin_t>({{compute::like_match_uid, 0}}, resource_));
                    return call;
                }

                if (op_str == "?" || op_str == "?|" || op_str == "?&") {
                    return transform_jsonb_exists(node, names, plan->parameters.get(), op_str);
                }

                if (is_jsonb_nav_operator(op_str) && (!node->lexpr || !node->rexpr)) {
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"operator " + std::string(op_str) + " is missing its operand", resource_});
                }

                auto comp_type = get_compare_type(op_str);
                if (comp_type == compare_type::invalid) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"invalid compare operand", resource_});
                }

                // Set when an operand is ARRAY(SELECT ...): must evaluate in-memory, never via pushdown.
                bool array_operand = false;
                expression_context_t operand_context{names, plan};
                operand_context.cast_annotates_key = true;
                operand_context.array_operand = &array_operand;
                auto get_arg = [&](Node* operand) { return transform_expression(operand, operand_context); };

                if (is_row_comparison(comp_type, node)) {
                    VALUE_OR_RETURN(auto rewritten, lower_row_comparison(resource_, comp_type, node, get_arg));
                    return rewritten;
                }
                VALUE_OR_RETURN(auto left, get_arg(node->lexpr));
                VALUE_OR_RETURN(auto right, get_arg(node->rexpr));
                auto cmp = make_compare_expression(resource_, comp_type, left, right);
                if (array_operand) {
                    cmp->make_unfoldable();
                }
                return cmp;
            }
            case AEXPR_NOT: {
                VALUE_OR_RETURN(auto right, transform_predicate(node->rexpr, names, plan));
                if (!right) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"NOT operand lowered to an empty expression", resource_});
                }
                // De Morgan preserves 3-valued NULL semantics; a plain union_not would wrongly flip a NULL match.
                if (right->group() == expression_group::compare) {
                    auto* membership = static_cast<compare_expression_t*>(right.get());
                    const auto ctype = membership->type();
                    if ((ctype == compare_type::any || ctype == compare_type::all) &&
                        membership->inner_op() != compare_type::regex) {
                        const auto negated = negate_scalar_compare(membership->inner_op());
                        if (negated != compare_type::invalid) {
                            membership->set_type(ctype == compare_type::any ? compare_type::all : compare_type::any);
                            membership->set_inner_op(negated);
                            return right;
                        }
                    }
                }
                if (right->group() == expression_group::compare) {
                    const auto* inner = static_cast<const compare_expression_t*>(right.get());
                    if (inner->type() == compare_type::union_not && inner->children().size() == 1) {
                        return inner->children().front();
                    }
                }
                auto expr = make_compare_union_expression(resource_, compare_type::union_not);
                expr->append_child(right);
                return expr;
            }
            case AEXPR_OP_ANY:
            case AEXPR_OP_ALL: {
                auto op_str = std::string_view(strVal(node->name->lst.back().data));
                auto inner = quantified_op(op_str);
                if (inner.op == compare_type::invalid) {
                    return core::error_t(core::error_code_t::unimplemented_yet,
                                         std::pmr::string{"operator " + std::string(op_str) +
                                                              " is not supported with ANY / ALL over an array",
                                                          resource_});
                }
                expression_context_t operand_context{names, plan};
                operand_context.cast_annotates_key = true;
                VALUE_OR_RETURN(auto probe, transform_expression(node->lexpr, operand_context));
                VALUE_OR_RETURN(auto set, transform_expression(node->rexpr, operand_context));
                auto expr = make_compare_expression(resource_,
                                                    node->kind == AEXPR_OP_ANY ? compare_type::any : compare_type::all,
                                                    probe,
                                                    set);
                expr->set_inner_op(inner.op);
                if (inner.op == compare_type::regex) {
                    expr->set_regex_flags(plan->parameters->add_parameter(vector::make_scalar(resource_, inner.mode),
                                                                          vector::parameter_kind::literal));
                }
                return expr;
            }
            case AEXPR_IN: {
                if (nodeTag(node->lexpr) != T_ColumnRef && nodeTag(node->lexpr) != T_A_Indirection) {
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"IN expression: left side must be a column reference", resource_});
                }
                VALUE_OR_RETURN(auto key_in, node_to_field(resource_, node->lexpr, names));

                auto op_str = std::string(strVal(node->name->lst.front().data));
                bool is_not_in = (op_str == "<>");
                auto union_type = is_not_in ? compare_type::union_and : compare_type::union_or;
                auto cmp_type = is_not_in ? compare_type::ne : compare_type::eq;

                auto list_node = pg_ptr_cast<List>(node->rexpr);
                auto union_expr = make_compare_union_expression(resource_, union_type);
                for (const auto& elem : list_node->lst) {
                    VALUE_OR_RETURN(auto param, add_param_value(pg_ptr_cast<Node>(elem.data), plan->parameters.get()));
                    union_expr->append_child(make_compare_expression(resource_, cmp_type, key_in.field, param));
                }
                return union_expr;
            }
            default:
                return core::error_t(
                    core::error_code_t::sql_parse_error,
                    std::pmr::string{"Unsupported node type: " + expr_kind_to_string(node->kind), resource_});
        }
    }

    core::result_wrapper_t<expression_ptr>
    transformer::transform_predicate(Node* node, const name_collection_t& names, logical_plan::execution_plan_t* plan) {
        switch (nodeTag(node)) {
            case T_A_Expr:
                return transform_a_expr(pg_ptr_cast<A_Expr>(node), names, plan);
            case T_A_Indirection:
                return transform_a_indirection(pg_ptr_cast<A_Indirection>(node), names, plan);
            case T_FuncCall:
                return transform_a_expr_func(pg_ptr_cast<FuncCall>(node), names, plan);
            case T_NullTest:
                return transform_null_test(pg_ptr_cast<NullTest>(node), expression_context_t{names, plan});
            case T_SubLink: {
                return transform_sublink_expr(pg_ptr_cast<SubLink>(node), names, plan);
            }
            case T_TypeCast: {
                // TRUE/FALSE parse as TypeCast(A_Const{"t"|"f"}, bool); reduce to the constant predicate.
                auto cast = pg_ptr_cast<TypeCast>(node);
                if (cast->arg && nodeTag(cast->arg) == T_A_Const) {
                    auto constant = pg_ptr_cast<A_Const>(cast->arg);
                    auto target_type_res = get_type(resource_, cast->typeName);
                    if (!target_type_res.has_error() &&
                        target_type_res.value().type() == types::logical_type::BOOLEAN &&
                        constant->val.type == T_String) {
                        std::string_view literal = strVal(&constant->val);
                        if (literal == "t") {
                            return make_compare_expression(resource_, compare_type::all_true);
                        }
                        if (literal == "f") {
                            return make_compare_expression(resource_, compare_type::all_false);
                        }
                    }
                }
                VALUE_OR_RETURN(auto converted, transform_expression(node, expression_context_t{names, plan}));
                return as_expression(std::move(converted));
            }
            // x IS [NOT] TRUE / FALSE / UNKNOWN: boolean_test(x, test), never NULL (PostgreSQL 18 BooleanTest).
            case T_BooleanTest: {
                auto* test = pg_ptr_cast<BooleanTest>(node);
                compute::boolean_test_t kind = compute::boolean_test_t::is_true;
                switch (test->booltesttype) {
                    case IS_TRUE:
                        kind = compute::boolean_test_t::is_true;
                        break;
                    case IS_NOT_TRUE:
                        kind = compute::boolean_test_t::is_not_true;
                        break;
                    case IS_FALSE:
                        kind = compute::boolean_test_t::is_false;
                        break;
                    case IS_NOT_FALSE:
                        kind = compute::boolean_test_t::is_not_false;
                        break;
                    case IS_UNKNOWN:
                        kind = compute::boolean_test_t::is_unknown;
                        break;
                    case IS_NOT_UNKNOWN:
                        kind = compute::boolean_test_t::is_not_unknown;
                        break;
                }
                VALUE_OR_RETURN(auto value,
                                transform_expression(pg_ptr_cast<Node>(test->arg), expression_context_t{names, plan}));
                std::pmr::vector<expressions::param_storage> args{resource_};
                args.emplace_back(std::move(value));
                args.emplace_back(
                    plan->parameters->add_parameter(vector::make_scalar(resource_, static_cast<std::uint8_t>(kind)),
                                                    vector::parameter_kind::literal));
                auto call = make_function_expression(
                    resource_,
                    function_qualified_name_t{core::function_name_t{std::string{compute::boolean_test_name}}},
                    std::move(args));
                call->set_pins(std::pmr::vector<compute::function_pin_t>({{compute::boolean_test_uid, 0}}, resource_));
                return call;
            }
            // A value is a predicate of its own (WHERE flag, NOT flag, a AND b): validation requires it boolean.
            case T_ColumnRef:
            case T_ParamRef:
            case T_A_Const:
            case T_CaseExpr:
            case T_CoalesceExpr:
            case T_MinMaxExpr: {
                VALUE_OR_RETURN(auto value, transform_expression(node, expression_context_t{names, plan}));
                return as_expression(std::move(value));
            }
            default:
                return core::error_t(
                    core::error_code_t::sql_parse_error,
                    std::pmr::string{"Unsupported predicate expression: " + node_tag_to_string(nodeTag(node)),
                                     resource_});
        }
    }

    core::result_wrapper_t<expression_ptr> transformer::transform_sublink_expr(SubLink* node,
                                                                               const name_collection_t& names,
                                                                               logical_plan::execution_plan_t* plan) {
        switch (node->subLinkType) {
            case EXISTS_SUBLINK: {
                auto param_id1 = plan->parameters->add_parameter(vector::make_scalar(resource_, true),
                                                                 vector::parameter_kind::literal);
                auto param_id2 =
                    plan->parameters->add_parameter(vector::make_null(resource_, sub_query_placeholder(EXISTS_SUBLINK)),
                                                    vector::parameter_kind::execution);
                // Transform before appending so nested sub_queries come first; save/restore the pending-
                // aggregate stash so the inner epilogue doesn't steal this level's own.
                auto prev_pending = std::move(pending_internal_aggs_);
                pending_internal_aggs_.clear();
                auto sub_node = transform(*node->subselect, plan);
                pending_internal_aggs_ = std::move(prev_pending);
                if (sub_node.has_error()) {
                    return sub_node.error();
                }
                plan->sub_query_results.push_back({&vector::compact_to_bool_value, param_id2});
                plan->sub_queries.emplace_back(std::move(sub_node.value()));
                auto expr = make_compare_expression(resource_, compare_type::eq, param_id1, param_id2);
                expr->make_unfoldable();
                return expr;
            }
            case NOT_EXISTS_SUBLINK:
                break;
            case ALL_SUBLINK:
            case ANY_SUBLINK: {
                if (nodeTag(node->testexpr) != T_ColumnRef && nodeTag(node->testexpr) != T_A_Indirection) {
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"IN expression: left side must be a column reference", resource_});
                }
                VALUE_OR_RETURN(auto key, node_to_field(resource_, node->testexpr, names));
                auto op_str = std::string_view(strVal(node->operName->lst.back().data));
                // An unmapped operator is rejected here, never silently treated as `=`.
                auto inner = quantified_op(op_str);
                if (inner.op == compare_type::invalid) {
                    return core::error_t(
                        core::error_code_t::sql_parse_error,
                        std::pmr::string{"unsupported operator in ANY/ALL subquery comparison", resource_});
                }
                auto param_id =
                    plan->parameters->add_parameter(vector::make_null(resource_, sub_query_placeholder(ANY_SUBLINK)),
                                                    vector::parameter_kind::execution);
                auto prev_pending = std::move(pending_internal_aggs_);
                pending_internal_aggs_.clear();
                auto sub_node = transform(*node->subselect, plan);
                pending_internal_aggs_ = std::move(prev_pending);
                if (sub_node.has_error()) {
                    return sub_node.error();
                }
                plan->sub_query_results.push_back({&vector::compact_to_list_value, param_id});
                plan->sub_queries.emplace_back(std::move(sub_node.value()));
                auto ctype = node->subLinkType == ANY_SUBLINK ? compare_type::any : compare_type::all;
                auto expr = make_compare_expression(resource_, ctype, key.field, param_id);
                expr->set_inner_op(inner.op);
                if (inner.op == compare_type::regex) {
                    expr->set_regex_flags(plan->parameters->add_parameter(vector::make_scalar(resource_, inner.mode),
                                                                          vector::parameter_kind::literal));
                }
                return expr;
            }
            case EXPR_SUBLINK: {
                // PostgreSQL allows this bare `WHERE (SELECT flag ...)`; >1 row errors, as PostgreSQL does.
                auto param_true = plan->parameters->add_parameter(vector::make_scalar(resource_, true),
                                                                  vector::parameter_kind::literal);
                auto param_result =
                    plan->parameters->add_parameter(vector::make_null(resource_, sub_query_placeholder(EXPR_SUBLINK)),
                                                    vector::parameter_kind::execution);
                auto prev_pending = std::move(pending_internal_aggs_);
                pending_internal_aggs_.clear();
                auto sub_node = transform(*node->subselect, plan);
                pending_internal_aggs_ = std::move(prev_pending);
                if (sub_node.has_error()) {
                    return sub_node.error();
                }
                // boolean_required: PostgreSQL rejects `WHERE (SELECT 1)` rather than silently coercing.
                plan->sub_query_results.push_back({&vector::compact_to_single_value,
                                                   param_result,
                                                   /*boolean_required=*/true});
                plan->sub_queries.emplace_back(std::move(sub_node.value()));
                auto expr = make_compare_expression(resource_, compare_type::eq, param_true, param_result);
                expr->make_unfoldable();
                return expr;
            }
            case ROWCOMPARE_SUBLINK:
            case ARRAY_SUBLINK:
            case CTE_SUBLINK:
            case INITPLAN_FUNC_SUBLINK:
                break;
        }
        // This fork's grammar never emits NOT_EXISTS/ROWCOMPARE/CTE/INITPLAN_FUNC here.
        return core::error_t(core::error_code_t::sql_parse_error,
                             std::pmr::string{"unsupported subquery expression in this context", resource_});
    }

    core::result_wrapper_t<expression_ptr> transformer::transform_a_expr_func(FuncCall* node,
                                                                              const name_collection_t& names,
                                                                              logical_plan::execution_plan_t* plan) {
        RETURN_IF_ERROR(refuse_dropped_call_decorations(resource_, *node));
        auto* params = plan->parameters.get();
        VALUE_OR_RETURN(auto called, called_function(resource_, node->funcname));
        std::pmr::vector<param_storage> args;
        args.reserve(node->args->lst.size());
        for (const auto& arg : node->args->lst) {
            if (nodeTag(arg.data) == T_ColumnRef) {
                if (auto corr = try_lateral_correlate(pg_ptr_cast<ColumnRef>(arg.data), names)) {
                    args.emplace_back(*corr);
                    continue;
                }
                VALUE_OR_RETURN(auto key, columnref_to_field(resource_, pg_ptr_cast<ColumnRef>(arg.data), names));
                args.emplace_back(std::move(key.field));
            } else if (nodeTag(arg.data) == T_A_Indirection) {
                auto* indirection = pg_ptr_cast<A_Indirection>(arg.data);
                VALUE_OR_RETURN(auto lowered, lower_current_schemas_first(indirection, plan));
                if (lowered) {
                    args.emplace_back(std::move(lowered));
                    continue;
                }
                VALUE_OR_RETURN(auto key, indirection_to_field(resource_, indirection, names));
                args.emplace_back(std::move(key.field));
            } else if (nodeTag(arg.data) == T_FuncCall) {
                VALUE_OR_RETURN(auto call, transform_a_expr_func(pg_ptr_cast<FuncCall>(arg.data), names, plan));
                args.emplace_back(std::move(call));
            } else if (nodeTag(arg.data) == T_A_Expr) {
                auto sub = pg_ptr_cast<A_Expr>(arg.data);
                if (sub->kind == AEXPR_OP && is_arithmetic_operator(strVal(sub->name->lst.front().data))) {
                    VALUE_OR_RETURN(auto arith, transform_a_expr_arithmetic(sub, names, plan));
                    args.emplace_back(std::move(arith));
                } else {
                    VALUE_OR_RETURN(auto param, add_param_value(pg_ptr_cast<Node>(arg.data), params));
                    args.emplace_back(param);
                }
            } else {
                VALUE_OR_RETURN(auto param, add_param_value(pg_ptr_cast<Node>(arg.data), params));
                args.emplace_back(param);
            }
        }
        auto expr = make_function_expression(resource_, std::move(called), std::move(args));
        expr->set_distinct(node->agg_distinct);
        expr->set_star_argument(node->agg_star);
        return expr;
    }

    core::result_wrapper_t<expression_ptr>
    transformer::lower_current_schemas_first(A_Indirection* node, logical_plan::execution_plan_t* plan) {
        if (node == nullptr || nodeTag(node->arg) != T_FuncCall) {
            return expression_ptr{};
        }
        auto* call = pg_ptr_cast<FuncCall>(node->arg);
        if (!call->funcname || call->funcname->lst.empty() ||
            nodeTag(call->funcname->lst.back().data) != T_String ||
            std::string_view{strVal(call->funcname->lst.back().data)} != "current_schemas") {
            return expression_ptr{};
        }
        if (!call->args || call->args->lst.size() != 1) {
            return core::error_t{core::error_code_t::sql_parse_error,
                                 std::pmr::string{"current_schemas expects one boolean argument", resource_}};
        }
        if (!node->indirection || node->indirection->lst.size() != 1 ||
            nodeTag(node->indirection->lst.front().data) != T_A_Indices) {
            return core::error_t{core::error_code_t::unimplemented_yet,
                                 std::pmr::string{"only current_schemas(...)[1] is supported: the engine has no "
                                                  "general array subscript",
                                                  resource_}};
        }
        auto* index = pg_ptr_cast<A_Indices>(node->indirection->lst.front().data);
        VALUE_OR_RETURN(auto index_text, indices_to_str(resource_, index));
        if (index_text != "1") {
            return core::error_t{core::error_code_t::unimplemented_yet,
                                 std::pmr::string{"current_schemas(...)[" + std::string{index_text} +
                                                      "] is not supported yet: only [1]",
                                                  resource_}};
        }
        VALUE_OR_RETURN(auto include, get_value(resource_, pg_ptr_cast<Node>(call->args->lst.front().data)));
        if (include.get_value<bool>(0)) {
            // PostgreSQL's current_schemas(true) always starts with the implicit pg_catalog.
            return as_expression(param_storage{plan->parameters->add_parameter(
                vector::make_scalar(resource_, std::string_view{"pg_catalog"}),
                vector::parameter_kind::literal)});
        }
        // current_schemas(false)[1] is the first schema of search_path, as current_schema().
        return expression_ptr{make_function_expression(
            resource_,
            function_qualified_name_t{core::function_name_t{"current_schema"}})};
    }

    core::result_wrapper_t<expression_ptr> transformer::transform_a_indirection(A_Indirection* node,
                                                                                const name_collection_t& names,
                                                                                logical_plan::execution_plan_t* plan) {
        VALUE_OR_RETURN(auto lowered, lower_current_schemas_first(node, plan));
        if (lowered) {
            return lowered;
        }
        if (node->arg->type == T_A_Expr) {
            return transform_a_expr(pg_ptr_cast<A_Expr>(node->arg), names, plan);
        } else if (node->arg->type == T_A_Indirection) {
            return transform_a_indirection(pg_ptr_cast<A_Indirection>(node->arg), names, plan);
        } else if (node->arg->type == T_FuncCall) {
            return transform_a_expr_func(pg_ptr_cast<FuncCall>(node->arg), names, plan);
        } else {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"Unsupported node type: " + node_tag_to_string(node->type), resource_});
        }
    }

    core::error_t transformer::resolve_jsonb_base(Node* lexpr,
                                                  const name_collection_t& names,
                                                  std::pmr::vector<std::pmr::string>& segments,
                                                  expressions::source_element_id_t& source_element) {
        if (nodeTag(lexpr) == T_ColumnRef) {
            auto* ref = pg_ptr_cast<ColumnRef>(lexpr);
            auto& lst = ref->fields->lst;
            if (lst.size() == 1 && nodeTag(lst.back().data) == T_String) {
                std::string base_name = strVal(lst.back().data);
                if (names.is_left_table(base_name) || names.is_right_table(base_name)) {
                    source_element = names.element_named(base_name); // bare table name -> document root
                } else {
                    segments.emplace_back(std::pmr::string{base_name.c_str(), resource_});
                }
            } else {
                VALUE_OR_RETURN(auto cr, columnref_to_field(resource_, ref, names));
                source_element = cr.field.source_element();
                for (const auto& s : cr.field.storage()) {
                    segments.emplace_back(s);
                }
            }
            return core::error_t::no_error();
        }
        if (nodeTag(lexpr) == T_A_Indirection) {
            VALUE_OR_RETURN(auto cr, indirection_to_field(resource_, pg_ptr_cast<A_Indirection>(lexpr), names));
            source_element = cr.field.source_element();
            for (const auto& s : cr.field.storage()) {
                segments.emplace_back(s);
            }
            return core::error_t::no_error();
        }
        return core::error_t(core::error_code_t::sql_parse_error,
                             std::pmr::string{"unsupported base operand for jsonb operator", resource_});
    }

    core::error_t transformer::collect_jsonb_path(A_Expr* node,
                                                  const name_collection_t& names,
                                                  std::pmr::vector<std::pmr::string>& segments,
                                                  expressions::source_element_id_t& source_element) {
        auto op = std::string_view(strVal(node->name->lst.front().data));
        if (!node->lexpr || !node->rexpr) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"operator " + std::string(op) + " is missing its operand", resource_});
        }

        Node* lexpr = node->lexpr;
        if (nodeTag(lexpr) == T_A_Expr) {
            auto* sub = pg_ptr_cast<A_Expr>(lexpr);
            if (sub->kind == AEXPR_OP && sub->name && nodeTag(sub->name->lst.front().data) == T_String &&
                is_jsonb_nav_operator(strVal(sub->name->lst.front().data))) {
                RETURN_IF_ERROR(collect_jsonb_path(sub, names, segments, source_element));
            } else {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"unsupported left operand in jsonb operator chain", resource_});
            }
        } else if (auto err = resolve_jsonb_base(lexpr, names, segments, source_element); err.contains_error()) {
            return err;
        }

        VALUE_OR_RETURN(auto key_res, get_str_value(node->rexpr));
        const std::string& key_str = key_res;
        if (jsonb_op_takes_path(op)) {
            // '#>' / '#>>' / '#-' accept a whole path: PG array '{a,b}' or dotted 'a.b'.
            for (auto& seg : jsonb_path::split_operand(key_str, resource_)) {
                segments.emplace_back(std::move(seg));
            }
        } else {
            segments.emplace_back(std::pmr::string{key_str.c_str(), resource_});
        }
        return core::error_t::no_error();
    }

    bool transformer::jsonb_lhs_is_table(Node* node, const name_collection_t& names) const {
        if (!node || nodeTag(node) != T_ColumnRef) {
            return false;
        }
        auto& lst = pg_ptr_cast<ColumnRef>(node)->fields->lst;
        if (lst.size() != 1 || nodeTag(lst.back().data) != T_String) {
            return false;
        }
        std::string nm = strVal(lst.back().data);
        return names.is_left_table(nm) || names.is_right_table(nm);
    }

    core::result_wrapper_t<expressions::key_t> transformer::resolve_jsonb_prefix_key(A_Expr* node,
                                                                                     const name_collection_t& names) {
        std::pmr::vector<std::pmr::string> segments(resource_);
        expressions::source_element_id_t source_element = expressions::NO_SOURCE_ELEMENT;
        RETURN_IF_ERROR(collect_jsonb_path(node, names, segments, source_element));
        if (segments.empty()) {
            return core::error_t(core::error_code_t::sql_parse_error, std::pmr::string{"empty jsonb path", resource_});
        }
        expressions::key_t out_key(resource_, jsonb_path::flatten(segments, resource_));
        out_key.set_source_element(source_element);
        return out_key;
    }

    core::result_wrapper_t<expressions::key_t> transformer::resolve_jsonb_scalar_key(A_Expr* node,
                                                                                     const name_collection_t& names) {
        auto op = std::string_view(strVal(node->name->lst.front().data));
        if (!jsonb_nav_returns_scalar(op)) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"jsonb operator '" + std::string(op) +
                                                      "' returns a table and cannot be used as a scalar value; "
                                                      "terminate the chain with '->>' or '#>>'",
                                                  resource_});
        }
        return resolve_jsonb_prefix_key(node, names);
    }

    core::result_wrapper_t<expression_ptr> transformer::transform_jsonb_exists(A_Expr* node,
                                                                               const name_collection_t& names,
                                                                               logical_plan::parameter_node_t* params,
                                                                               std::string_view op) {
        std::pmr::vector<std::pmr::string> prefix(resource_);
        expressions::source_element_id_t source_element = expressions::NO_SOURCE_ELEMENT;
        if (!node->lexpr || !node->rexpr) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"operator " + std::string(op) + " is missing its operand", resource_});
        }
        Node* lexpr = node->lexpr;
        if (nodeTag(lexpr) == T_A_Expr) {
            auto* sub = pg_ptr_cast<A_Expr>(lexpr);
            if (sub->kind == AEXPR_OP && sub->name && nodeTag(sub->name->lst.front().data) == T_String &&
                is_jsonb_nav_operator(strVal(sub->name->lst.front().data))) {
                RETURN_IF_ERROR(collect_jsonb_path(sub, names, prefix, source_element));
            } else {
                return core::error_t(core::error_code_t::sql_parse_error,
                                     std::pmr::string{"unsupported left operand for jsonb '?'", resource_});
            }
        } else if (auto err = resolve_jsonb_base(lexpr, names, prefix, source_element); err.contains_error()) {
            return err;
        }

        VALUE_OR_RETURN(auto rhs_res, get_str_value(node->rexpr));
        const std::string& rhs = rhs_res;
        std::pmr::vector<std::pmr::string> keys(resource_);
        auto push_key = [&](const std::string& raw) {
            size_t b = raw.find_first_not_of(" \"");
            size_t e = raw.find_last_not_of(" \"");
            if (b == std::string::npos) {
                return;
            }
            keys.emplace_back(std::pmr::string{raw.substr(b, e - b + 1).c_str(), resource_});
        };
        if (op == "?") {
            keys.emplace_back(std::pmr::string{rhs.c_str(), resource_});
        } else {
            std::string body = rhs;
            if (body.size() >= 2 && body.front() == '{' && body.back() == '}') {
                body = body.substr(1, body.size() - 2);
            }
            size_t start = 0;
            while (true) {
                size_t comma = body.find(',', start);
                push_key(body.substr(start, comma - start));
                if (comma == std::string::npos) {
                    break;
                }
                start = comma + 1;
            }
        }

        if (keys.empty()) {
            // '?&' over no keys is vacuously true; '?|' over no keys is false.
            return make_compare_expression(params->parameters().resource(),
                                           op == "?&" ? compare_type::all_true : compare_type::all_false);
        }

        auto build_exists = [&](const std::pmr::string& k) -> compare_expression_ptr {
            std::pmr::vector<std::pmr::string> segments(prefix);
            segments.emplace_back(k);
            expressions::key_t key(resource_, jsonb_path::flatten(segments, resource_));
            key.set_source_element(source_element);
            // A key naming no column is legally absent (yields false), not a hard error.
            key.set_absent_ok(true);
            auto dummy = params->add_parameter(
                vector::make_null(resource_, types::complex_logical_type{types::logical_type::NA}),
                vector::parameter_kind::literal);
            return make_compare_expression(params->parameters().resource(), compare_type::is_not_null, key, dummy);
        };
        if (keys.size() == 1) {
            return build_exists(keys[0]);
        }
        auto combined = make_compare_union_expression(params->parameters().resource(),
                                                      op == "?&" ? compare_type::union_and : compare_type::union_or);
        for (const auto& k : keys) {
            combined->append_child(build_exists(k));
        }
        return combined;
    }

    core::result_wrapper_t<logical_plan::node_ptr>
    transformer::transform_function(RangeFunction& node,
                                    const name_collection_t& names,
                                    logical_plan::parameter_node_t* params) {
        auto list = pg_ptr_cast<List>(node.functions->lst.front().data);
        auto func_call = pg_ptr_cast<FuncCall>(list->lst.front().data);
        return transform_function(*func_call, names, params);
    }

    core::result_wrapper_t<logical_plan::node_ptr>
    transformer::transform_from_function(RangeFunction& node,
                                         const name_collection_t& names,
                                         logical_plan::node_join_ptr& node_join,
                                         logical_plan::execution_plan_t* plan) {
        if (!node.functions || node.functions->lst.empty()) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"table function: empty function list in FROM clause", resource_});
        }
        auto list = pg_ptr_cast<List>(node.functions->lst.front().data);
        auto func_call = pg_ptr_cast<FuncCall>(list->lst.front().data);
        VALUE_OR_RETURN(auto called, called_function(resource_, func_call->funcname));
        std::pmr::vector<param_storage> args{resource_};
        // func_call->args is null for a zero-argument call (e.g. `FROM foo()`); don't deref it.
        if (func_call->args) {
            args.reserve(func_call->args->lst.size());
            for (const auto& arg : func_call->args->lst) {
                if (nodeTag(arg.data) == T_ColumnRef) {
                    VALUE_OR_RETURN(auto key, columnref_to_field(resource_, pg_ptr_cast<ColumnRef>(arg.data), names));
                    auto param_id = plan->parameters->add_parameter(
                        vector::make_null(resource_, types::complex_logical_type{types::logical_type::NA}),
                        vector::parameter_kind::execution);
                    node_join->add_correlation(param_id, key.field);
                    node_join->set_lateral(true);
                    args.emplace_back(param_id);
                } else {
                    VALUE_OR_RETURN(auto param, add_param_value(pg_ptr_cast<Node>(arg.data), plan->parameters.get()));
                    args.emplace_back(param);
                }
            }
        }
        return logical_plan::make_node_function(resource_, std::move(called), std::move(args));
    }

    core::result_wrapper_t<logical_plan::node_ptr>
    transformer::transform_function(FuncCall& node,
                                    const name_collection_t& names,
                                    logical_plan::parameter_node_t* params) {
        VALUE_OR_RETURN(auto called, called_function(resource_, node.funcname));
        std::pmr::vector<param_storage> args;
        args.reserve(node.args->lst.size());
        for (const auto& arg : node.args->lst) {
            if (nodeTag(arg.data) == T_ColumnRef) {
                VALUE_OR_RETURN(auto key, columnref_to_field(resource_, pg_ptr_cast<ColumnRef>(arg.data), names));
                args.emplace_back(std::move(key.field));
            } else {
                VALUE_OR_RETURN(auto param, add_param_value(pg_ptr_cast<Node>(arg.data), params));
                args.emplace_back(param);
            }
        }
        return logical_plan::make_node_function(resource_, std::move(called), std::move(args));
    }

    core::result_wrapper_t<expression_ptr> transformer::case_expr_to_scalar(CaseExpr* node,
                                                                            const char* alias,
                                                                            const name_collection_t& names,
                                                                            logical_plan::execution_plan_t* plan,
                                                                            logical_plan::node_ptr group) {
        std::string expr_name = alias ? alias : "case_" + std::to_string(aggregate_counter_++);
        auto expr = make_scalar_expression(resource_,
                                           scalar_type::case_expr,
                                           expressions::key_t{resource_, std::move(expr_name)});

        // Process WHEN clauses: params layout is [cond1, result1, cond2, result2, ..., default]
        for (auto& arg : node->args->lst) {
            auto when = pg_ptr_cast<CaseWhen>(arg.data);

            if (node->arg) {
                // A blind pg_ptr_cast<ColumnRef> on any other node (e.g. SubLink) crashes; guard the tag first.
                if (nodeTag(node->arg) != T_ColumnRef && nodeTag(node->arg) != T_A_Indirection) {
                    return core::error_t(core::error_code_t::sql_parse_error,
                                         std::pmr::string{"CASE operand must be a column reference", resource_});
                }
                VALUE_OR_RETURN(auto col_key, node_to_field(resource_, pg_ptr_cast<Node>(node->arg), names));
                VALUE_OR_RETURN(auto param, add_param_value(pg_ptr_cast<Node>(when->expr), plan->parameters.get()));
                auto cond = make_compare_expression(resource_, compare_type::eq, col_key.field, param);
                expr->append_param(expression_ptr(cond));
            } else {
                VALUE_OR_RETURN(auto condition, transform_predicate(pg_ptr_cast<Node>(when->expr), names, plan));
                expr->append_param(std::move(condition));
            }

            VALUE_OR_RETURN(auto result, resolve_select_operand(pg_ptr_cast<Node>(when->result), names, plan, group));
            expr->append_param(std::move(result));
        }

        if (node->defresult) {
            VALUE_OR_RETURN(auto def, resolve_select_operand(pg_ptr_cast<Node>(node->defresult), names, plan, group));
            expr->append_param(std::move(def));
        }

        return expr;
    }

    core::result_wrapper_t<std::pmr::vector<param_storage>>
    transformer::apply_aggregate_filter(Node* agg_filter,
                                        std::pmr::vector<param_storage> args,
                                        const name_collection_t& names,
                                        logical_plan::execution_plan_t* plan) {
        if (!agg_filter) {
            return args;
        }
        // Re-transformed per argument: constant folding mutates compare nodes in place, so sharing one is unsafe.
        auto wrap = [&](param_storage result) -> core::result_wrapper_t<param_storage> {
            VALUE_OR_RETURN(auto cond, transform_predicate(agg_filter, names, plan));
            auto case_expr = make_scalar_expression(
                resource_,
                scalar_type::case_expr,
                expressions::key_t{resource_, "__aggfilter_" + std::to_string(aggregate_counter_++)});
            case_expr->append_param(cond);
            case_expr->append_param(std::move(result));
            return expressions::expression_ptr(case_expr);
        };

        if (args.empty()) {
            // count(*) counts the rows where p by counting the non-NULL results of CASE WHEN p THEN 1 END.
            auto one = plan->parameters->add_parameter(vector::make_scalar(resource_, int64_t(1)),
                                                       vector::parameter_kind::literal);
            VALUE_OR_RETURN(auto wrapped, wrap(one));
            std::pmr::vector<param_storage> filtered(resource_);
            filtered.emplace_back(std::move(wrapped));
            return filtered;
        }
        for (auto& arg : args) {
            VALUE_OR_RETURN(arg, wrap(std::move(arg)));
        }
        return args;
    }

    core::error_t transformer::transform_select_case_expr(CaseExpr* node,
                                                          const char* alias,
                                                          const name_collection_t& names,
                                                          logical_plan::execution_plan_t* plan,
                                                          logical_plan::node_ptr& group) {
        VALUE_OR_RETURN(auto expr, case_expr_to_scalar(node, alias, names, plan, group));
        group->append_expression(expr);
        return core::error_t::no_error();
    }

    core::result_wrapper_t<param_storage>
    transformer::resolve_having_operand(Node* node,
                                        const name_collection_t& names,
                                        logical_plan::execution_plan_t* plan,
                                        const logical_plan::node_ptr& group,
                                        const std::pmr::vector<expression_ptr>* group_keys) {
        return transform_expression(node,
                                    expression_context_t{names, plan, expression_placement_t::bind, group, group_keys});
    }

    core::result_wrapper_t<expression_ptr>
    transformer::transform_having_expr(Node* node,
                                       const name_collection_t& names,
                                       logical_plan::execution_plan_t* plan,
                                       const logical_plan::node_ptr& group,
                                       const std::pmr::vector<expression_ptr>* group_keys) {
        if (nodeTag(node) == T_TypeCast) {
            return transform_predicate(node, names, plan);
        }
        if (nodeTag(node) == T_SubLink) {
            return transform_sublink_expr(pg_ptr_cast<SubLink>(node), names, plan);
        }
        if (nodeTag(node) == T_A_Expr) {
            auto a_expr = pg_ptr_cast<A_Expr>(node);
            if (a_expr->kind == AEXPR_OP) {
                auto op_str = std::string_view(strVal(a_expr->name->lst.back().data));
                if (!is_arithmetic_operator(op_str)) {
                    auto comp_type = get_compare_type(op_str);
                    if (comp_type == compare_type::invalid) {
                        return core::error_t(core::error_code_t::sql_parse_error,
                                             std::pmr::string{"invalid comparison operand", resource_});
                    }
                    VALUE_OR_RETURN(auto left, resolve_having_operand(a_expr->lexpr, names, plan, group, group_keys));
                    VALUE_OR_RETURN(auto right, resolve_having_operand(a_expr->rexpr, names, plan, group, group_keys));
                    return make_compare_expression(resource_, comp_type, left, right);
                }
            } else if (a_expr->kind == AEXPR_AND || a_expr->kind == AEXPR_OR) {
                auto expr = make_compare_union_expression(resource_,
                                                          a_expr->kind == AEXPR_AND ? compare_type::union_and
                                                                                    : compare_type::union_or);
                VALUE_OR_RETURN(auto lhs, transform_having_expr(a_expr->lexpr, names, plan, group, group_keys));
                expr->append_child(std::move(lhs));
                VALUE_OR_RETURN(auto rhs, transform_having_expr(a_expr->rexpr, names, plan, group, group_keys));
                expr->append_child(std::move(rhs));
                return expr;
            }
        }
        VALUE_OR_RETURN(auto operand, resolve_having_operand(node, names, plan, group, group_keys));
        return as_expression(std::move(operand));
    }

    core::result_wrapper_t<expression_ptr> transformer::transform_null_test(NullTest* node,
                                                                            const expression_context_t& context) {
        auto* params = context.plan->parameters.get();
        auto cmp = node->nulltesttype == IS_NULL ? compare_type::is_null : compare_type::is_not_null;
        // is_null/is_not_null don't need a value, use a dummy parameter
        auto param_id =
            params->add_parameter(vector::make_null(resource_, types::complex_logical_type{types::logical_type::NA}),
                                  vector::parameter_kind::literal);

        if (nodeTag(node->arg) == T_ColumnRef || nodeTag(node->arg) == T_A_Indirection) {
            VALUE_OR_RETURN(auto key, node_to_field(resource_, pg_ptr_cast<Node>(node->arg), context.names));
            return make_compare_expression(resource_, cmp, key.field, param_id);
        }

        VALUE_OR_RETURN(auto operand, transform_expression(pg_ptr_cast<Node>(node->arg), context));
        return make_compare_expression(resource_, cmp, operand, param_id);
    }

    core::result_wrapper_t<transformer::check_expr_result>
    transformer::parse_where_expr(const std::string& expr_text, logical_plan::parameter_node_ptr params) {
        if (expr_text.empty()) {
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"CHECK constraint carries no expression", resource_});
        }

        // SELECT wrapper, to reuse regular parsing mechanism
        constexpr std::string_view wrapper = "SELECT 1 WHERE ";
        const std::string statement = std::string{wrapper} + expr_text + ";";
        core::pmr::arena_resource_t arena(resource_);
        auto parsed = raw_parser(&arena, statement.c_str());
        if (parsed.has_error()) {
            const int32_t wrapper_characters = static_cast<int32_t>(wrapper.size());
            const int32_t at = parsed.error().position;
            return core::error_t(core::error_code_t::sql_parse_error,
                                 std::pmr::string{"CHECK constraint expression does not parse: " + expr_text + " (" +
                                                      parsed.error().what.c_str() + ")",
                                                  resource_},
                                 at > wrapper_characters ? at - wrapper_characters : -1);
        }
        if (!parsed.value()) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"CHECK constraint expression does not parse: " + expr_text, resource_});
        }
        auto* cell = linitial(parsed.value());
        if (!cell) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"CHECK constraint expression does not parse: " + expr_text, resource_});
        }
        auto& parsed_node = pg_cell_to_node_cast(cell);
        if (nodeTag(&parsed_node) != T_SelectStmt) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"CHECK constraint expression is not an expression: " + expr_text, resource_});
        }
        Node* predicate = pg_ptr_cast<SelectStmt>(&parsed_node)->whereClause;
        if (!predicate) {
            return core::error_t(
                core::error_code_t::sql_parse_error,
                std::pmr::string{"CHECK constraint expression is not an expression: " + expr_text, resource_});
        }

        // A CHECK's references are unqualified (its one table needs no name to tell sides apart).
        const name_collection_t names;
        check_expr_result out{nullptr, params ? params : logical_plan::make_parameter_node(resource_)};
        logical_plan::execution_plan_t plan{resource_, nullptr, out.params};
        VALUE_OR_RETURN(out.expr, transform_predicate(predicate, names, &plan));
        return out;
    }
} // namespace components::sql::transform
